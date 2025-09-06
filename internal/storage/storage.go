package storage

import (
    "errors"
    "fmt"
    "os"
    "sort"
    "strconv"
    "strings"
    "sync"
    "sync/atomic"
    "time"

    "example.com/mariana/internal/api"
    td "github.com/caio/go-tdigest"
    hll "github.com/axiomhq/hyperloglog"
    "runtime"
)

// In-memory columnar table with simple segments and retention.

type Table struct {
    schema api.TableSchema
    leaves []*leaf
    rr     uint64
}

type leaf struct {
    schema api.TableSchema
    mu     sync.RWMutex
    segs   []*segment // oldest -> newest
    active *segment
    appendRowFn func(seg *segment, r map[string]interface{}) error
}

type segment struct {
    schema api.TableSchema
    rows   int
    colsI  map[string][]int64
    colsF  map[string][]float64
    // dictionary-encoded string columns: per-column dictionary and codes
    colsS  map[string][]int32
    dictS  map[string]map[string]int32
    revS   map[string][]string
    colsSRaw map[string][]string
    colsB  map[string][]bool
    minTs  int64
    maxTs  int64
}

func NewTable(s api.TableSchema) *Table {
    // number of leaves defaults to GOMAXPROCS; can override with MAR_TABLE_LEAVES
    n := runtime.GOMAXPROCS(0)
    if v := os.Getenv("MAR_TABLE_LEAVES"); v != "" {
        if x, err := strconv.Atoi(v); err == nil && x > 0 { n = x }
    }
    leaves := make([]*leaf, n)
    for i := 0; i < n; i++ {
        lf := &leaf{schema: s, segs: []*segment{}, active: newSegment(s)}
        lf.appendRowFn = compileAppender(s)
        leaves[i] = lf
    }
    return &Table{schema: s, leaves: leaves}
}

func (t *Table) SetSchema(s api.TableSchema) {
    t.schema = s
    for _, lf := range t.leaves { lf.schema = s; lf.appendRowFn = compileAppender(s) }
}

// DropOldestSegment removes the oldest sealed segment, if any.
// Returns true if a segment was dropped.
func (t *Table) DropOldestSegment() bool {
    // pick the leaf with the oldest sealed segment (by maxTs) and drop one
    var (
        target *leaf
        oldest int64 = 1<<62
    )
    for _, lf := range t.leaves {
        lf.mu.RLock()
        if len(lf.segs) > 0 {
            ts := lf.segs[0].maxTs
            if ts < oldest { oldest = ts; target = lf }
        }
        lf.mu.RUnlock()
    }
    if target == nil { return false }
    target.mu.Lock()
    if len(target.segs) == 0 { target.mu.Unlock(); return false }
    target.segs[0] = nil
    target.segs = append([]*segment{}, target.segs[1:]...)
    target.mu.Unlock()
    return true
}

// OldestSegmentMaxTs returns max timestamp of the oldest sealed segment.
func (t *Table) OldestSegmentMaxTs() (int64, bool) {
    oldest := int64(1<<62)
    ok := false
    for _, lf := range t.leaves {
        lf.mu.RLock()
        if len(lf.segs) > 0 {
            ts := lf.segs[0].maxTs
            if ts < oldest { oldest = ts; ok = true }
        }
        lf.mu.RUnlock()
    }
    return oldest, ok
}

func newSegment(s api.TableSchema) *segment {
    return &segment{
        schema: s,
        colsI:  make(map[string][]int64),
        colsF:  make(map[string][]float64),
        colsS:  make(map[string][]int32),
        dictS:  make(map[string]map[string]int32),
        revS:   make(map[string][]string),
        colsSRaw: make(map[string][]string),
        colsB:  make(map[string][]bool),
        minTs:  1<<62,
        maxTs:  -1<<62,
    }
}

func (lf *leaf) enforceRetentionNow(nowMs int64, retentionSec int64) {
    lf.mu.Lock()
    defer lf.mu.Unlock()
    cutoff := nowMs - retentionSec*1000
    n := 0
    for n < len(lf.segs) {
        if lf.segs[n].maxTs < cutoff {
            n++
        } else { break }
    }
    if n > 0 { lf.segs = append([]*segment{}, lf.segs[n:]...) }
}

// Periodic retention goroutine can call this
func (t *Table) StartRetentionLoop(stop <-chan struct{}) {
    for _, lf := range t.leaves {
        lfp := lf
        ticker := time.NewTicker(1 * time.Second)
        go func() {
            defer ticker.Stop()
            for {
                select {
                case <-ticker.C:
                    lfp.enforceRetentionNow(time.Now().UnixMilli(), t.schema.RetentionSeconds)
                case <-stop:
                    return
                }
            }
        }()
    }
}

// Columnar input for fast append
type Columnar struct {
    Int    map[string][]int64
    Time   map[string][]int64
    Float  map[string][]float64
    String map[string][]string
    Bool   map[string][]bool
}

// AppendColumnar appends vectors per column, splitting across leaves and handling rotation.
func (t *Table) AppendColumnar(cv Columnar, count int) (int, error) {
    nLeaves := len(t.leaves)
    if nLeaves == 0 { return 0, nil }
    base := count / nLeaves
    rem := count % nLeaves
    offset := 0
    total := 0
    for i := 0; i < nLeaves; i++ {
        size := base
        if i < rem { size++ }
        if size == 0 { continue }
        if err := t.leaves[i].appendColumnar(cv, offset, size); err != nil { return total, err }
        offset += size
        total += size
    }
    return total, nil
}

func (lf *leaf) appendColumnar(cv Columnar, start int, size int) error {
    lf.mu.Lock()
    defer lf.mu.Unlock()
    if lf.active == nil { lf.active = newSegment(lf.schema) }
    remain := size
    idx := start
    for remain > 0 {
        capLeft := 10000 - lf.active.rows
        if capLeft <= 0 {
            lf.segs = append(lf.segs, lf.active)
            lf.active = newSegment(lf.schema)
            capLeft = 10000
        }
        take := remain
        if take > capLeft { take = capLeft }
        seg := lf.active
        // build time col set
        tname := timeColName(lf.schema)
        // ints (skip time column if present to avoid double append)
        for name, vec := range cv.Int {
            if name == tname { continue }
            if len(vec) >= idx+take { seg.colsI[name] = append(seg.colsI[name], vec[idx:idx+take]...) }
        }
        // times
        for name, vec := range cv.Time { if len(vec) >= idx+take { seg.colsI[name] = append(seg.colsI[name], vec[idx:idx+take]...) } }
        // If time vector missing but present in int, treat as time
        if tname != "" {
            if _, ok := cv.Time[tname]; !ok {
                if vec, ok2 := cv.Int[tname]; ok2 && len(vec) >= idx+take {
                    seg.colsI[tname] = append(seg.colsI[tname], vec[idx:idx+take]...)
                }
            }
        }
        // floats
        for name, vec := range cv.Float { if len(vec) >= idx+take { seg.colsF[name] = append(seg.colsF[name], vec[idx:idx+take]...) } }
        // strings (respect dict toggle if known in schema)
        for name, vec := range cv.String {
            useDict := true
            for _, c := range lf.schema.Columns { if c.Name==name { if c.Dict != nil { useDict = *c.Dict }; break } }
            if useDict {
                dict := seg.dictS[name]
                if dict == nil { dict = make(map[string]int32); seg.dictS[name] = dict }
                for _, sv := range vec[idx:idx+take] {
                    code, ok := dict[sv]
                    if !ok { code = int32(len(seg.revS[name])); dict[sv] = code; seg.revS[name] = append(seg.revS[name], sv) }
                    seg.colsS[name] = append(seg.colsS[name], code)
                }
            } else {
                seg.colsSRaw[name] = append(seg.colsSRaw[name], vec[idx:idx+take]...)
            }
        }
        // bools
        for name, vec := range cv.Bool { if len(vec) >= idx+take { seg.colsB[name] = append(seg.colsB[name], vec[idx:idx+take]...) } }
        seg.rows += take
        if tcol := timeColName(lf.schema); tcol != "" {
            if vec, ok := cv.Time[tcol]; ok && len(vec) >= idx+take {
                tsSlice := vec[idx:idx+take]
                for _, ts := range tsSlice {
                    if ts < seg.minTs { seg.minTs = ts }
                    if ts > seg.maxTs { seg.maxTs = ts }
                }
            } else if vec2, ok := cv.Int[tcol]; ok && len(vec2) >= idx+take { // fallback if time not provided separately
                tsSlice := vec2[idx:idx+take]
                for _, ts := range tsSlice {
                    if ts < seg.minTs { seg.minTs = ts }
                    if ts > seg.maxTs { seg.maxTs = ts }
                }
            }
        }
        idx += take
        remain -= take
    }
    return nil
}

func timeColName(s api.TableSchema) string {
    for _, c := range s.Columns { if c.Type == api.TypeTime { return c.Name } }
    return ""
}
// compileAppender creates a fast path per-schema appender that avoids per-column type switches.
func compileAppender(s api.TableSchema) func(seg *segment, r map[string]interface{}) error {
    // Build per-column writers
    type writer func(seg *segment, v interface{}) error
    writers := make([]struct{ name string; w writer }, 0, len(s.Columns))
    var timeCol string
    for _, c := range s.Columns {
        nm := c.Name
        switch c.Type {
        case api.TypeInt, api.TypeTime:
            writers = append(writers, struct{ name string; w writer }{nm, func(seg *segment, v interface{}) error {
                var iv int64
                if v != nil {
                    switch vv := v.(type) {
                    case int: iv = int64(vv)
                    case int64: iv = vv
                    case float64: iv = int64(vv)
                    case jsonNumber:
                        x, err := vv.Int64(); if err != nil { return err }; iv = x
                    }
                }
                seg.colsI[nm] = append(seg.colsI[nm], iv)
                return nil
            }})
            if c.Type == api.TypeTime { timeCol = nm }
        case api.TypeFloat:
            writers = append(writers, struct{ name string; w writer }{nm, func(seg *segment, v interface{}) error {
                var fv float64
                if v != nil {
                    switch vv := v.(type) {
                    case float64: fv = vv
                    case int: fv = float64(vv)
                    case int64: fv = float64(vv)
                    case jsonNumber:
                        x, err := vv.Float64(); if err != nil { return err }; fv = x
                    }
                }
                seg.colsF[nm] = append(seg.colsF[nm], fv)
                return nil
            }})
        case api.TypeString:
            useDict := true
            if c.Dict != nil { useDict = *c.Dict }
            if useDict {
                writers = append(writers, struct{ name string; w writer }{nm, func(seg *segment, v interface{}) error {
                    var sv string
                    if vs, ok := v.(string); ok { sv = vs }
                    dict := seg.dictS[nm]
                    if dict == nil { dict = make(map[string]int32); seg.dictS[nm] = dict }
                    code, found := dict[sv]
                    if !found {
                        code = int32(len(seg.revS[nm]))
                        dict[sv] = code
                        seg.revS[nm] = append(seg.revS[nm], sv)
                    }
                    seg.colsS[nm] = append(seg.colsS[nm], code)
                    return nil
                }})
            } else {
                writers = append(writers, struct{ name string; w writer }{nm, func(seg *segment, v interface{}) error {
                    var sv string
                    if vs, ok := v.(string); ok { sv = vs }
                    seg.colsSRaw[nm] = append(seg.colsSRaw[nm], sv)
                    return nil
                }})
            }
        case api.TypeBool:
            writers = append(writers, struct{ name string; w writer }{nm, func(seg *segment, v interface{}) error {
                var bv bool
                if vb, ok := v.(bool); ok { bv = vb }
                seg.colsB[nm] = append(seg.colsB[nm], bv)
                return nil
            }})
        }
    }
    return func(seg *segment, r map[string]interface{}) error {
        // write each column
        for _, cw := range writers {
            cw.w(seg, r[cw.name])
        }
        // update time min/max if applicable
        if timeCol != "" {
            ts := int64(0)
            if v, ok := r[timeCol]; ok {
                switch vv := v.(type) {
                case int: ts = int64(vv)
                case int64: ts = vv
                case float64: ts = int64(vv)
                case jsonNumber:
                    x, err := vv.Int64(); if err == nil { ts = x }
                }
            }
            if ts < seg.minTs { seg.minTs = ts }
            if ts > seg.maxTs { seg.maxTs = ts }
        }
        seg.rows++
        return nil
    }
}

// AppendRows validates rows and appends to active segment, rotating if large
func (t *Table) AppendRows(rows []map[string]interface{}) (int, error) {
    nLeaves := len(t.leaves)
    if nLeaves == 1 {
        return t.leaves[0].appendRows(rows)
    }
    buckets := make([][]map[string]interface{}, nLeaves)
    for _, r := range rows {
        idx := int(atomic.AddUint64(&t.rr, 1)-1) % nLeaves
        buckets[idx] = append(buckets[idx], r)
    }
    var wg sync.WaitGroup
    errCh := make(chan error, nLeaves)
    total := int32(0)
    for i := 0; i < nLeaves; i++ {
        if len(buckets[i]) == 0 { continue }
        wg.Add(1)
        go func(i int) {
            defer wg.Done()
            n, err := t.leaves[i].appendRows(buckets[i])
            if err != nil { errCh <- err; return }
            atomic.AddInt32(&total, int32(n))
        }(i)
    }
    wg.Wait()
    select { case err := <-errCh: return int(total), err; default: }
    return int(total), nil
}

func (lf *leaf) appendRows(rows []map[string]interface{}) (int, error) {
    lf.mu.Lock()
    defer lf.mu.Unlock()
    if lf.active == nil { lf.active = newSegment(lf.schema) }
    appended := 0
    for _, r := range rows {
        if lf.appendRowFn != nil {
            if err := lf.appendRowFn(lf.active, r); err != nil { return appended, err }
        } else {
            if err := lf.active.appendRow(lf.schema, r); err != nil { return appended, err }
        }
        appended++
        if lf.active.rows >= 10000 {
            lf.segs = append(lf.segs, lf.active)
            lf.active = newSegment(lf.schema)
        }
    }
    return appended, nil
}

func (s *segment) appendRow(schema api.TableSchema, r map[string]interface{}) error {
    // Ensure all declared columns are present (fill zero values if missing)
    var tsVal int64
    for _, c := range schema.Columns {
        v, ok := r[c.Name]
        switch c.Type {
        case api.TypeInt, api.TypeTime:
            var iv int64
            if ok {
                switch vv := v.(type) {
                case int:
                    iv = int64(vv)
                case int64:
                    iv = vv
                case float64:
                    iv = int64(vv)
                case jsonNumber:
                    x, err := vv.Int64(); if err != nil { return err }; iv = x
                default:
                    return fmt.Errorf("column %s expects int/time", c.Name)
                }
            }
            s.colsI[c.Name] = append(s.colsI[c.Name], iv)
            if c.Type == api.TypeTime {
                tsVal = iv
            }
        case api.TypeFloat:
            var fv float64
            if ok {
                switch vv := v.(type) {
                case float64:
                    fv = vv
                case int:
                    fv = float64(vv)
                case int64:
                    fv = float64(vv)
                case jsonNumber:
                    x, err := vv.Float64(); if err != nil { return err }; fv = x
                default:
                    return fmt.Errorf("column %s expects float", c.Name)
                }
            }
            s.colsF[c.Name] = append(s.colsF[c.Name], fv)
        case api.TypeString:
            var sv string
            if ok {
                switch vv := v.(type) {
                case string:
                    sv = vv
                default:
                    return fmt.Errorf("column %s expects string", c.Name)
                }
            }
            useDict := true
            for _, cd := range schema.Columns { if cd.Name==c.Name { if cd.Dict != nil { useDict = *cd.Dict }; break } }
            if useDict {
                dict := s.dictS[c.Name]
                if dict == nil { dict = make(map[string]int32); s.dictS[c.Name] = dict }
                code, found := dict[sv]
                if !found {
                    code = int32(len(s.revS[c.Name]))
                    dict[sv] = code
                    s.revS[c.Name] = append(s.revS[c.Name], sv)
                }
                s.colsS[c.Name] = append(s.colsS[c.Name], code)
            } else {
                s.colsSRaw[c.Name] = append(s.colsSRaw[c.Name], sv)
            }
        case api.TypeBool:
            var bv bool
            if ok {
                switch vv := v.(type) {
                case bool:
                    bv = vv
                default:
                    return fmt.Errorf("column %s expects bool", c.Name)
                }
            }
            s.colsB[c.Name] = append(s.colsB[c.Name], bv)
        }
    }
    if tsVal < s.minTs { s.minTs = tsVal }
    if tsVal > s.maxTs { s.maxTs = tsVal }
    s.rows++
    return nil
}

// Minimal helpers for decoding numbers from generic JSON (http handlers use json.Decoder)
type jsonNumber interface {
    Int64() (int64, error)
    Float64() (float64, error)
}

// Query executes a local scan on all segments.
func (t *Table) Query(q api.QueryRequest) (api.QueryResponse, error) {
    // collect segs from all leaves
    segs := make([]*segment, 0, 64)
    for _, lf := range t.leaves {
        lf.mu.RLock()
        segs = append(segs, lf.segs...)
        if lf.active != nil { segs = append(segs, lf.active) }
        lf.mu.RUnlock()
    }
    schema := t.schema

    type aggSpec struct { op api.AggOp; col string; alias string }
    aggs := make([]aggSpec, 0, len(q.Aggregates))
    for _, a := range q.Aggregates {
        alias := a.Alias
        if alias == "" {
            if a.Op == api.AggCount { alias = "count" } else { alias = fmt.Sprintf("%s(%s)", a.Op, a.Column) }
        }
        aggs = append(aggs, aggSpec{op:a.Op, col:a.Column, alias:alias})
    }

    // Compute time bounds from filters for segment pruning
    var tcol string
    for _, c := range schema.Columns { if c.Type == api.TypeTime { tcol = c.Name; break } }
    var lb, ub *int64
    if tcol != "" {
        for _, f := range q.Filters {
            if f.Column != tcol { continue }
            switch f.Op {
            case api.OpGte, api.OpGt:
                v := int64(toFloatMust(f.Value))
                if lb == nil || v > *lb { lb = &v }
            case api.OpLte, api.OpLt:
                v := int64(toFloatMust(f.Value))
                if ub == nil || v < *ub { ub = &v }
            }
        }
    }
    // If no group by: compute scalar metrics
    if len(q.GroupBy) == 0 && len(q.GroupByTime) == 0 {
        totals := make(map[string]float64, len(aggs))
        digests := make(map[string]*td.TDigest)
        hlls := make(map[string]*hll.Sketch)
        for _, seg := range segs {
            if lb != nil && seg.maxTs < *lb { continue }
            if ub != nil && seg.minTs > *ub { continue }
            scanSegment(seg, schema, q.Filters, func(row rowView){
                for _, a := range aggs {
                    switch a.op {
                    case api.AggCount:
                        totals[a.alias] += 1
                    case api.AggSum:
                        totals[a.alias] += row.getFloat(a.col)
                    case api.AggMin:
                        v := row.getFloat(a.col)
                        if _, ok := totals[a.alias]; !ok || v < totals[a.alias] { totals[a.alias] = v }
                    case api.AggMax:
                        v := row.getFloat(a.col)
                        if _, ok := totals[a.alias]; !ok || v > totals[a.alias] { totals[a.alias] = v }
                    case api.AggAvg:
                        totals[a.alias] += row.getFloat(a.col)
                        totals[a.alias+"__count"] += 1
                    case api.AggApproxPercentile:
                        d := digests[a.alias]
                        if d == nil { d, _ = td.New(); digests[a.alias] = d }
                        _ = d.Add(row.getFloat(a.col))
                    case api.AggApproxDistinct:
                        hs := hlls[a.alias]
                        if hs == nil { hs = hll.New14(); hlls[a.alias] = hs }
                        v := fmt.Sprintf("%v", row.getAny(a.col))
                        hs.Insert([]byte(v))
                    }
                }
            })
        }
        for _, a := range aggs {
            if a.op == api.AggAvg {
                c := totals[a.alias+"__count"]
                if c > 0 { totals[a.alias] = totals[a.alias]/c } else { totals[a.alias] = 0 }
                delete(totals, a.alias+"__count")
            }
        }
        sketches := map[string][]byte{}
        for _, a := range aggs {
            if a.op == api.AggApproxPercentile {
                if d := digests[a.alias]; d != nil {
                    b, _ := d.AsBytes()
                    sketches[a.alias] = b
                }
            } else if a.op == api.AggApproxDistinct {
                if hs := hlls[a.alias]; hs != nil { b, _ := hs.MarshalBinary(); sketches[a.alias] = b }
            }
        }
        return api.QueryResponse{Metrics: totals, Sketches: sketches, Partial: false}, nil
    }

    // Group by
    type aggVals map[string]float64
    groups := make(map[string]aggVals)
    gDigests := make(map[string]map[string]*td.TDigest)
    gHLLs := make(map[string]map[string]*hll.Sketch)
    keyBuf := make([]string, 0, len(q.GroupBy)+len(q.GroupByTime))
    for _, seg := range segs {
        if lb != nil && seg.maxTs < *lb { continue }
        if ub != nil && seg.minTs > *ub { continue }
        scanSegment(seg, schema, q.Filters, func(row rowView){
            keyBuf = keyBuf[:0]
            for _, gcol := range q.GroupBy { keyBuf = append(keyBuf, fmt.Sprintf("%v", row.getAny(gcol))) }
            for _, tb := range q.GroupByTime {
                ts := row.getInt64(tb.Column)
                bucket := (ts / tb.IntervalMs) * tb.IntervalMs
                keyBuf = append(keyBuf, fmt.Sprintf("%d", bucket))
            }
            key := strings.Join(keyBuf, "\x1f")
            gv := groups[key]
            if gv == nil { gv = make(aggVals); groups[key] = gv }
            dmap := gDigests[key]
            if dmap == nil { dmap = make(map[string]*td.TDigest); gDigests[key] = dmap }
            hmap := gHLLs[key]
            if hmap == nil { hmap = make(map[string]*hll.Sketch); gHLLs[key] = hmap }
            for _, a := range aggs {
                switch a.op {
                case api.AggCount:
                    gv[a.alias] += 1
                case api.AggSum:
                    gv[a.alias] += row.getFloat(a.col)
                case api.AggMin:
                    v := row.getFloat(a.col)
                    if _, ok := gv[a.alias]; !ok || v < gv[a.alias] { gv[a.alias] = v }
                case api.AggMax:
                    v := row.getFloat(a.col)
                    if _, ok := gv[a.alias]; !ok || v > gv[a.alias] { gv[a.alias] = v }
                case api.AggAvg:
                    gv[a.alias] += row.getFloat(a.col)
                    gv[a.alias+"__count"] += 1
                case api.AggApproxPercentile:
                    d := dmap[a.alias]
                    if d == nil { d, _ = td.New(); dmap[a.alias] = d }
                    _ = d.Add(row.getFloat(a.col))
                case api.AggApproxDistinct:
                    hs := hmap[a.alias]
                    if hs == nil { hs = hll.New14(); hmap[a.alias] = hs }
                    v := fmt.Sprintf("%v", row.getAny(a.col))
                    hs.Insert([]byte(v))
                }
            }
        })
    }
    // finalize avg and materialize rows
    rows := make([]api.RowResult, 0, len(groups))
    for key, gv := range groups {
        // finalize avg
        for _, a := range aggs { if a.op == api.AggAvg { c := gv[a.alias+"__count"]; if c>0 { gv[a.alias] = gv[a.alias]/c } else { gv[a.alias]=0 }; delete(gv, a.alias+"__count") } }
        // parse key into group map
        parts := strings.Split(key, "\x1f")
        gm := make(map[string]interface{}, len(q.GroupBy)+len(q.GroupByTime))
        idx := 0
        for _, gcol := range q.GroupBy { gm[gcol] = parts[idx]; idx++ }
        for _, tb := range q.GroupByTime { gm[tb.Alias] = parts[idx]; idx++ }
        sketches := map[string][]byte{}
        if dmap, ok := gDigests[key]; ok {
            for alias, d := range dmap { if d != nil { b, _ := d.AsBytes(); sketches[alias] = b } }
        }
        if hmap, ok := gHLLs[key]; ok {
            for alias, hs := range hmap { if hs != nil { b, _ := hs.MarshalBinary(); sketches[alias] = b } }
        }
        rows = append(rows, api.RowResult{Group: gm, Metrics: gv, Sketches: sketches})
    }
    // order and limit
    if q.OrderBy != nil {
        col := q.OrderBy.Column
        desc := q.OrderBy.Desc
        sort.Slice(rows, func(i, j int) bool {
            vi := rows[i].Metrics[col]
            vj := rows[j].Metrics[col]
            if desc { return vi > vj } else { return vi < vj }
        })
    }
    if q.Limit > 0 && len(rows) > q.Limit { rows = rows[:q.Limit] }
    return api.QueryResponse{Rows: rows, Partial: false}, nil
}

// rowView provides typed accessors into a segment row.
type rowView struct {
    seg    *segment
    schema api.TableSchema
    idx    int
}

func (r rowView) getFloat(col string) float64 {
    // Return numeric value as float for aggregation convenience
    for _, c := range r.schema.Columns {
        if c.Name == col {
            switch c.Type {
            case api.TypeInt, api.TypeTime:
                if arr, ok := r.seg.colsI[col]; ok && r.idx < len(arr) { return float64(arr[r.idx]) }
                return 0
            case api.TypeFloat:
                if arr, ok := r.seg.colsF[col]; ok && r.idx < len(arr) { return arr[r.idx] }
                return 0
            default:
                return 0
            }
        }
    }
    return 0
}

func (r rowView) getInt64(col string) int64 {
    for _, c := range r.schema.Columns {
        if c.Name == col {
            switch c.Type {
            case api.TypeInt, api.TypeTime:
                if arr, ok := r.seg.colsI[col]; ok && r.idx < len(arr) { return arr[r.idx] }
                return 0
            case api.TypeFloat:
                if arr, ok := r.seg.colsF[col]; ok && r.idx < len(arr) { return int64(arr[r.idx]) }
                return 0
            default:
                return 0
            }
        }
    }
    return 0
}

func (r rowView) getAny(col string) interface{} {
    for _, c := range r.schema.Columns {
        if c.Name == col {
            switch c.Type {
            case api.TypeInt, api.TypeTime:
                if arr, ok := r.seg.colsI[col]; ok && r.idx < len(arr) { return arr[r.idx] }
                return int64(0)
            case api.TypeFloat:
                if arr, ok := r.seg.colsF[col]; ok && r.idx < len(arr) { return arr[r.idx] }
                return float64(0)
            case api.TypeString:
                // dict or raw
                if arr, ok := r.seg.colsS[col]; ok && r.idx < len(arr) {
                    code := arr[r.idx]
                    rev := r.seg.revS[col]
                    if int(code) < len(rev) { return rev[code] }
                } else if arr2, ok := r.seg.colsSRaw[col]; ok && r.idx < len(arr2) {
                    return arr2[r.idx]
                }
                return ""
            case api.TypeBool:
                if arr, ok := r.seg.colsB[col]; ok && r.idx < len(arr) { return arr[r.idx] }
                return false
            }
        }
    }
    return nil
}

func scanSegment(seg *segment, schema api.TableSchema, filters []api.Filter, visitor func(row rowView)) {
    if seg == nil || seg.rows == 0 { return }
    // naive scan
    rows := seg.rows
    rv := rowView{seg: seg, schema: schema}
    for i := 0; i < rows; i++ {
        rv.idx = i
        if matchFilters(rv, filters, schema) {
            visitor(rv)
        }
    }
}

func matchFilters(rv rowView, filters []api.Filter, schema api.TableSchema) bool {
    for _, f := range filters {
        v := rv.getAny(f.Column)
        switch f.Op {
        case api.OpEq:
            if !equalVal(v, f.Value) { return false }
        case api.OpNe:
            if equalVal(v, f.Value) { return false }
        case api.OpGt:
            if !cmpNum(v, f.Value, ">") { return false }
        case api.OpGte:
            if !cmpNum(v, f.Value, ">=") { return false }
        case api.OpLt:
            if !cmpNum(v, f.Value, "<") { return false }
        case api.OpLte:
            if !cmpNum(v, f.Value, "<=") { return false }
        case api.OpIn:
            ok := false
            switch arr := f.Value.(type) {
            case []interface{}:
                for _, e := range arr { if equalVal(v, e) { ok = true; break } }
            default:
                // unsupported type
            }
            if !ok { return false }
        default:
            return false
        }
    }
    return true
}

func equalVal(a interface{}, b interface{}) bool {
    switch av := a.(type) {
    case int64:
        bf, err := toFloat(b); if err != nil { return false }; return float64(av) == bf
    case float64:
        bf, err := toFloat(b); if err != nil { return false }; return av == bf
    case string:
        if bs, ok := b.(string); ok { return av == bs }
    case bool:
        if bb, ok := b.(bool); ok { return av == bb }
    }
    return false
}

func toFloat(b interface{}) (float64, error) {
    switch bv := b.(type) {
    case int: return float64(bv), nil
    case int64: return float64(bv), nil
    case float64: return bv, nil
    case string:
        f, err := strconv.ParseFloat(bv, 64); if err != nil { return 0, err }; return f, nil
    default:
        // Try fmt string rendering (covers json.Number)
        s := fmt.Sprintf("%v", b)
        f, err := strconv.ParseFloat(s, 64)
        if err != nil { return 0, errors.New("not numeric") }
        return f, nil
    }
}

func toFloatMust(b interface{}) float64 {
    f, _ := toFloat(b)
    return f
}

func cmpNum(a interface{}, b interface{}, op string) bool {
    af, err := toFloat(a)
    if err != nil { return false }
    bf, err := toFloat(b)
    if err != nil { return false }
    switch op {
    case ">": return af > bf
    case ">=": return af >= bf
    case "<": return af < bf
    case "<=": return af <= bf
    }
    return false
}
