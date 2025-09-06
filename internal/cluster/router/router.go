package router

import (
    "bytes"
    "context"
    "encoding/json"
    "fmt"
    "hash/fnv"
    "io"
    "log"
    "net"
    "net/http"
    "os"
    "strconv"
    "sort"
    "strings"
    "sync"
    "time"

    "example.com/mariana/internal/api"
    "example.com/mariana/internal/sqlparse"
    "google.golang.org/grpc"
    structpb "google.golang.org/protobuf/types/known/structpb"
    td "github.com/caio/go-tdigest"
    hll "github.com/axiomhq/hyperloglog"
    "example.com/mariana/internal/metrics"
)

type Router struct {
    addr     string
    coordURL string
    mux      *http.ServeMux
    server   *http.Server
    grpcSvr  *grpc.Server
    grpcAddr string

    mu    sync.RWMutex
    nodes []api.NodeInfo
    stop  chan struct{}

    // metrics
    mIngestRows metrics.Counter
    mQueries    metrics.Counter

    // grpc connections to datanodes (by node ID)
    connMu   sync.Mutex
    grpcConn map[string]*grpc.ClientConn
}

func New(addr, coordURL string) *Router {
    r := &Router{addr: addr, coordURL: coordURL, mux: http.NewServeMux(), stop: make(chan struct{}), grpcConn: make(map[string]*grpc.ClientConn)}
    r.routes()
    return r
}

func (r *Router) routes() {
    r.mux.HandleFunc("/health", func(w http.ResponseWriter, req *http.Request){ _ = json.NewEncoder(w).Encode(api.HealthResponse{OK: true}) })
    r.mux.HandleFunc("/api/v1/ingest", r.handleIngest)
    r.mux.HandleFunc("/api/v1/query", r.handleQuery)
    r.mux.HandleFunc("/api/v1/query_sql", r.handleQuerySQL)
    exp := metrics.NewExporter(func() []string {
        return []string{
            "# TYPE mariana_ingest_rows_total counter",
            fmt.Sprintf("mariana_ingest_rows_total{role=\"router\"} %d", r.mIngestRows.Get()),
            "# TYPE mariana_queries_total counter",
            fmt.Sprintf("mariana_queries_total{role=\"router\"} %d", r.mQueries.Get()),
        }
    })
    r.mux.Handle("/metrics", exp.Handler())
}

func (r *Router) Serve() error {
    go r.nodesPoller()
    r.server = &http.Server{Addr: r.addr, Handler: r}
    go func(){ if err := r.server.ListenAndServe(); err != nil && err != http.ErrServerClosed { log.Printf("router serve: %v", err) } }()
    // start gRPC on next port
    _, port, _ := net.SplitHostPort(r.addr)
    var p int
    fmt.Sscan(port, &p)
    r.grpcAddr = fmt.Sprintf(":%d", p+1)
    // Configure gRPC max message sizes (default 64MiB, override via MAR_GRPC_MAX_MSG_MB)
    maxMB := 64
    if v := os.Getenv("MAR_GRPC_MAX_MSG_MB"); v != "" { if i, err := strconv.Atoi(v); err == nil && i > 0 { maxMB = i } }
    maxBytes := maxMB * 1024 * 1024
    r.grpcSvr = grpc.NewServer(
        grpc.MaxRecvMsgSize(maxBytes),
        grpc.MaxSendMsgSize(maxBytes),
    )
    r.registerIngestService()
    go func(){
        lis, err := net.Listen("tcp", r.grpcAddr)
        if err != nil { log.Printf("grpc listen: %v", err); return }
        if err := r.grpcSvr.Serve(lis); err != nil { log.Printf("grpc serve: %v", err) }
    }()
    time.Sleep(50 * time.Millisecond)
    return nil
}

func (r *Router) Close(ctx context.Context) error {
    close(r.stop)
    if r.server != nil { _ = r.server.Shutdown(ctx) }
    if r.grpcSvr != nil { r.grpcSvr.GracefulStop() }
    return nil
}

func (r *Router) ServeHTTP(w http.ResponseWriter, req *http.Request) { r.mux.ServeHTTP(w, req) }

func (r *Router) nodesPoller() {
    ticker := time.NewTicker(300 * time.Millisecond)
    defer ticker.Stop()
    for {
        select {
        case <-ticker.C:
            resp, err := http.Get(r.coordURL+"/api/v1/nodes")
            if err != nil { continue }
            var list api.ListNodesResponse
            if err := json.NewDecoder(resp.Body).Decode(&list); err == nil {
                out := make([]api.NodeInfo, 0, len(list.Nodes))
                for _, n := range list.Nodes { if n.Role == "datanode" { out = append(out, n) } }
                r.mu.Lock(); r.nodes = out; r.mu.Unlock()
            }
            resp.Body.Close()
        case <-r.stop:
            return
        }
    }
}

func (r *Router) handleIngest(w http.ResponseWriter, req *http.Request) {
    if req.Method != http.MethodPost { w.WriteHeader(http.StatusMethodNotAllowed); return }
    dec := json.NewDecoder(req.Body); dec.UseNumber()
    var ir api.IngestRequest
    if err := dec.Decode(&ir); err != nil { w.WriteHeader(http.StatusBadRequest); return }
    total, err := r.ingestDistribute(req.Context(), ir)
    if err != nil { http.Error(w, err.Error(), http.StatusBadGateway); return }
    r.mIngestRows.Inc(uint64(total))
    _ = json.NewEncoder(w).Encode(api.IngestResponse{OK: true, RowsIngested: total})
}

// gRPC service registration using manual ServiceDesc and JSON codec
func (r *Router) registerIngestService() {
    sd := &grpc.ServiceDesc{
        ServiceName: "mariana.Ingest",
        HandlerType: (*interface{})(nil),
        Methods: []grpc.MethodDesc{
            { MethodName: "BatchIngest", Handler: r.grpcBatchIngest },
        },
        Streams: []grpc.StreamDesc{},
        Metadata: "",
    }
    r.grpcSvr.RegisterService(sd, r)
}

func (r *Router) grpcBatchIngest(srv interface{}, ctx context.Context, dec func(interface{}) error, interceptor grpc.UnaryServerInterceptor) (interface{}, error) {
    in := new(structpb.Struct)
    if err := dec(in); err != nil { return nil, err }
    handler := func(ctx context.Context, req interface{}) (interface{}, error) {
        st := req.(*structpb.Struct)
        m := st.AsMap()
        table, _ := m["table"].(string)
        rkf, _ := m["routing_key_field"].(string)
        var rows []map[string]interface{}
        if arr, ok := m["rows"].([]interface{}); ok {
            rows = make([]map[string]interface{}, 0, len(arr))
            for _, e := range arr {
                if em, ok := e.(map[string]interface{}); ok {
                    rows = append(rows, em)
                }
            }
        }
        ir := api.IngestRequest{Table: table, Rows: rows, RoutingKeyField: rkf}
        total, err := r.ingestDistribute(ctx, ir)
        if err != nil { return nil, err }
        out := &structpb.Struct{Fields: map[string]*structpb.Value{
            "ok": structpb.NewBoolValue(true),
            "rows_ingested": structpb.NewNumberValue(float64(total)),
        }}
        return out, nil
    }
    if interceptor == nil { return handler(ctx, in) }
    info := &grpc.UnaryServerInfo{Server: srv, FullMethod: "/mariana.Ingest/BatchIngest"}
    return interceptor(ctx, in, info, handler)
}

// internal distribution logic extracted from HTTP handler
func (r *Router) ingestDistribute(ctx context.Context, ir api.IngestRequest) (int, error) {
    // fetch table schema for shard map
    resp, err := http.Get(r.coordURL+"/api/v1/tables")
    if err != nil { return 0, fmt.Errorf("schema fetch failed") }
    var tables []api.TableSchema
    if err := json.NewDecoder(resp.Body).Decode(&tables); err != nil { _ = resp.Body.Close(); return 0, fmt.Errorf("schema decode failed") }
    _ = resp.Body.Close()
    var schema *api.TableSchema
    for i := range tables { if tables[i].Name == ir.Table { schema = &tables[i]; break } }
    if schema == nil { return 0, fmt.Errorf("unknown table") }
    nodes := r.getNodes()
    if len(nodes) == 0 { return 0, fmt.Errorf("no data nodes") }
    id2node := map[string]api.NodeInfo{}
    for _, n := range nodes { id2node[n.ID] = n }
    // partition by shard map
    buckets := map[string][]map[string]interface{}{}
    for _, row := range ir.Rows {
        shard := 0
        if schema.ShardCount > 0 && ir.RoutingKeyField != "" {
            if v, ok := row[ir.RoutingKeyField]; ok {
                shard = int(hashVal(fmt.Sprintf("%v", v)) % uint32(schema.ShardCount))
            }
        }
        if shard >= len(schema.Shards) { shard = shard % len(schema.Shards) }
        nodeID := schema.Shards[shard]
        buckets[nodeID] = append(buckets[nodeID], row)
    }
    total := 0
    for nodeID, b := range buckets {
        n, ok := id2node[nodeID]
        if !ok { return 0, fmt.Errorf("target node unavailable") }
        // Build columnar gRPC struct
        colPayload := buildColumnarPayload(schema, b)
        req := &structpb.Struct{Fields: map[string]*structpb.Value{
            "table": structpb.NewStringValue(ir.Table),
            "columns": structpb.NewStructValue(colPayload),
            "schema_version": structpb.NewNumberValue(float64(schema.Version)),
        }}
        // Invoke gRPC on datanode columnar API
        conn, err := r.getNodeConn(n)
        if err != nil { return 0, err }
        var out structpb.Struct
        if err := conn.Invoke(ctx, "/mariana.IngestLocal/BatchIngestColumnar", req, &out); err != nil { return 0, err }
        if okv := out.GetFields()["ok"].GetBoolValue(); !okv { return 0, fmt.Errorf("ingest failed") }
        total += len(b)
    }
    return total, nil
}

func buildColumnarPayload(schema *api.TableSchema, rows []map[string]interface{}) *structpb.Struct {
    intCols := map[string]*structpb.Value{}
    timeCols := map[string]*structpb.Value{}
    floatCols := map[string]*structpb.Value{}
    stringCols := map[string]*structpb.Value{}
    boolCols := map[string]*structpb.Value{}
    // init builders
    buildersI := map[string][]*structpb.Value{}
    buildersT := map[string][]*structpb.Value{}
    buildersF := map[string][]*structpb.Value{}
    buildersS := map[string][]*structpb.Value{}
    buildersB := map[string][]*structpb.Value{}
    for _, c := range schema.Columns {
        switch c.Type {
        case api.TypeInt:
            buildersI[c.Name] = make([]*structpb.Value, 0, len(rows))
        case api.TypeTime:
            buildersT[c.Name] = make([]*structpb.Value, 0, len(rows))
        case api.TypeFloat:
            buildersF[c.Name] = make([]*structpb.Value, 0, len(rows))
        case api.TypeString:
            buildersS[c.Name] = make([]*structpb.Value, 0, len(rows))
        case api.TypeBool:
            buildersB[c.Name] = make([]*structpb.Value, 0, len(rows))
        }
    }
    // fill
    for _, r := range rows {
        for _, c := range schema.Columns {
            v := r[c.Name]
            switch c.Type {
            case api.TypeInt, api.TypeTime:
                builders := buildersI
                if c.Type == api.TypeTime { builders = buildersT }
                builders[c.Name] = append(builders[c.Name], structpb.NewNumberValue(toNumber(v)))
            case api.TypeFloat:
                buildersF[c.Name] = append(buildersF[c.Name], structpb.NewNumberValue(toFloat(v)))
            case api.TypeString:
                var sv string
                if x, ok := v.(string); ok { sv = x }
                buildersS[c.Name] = append(buildersS[c.Name], structpb.NewStringValue(sv))
            case api.TypeBool:
                var bv bool
                if x, ok := v.(bool); ok { bv = x }
                buildersB[c.Name] = append(buildersB[c.Name], structpb.NewBoolValue(bv))
            }
        }
    }
    // wrap into Structs
    wrapList := func(vals []*structpb.Value) *structpb.Value { return structpb.NewListValue(&structpb.ListValue{Values: vals}) }
    for name, vals := range buildersI { intCols[name] = wrapList(vals) }
    for name, vals := range buildersT { timeCols[name] = wrapList(vals) }
    for name, vals := range buildersF { floatCols[name] = wrapList(vals) }
    for name, vals := range buildersS { stringCols[name] = wrapList(vals) }
    for name, vals := range buildersB { boolCols[name] = wrapList(vals) }
    cols := &structpb.Struct{Fields: map[string]*structpb.Value{
        "int": structpb.NewStructValue(&structpb.Struct{Fields: intCols}),
        "time": structpb.NewStructValue(&structpb.Struct{Fields: timeCols}),
        "float": structpb.NewStructValue(&structpb.Struct{Fields: floatCols}),
        "string": structpb.NewStructValue(&structpb.Struct{Fields: stringCols}),
        "bool": structpb.NewStructValue(&structpb.Struct{Fields: boolCols}),
    }}
    return cols
}

func toNumber(v interface{}) float64 {
    switch x := v.(type) {
    case int: return float64(x)
    case int64: return float64(x)
    case float64: return x
    case json.Number:
        if iv, err := x.Int64(); err == nil { return float64(iv) }
        if fv, err := x.Float64(); err == nil { return fv }
        return 0
    default:
        return 0
    }
}

func toFloat(v interface{}) float64 {
    switch x := v.(type) {
    case float64: return x
    case int: return float64(x)
    case int64: return float64(x)
    case json.Number:
        if fv, err := x.Float64(); err == nil { return fv }
        if iv, err := x.Int64(); err == nil { return float64(iv) }
        return 0
    default:
        return 0
    }
}

func (r *Router) getNodeConn(n api.NodeInfo) (*grpc.ClientConn, error) {
    // derive grpc addr from http URL (host:port+1)
    httpURL := n.Addr
    hostport := strings.TrimPrefix(httpURL, "http://")
    host, portStr, err := net.SplitHostPort(hostport)
    if err != nil { return nil, err }
    var p int
    fmt.Sscan(portStr, &p)
    grpcAddr := fmt.Sprintf("%s:%d", host, p+1000)
    r.connMu.Lock(); defer r.connMu.Unlock()
    if c, ok := r.grpcConn[n.ID]; ok { return c, nil }
    // configure large messages
    maxBytes := 64 * 1024 * 1024
    conn, err := grpc.Dial(grpcAddr, grpc.WithInsecure(), grpc.WithDefaultCallOptions(
        grpc.MaxCallSendMsgSize(maxBytes), grpc.MaxCallRecvMsgSize(maxBytes)))
    if err != nil { return nil, err }
    r.grpcConn[n.ID] = conn
    return conn, nil
}

func (r *Router) handleQuery(w http.ResponseWriter, req *http.Request) {
    if req.Method != http.MethodPost { w.WriteHeader(http.StatusMethodNotAllowed); return }
    dec := json.NewDecoder(req.Body); dec.UseNumber()
    var qr api.QueryRequest
    if err := dec.Decode(&qr); err != nil { w.WriteHeader(http.StatusBadRequest); return }
    resp, _ := r.executeQuery(req.Context(), qr)
    _ = json.NewEncoder(w).Encode(resp)
}

// handleQuerySQL parses SQL and executes
func (r *Router) handleQuerySQL(w http.ResponseWriter, req *http.Request) {
    if req.Method != http.MethodPost { w.WriteHeader(http.StatusMethodNotAllowed); return }
    var body struct{ SQL string `json:"sql"` }
    if err := json.NewDecoder(req.Body).Decode(&body); err != nil { w.WriteHeader(http.StatusBadRequest); return }
    // fetch schemas
    resp, err := http.Get(r.coordURL+"/api/v1/tables")
    if err != nil { http.Error(w, "schema fetch failed", http.StatusBadGateway); return }
    var tables []api.TableSchema
    if err := json.NewDecoder(resp.Body).Decode(&tables); err != nil { http.Error(w, "schema decode failed", http.StatusBadGateway); return }
    _ = resp.Body.Close()
    smap := map[string]api.TableSchema{}
    for _, t := range tables { smap[t.Name] = t }
    qr, err := sqlparse.Parse(body.SQL, smap)
    if err != nil { http.Error(w, err.Error(), http.StatusBadRequest); return }
    qresp, _ := r.executeQuery(req.Context(), qr)
    _ = json.NewEncoder(w).Encode(qresp)
}

// executeQuery fans out to nodes and merges
func (r *Router) executeQuery(ctx context.Context, qr api.QueryRequest) (api.QueryResponse, error) {
    nodes := r.getNodes()
    if len(nodes) == 0 { return api.QueryResponse{}, fmt.Errorf("no data nodes") }
    // fetch schema for shard map
    tResp, err := http.Get(r.coordURL+"/api/v1/tables")
    if err != nil { return api.QueryResponse{}, fmt.Errorf("schema fetch failed") }
    var tables []api.TableSchema
    if err := json.NewDecoder(tResp.Body).Decode(&tables); err != nil { _ = tResp.Body.Close(); return api.QueryResponse{}, fmt.Errorf("schema decode failed") }
    _ = tResp.Body.Close()
    var schema *api.TableSchema
    for i := range tables { if tables[i].Name == qr.Table { schema = &tables[i]; break } }
    if schema == nil { return api.QueryResponse{}, fmt.Errorf("unknown table") }
    // include schema version for gating
    qr.SchemaVersion = schema.Version
    // build list of target nodes from shard map (union of current + previous)
    id2node := map[string]api.NodeInfo{}
    for _, n := range nodes { id2node[n.ID] = n }
    uniq := map[string]struct{}{}
    for _, id := range schema.Shards { uniq[id] = struct{}{} }
    for _, id := range schema.PrevShards { uniq[id] = struct{}{} }
    targets := make([]api.NodeInfo, 0, len(uniq))
    for id := range uniq { if n, ok := id2node[id]; ok { targets = append(targets, n) } }
    if len(targets) == 0 { return api.QueryResponse{}, fmt.Errorf("no shard owners available") }
    // fan out parallel
    timeout := time.Duration(qr.TimeoutMs) * time.Millisecond
    if timeout <= 0 { timeout = 2 * time.Second }
    type res struct { out api.QueryResponse; err error }
    ch := make(chan res, len(nodes))
    var wg sync.WaitGroup
    r.mQueries.Inc(1)
    for _, n := range targets {
        wg.Add(1)
        go func(n api.NodeInfo) {
            defer wg.Done()
            ctx, cancel := context.WithTimeout(ctx, timeout)
            defer cancel()
            b, _ := json.Marshal(qr)
            httpReq, _ := http.NewRequestWithContext(ctx, http.MethodPost, n.Addr+"/api/v1/query_local", bytes.NewReader(b))
            httpReq.Header.Set("Content-Type", "application/json")
            resp, err := http.DefaultClient.Do(httpReq)
            if err != nil { ch <- res{err: err}; return }
            if resp.StatusCode >= 300 { io.Copy(io.Discard, resp.Body); resp.Body.Close(); ch <- res{err: fmt.Errorf("status %d", resp.StatusCode)}; return }
            var out api.QueryResponse
            err = json.NewDecoder(resp.Body).Decode(&out)
            resp.Body.Close()
            ch <- res{out: out, err: err}
        }(n)
    }
    go func(){ wg.Wait(); close(ch) }()

    // merge results
    partial := false
    if len(qr.GroupBy) == 0 && len(qr.GroupByTime) == 0 {
        totals := map[string]float64{}
        digests := map[string]*td.TDigest{}
        hlls := map[string]*hll.Sketch{}
        for rres := range ch {
            if rres.err != nil { partial = true; continue }
            for k, v := range rres.out.Metrics { totals[k] += v }
            for _, a := range qr.Aggregates {
                alias := aliasFor(a)
                if b, ok := rres.out.Sketches[alias]; ok && b != nil {
                    if a.Op == api.AggApproxPercentile {
                        d := digests[alias]
                        if d == nil { d, _ = td.New(); digests[alias] = d }
                        var tmp td.TDigest
                        if err := tmp.FromBytes(b); err == nil { _ = d.Merge(&tmp) }
                    } else if a.Op == api.AggApproxDistinct {
                        s := hlls[alias]
                        if s == nil { s = hll.New14(); hlls[alias] = s }
                        other := hll.New14()
                        if err := other.UnmarshalBinary(b); err == nil { _ = s.Merge(other) }
                    }
                }
            }
        }
        // finalize approx_percentile
        for _, a := range qr.Aggregates {
            if a.Op == api.AggApproxPercentile {
                alias := aliasFor(a)
                if d := digests[alias]; d != nil {
                    q := a.Percentile
                    if q > 1 { q = q / 100.0 }
                    totals[alias] = d.Quantile(q)
                }
            } else if a.Op == api.AggApproxDistinct {
                alias := aliasFor(a)
                if s := hlls[alias]; s != nil { totals[alias] = float64(s.Estimate()) }
            }
        }
        return api.QueryResponse{Metrics: totals, Partial: partial}, nil
    }
    // group by merge
    type keyMap map[string]float64
    groups := make(map[string]keyMap)
    gDigests := map[string]map[string]*td.TDigest{}
    gHLLs := map[string]map[string]*hll.Sketch{}
    for rres := range ch {
        if rres.err != nil { partial = true; continue }
        for _, row := range rres.out.Rows {
            // serialize key: group_by columns + group_by_time aliases
            parts := make([]string, 0, len(qr.GroupBy)+len(qr.GroupByTime))
            for _, g := range qr.GroupBy { parts = append(parts, fmt.Sprintf("%v", row.Group[g])) }
            for _, tb := range qr.GroupByTime { parts = append(parts, fmt.Sprintf("%v", row.Group[tb.Alias])) }
            key := joinKey(parts)
            kv := groups[key]
            if kv == nil { kv = make(keyMap); groups[key] = kv }
            for m, v := range row.Metrics { kv[m] += v }
            if row.Sketches != nil {
                dm := gDigests[key]
                if dm == nil { dm = make(map[string]*td.TDigest); gDigests[key] = dm }
                hm := gHLLs[key]
                if hm == nil { hm = make(map[string]*hll.Sketch); gHLLs[key] = hm }
                for _, a := range qr.Aggregates {
                    alias := aliasFor(a)
                    if b, ok := row.Sketches[alias]; ok && b != nil {
                        if a.Op == api.AggApproxPercentile {
                            d := dm[alias]
                            if d == nil { d, _ = td.New(); dm[alias] = d }
                            var tmp td.TDigest
                            if err := tmp.FromBytes(b); err == nil { _ = d.Merge(&tmp) }
                        } else if a.Op == api.AggApproxDistinct {
                            s := hm[alias]
                            if s == nil { s = hll.New14(); hm[alias] = s }
                            other := hll.New14()
                            if err := other.UnmarshalBinary(b); err == nil { _ = s.Merge(other) }
                        }
                    }
                }
            }
        }
    }
    // materialize
    rows := make([]api.RowResult, 0, len(groups))
    for k, kv := range groups {
        row := api.RowResult{Group: make(map[string]interface{}, len(qr.GroupBy)+len(qr.GroupByTime)), Metrics: kv}
        parts := splitKey(k)
        idx := 0
        for _, g := range qr.GroupBy { row.Group[g] = parts[idx]; idx++ }
        for _, tb := range qr.GroupByTime { row.Group[tb.Alias] = parts[idx]; idx++ }
        if dm, ok := gDigests[k]; ok {
            for _, a := range qr.Aggregates {
                if a.Op == api.AggApproxPercentile {
                    alias := aliasFor(a)
                    if d := dm[alias]; d != nil {
                        q := a.Percentile; if q > 1 { q = q / 100.0 }
                        if row.Metrics == nil { row.Metrics = map[string]float64{} }
                        row.Metrics[alias] = d.Quantile(q)
                    }
                }
            }
        }
        if hm, ok := gHLLs[k]; ok {
            for _, a := range qr.Aggregates {
                if a.Op == api.AggApproxDistinct {
                    alias := aliasFor(a)
                    if s := hm[alias]; s != nil {
                        if row.Metrics == nil { row.Metrics = map[string]float64{} }
                        row.Metrics[alias] = float64(s.Estimate())
                    }
                }
            }
        }
        rows = append(rows, row)
    }

    // order and limit
    if qr.OrderBy != nil {
        col := qr.OrderBy.Column; desc := qr.OrderBy.Desc
        sort.Slice(rows, func(i, j int) bool { vi := rows[i].Metrics[col]; vj := rows[j].Metrics[col]; if desc { return vi > vj } else { return vi < vj } })
    }
    if qr.Limit > 0 && len(rows) > qr.Limit { rows = rows[:qr.Limit] }
    return api.QueryResponse{Rows: rows, Partial: partial}, nil
}

func (r *Router) getNodes() []api.NodeInfo { r.mu.RLock(); defer r.mu.RUnlock(); out := make([]api.NodeInfo, len(r.nodes)); copy(out, r.nodes); return out }

func hashVal(s string) uint32 { h := fnv.New32a(); _, _ = h.Write([]byte(s)); return h.Sum32() }

func joinKey(parts []string) string { return strings.Join(parts, "\x1f") }
func splitKey(k string) []string { return strings.Split(k, "\x1f") }

func aliasFor(a api.Aggregate) string {
    if a.Alias != "" { return a.Alias }
    if a.Op == api.AggCount { return "count" }
    return fmt.Sprintf("%s(%s)", a.Op, a.Column)
}
