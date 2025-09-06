package datanode

import (
    "bytes"
    "context"
    "encoding/json"
    "fmt"
    "io"
    "log"
    "net"
    "net/http"
    "os"
    "runtime"
    "sync"
    "time"

    "example.com/mariana/internal/api"
    "example.com/mariana/internal/storage"
    "example.com/mariana/internal/metrics"
    "google.golang.org/grpc"
    structpb "google.golang.org/protobuf/types/known/structpb"
)

type Node struct {
    addr     string
    coordURL string
    mux      *http.ServeMux
    server   *http.Server
    grpcSvr  *grpc.Server
    grpcAddr string

    mu      sync.RWMutex
    tables  map[string]*storage.Table
    schemas map[string]api.TableSchema
    stopCh  chan struct{}

    // metrics
    mIngestRows metrics.Counter
    mQueries    metrics.Counter
    mEvictions  metrics.Counter
    mHeapBytes  metrics.Gauge

    // guardrails
    minRetentionSeconds int64
    evictWeights        map[string]float64
}

func New(addr, coordURL string) *Node {
    n := &Node{addr: addr, coordURL: coordURL, mux: http.NewServeMux(), tables: make(map[string]*storage.Table), schemas: make(map[string]api.TableSchema), stopCh: make(chan struct{})}
    n.routes()
    return n
}

func (n *Node) routes() {
    n.mux.HandleFunc("/health", func(w http.ResponseWriter, r *http.Request) { _ = json.NewEncoder(w).Encode(api.HealthResponse{OK: true}) })
    n.mux.HandleFunc("/api/v1/ingest", n.handleIngest)
    n.mux.HandleFunc("/api/v1/query_local", n.handleQueryLocal)
    exp := metrics.NewExporter(func() []string {
        n.mu.RLock(); tbls := len(n.tables); n.mu.RUnlock()
        return []string{
            "# TYPE mariana_ingest_rows_total counter",
            fmt.Sprintf("mariana_ingest_rows_total{role=\"datanode\"} %d", n.mIngestRows.Get()),
            "# TYPE mariana_queries_total counter",
            fmt.Sprintf("mariana_queries_total{role=\"datanode\"} %d", n.mQueries.Get()),
            "# TYPE mariana_evictions_total counter",
            fmt.Sprintf("mariana_evictions_total{role=\"datanode\"} %d", n.mEvictions.Get()),
            "# TYPE mariana_heap_bytes gauge",
            fmt.Sprintf("mariana_heap_bytes{role=\"datanode\"} %d", n.mHeapBytes.Get()),
            "# TYPE mariana_tables gauge",
            fmt.Sprintf("mariana_tables{role=\"datanode\"} %d", tbls),
        }
    })
    n.mux.Handle("/metrics", exp.Handler())
}

func (n *Node) Serve() error {
    if err := n.register(); err != nil { return err }
    if v := getenvDefault("MAR_MIN_RETENTION_SECONDS", ""); v != "" {
        var x int64; _, _ = fmt.Sscan(v, &x); if x > 0 { n.minRetentionSeconds = x }
    }
    if w := getenvDefault("MAR_EVICT_WEIGHTS", ""); w != "" {
        var m map[string]float64
        if err := json.Unmarshal([]byte(w), &m); err == nil { n.evictWeights = m }
    }
    go n.schemaPoller()
    go n.memWatcher()
    n.server = &http.Server{Addr: n.addr, Handler: n}
    go func() {
        if err := n.server.ListenAndServe(); err != nil && err != http.ErrServerClosed { log.Printf("datanode serve: %v", err) }
    }()
    // start gRPC next to HTTP
    _, port, _ := net.SplitHostPort(n.addr)
    var p int
    fmt.Sscan(port, &p)
    n.grpcAddr = fmt.Sprintf(":%d", p+1000)
    n.grpcSvr = grpc.NewServer()
    n.registerIngestService()
    go func(){ lis, err := net.Listen("tcp", n.grpcAddr); if err != nil { log.Printf("datanode grpc listen: %v", err); return }; if err := n.grpcSvr.Serve(lis); err != nil { log.Printf("datanode grpc: %v", err) } }()
    time.Sleep(50 * time.Millisecond)
    return nil
}

func (n *Node) Close(ctx context.Context) error {
    if n.stopCh != nil { close(n.stopCh); n.stopCh = nil }
    if n.server != nil { _ = n.server.Shutdown(ctx) }
    if n.grpcSvr != nil { n.grpcSvr.GracefulStop() }
    return nil
}

func (n *Node) ServeHTTP(w http.ResponseWriter, r *http.Request) {
    n.mux.ServeHTTP(w, r)
}

func (n *Node) register() error {
    body, _ := json.Marshal(api.RegisterNodeRequest{Addr: fmt.Sprintf("http://localhost%v", n.addr), Role: "datanode"})
    resp, err := http.Post(n.coordURL+"/api/v1/register_node", "application/json", bytes.NewReader(body))
    if err != nil { return err }
    io.Copy(io.Discard, resp.Body); resp.Body.Close()
    if resp.StatusCode >= 300 { return fmt.Errorf("register status %d", resp.StatusCode) }
    return nil
}

func (n *Node) schemaPoller() {
    ticker := time.NewTicker(500 * time.Millisecond)
    defer ticker.Stop()
    for {
        select {
        case <-ticker.C:
            resp, err := http.Get(n.coordURL+"/api/v1/tables")
            if err != nil { continue }
            var tables []api.TableSchema
            if err := json.NewDecoder(resp.Body).Decode(&tables); err == nil {
                n.mu.Lock()
                for _, t := range tables {
                    _, has := n.schemas[t.Name]
                    n.schemas[t.Name] = t
                    if !has {
                        tbl := storage.NewTable(t)
                        n.tables[t.Name] = tbl
                        stop := make(chan struct{})
                        go tbl.StartRetentionLoop(stop)
                    } else {
                        // update existing table schema version
                        if tbl := n.tables[t.Name]; tbl != nil {
                            tbl.SetSchema(t)
                        }
                    }
                }
                n.mu.Unlock()
            }
            resp.Body.Close()
        case <-n.stopCh:
            return
        }
    }
}

// memWatcher enforces a soft memory limit by evicting oldest segments
// when process heap exceeds MAR_MEM_SOFT_LIMIT_BYTES.
func (n *Node) memWatcher() {
    limStr := getenvDefault("MAR_MEM_SOFT_LIMIT_BYTES", "")
    if limStr == "" { return }
    var soft uint64
    _, _ = fmt.Sscan(limStr, &soft)
    if soft == 0 { return }
    ticker := time.NewTicker(1 * time.Second)
    defer ticker.Stop()
    for {
        select {
        case <-ticker.C:
            var ms runtime.MemStats
            runtime.ReadMemStats(&ms)
            n.mHeapBytes.Set(ms.Alloc)
            if ms.Alloc > soft {
                // Evict round-robin among tables until under limit or nothing to drop
                for ms.Alloc > soft {
                    dropped := false
                    var cutoff int64
                    if n.minRetentionSeconds > 0 { cutoff = time.Now().Add(-time.Duration(n.minRetentionSeconds)*time.Second).UnixMilli() }
                    // Build weighted list
                    n.mu.RLock()
                    names := make([]string, 0, len(n.tables))
                    for name := range n.tables { names = append(names, name) }
                    ordered := make([]string, 0, len(names))
                    for _, name := range names {
                        reps := 1
                        if w, ok := n.evictWeights[name]; ok && w > 1 { reps = int(w) }
                        for i:=0;i<reps;i++ { ordered = append(ordered, name) }
                    }
                    n.mu.RUnlock()
                    for _, name := range ordered {
                        n.mu.RLock(); tbl := n.tables[name]; n.mu.RUnlock()
                        if tbl == nil { continue }
                        if cutoff > 0 {
                            if maxTs, ok := tbl.OldestSegmentMaxTs(); ok {
                                if maxTs > cutoff { continue }
                            }
                        }
                        if tbl.DropOldestSegment() { n.mEvictions.Inc(1); dropped = true }
                    }
                    if !dropped { break }
                    time.Sleep(50 * time.Millisecond)
                    runtime.ReadMemStats(&ms)
                    n.mHeapBytes.Set(ms.Alloc)
                }
            }
        case <-n.stopCh:
            return
        }
    }
}

func getenvDefault(k, def string) string {
    if v := os.Getenv(k); v != "" { return v }
    return def
}

func (n *Node) handleIngest(w http.ResponseWriter, r *http.Request) {
    if r.Method != http.MethodPost { w.WriteHeader(http.StatusMethodNotAllowed); return }
    dec := json.NewDecoder(r.Body)
    dec.UseNumber()
    var req api.IngestRequest
    if err := dec.Decode(&req); err != nil { w.WriteHeader(http.StatusBadRequest); return }
    n.ensureSchema(req.Table, 0)
    n.mu.RLock(); tbl := n.tables[req.Table]; n.mu.RUnlock()
    if tbl == nil { http.Error(w, "unknown table", http.StatusNotFound); return }
    count, err := tbl.AppendRows(req.Rows)
    if err != nil { http.Error(w, err.Error(), http.StatusBadRequest); return }
    n.mIngestRows.Inc(uint64(count))
    _ = json.NewEncoder(w).Encode(api.IngestResponse{OK: true, RowsIngested: count})
}

func (n *Node) handleQueryLocal(w http.ResponseWriter, r *http.Request) {
    if r.Method != http.MethodPost { w.WriteHeader(http.StatusMethodNotAllowed); return }
    dec := json.NewDecoder(r.Body)
    dec.UseNumber()
    var req api.QueryRequest
    if err := dec.Decode(&req); err != nil { w.WriteHeader(http.StatusBadRequest); return }
    n.ensureSchema(req.Table, req.SchemaVersion)
    n.mu.RLock(); tbl := n.tables[req.Table]; n.mu.RUnlock()
    if tbl == nil { http.Error(w, "unknown table", http.StatusNotFound); return }
    resp, err := tbl.Query(req)
    if err != nil { http.Error(w, err.Error(), http.StatusBadRequest); return }
    n.mQueries.Inc(1)
    _ = json.NewEncoder(w).Encode(resp)
}

// ensureSchema updates local schema for table if below minVersion by fetching from coordinator
func (n *Node) ensureSchema(table string, minVersion int) {
    n.mu.RLock()
    cur, ok := n.schemas[table]
    n.mu.RUnlock()
    if ok && (minVersion == 0 || cur.Version >= minVersion) { return }
    // fetch
    resp, err := http.Get(n.coordURL+"/api/v1/tables")
    if err != nil { return }
    var tables []api.TableSchema
    if err := json.NewDecoder(resp.Body).Decode(&tables); err != nil { resp.Body.Close(); return }
    resp.Body.Close()
    n.mu.Lock()
    for _, t := range tables {
        if t.Name == table {
            n.schemas[t.Name] = t
            if tbl := n.tables[t.Name]; tbl != nil { tbl.SetSchema(t) }
            break
        }
    }
    n.mu.Unlock()
}

// gRPC ingest service for direct router->datanode ingestion
func (n *Node) registerIngestService() {
    sd := &grpc.ServiceDesc{
        ServiceName: "mariana.IngestLocal",
        HandlerType: (*interface{})(nil),
        Methods: []grpc.MethodDesc{
            { MethodName: "BatchIngest", Handler: n.grpcBatchIngest },
            { MethodName: "BatchIngestColumnar", Handler: n.grpcBatchIngestColumnar },
        },
        Streams: []grpc.StreamDesc{},
        Metadata: "",
    }
    n.grpcSvr.RegisterService(sd, n)
}

func (n *Node) grpcBatchIngest(srv interface{}, ctx context.Context, dec func(interface{}) error, interceptor grpc.UnaryServerInterceptor) (interface{}, error) {
    in := new(structpb.Struct)
    if err := dec(in); err != nil { return nil, err }
    handler := func(ctx context.Context, req interface{}) (interface{}, error) {
        st := req.(*structpb.Struct)
        m := st.AsMap()
        table, _ := m["table"].(string)
        // schema version gating
        if sv, ok := m["schema_version"].(float64); ok { n.ensureSchema(table, int(sv)) }
        var rows []map[string]interface{}
        if arr, ok := m["rows"].([]interface{}); ok {
            rows = make([]map[string]interface{}, 0, len(arr))
            for _, e := range arr {
                if em, ok := e.(map[string]interface{}); ok { rows = append(rows, em) }
            }
        }
        n.mu.RLock(); tbl := n.tables[table]; n.mu.RUnlock()
        if tbl == nil { return &structpb.Struct{Fields: map[string]*structpb.Value{"ok": structpb.NewBoolValue(false)}}, nil }
        count, err := tbl.AppendRows(rows)
        if err != nil { return nil, err }
        n.mIngestRows.Inc(uint64(count))
        return &structpb.Struct{Fields: map[string]*structpb.Value{"ok": structpb.NewBoolValue(true), "rows_ingested": structpb.NewNumberValue(float64(count))}}, nil
    }
    if interceptor == nil { return handler(ctx, in) }
    info := &grpc.UnaryServerInfo{Server: srv, FullMethod: "/mariana.IngestLocal/BatchIngest"}
    return interceptor(ctx, in, info, handler)
}

func (n *Node) grpcBatchIngestColumnar(srv interface{}, ctx context.Context, dec func(interface{}) error, interceptor grpc.UnaryServerInterceptor) (interface{}, error) {
    in := new(structpb.Struct)
    if err := dec(in); err != nil { return nil, err }
    handler := func(ctx context.Context, req interface{}) (interface{}, error) {
        st := req.(*structpb.Struct)
        m := st.AsMap()
        table, _ := m["table"].(string)
        cols, _ := m["columns"].(map[string]interface{})
        if table == "" || cols == nil { return &structpb.Struct{Fields: map[string]*structpb.Value{"ok": structpb.NewBoolValue(false)}}, nil }
        // schema version gating
        if sv, ok := m["schema_version"].(float64); ok { n.ensureSchema(table, int(sv)) }
        n.mu.RLock(); tbl := n.tables[table]; n.mu.RUnlock()
        if tbl == nil { return &structpb.Struct{Fields: map[string]*structpb.Value{"ok": structpb.NewBoolValue(false)}}, nil }
        cv := toColumnar(cols)
        count := cv.count()
        if count == 0 { return &structpb.Struct{Fields: map[string]*structpb.Value{"ok": structpb.NewBoolValue(true), "rows_ingested": structpb.NewNumberValue(0)}}, nil }
        // convert to storage.Columnar
        scv := storage.Columnar{Int: cv.Int, Time: cv.Time, Float: cv.Float, String: cv.String, Bool: cv.Bool}
        nIn, err := tbl.AppendColumnar(scv, count)
        if err != nil { return nil, err }
        n.mIngestRows.Inc(uint64(nIn))
        return &structpb.Struct{Fields: map[string]*structpb.Value{"ok": structpb.NewBoolValue(true), "rows_ingested": structpb.NewNumberValue(float64(nIn))}}, nil
    }
    if interceptor == nil { return handler(ctx, in) }
    info := &grpc.UnaryServerInfo{Server: srv, FullMethod: "/mariana.IngestLocal/BatchIngestColumnar"}
    return interceptor(ctx, in, info, handler)
}

type columnar struct {
    Int    map[string][]int64
    Time   map[string][]int64
    Float  map[string][]float64
    String map[string][]string
    Bool   map[string][]bool
}

func (c columnar) count() int {
    for _, m := range []map[string][]int64{c.Int, c.Time} {
        for _, s := range m { return len(s) }
    }
    for _, m := range []map[string][]float64{c.Float} {
        for _, s := range m { return len(s) }
    }
    for _, m := range []map[string][]string{c.String} {
        for _, s := range m { return len(s) }
    }
    for _, m := range []map[string][]bool{c.Bool} {
        for _, s := range m { return len(s) }
    }
    return 0
}

func toColumnar(cols map[string]interface{}) columnar {
    cv := columnar{Int: map[string][]int64{}, Time: map[string][]int64{}, Float: map[string][]float64{}, String: map[string][]string{}, Bool: map[string][]bool{}}
    if sect, ok := cols["int"].(map[string]interface{}); ok {
        for k, v := range sect { cv.Int[k] = toInt64Slice(v) }
    }
    if sect, ok := cols["time"].(map[string]interface{}); ok {
        for k, v := range sect { cv.Time[k] = toInt64Slice(v) }
    }
    if sect, ok := cols["float"].(map[string]interface{}); ok {
        for k, v := range sect { cv.Float[k] = toFloat64Slice(v) }
    }
    if sect, ok := cols["string"].(map[string]interface{}); ok {
        for k, v := range sect { cv.String[k] = toStringSlice(v) }
    }
    if sect, ok := cols["bool"].(map[string]interface{}); ok {
        for k, v := range sect { cv.Bool[k] = toBoolSlice(v) }
    }
    return cv
}

func toInt64Slice(v interface{}) []int64 { 
    a, _ := v.([]interface{}); out := make([]int64, len(a));
    for i, x := range a { switch xx := x.(type) { case float64: out[i] = int64(xx); case int64: out[i]=xx; case int: out[i]=int64(xx) } }
    return out
}
func toFloat64Slice(v interface{}) []float64 { a, _ := v.([]interface{}); out := make([]float64, len(a)); for i, x := range a { if f, ok := x.(float64); ok { out[i]=f } }; return out }
func toStringSlice(v interface{}) []string { a, _ := v.([]interface{}); out := make([]string, len(a)); for i, x := range a { if s, ok := x.(string); ok { out[i]=s } }; return out }
func toBoolSlice(v interface{}) []bool { a, _ := v.([]interface{}); out := make([]bool, len(a)); for i, x := range a { if b, ok := x.(bool); ok { out[i]=b } }; return out }
