package coord

import (
    "encoding/json"
    "fmt"
    "log"
    "math/rand"
    "net/http"
    "sort"
    "sync"
    "time"
    "example.com/mariana/internal/api"
)

type Coordinator struct {
    mu      sync.RWMutex
    nodes   map[string]api.NodeInfo
    tables  map[string]api.TableSchema
    mux     *http.ServeMux
    server  *http.Server
    addr    string
    store   *metaStore
}

func New(addr string) *Coordinator {
    ms, err := openMetaStore("data/meta.db")
    if err != nil { log.Printf("meta store open error: %v", err) }
    c := &Coordinator{
        nodes:  make(map[string]api.NodeInfo),
        tables: make(map[string]api.TableSchema),
        mux:    http.NewServeMux(),
        addr:   addr,
        store:  ms,
    }
    if ms != nil {
        if tbls, err := ms.loadTables(); err == nil { c.tables = tbls } else { log.Printf("meta load err: %v", err) }
    }
    c.routes()
    return c
}

func (c *Coordinator) routes() {
    c.mux.HandleFunc("/health", func(w http.ResponseWriter, r *http.Request) {
        json.NewEncoder(w).Encode(api.HealthResponse{OK: true})
    })
    c.mux.HandleFunc("/api/v1/register_node", c.handleRegisterNode)
    c.mux.HandleFunc("/api/v1/nodes", c.handleListNodes)
    c.mux.HandleFunc("/api/v1/tables", c.handleTables)
    c.mux.HandleFunc("/api/v1/tables/add_column", c.handleAddColumn)
    c.mux.HandleFunc("/metrics", func(w http.ResponseWriter, r *http.Request){
        c.mu.RLock(); nodes := len(c.nodes); tables := len(c.tables); c.mu.RUnlock()
        w.Header().Set("Content-Type", "text/plain; version=0.0.4")
        fmt.Fprintf(w, "# TYPE mariana_nodes gauge\nmariana_nodes{role=\"coordinator\"} %d\n", nodes)
        fmt.Fprintf(w, "# TYPE mariana_tables gauge\nmariana_tables{role=\"coordinator\"} %d\n", tables)
    })
}

func (c *Coordinator) Serve() error {
    c.server = &http.Server{Addr: c.addr, Handler: c.mux}
    go func() {
        if err := c.server.ListenAndServe(); err != nil && err != http.ErrServerClosed {
            log.Printf("coordinator server error: %v", err)
        }
    }()
    // wait a moment for server to bind in tests
    time.Sleep(50 * time.Millisecond)
    return nil
}

func (c *Coordinator) Close() error {
    if c.server != nil { _ = c.server.Close() }
    if c.store != nil { _ = c.store.close() }
    return nil
}

func (c *Coordinator) handleRegisterNode(w http.ResponseWriter, r *http.Request) {
    if r.Method != http.MethodPost {
        w.WriteHeader(http.StatusMethodNotAllowed); return
    }
    var req api.RegisterNodeRequest
    if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
        w.WriteHeader(http.StatusBadRequest); return
    }
    id := randString(8)
    ni := api.NodeInfo{ID: id, Addr: req.Addr, Role: req.Role}
    c.mu.Lock()
    c.nodes[id] = ni
    // If a datanode joined, recompute shard maps for all tables (dynamic map for new writes)
    if ni.Role == "datanode" {
        c.recomputeShardsLocked()
    }
    c.mu.Unlock()
    json.NewEncoder(w).Encode(api.RegisterNodeResponse{ID: id, OK: true})
}

func (c *Coordinator) handleListNodes(w http.ResponseWriter, r *http.Request) {
    c.mu.RLock(); defer c.mu.RUnlock()
    list := make([]api.NodeInfo, 0, len(c.nodes))
    for _, n := range c.nodes {
        list = append(list, n)
    }
    json.NewEncoder(w).Encode(api.ListNodesResponse{Nodes: list})
}

func (c *Coordinator) handleTables(w http.ResponseWriter, r *http.Request) {
    switch r.Method {
    case http.MethodPost:
        var req api.CreateTableRequest
        if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
            w.WriteHeader(http.StatusBadRequest); return
        }
        if req.Name == "" || len(req.Columns) == 0 {
            w.WriteHeader(http.StatusBadRequest); return
        }
        c.mu.Lock()
        defer c.mu.Unlock()
        if _, ok := c.tables[req.Name]; ok {
            w.WriteHeader(http.StatusConflict); return
        }
        ts := api.TableSchema(req)
        ts.Version = 1
        // build static shard map from current datanodes, sorted by ID
        dnodes := make([]api.NodeInfo, 0)
        for _, n := range c.nodes { if n.Role == "datanode" { dnodes = append(dnodes, n) } }
        // sort by ID for stability
        sort.Slice(dnodes, func(i,j int) bool { return dnodes[i].ID < dnodes[j].ID })
        ts.ShardCount = len(dnodes)
        ts.Shards = make([]string, ts.ShardCount)
        for i, n := range dnodes { ts.Shards[i] = n.ID }
        ts.ShardMapVersion = 1
        c.tables[req.Name] = ts
        if c.store != nil { _ = c.store.saveTable(ts) }
        json.NewEncoder(w).Encode(api.CreateTableResponse{OK: true})
    case http.MethodGet:
        c.mu.RLock(); defer c.mu.RUnlock()
        arr := make([]api.TableSchema, 0, len(c.tables))
        for _, t := range c.tables { arr = append(arr, t) }
        json.NewEncoder(w).Encode(arr)
    default:
        w.WriteHeader(http.StatusMethodNotAllowed)
    }
}

func (c *Coordinator) handleAddColumn(w http.ResponseWriter, r *http.Request) {
    if r.Method != http.MethodPost { w.WriteHeader(http.StatusMethodNotAllowed); return }
    var body struct{ Table string `json:"table"`; Column api.ColumnDef `json:"column"` }
    if err := json.NewDecoder(r.Body).Decode(&body); err != nil { w.WriteHeader(http.StatusBadRequest); return }
    if body.Table == "" || body.Column.Name == "" { w.WriteHeader(http.StatusBadRequest); return }
    c.mu.Lock(); defer c.mu.Unlock()
    ts, ok := c.tables[body.Table]
    if !ok { http.Error(w, "table not found", http.StatusNotFound); return }
    for _, cd := range ts.Columns { if cd.Name == body.Column.Name { json.NewEncoder(w).Encode(api.CreateTableResponse{OK: true}); return } }
    ts.Columns = append(ts.Columns, body.Column)
    ts.Version++
    c.tables[body.Table] = ts
    if c.store != nil { _ = c.store.saveTable(ts) }
    json.NewEncoder(w).Encode(api.CreateTableResponse{OK: true})
}

// recomputeShardsLocked updates shard maps for all tables using current datanodes.
// It preserves previous shard owners for a single backfill window via PrevShards.
func (c *Coordinator) recomputeShardsLocked() {
    // build current datanode list sorted by ID
    dnodes := make([]api.NodeInfo, 0)
    for _, n := range c.nodes { if n.Role == "datanode" { dnodes = append(dnodes, n) } }
    sort.Slice(dnodes, func(i,j int) bool { return dnodes[i].ID < dnodes[j].ID })
    // update each table
    for name, ts := range c.tables {
        // compute new shards only if the count changes
        if len(dnodes) == 0 { continue }
        newShards := make([]string, len(dnodes))
        for i, n := range dnodes { newShards[i] = n.ID }
        // If unchanged, skip
        if equalStringSlices(ts.Shards, newShards) { continue }
        ts.PrevShards = ts.Shards
        ts.Shards = newShards
        ts.ShardCount = len(newShards)
        ts.ShardMapVersion++
        c.tables[name] = ts
        if c.store != nil { _ = c.store.saveTable(ts) }
    }
}

func equalStringSlices(a, b []string) bool {
    if len(a) != len(b) { return false }
    for i := range a { if a[i] != b[i] { return false } }
    return true
}

func randString(n int) string {
    letters := []rune("abcdefghijklmnopqrstuvwxyz0123456789")
    b := make([]rune, n)
    for i := range b {
        b[i] = letters[rand.Intn(len(letters))]
    }
    return string(b)
}
