package e2e

import (
    "context"
    "encoding/json"
    "fmt"
    "net/http"
    "testing"
    "time"
    "os"

    "example.com/mariana/internal/api"
    coordpkg "example.com/mariana/internal/cluster/coord"
    nodepkg "example.com/mariana/internal/cluster/datanode"
    routerpkg "example.com/mariana/internal/cluster/router"
)

func TestSchemaEvolution_AddColumn_Persists(t *testing.T) {
    _ = os.RemoveAll("data")
    // Fresh coordinator to use persistent meta.db
    coordAddr := ":19101"
    c := coordpkg.New(coordAddr)
    if err := c.Serve(); err != nil { t.Fatal(err) }
    t.Cleanup(func(){ _ = c.Close() })
    waitHealthy(t, fmt.Sprintf("http://localhost%v", coordAddr))

    dn := nodepkg.New(":19111", fmt.Sprintf("http://localhost%v", coordAddr))
    if err := dn.Serve(); err != nil { t.Fatal(err) }
    t.Cleanup(func(){ _ = dn.Close(context.Background()) })
    waitHealthy(t, "http://localhost:19111")

    router := routerpkg.New(":19121", fmt.Sprintf("http://localhost%v", coordAddr))
    if err := router.Serve(); err != nil { t.Fatal(err) }
    t.Cleanup(func(){ _ = router.Close(context.Background()) })
    waitHealthy(t, "http://localhost:19121")

    // Create table
    table := api.TableSchema{
        Name: "metrics",
        Columns: []api.ColumnDef{
            {Name: "ts", Type: api.TypeTime},
            {Name: "a", Type: api.TypeString},
            {Name: "v", Type: api.TypeInt},
        },
        RetentionSeconds: 600,
    }
    var ct api.CreateTableResponse
    postJSON(t, fmt.Sprintf("http://localhost%v/api/v1/tables", coordAddr), table, &ct)
    if !ct.OK { t.Fatal("create table failed") }

    // Wait a bit for nodes to register
    time.Sleep(400 * time.Millisecond)

    // Ingest some rows without new column
    now := time.Now().UnixMilli()
    rows := []map[string]interface{}{
        {"ts": now, "a": "x", "v": 10},
        {"ts": now, "a": "y", "v": 5},
    }
    postJSON(t, "http://localhost:19121/api/v1/ingest", api.IngestRequest{Table:"metrics", Rows: rows}, &struct{}{})

    // Add column 'region' and 'v2'
    postJSON(t, fmt.Sprintf("http://localhost%v/api/v1/tables/add_column", coordAddr), map[string]interface{}{"table":"metrics","column": api.ColumnDef{Name:"region", Type: api.TypeString}}, &struct{}{})
    postJSON(t, fmt.Sprintf("http://localhost%v/api/v1/tables/add_column", coordAddr), map[string]interface{}{"table":"metrics","column": api.ColumnDef{Name:"v2", Type: api.TypeInt}}, &struct{}{})

    // Wait for router and datanodes to observe schema change
    time.Sleep(1200 * time.Millisecond)

    // Ingest rows with new columns
    rows2 := []map[string]interface{}{
        {"ts": now+1, "a": "x", "v": 3, "v2": 7, "region": "us"},
        {"ts": now+2, "a": "z", "v": 2, "v2": 4, "region": "eu"},
    }
    postJSON(t, "http://localhost:19121/api/v1/ingest", api.IngestRequest{Table:"metrics", Rows: rows2}, &struct{}{})

    // Verify group by region includes empty default for older rows (should be empty string group)
    q := api.QueryRequest{Table:"metrics", Aggregates: []api.Aggregate{{Op: api.AggCount, Alias: "count"}}, GroupBy: []string{"region"}}
    var resp api.QueryResponse
    postJSON(t, "http://localhost:19121/api/v1/query", q, &resp)
    foundEmpty := false
    for _, r := range resp.Rows { if r.Group["region"] == "" { foundEmpty = true } }
    if !foundEmpty { t.Fatalf("expected empty region group for early rows: %+v", resp.Rows) }

    // Verify SUM(v2) counts only new rows (older v2 defaults to 0)
    q2 := api.QueryRequest{Table:"metrics", Aggregates: []api.Aggregate{{Op: api.AggSum, Column: "v2", Alias: "sum_v2"}}}
    var resp2 api.QueryResponse
    postJSON(t, "http://localhost:19121/api/v1/query", q2, &resp2)
    if int(resp2.Metrics["sum_v2"]) != (7+4) { t.Fatalf("expected sum_v2 11 got %v", resp2.Metrics["sum_v2"]) }

    // Restart coordinator and ensure schema persisted
    _ = c.Close()
    c2 := coordpkg.New(coordAddr)
    if err := c2.Serve(); err != nil { t.Fatal(err) }
    defer c2.Close()
    waitHealthy(t, fmt.Sprintf("http://localhost%v", coordAddr))
    // Fetch tables and check new columns present
    respHTTP, err := http.Get(fmt.Sprintf("http://localhost%v/api/v1/tables", coordAddr))
    if err != nil { t.Fatal(err) }
    var tbls []api.TableSchema
    _ = json.NewDecoder(respHTTP.Body).Decode(&tbls)
    _ = respHTTP.Body.Close()
    ok := false
    for _, ts := range tbls { if ts.Name=="metrics" { for _, cd := range ts.Columns { if cd.Name=="region" { ok=true } } } }
    if !ok { t.Fatal("persisted schema missing new column 'region'") }
}
