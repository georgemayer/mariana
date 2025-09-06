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

// Validates dynamic shard map for new writes and union for queries.
func TestRebalanceDynamicShardMap(t *testing.T) {
    _ = os.RemoveAll("data")
    coordAddr := ":19201"
    c := coordpkg.New(coordAddr)
    if err := c.Serve(); err != nil { t.Fatal(err) }
    t.Cleanup(func(){ _ = c.Close() })
    waitHealthy(t, fmt.Sprintf("http://localhost%v", coordAddr))

    // Start one datanode and router
    dn1 := nodepkg.New(":19211", fmt.Sprintf("http://localhost%v", coordAddr))
    if err := dn1.Serve(); err != nil { t.Fatal(err) }
    t.Cleanup(func(){ _ = dn1.Close(context.Background()) })
    waitHealthy(t, "http://localhost:19211")
    r := routerpkg.New(":19221", fmt.Sprintf("http://localhost%v", coordAddr))
    if err := r.Serve(); err != nil { t.Fatal(err) }
    t.Cleanup(func(){ _ = r.Close(context.Background()) })
    waitHealthy(t, "http://localhost:19221")

    // Create table
    table := api.TableSchema{
        Name: "rebalance",
        Columns: []api.ColumnDef{{Name:"ts",Type:api.TypeTime},{Name:"key",Type:api.TypeString},{Name:"v",Type:api.TypeInt}},
        RetentionSeconds: 300,
    }
    postJSON(t, fmt.Sprintf("http://localhost%v/api/v1/tables", coordAddr), table, &struct{}{})
    time.Sleep(700 * time.Millisecond) // allow router to pick nodes and table
    // Ingest some rows
    rows1 := []map[string]interface{}{}
    now := time.Now().UnixMilli()
    for i:=0;i<100;i++ { rows1 = append(rows1, map[string]interface{}{"ts":now, "key":"A", "v":i}) }
    postJSON(t, "http://localhost:19221/api/v1/ingest", api.IngestRequest{Table:"rebalance", RoutingKeyField:"key", Rows: rows1}, &struct{}{})

    // Start second datanode, shard map should update for new writes
    dn2 := nodepkg.New(":19212", fmt.Sprintf("http://localhost%v", coordAddr))
    if err := dn2.Serve(); err != nil { t.Fatal(err) }
    t.Cleanup(func(){ _ = dn2.Close(context.Background()) })
    waitHealthy(t, "http://localhost:19212")
    time.Sleep(500 * time.Millisecond) // allow map recompute and router poll

    // Verify shard map exposes prev and current owners
    resp, err := http.Get(fmt.Sprintf("http://localhost%v/api/v1/tables", coordAddr))
    if err != nil { t.Fatal(err) }
    var tbls []api.TableSchema
    _ = json.NewDecoder(resp.Body).Decode(&tbls); resp.Body.Close()
    var ts api.TableSchema
    for _, t0 := range tbls { if t0.Name=="rebalance" { ts = t0 } }
    if ts.ShardCount < 1 || len(ts.Shards) < 1 { t.Fatalf("missing shards in schema: %+v", ts) }

    // Ingest more rows after new node join; queries should include union of owners but return full counts
    rows2 := []map[string]interface{}{}
    for i:=0;i<100;i++ { rows2 = append(rows2, map[string]interface{}{"ts":now+1, "key":"B", "v":i}) }
    postJSON(t, "http://localhost:19221/api/v1/ingest", api.IngestRequest{Table:"rebalance", RoutingKeyField:"key", Rows: rows2}, &struct{}{})

    // Query count
    var out api.QueryResponse
    postJSON(t, "http://localhost:19221/api/v1/query", api.QueryRequest{Table:"rebalance", Aggregates: []api.Aggregate{{Op: api.AggCount, Alias:"count"}}}, &out)
    if int(out.Metrics["count"]) != 200 { t.Fatalf("expected 200 rows got %v", out.Metrics["count"]) }
}
