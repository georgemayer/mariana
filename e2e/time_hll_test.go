package e2e

import (
    "context"
    "fmt"
    "math"
    "testing"
    "time"

    "example.com/mariana/internal/api"
    coordpkg "example.com/mariana/internal/cluster/coord"
    nodepkg "example.com/mariana/internal/cluster/datanode"
    routerpkg "example.com/mariana/internal/cluster/router"
)

func TestTimeBucketAndApproxDistinctE2E(t *testing.T) {
    // Start Coordinator
    coordAddr := ":19301"
    c := coordpkg.New(coordAddr)
    if err := c.Serve(); err != nil { t.Fatal(err) }
    t.Cleanup(func(){ _ = c.Close() })
    waitHealthy(t, fmt.Sprintf("http://localhost%v", coordAddr))

    // Start two Data Nodes
    dn1 := nodepkg.New(":19311", fmt.Sprintf("http://localhost%v", coordAddr))
    if err := dn1.Serve(); err != nil { t.Fatal(err) }
    t.Cleanup(func(){ _ = dn1.Close(context.Background()) })
    waitHealthy(t, "http://localhost:19311")

    dn2 := nodepkg.New(":19312", fmt.Sprintf("http://localhost%v", coordAddr))
    if err := dn2.Serve(); err != nil { t.Fatal(err) }
    t.Cleanup(func(){ _ = dn2.Close(context.Background()) })
    waitHealthy(t, "http://localhost:19312")

    // Start Router
    router := routerpkg.New(":19321", fmt.Sprintf("http://localhost%v", coordAddr))
    if err := router.Serve(); err != nil { t.Fatal(err) }
    t.Cleanup(func(){ _ = router.Close(context.Background()) })
    waitHealthy(t, "http://localhost:19321")

    // Create schema
    table := api.TableSchema{
        Name: "tbhll",
        Columns: []api.ColumnDef{
            {Name: "ts", Type: api.TypeTime},
            {Name: "user", Type: api.TypeString},
            {Name: "svc", Type: api.TypeString},
            {Name: "v", Type: api.TypeInt},
        },
        RetentionSeconds: 3600,
    }
    postJSON(t, fmt.Sprintf("http://localhost%v/api/v1/tables", coordAddr), table, &struct{}{})
    // Give router time to observe nodes and table
    time.Sleep(800 * time.Millisecond)

    // Ingest rows across two minute buckets with distinct users
    // Bucket alignment
    now := time.Now().UnixMilli()
    bucket := (now / 60000) * 60000
    bucketPrev := bucket - 60000
    // 100 users in each bucket, total distinct 200
    rows := make([]map[string]interface{}, 0, 200)
    for i := 0; i < 100; i++ {
        rows = append(rows, map[string]interface{}{ "ts": bucket, "user": fmt.Sprintf("u%03d", i), "svc":"A", "v": i })
    }
    for i := 100; i < 200; i++ {
        rows = append(rows, map[string]interface{}{ "ts": bucketPrev, "user": fmt.Sprintf("u%03d", i), "svc":"B", "v": i })
    }
    postJSON(t, "http://localhost:19321/api/v1/ingest", api.IngestRequest{Table: "tbhll", Rows: rows, RoutingKeyField: "svc"}, &struct{}{})

    // JSON approx_distinct over all rows
    q1 := api.QueryRequest{Table: "tbhll", Aggregates: []api.Aggregate{{Op: api.AggApproxDistinct, Column: "user", Alias: "adist"}}, TimeoutMs: 10000}
    var r1 api.QueryResponse
    postJSON(t, "http://localhost:19321/api/v1/query", q1, &r1)
    est := r1.Metrics["adist"]
    if !approxEqual(est, 200, 0.1) { t.Fatalf("approx_distinct expected ~200 got %v", est) }

    // JSON time_bucket 1m with count
    q2 := api.QueryRequest{Table: "tbhll", Aggregates: []api.Aggregate{{Op: api.AggCount, Alias: "count"}}, GroupByTime: []api.TimeBucket{{Column: "ts", IntervalMs: 60000, Alias: "m"}}, TimeoutMs: 10000}
    var r2 api.QueryResponse
    postJSON(t, "http://localhost:19321/api/v1/query", q2, &r2)
    if len(r2.Rows) != 2 { t.Fatalf("expected 2 buckets, got %d: %+v", len(r2.Rows), r2.Rows) }
    // sums should be 100 and 100
    total := 0
    for _, rr := range r2.Rows { total += int(rr.Metrics["count"]) }
    if total != 200 { t.Fatalf("bucket counts sum mismatch: %d", total) }

    // SQL approx distinct and time bucket
    var r3 api.QueryResponse
    postJSON(t, "http://localhost:19321/api/v1/query_sql", map[string]string{"sql":"SELECT approx_distinct(user) AS ad FROM tbhll"}, &r3)
    if !approxEqual(r3.Metrics["ad"], 200, 0.1) { t.Fatalf("sql approx_distinct ~200 got %v", r3.Metrics["ad"]) }

    var r4 api.QueryResponse
    postJSON(t, "http://localhost:19321/api/v1/query_sql", map[string]string{"sql":"SELECT time_bucket(ts, '1m') AS m, COUNT(*) FROM tbhll GROUP BY m"}, &r4)
    if len(r4.Rows) != 2 { t.Fatalf("expected 2 buckets via sql, got %d", len(r4.Rows)) }
}

func approxEqual(got float64, want float64, tol float64) bool {
    if want == 0 { return math.Abs(got) < 1e-9 }
    return math.Abs(got-want)/want <= tol
}
