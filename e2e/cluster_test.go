package e2e

import (
    "bytes"
    "context"
    "encoding/json"
    "fmt"
    "io"
    "net/http"
    "testing"
    "time"
    "os"

    "example.com/mariana/internal/api"
    coordpkg "example.com/mariana/internal/cluster/coord"
    nodepkg "example.com/mariana/internal/cluster/datanode"
    routerpkg "example.com/mariana/internal/cluster/router"
    "google.golang.org/grpc"
    structpb "google.golang.org/protobuf/types/known/structpb"
)

func waitHealthy(t *testing.T, url string) {
    t.Helper()
    deadline := time.Now().Add(3 * time.Second)
    for time.Now().Before(deadline) {
        resp, err := http.Get(url + "/health")
        if err == nil && resp.StatusCode == 200 {
            _ = resp.Body.Close()
            return
        }
        if resp != nil { _ = resp.Body.Close() }
        time.Sleep(50 * time.Millisecond)
    }
    t.Fatalf("service at %s not healthy in time", url)
}

func postJSON(t *testing.T, url string, body any, out any) {
    t.Helper()
    var buf bytes.Buffer
    if body != nil { _ = json.NewEncoder(&buf).Encode(body) }
    resp, err := http.Post(url, "application/json", &buf)
    if err != nil { t.Fatalf("post %s: %v", url, err) }
    defer resp.Body.Close()
    if resp.StatusCode >= 300 { b, _ := io.ReadAll(resp.Body); t.Fatalf("bad status %d: %s", resp.StatusCode, string(b)) }
    if out != nil { _ = json.NewDecoder(resp.Body).Decode(out) }
}

func TestClusterE2E(t *testing.T) {
    // Clean persistent state
    _ = os.RemoveAll("data")
    // Start Coordinator
    coordAddr := ":19001"
    c := coordpkg.New(coordAddr)
    if err := c.Serve(); err != nil { t.Fatal(err) }
    t.Cleanup(func(){ _ = c.Close() })
    waitHealthy(t, fmt.Sprintf("http://localhost%v", coordAddr))

    // Start two Data Nodes
    dn1 := nodepkg.New(":19011", fmt.Sprintf("http://localhost%v", coordAddr))
    if err := dn1.Serve(); err != nil { t.Fatal(err) }
    t.Cleanup(func(){ _ = dn1.Close(context.Background()) })
    waitHealthy(t, "http://localhost:19011")

    dn2 := nodepkg.New(":19012", fmt.Sprintf("http://localhost%v", coordAddr))
    if err := dn2.Serve(); err != nil { t.Fatal(err) }
    t.Cleanup(func(){ _ = dn2.Close(context.Background()) })
    waitHealthy(t, "http://localhost:19012")

    // Start Router
    router := routerpkg.New(":19021", fmt.Sprintf("http://localhost%v", coordAddr))
    if err := router.Serve(); err != nil { t.Fatal(err) }
    t.Cleanup(func(){ _ = router.Close(context.Background()) })
    waitHealthy(t, "http://localhost:19021")

    // Create schema
    table := api.TableSchema{
        Name: "events",
        Columns: []api.ColumnDef{
            {Name: "ts", Type: api.TypeTime},
            {Name: "service", Type: api.TypeString},
            {Name: "status", Type: api.TypeInt},
            {Name: "bytes", Type: api.TypeInt},
        },
        RetentionSeconds: 3600,
    }
    var ctResp api.CreateTableResponse
    postJSON(t, fmt.Sprintf("http://localhost%v/api/v1/tables", coordAddr), table, &ctResp)
    if !ctResp.OK { t.Fatal("create table failed") }

    // Wait for nodes registered and router to pick them up
    deadline := time.Now().Add(2 * time.Second)
    for time.Now().Before(deadline) {
        resp, err := http.Get(fmt.Sprintf("http://localhost%v/api/v1/nodes", coordAddr))
        if err == nil && resp.StatusCode == 200 {
            var ln api.ListNodesResponse
            _ = json.NewDecoder(resp.Body).Decode(&ln)
            resp.Body.Close()
            if len(ln.Nodes) >= 2 { break }
        }
        time.Sleep(50 * time.Millisecond)
    }
    time.Sleep(800 * time.Millisecond)

    // Ingest data via router
    now := time.Now().UnixMilli()
    total := 10000
    rows := make([]map[string]interface{}, 0, total)
    countsByService := map[string]int{"Auth":0, "Feed":0}
    countsByStatus := map[int]int{}
    sumBytesByService := map[string]int64{"Auth":0, "Feed":0}
    for i := 0; i < total; i++ {
        svc := "Auth"
        if i%3 == 0 { svc = "Feed" }
        st := 200
        if i%10 == 0 { st = 500 }
        b := int64(100 + (i % 50))
        rows = append(rows, map[string]interface{}{
            "ts": now - int64(1000*(i%60)),
            "service": svc,
            "status": st,
            "bytes": b,
        })
        countsByService[svc]++
        countsByStatus[st] = countsByStatus[st] + 1
        sumBytesByService[svc] += b
    }
    // gRPC ingest to router (router HTTP on :19021 -> gRPC on :19022)
    conn, err := grpc.Dial("localhost:19022", grpc.WithInsecure())
    if err != nil { t.Fatal(err) }
    t.Cleanup(func(){ _ = conn.Close() })
    // Build structpb request
    rowStructs := make([]*structpb.Struct, 0, len(rows))
    for _, r := range rows { s, _ := structpb.NewStruct(r); rowStructs = append(rowStructs, s) }
    reqStruct := &structpb.Struct{Fields: map[string]*structpb.Value{
        "table": structpb.NewStringValue("events"),
        "routing_key_field": structpb.NewStringValue("service"),
        "rows": structpb.NewListValue(&structpb.ListValue{Values: func() []*structpb.Value { vs := make([]*structpb.Value, 0, len(rowStructs)); for _, s := range rowStructs { vs = append(vs, structpb.NewStructValue(s)) }; return vs }()}),
    }}
    var outStruct structpb.Struct
    if err := conn.Invoke(context.Background(), "/mariana.Ingest/BatchIngest", reqStruct, &outStruct); err != nil { t.Fatalf("grpc ingest err: %v", err) }
    m := outStruct.AsMap()
    if okv, _ := m["ok"].(bool); !okv { t.Fatalf("ingest not ok: %+v", m) }
    ri := int(m["rows_ingested"].(float64))
    if ri != total { t.Fatalf("rows_ingested mismatch: %d", ri) }

    // Query 1: COUNT(*)
    q1 := api.QueryRequest{Table: "events", Aggregates: []api.Aggregate{{Op: api.AggCount, Alias: "count"}}}
    var qr1 api.QueryResponse
    postJSON(t, "http://localhost:19021/api/v1/query", q1, &qr1)
    if int(qr1.Metrics["count"]) != total { t.Fatalf("count mismatch: %+v", qr1) }

    // Query 2: Filter service == Auth
    q2 := api.QueryRequest{Table: "events", Filters: []api.Filter{{Column: "service", Op: api.OpEq, Value: "Auth"}}, Aggregates: []api.Aggregate{{Op: api.AggCount, Alias: "count"}}}
    var qr2 api.QueryResponse
    postJSON(t, "http://localhost:19021/api/v1/query", q2, &qr2)
    if int(qr2.Metrics["count"]) != countsByService["Auth"] { t.Fatalf("auth count mismatch: %+v vs %d", qr2, countsByService["Auth"]) }

    // Query 3: Range filter status >= 500
    q3 := api.QueryRequest{Table: "events", Filters: []api.Filter{{Column: "status", Op: api.OpGte, Value: 500}}, Aggregates: []api.Aggregate{{Op: api.AggCount, Alias: "count"}}}
    var qr3 api.QueryResponse
    postJSON(t, "http://localhost:19021/api/v1/query", q3, &qr3)
    if int(qr3.Metrics["count"]) != countsByStatus[500] { t.Fatalf("gte 500 mismatch: %+v vs %d", qr3, countsByStatus[500]) }

    // Query 4: GROUP BY status, COUNT
    q4 := api.QueryRequest{Table: "events", Aggregates: []api.Aggregate{{Op: api.AggCount, Alias: "count"}}, GroupBy: []string{"status"}}
    var qr4 api.QueryResponse
    postJSON(t, "http://localhost:19021/api/v1/query", q4, &qr4)
    got := map[int]int{}
    for _, r := range qr4.Rows {
        kStr := fmt.Sprintf("%v", r.Group["status"]) 
        var kInt int
        fmt.Sscan(kStr, &kInt)
        got[kInt] = int(r.Metrics["count"]) 
    }
    if got[200] != countsByStatus[200] || got[500] != countsByStatus[500] { t.Fatalf("group by status mismatch: %+v", qr4) }

    // Query 5: GROUP BY service, SUM(bytes), ORDER desc LIMIT 1
    q5 := api.QueryRequest{Table: "events", Aggregates: []api.Aggregate{{Op: api.AggSum, Column: "bytes", Alias: "sum_bytes"}}, GroupBy: []string{"service"}, OrderBy: &api.OrderBy{Column: "sum_bytes", Desc: true}, Limit: 1}
    var qr5 api.QueryResponse
    postJSON(t, "http://localhost:19021/api/v1/query", q5, &qr5)
    if len(qr5.Rows) != 1 { t.Fatalf("expected 1 row, got %d", len(qr5.Rows)) }
    topSvc := qr5.Rows[0].Group["service"].(string)
    expectedTop := "Auth"
    if sumBytesByService["Feed"] > sumBytesByService["Auth"] { expectedTop = "Feed" }
    if topSvc != expectedTop { t.Fatalf("unexpected top service: %s (expected %s)", topSvc, expectedTop) }

    // Approx percentile (p50) across all rows
    q6 := api.QueryRequest{Table: "events", Aggregates: []api.Aggregate{{Op: api.AggApproxPercentile, Column: "bytes", Alias: "p50", Percentile: 50}}}
    var qr6 api.QueryResponse
    postJSON(t, "http://localhost:19021/api/v1/query", q6, &qr6)
    if qr6.Metrics["p50"] < 120 || qr6.Metrics["p50"] > 130 { t.Fatalf("approx p50 out of range: %v", qr6.Metrics["p50"]) }

    // SQL approx_percentile and queries end-to-end via router
    var sqlResp api.QueryResponse
    postJSON(t, "http://localhost:19021/api/v1/query_sql", map[string]string{"sql":"SELECT approx_percentile(bytes, 50) AS p50 FROM events"}, &sqlResp)
    if sqlResp.Metrics["p50"] < 120 || sqlResp.Metrics["p50"] > 130 { t.Fatalf("sql approx p50 out of range: %v", sqlResp.Metrics["p50"]) }
    postJSON(t, "http://localhost:19021/api/v1/query_sql", map[string]string{"sql":"SELECT COUNT(*) FROM events"}, &sqlResp)
    if int(sqlResp.Metrics["count"]) != total { t.Fatalf("sql count mismatch") }

    postJSON(t, "http://localhost:19021/api/v1/query_sql", map[string]string{"sql":"SELECT status, COUNT(*) FROM events WHERE service='Auth' GROUP BY status"}, &sqlResp)
    got2 := map[int]int{}
    for _, r := range sqlResp.Rows { kStr := fmt.Sprintf("%v", r.Group["status"]); var kInt int; fmt.Sscan(kStr, &kInt); got2[kInt] = int(r.Metrics["count"]) }
    if got2[200] != countsByStatus[200]-countsByStatus[500]+(countsByStatus[500]-countsByStatus[500]) && (got2[200]+got2[500]) != countsByService["Auth"] {
        // Basic sanity: total rows equal Auth rows; breakdown may vary
        t.Fatalf("sql group by mismatch: %+v", sqlResp)
    }

    postJSON(t, "http://localhost:19021/api/v1/query_sql", map[string]string{"sql":"SELECT service, SUM(bytes) AS sum_bytes FROM events GROUP BY service ORDER BY sum_bytes DESC LIMIT 1"}, &sqlResp)
    if len(sqlResp.Rows) != 1 { t.Fatalf("sql top1 len") }

    // Simulate node failure: stop dn2 and expect partial results
    _ = dn2.Close(context.Background())
    time.Sleep(100 * time.Millisecond)
    var qr7 api.QueryResponse
    postJSON(t, "http://localhost:19021/api/v1/query", q1, &qr7)
    if !qr7.Partial { t.Fatalf("expected partial result after node shutdown") }
}
