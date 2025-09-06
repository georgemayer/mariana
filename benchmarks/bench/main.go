package main

import (
	"bytes"
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"log"
	"math/rand"
	"net/http"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"example.com/mariana/internal/api"
	"google.golang.org/grpc"
	structpb "google.golang.org/protobuf/types/known/structpb"
)

func main() {
	var (
		coord  = flag.String("coord", "http://localhost:19001", "coordinator base URL")
		router = flag.String("router", "localhost:19022", "router gRPC address")
		table  = flag.String("table", "bench", "table name")
		rows   = flag.Int64("rows", 10_000_000, "number of rows to ingest")
		cols   = flag.Int("cols", 50, "number of columns (including ts)")
		batch  = flag.Int("batch", 10_000, "ingest batch size")
		conc   = flag.Int("concurrency", runtime.NumCPU(), "ingest concurrency")
		rkf    = flag.String("routing_key_field", "k0", "routing key field")
		seed   = flag.Int64("seed", 42, "rng seed")
		runQ   = flag.Bool("queries", true, "run query benchmarks after ingest")
	)
	flag.Parse()

	rand.Seed(*seed)

	// Create schema (idempotent)
	schema := buildSchema(*table, *cols)
	if err := createTable(*coord, schema); err != nil {
		log.Fatalf("create table: %v", err)
	}

	// gRPC connection
    // Allow large batches by increasing gRPC client limits (default 64MiB)
    maxBytes := 64 * 1024 * 1024
    conn, err := grpc.Dial(*router, grpc.WithInsecure(), grpc.WithDefaultCallOptions(
        grpc.MaxCallSendMsgSize(maxBytes),
        grpc.MaxCallRecvMsgSize(maxBytes),
    ))
	if err != nil {
		log.Fatalf("grpc dial: %v", err)
	}
	defer conn.Close()

	// Ingest
	log.Printf("Ingesting %d rows with %d columns, batch=%d, concurrency=%d", *rows, *cols, *batch, *conc)
	start := time.Now()
	var sent int64
	wg := sync.WaitGroup{}
	workCh := make(chan []*structpb.Struct, *conc*2)
	ctx := context.Background()
	for i := 0; i < *conc; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for batchRows := range workCh {
				// Build Struct request
				vs := make([]*structpb.Value, 0, len(batchRows))
				for _, s := range batchRows {
					vs = append(vs, structpb.NewStructValue(s))
				}
				req := &structpb.Struct{Fields: map[string]*structpb.Value{
					"table":             structpb.NewStringValue(*table),
					"routing_key_field": structpb.NewStringValue(*rkf),
					"rows":              structpb.NewListValue(&structpb.ListValue{Values: vs}),
				}}
				var out structpb.Struct
				if err := conn.Invoke(ctx, "/mariana.Ingest/BatchIngest", req, &out); err != nil {
					log.Printf("ingest error: %v", err)
					continue
				}
				atomic.AddInt64(&sent, int64(len(batchRows)))
			}
		}()
	}

	// produce batches
	var gen int64
	for gen < *rows {
		remain := *rows - gen
		n := *batch
		if int64(n) > remain {
			n = int(remain)
		}
		batchRows := make([]*structpb.Struct, 0, n)
		now := time.Now().UnixMilli()
		for i := 0; i < n; i++ {
			m := make(map[string]interface{}, *cols)
			m["ts"] = now
			// generate remaining columns
			for c := 0; c < *cols-1; c++ {
				name := fmt.Sprintf("k%d", c)
				// mix of types
				switch c % 5 {
				case 0:
					m[name] = rand.Intn(1000)
				case 1:
					m[name] = rand.Float64() * 1000
				case 2:
					m[name] = (map[int]bool{0: false, 1: true})[rand.Intn(2)]
				case 3:
					m[name] = fmt.Sprintf("svc-%d", rand.Intn(100))
				default:
					m[name] = fmt.Sprintf("u-%d", rand.Intn(1_000_000))
				}
			}
			s, _ := structpb.NewStruct(m)
			batchRows = append(batchRows, s)
		}
		workCh <- batchRows
		gen += int64(n)
		if gen%int64(*batch*10) == 0 {
			elapsed := time.Since(start).Seconds()
			r := float64(atomic.LoadInt64(&sent)) / elapsed
			log.Printf("progress: %d/%d rows (%.0f rows/s)", atomic.LoadInt64(&sent), *rows, r)
		}
	}
	close(workCh)
	wg.Wait()
	elapsed := time.Since(start).Seconds()
	rate := float64(sent) / elapsed
	log.Printf("INGEST DONE: rows=%d time=%.2fs rate=%.0f rows/s", sent, elapsed, rate)

	if !*runQ {
		return
	}
	// Run query benchmarks
	runQueries(*router, *table)
}

func buildSchema(table string, cols int) api.TableSchema {
	columns := make([]api.ColumnDef, 0, cols)
	columns = append(columns, api.ColumnDef{Name: "ts", Type: api.TypeTime})
	for i := 0; i < cols-1; i++ {
		var t api.ColumnType
		switch i % 5 {
		case 0:
			t = api.TypeInt
		case 1:
			t = api.TypeFloat
		case 2:
			t = api.TypeBool
		case 3:
			t = api.TypeString
		default:
			t = api.TypeString
		}
		columns = append(columns, api.ColumnDef{Name: fmt.Sprintf("k%d", i), Type: t})
	}
	return api.TableSchema{Name: table, Columns: columns, RetentionSeconds: 3600}
}

func createTable(coord string, schema api.TableSchema) error {
	b, _ := json.Marshal(schema)
	resp, err := http.Post(strings.TrimRight(coord, "/")+"/api/v1/tables", "application/json", bytes.NewReader(b))
	if err != nil {
		return err
	}
	if resp.StatusCode == http.StatusConflict {
		_ = resp.Body.Close()
		return nil
	}
	if resp.StatusCode >= 300 {
		_ = resp.Body.Close()
		return fmt.Errorf("create table status %d", resp.StatusCode)
	}
	_ = resp.Body.Close()
	return nil
}

func runQueries(router string, table string) {
	client := &http.Client{Timeout: 120 * time.Second}
	post := func(path string, body any) (api.QueryResponse, time.Duration, error) {
		var buf bytes.Buffer
		_ = json.NewEncoder(&buf).Encode(body)
		url := fmt.Sprintf("http://%s%s", strings.TrimPrefix(router, "http://"), path)
		t0 := time.Now()
		resp, err := client.Post(url, "application/json", &buf)
		if err != nil {
			return api.QueryResponse{}, 0, err
		}
		var out api.QueryResponse
		_ = json.NewDecoder(resp.Body).Decode(&out)
		resp.Body.Close()
		return out, time.Since(t0), nil
	}
	log.Printf("Running query benchmarks...")
	// COUNT
	q1 := api.QueryRequest{Table: table, Aggregates: []api.Aggregate{{Op: api.AggCount, Alias: "count"}}, TimeoutMs: 60000}
	_, d1, err := post("/api/v1/query", q1)
	if err != nil {
		log.Printf("count error: %v", err)
	} else {
		log.Printf("count latency: %v", d1)
	}
	// SUM
	q2 := api.QueryRequest{Table: table, Aggregates: []api.Aggregate{{Op: api.AggSum, Column: "k0", Alias: "sum_k0"}}, TimeoutMs: 60000}
	_, d2, err := post("/api/v1/query", q2)
	if err != nil {
		log.Printf("sum error: %v", err)
	} else {
		log.Printf("sum latency: %v", d2)
	}
	// GROUP BY service-like column
	q3 := api.QueryRequest{Table: table, Aggregates: []api.Aggregate{{Op: api.AggCount, Alias: "count"}}, GroupBy: []string{"k3"}, TimeoutMs: 120000}
	_, d3, err := post("/api/v1/query", q3)
	if err != nil {
		log.Printf("group by error: %v", err)
	} else {
		log.Printf("group by latency: %v", d3)
	}
	// Approx percentile
	q4 := api.QueryRequest{Table: table, Aggregates: []api.Aggregate{{Op: api.AggApproxPercentile, Column: "k1", Percentile: 95, Alias: "p95"}}, TimeoutMs: 120000}
	_, d4, err := post("/api/v1/query", q4)
	if err != nil {
		log.Printf("p95 error: %v", err)
	} else {
		log.Printf("p95 latency: %v", d4)
	}
	// Approx distinct
	q5 := api.QueryRequest{Table: table, Aggregates: []api.Aggregate{{Op: api.AggApproxDistinct, Column: "k4", Alias: "adist"}}, TimeoutMs: 120000}
	_, d5, err := post("/api/v1/query", q5)
	if err != nil {
		log.Printf("approx_distinct error: %v", err)
	} else {
		log.Printf("approx_distinct latency: %v", d5)
	}
	// Time bucket minute and count
	q6 := api.QueryRequest{Table: table, Aggregates: []api.Aggregate{{Op: api.AggCount, Alias: "count"}}, GroupByTime: []api.TimeBucket{{Column: "ts", IntervalMs: 60_000, Alias: "m"}}, TimeoutMs: 120000}
	_, d6, err := post("/api/v1/query", q6)
	if err != nil {
		log.Printf("time_bucket error: %v", err)
	} else {
		log.Printf("time_bucket latency: %v", d6)
	}
}
