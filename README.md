# Mariana (Scuba-like In‑Memory Analytics DB)

Mariana is a Go implementation of a real-time, in‑memory analytics database inspired by Facebook Scuba. It supports high‑throughput ingestion, sub‑second distributed queries, configurable retention, schema enforcement and evolution, a static shard map for routing, and Prometheus-style metrics.

Status: MVP suitable for local development and tests. Kafka ingestion and HA coordinator are out-of-scope for this cut.

## Features
- In‑memory, columnar storage with per-segment dictionary encoding for strings
- Aggregations: COUNT, SUM, MIN, MAX, AVG, and APPROX_PERCENTILE via T‑Digest
- JSON query API and SQL endpoint (single-table, no joins)
- gRPC ingestion using protobuf Struct (schema-agnostic)
- Persistent metadata store (BoltDB) for table schemas + versions
- Schema evolution (add column) without restarts; backwards-compatible reads
- Static shard map on table creation; router fans out only to shard owners
- Retention by time with periodic eviction and query-time segment pruning
- Prometheus metrics at `/metrics` on all roles

## Getting Started
Requirements: Go 1.22+.

Run tests (includes full end-to-end):

```
go test ./...
```

Start a minimal cluster manually (1 coordinator, 2 data nodes, 1 router):

```
# Coordinator
MAR_ADDR=:19001 go run ./cmd/coord   # (or see below for embedding)

# Data nodes
MAR_COORD=http://localhost:19001 MAR_ADDR=:19011 go run ./cmd/datanode
MAR_COORD=http://localhost:19001 MAR_ADDR=:19012 go run ./cmd/datanode

# Router
MAR_COORD=http://localhost:19001 MAR_ADDR=:19021 go run ./cmd/router
```

Note: You can also run a mini-cluster locally:

```
go run ./examples/minicluster
```

## Quickstart Example (local)

1) Start the mini-cluster

```
go run ./examples/minicluster
```

Services:
- Coordinator: http://localhost:19001
- Data nodes: http://localhost:19011, http://localhost:19012
- Router: http://localhost:19021 (gRPC on :19022)

2) Create a table (against coordinator)

```
curl -sS -X POST http://localhost:19001/api/v1/tables \
  -H 'Content-Type: application/json' \
  -d '{
    "name":"events",
    "columns":[
      {"name":"ts","type":"time"},
      {"name":"service","type":"string"},
      {"name":"status","type":"int"},
      {"name":"bytes","type":"int"}
    ],
    "retention_seconds": 3600
  }'
```

3) Ingest sample rows (via router)

```
curl -sS -X POST http://localhost:19021/api/v1/ingest \
  -H 'Content-Type: application/json' \
  -d '{
    "table":"events",
    "routing_key_field":"service",
    "rows":[
      {"ts": 1710000000000, "service":"Auth", "status":200, "bytes":123},
      {"ts": 1710000005000, "service":"Feed", "status":500, "bytes":456},
      {"ts": 1710000010000, "service":"Auth", "status":200, "bytes":321}
    ]
  }'
```

4) JSON queries (via router)

Count all rows:
```
curl -sS -X POST http://localhost:19021/api/v1/query \
  -H 'Content-Type: application/json' \
  -d '{"table":"events","aggregates":[{"op":"count","alias":"count"}]}' | jq .
```

Group by service with SUM(bytes):
```
curl -sS -X POST http://localhost:19021/api/v1/query \
  -H 'Content-Type: application/json' \
  -d '{
    "table":"events",
    "aggregates":[{"op":"sum","column":"bytes","alias":"sum_bytes"}],
    "group_by":["service"],
    "order_by":{"column":"sum_bytes","desc":true},
    "limit": 10
  }' | jq .
```

Approximate percentile (p50 of bytes):
```
curl -sS -X POST http://localhost:19021/api/v1/query \
  -H 'Content-Type: application/json' \
  -d '{
    "table":"events",
    "aggregates":[{"op":"approx_percentile","column":"bytes","alias":"p50","percentile":50}]
  }' | jq .
```

5) SQL queries (via router)

```
curl -sS -X POST http://localhost:19021/api/v1/query_sql \
  -H 'Content-Type: application/json' \
  -d '{"sql":"SELECT service, SUM(bytes) AS sum_bytes FROM events GROUP BY service ORDER BY sum_bytes DESC LIMIT 5"}' | jq .

curl -sS -X POST http://localhost:19021/api/v1/query_sql \
  -H 'Content-Type: application/json' \
  -d '{"sql":"SELECT approx_percentile(bytes, 50) AS p50 FROM events"}' | jq .
```

6) Metrics endpoints

```
curl -sS http://localhost:19001/metrics   # coordinator
curl -sS http://localhost:19011/metrics   # datanode-1
curl -sS http://localhost:19012/metrics   # datanode-2
curl -sS http://localhost:19021/metrics   # router
```

7) Memory guard (optional)

Start datanode with a soft limit to evict oldest segments when heap exceeds the limit (example: 256MiB):

```
MAR_MEM_SOFT_LIMIT_BYTES=268435456 MAR_COORD=http://localhost:19001 MAR_ADDR=:19011 go run ./cmd/datanode
```

## APIs

### Coordinator
- `POST /api/v1/tables` — create table
  - Body:
    ```json
    {
      "name": "events",
      "columns": [
        {"name":"ts","type":"time"},
        {"name":"service","type":"string"},
        {"name":"status","type":"int"},
        {"name":"bytes","type":"int"}
      ],
      "retention_seconds": 3600
    }
    ```
  - On creation, a static shard map is generated from currently registered datanodes.

- `GET /api/v1/tables` — list table schemas (with `version`, `shard_count`, and `shards`)

- `POST /api/v1/tables/add_column` — schema evolution (add column)
  - Body:
    ```json
    {"table":"events","column":{"name":"region","type":"string"}}
    ```

- `GET /metrics` — Prometheus metrics (nodes, tables)

### Data Node
- `POST /api/v1/ingest` — internal ingest from router (JSON)
- `POST /api/v1/query_local` — internal query from router (JSON)
- `GET /metrics` — Prometheus metrics

### Router
- `POST /api/v1/ingest` — user JSON ingest (router will route to shard owners)
  - Body:
    ```json
    {
      "table":"events",
      "routing_key_field":"service",
      "rows":[{"ts": 1710000000000, "service":"Auth", "status":200, "bytes":123}]
    }
    ```

- `POST /api/v1/query` — JSON query
  - Body (examples):
    - COUNT(*)
      ```json
      {"table":"events","aggregates":[{"op":"count","alias":"count"}]}
      ```
    - Filter and group-by
      ```json
      {
        "table":"events",
        "filters":[{"column":"service","op":"eq","value":"Auth"}],
        "aggregates":[{"op":"count","alias":"count"}],
        "group_by":["status"],
        "order_by":{"column":"count","desc":true},
        "limit":10
      }
      ```
    - Approximate percentile
      ```json
      {
        "table":"events",
        "aggregates":[{"op":"approx_percentile","column":"bytes","alias":"p95","percentile":95}]
      }
      ```

- `POST /api/v1/query_sql` — SQL endpoint (single-table)
  - Examples:
    - `{"sql":"SELECT COUNT(*) FROM events"}`
    - `{"sql":"SELECT service, SUM(bytes) AS sum_bytes FROM events GROUP BY service ORDER BY sum_bytes DESC LIMIT 5"}`
    - `{"sql":"SELECT approx_percentile(bytes, 50) AS p50 FROM events"}`

- `GET /metrics` — Prometheus metrics (ingest_rows_total, queries_total)

### gRPC Ingest (protobuf Struct)
- Address: Router gRPC port is Router HTTP port + 1 (e.g., `:19021` HTTP → `:19022` gRPC)
- Method: `/mariana.Ingest/BatchIngest`
- Request: `google.protobuf.Struct` with fields:
  - `table: string`
  - `routing_key_field: string` (optional but recommended)
  - `rows: list<Struct>` (each Struct is a record)
- Response: `google.protobuf.Struct` with fields:
- `ok: bool`
  - `rows_ingested: number`

Example (Go, using `structpb`):
```
conn, _ := grpc.Dial("localhost:19022", grpc.WithInsecure())
row, _ := structpb.NewStruct(map[string]interface{}{"ts": 1710, "service":"Auth", "status":200})
req := &structpb.Struct{Fields: map[string]*structpb.Value{
  "table": structpb.NewStringValue("events"),
  "routing_key_field": structpb.NewStringValue("service"),
  "rows": structpb.NewListValue(&structpb.ListValue{Values: []*structpb.Value{ structpb.NewStructValue(row) }}),
}}
var out structpb.Struct
_ = conn.Invoke(context.Background(), "/mariana.Ingest/BatchIngest", req, &out)
```

## Sharding
- On table creation, the coordinator snapshots registered datanodes (sorted by ID) and sets `shard_count = len(nodes)` and `shards[i] = nodeID[i]`.
- Router uses the shard map:
  - Ingest: hash `routing_key_field` → `shard = hash % shard_count` → route to shard owner.
  - Query: fan-out only to shard owners.
- No rebalance on node join/leave in this MVP.

## Retention
- Per-table `retention_seconds` is enforced by a periodic cleaner.
- Queries prune segments by time filters (`WHERE ts >= ... AND ts <= ...`).

## SQL Support
- Single-table SELECT with aggregates COUNT, SUM, MIN, MAX, AVG, APPROX_PERCENTILE(col, p)
- WHERE filters: =, !=, >, >=, <, <=, IN
- GROUP BY (one or more), ORDER BY (single), LIMIT
- No joins.

## Metrics (Prometheus)
- Coordinator: `/metrics` → node count and table count gauges.
- Router: `/metrics` → `mariana_ingest_rows_total`, `mariana_queries_total`.
- Data Node: `/metrics` → `mariana_ingest_rows_total`, `mariana_queries_total`, `mariana_tables`.

## Development Notes
- Module: `example.com/mariana`
- Packages of interest:
  - `internal/cluster/coord` — coordinator and persistent store
  - `internal/cluster/datanode` — ingest + local query execution
  - `internal/cluster/router` — ingest routing + distributed query coordinator
  - `internal/storage` — in-memory columnar store with per-segment dictionary encoding
  - `internal/sqlparse` — SQL → internal query plan
  - `internal/metrics` — simple Prometheus exporter

## Roadmap
- Coordinator HA (consensus), and richer metadata
- Optional Kafka ingestion pipeline
- Query router aggregation tree for very large clusters
- More SQL features (BETWEEN/LIKE, multi-column ORDER BY)
- Indexing options (bitmap/inverted) for low-cardinality filters
- Security (TLS/mTLS) and ACLs

## Memory Safety
- Data nodes support `MAR_MEM_SOFT_LIMIT_BYTES` to trigger eviction of oldest segments when process memory exceeds the soft limit.

## Docker & Kubernetes/ECS

### Docker
Build separate images per role using the build arg `TARGET`:

```
# Coordinator
docker build -t mariana-coord --build-arg TARGET=coord .

# Router
docker build -t mariana-router --build-arg TARGET=router .

# Datanode
docker build -t mariana-datanode --build-arg TARGET=datanode .
```

### Kubernetes
Apply manifests (edit images first):

```
kubectl apply -f deploy/k8s/coordinator.yaml
kubectl apply -f deploy/k8s/datanode.yaml
kubectl apply -f deploy/k8s/router.yaml
```

Verify:

```
kubectl get pods
kubectl port-forward svc/mariana-router 19021:19021
```

### ECS (Fargate) – outline
- Build and push three images to ECR (coord/router/datanode) as above.
- Create ECS task definitions for each role with:
  - coord: container port 19001, env `MAR_ADDR=:19001`.
  - datanode: container port 19011, env `MAR_ADDR=:19011`, `MAR_COORD=http://<coord-svc>:19001`, `MAR_MEM_SOFT_LIMIT_BYTES=...`.
  - router: container ports 19021, 19022; env `MAR_ADDR=:19021`, `MAR_COORD=http://<coord-svc>:19001`.
- Create ECS services (1 coord, N datanodes, M routers) in the same VPC and security group.
- Use an internal ALB or CloudMap to expose the router HTTP/GRPC if needed.

## Next Steps Checklist

Core Scuba Use Cases
- [ ] Time bucketing and rich time functions (GROUP BY windows, sliding windows)
- [ ] Approximate distinct counts (HyperLogLog / Theta Sketch)
- [ ] Advanced text/regex search with result caching
- [ ] Sampling controls (uniform/stratified) to cap tail latencies
- [ ] Derived columns/expressions (CASE, arithmetic, bucketize), saved views
- [ ] Top‑K within groups (heavy hitters per dimension)
- [ ] Array/Set column types with efficient encodings
- [ ] Histograms and multi‑quantiles (dense/sparse, heatmaps)
- [ ] Dashboarding and continuous queries (push/caching)
- [x] Approximate percentiles (T‑Digest) in queries and SQL

Production Features
- [ ] HA metadata (etcd/ZK), leader election, watches (no single coordinator SPOF)
- [ ] Durable ingestion (Kafka/WAL), replay, offsets, idempotence/dedupe
- [ ] Replication + replica‑aware routing, anti‑double‑counting
- [ ] Backpressure and admission control (ingest rate limits, query concurrency, per‑tenant quotas)
- [ ] Query resource controls (timeouts, cancel API, result/memory limits, group‑cardinality caps)
- [ ] Execution efficiency (leaf partitions, vectorized scans, SIMD, aggregator tree)
- [ ] Indexing options (inverted/bitmap/sorted, bloom), cost‑aware planner
- [ ] Observability depth (per‑table/shard metrics, p50/p95/p99, tracing, slow‑query logs, alerts)
- [ ] Security hardening (TLS/mTLS, authn/authz, ACLs, audit logs)
- [ ] Rebalancing & decommissioning (planned shard movement, drain workflows)
- [ ] Snapshots/fast restart (periodic in‑memory checkpointing)
- [ ] Data governance (retention guardrails, budgets, export hooks)
- [ ] API stability & tooling (versioned APIs, SDKs, CLI/admin)
- [x] Persistent metadata store (BoltDB) + schema evolution (add column)
- [x] Dynamic shard map for new writes (natural rebalancing) with union queries during transition
- [x] Basic metrics endpoints (/metrics) for coordinator/router/datanode
- [x] Memory guardrails (soft limit, min retention floor, per‑table eviction weights)
- [x] Retention enforcement with query‑time segment pruning

## Benchmarks
- A load generator and benchmark tool is available:
  - `go run ./benchmarks/bench -coord http://localhost:19001 -router localhost:19022 -table bench -rows 10000000 -cols 50 -batch 10000 -concurrency 8 -routing_key_field k0`
  - It will:
    - Ensure the table exists with the requested number of columns.
    - Ingest the requested number of rows via gRPC with configurable batch size and concurrency.
    - Report ingest throughput and latencies for representative queries (COUNT, SUM, GROUP BY, approx_percentile, approx_distinct, time_bucket).
  - Note: 500M rows x 50 columns requires substantial resources. Start smaller and scale up on suitable hardware/Kubernetes.

## FAQ

Q1) When a node is added, does it auto‑discover the cluster?
- Yes, data nodes auto‑register with the coordinator on startup via `POST /api/v1/register_node`. Routers poll the coordinator for the current node list and discover new nodes automatically.
- Dynamic shard maps for new writes: when a datanode joins, the coordinator recomputes each table’s shard owners and bumps a shard_map_version. Routers route new writes to the new owners while queries target the union of current+previous owners during the transition window. Data is not moved; old data ages out per retention, naturally rebalancing.

Q2) How is a node added?
- Bare metal/VM: start a new datanode process with `MAR_COORD` pointing at the coordinator, e.g.
  - `MAR_ADDR=:19013 MAR_COORD=http://localhost:19001 go run ./cmd/datanode`
  - It will register itself; the router will discover it automatically.
- Kubernetes: increase the replicaCount of the datanode Deployment or apply the provided manifest with more replicas. Each pod registers with the coordinator.
- ECS: increase desired tasks for the datanode service; ensure `MAR_COORD` points to the coordinator service URL.
- Note: existing tables’ shard maps are not rebalanced automatically. To use the new node for a table today, create a new table (or implement a migration/replay procedure). Rebalancing is on the roadmap.
  - With dynamic shard maps now enabled for new writes, existing tables start routing new data to the updated owners immediately after the node joins. Old rows remain on previous owners until they expire.

Q3) How are table schemas persisted? Is there an API to access them?
- The coordinator persists schemas (including versions and shard maps) in BoltDB at `data/meta.db`. Schemas survive coordinator restarts.
- APIs:
  - `POST /api/v1/tables` — create table
  - `GET /api/v1/tables` — list all table schemas (name, columns, retention_seconds, version, shard_count, shards)
  - `POST /api/v1/tables/add_column` — add a new column (schema evolution)
- Data nodes poll the coordinator and apply schema changes live without restart. Old segments safely return default values for new columns.
