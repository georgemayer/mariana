package api

type ColumnType string

const (
    TypeInt    ColumnType = "int"
    TypeFloat  ColumnType = "float"
    TypeString ColumnType = "string"
    TypeBool   ColumnType = "bool"
    TypeTime   ColumnType = "time" // epoch millis
)

type ColumnDef struct {
    Name string     `json:"name"`
    Type ColumnType `json:"type"`
    Dict *bool      `json:"dict,omitempty"` // for string columns: whether to use dictionary encoding (default true)
}

type TableSchema struct {
    Name             string      `json:"name"`
    Columns          []ColumnDef `json:"columns"`
    RetentionSeconds int64       `json:"retention_seconds"`
    Version          int         `json:"version"`
    ShardCount       int         `json:"shard_count,omitempty"`
    Shards           []string    `json:"shards,omitempty"` // index -> coordinator node ID
    ShardMapVersion  int         `json:"shard_map_version,omitempty"`
    PrevShards       []string    `json:"prev_shards,omitempty"`
}

type NodeInfo struct {
    ID      string `json:"id"`
    Addr    string `json:"addr"`
    Role    string `json:"role"` // "coordinator" | "router" | "datanode"
}

type CreateTableRequest TableSchema
type CreateTableResponse struct {
    OK bool `json:"ok"`
}

type RegisterNodeRequest struct {
    Addr string `json:"addr"`
    Role string `json:"role"`
}
type RegisterNodeResponse struct {
    ID string `json:"id"`
    OK bool   `json:"ok"`
}

type ListNodesResponse struct {
    Nodes []NodeInfo `json:"nodes"`
}

type IngestRequest struct {
    Table          string                   `json:"table"`
    Rows           []map[string]interface{} `json:"rows"`
    RoutingKeyField string                  `json:"routing_key_field,omitempty"`
}
type IngestResponse struct {
    OK bool `json:"ok"`
    RowsIngested int `json:"rows_ingested"`
}

// Query API
type FilterOp string

const (
    OpEq   FilterOp = "eq"
    OpNe   FilterOp = "ne"
    OpGt   FilterOp = "gt"
    OpGte  FilterOp = "gte"
    OpLt   FilterOp = "lt"
    OpLte  FilterOp = "lte"
    OpIn   FilterOp = "in"
)

type Filter struct {
    Column string      `json:"column"`
    Op     FilterOp    `json:"op"`
    Value  interface{} `json:"value"`
}

type AggOp string

const (
    AggCount AggOp = "count"
    AggSum   AggOp = "sum"
    AggMin   AggOp = "min"
    AggMax   AggOp = "max"
    AggAvg   AggOp = "avg"
    AggApproxPercentile AggOp = "approx_percentile"
    AggApproxDistinct   AggOp = "approx_distinct"
)

type Aggregate struct {
    Op     AggOp  `json:"op"`
    Column string `json:"column,omitempty"`
    Alias  string `json:"alias,omitempty"`
    Percentile float64 `json:"percentile,omitempty"` // for approx_percentile: 0..100
}

type OrderBy struct {
    Column string `json:"column"`
    Desc   bool   `json:"desc"`
}

type QueryRequest struct {
    Table     string     `json:"table"`
    Filters   []Filter   `json:"filters,omitempty"`
    Aggregates []Aggregate `json:"aggregates"`
    GroupBy   []string   `json:"group_by,omitempty"`
    GroupByTime []TimeBucket `json:"group_by_time,omitempty"`
    OrderBy   *OrderBy   `json:"order_by,omitempty"`
    Limit     int        `json:"limit,omitempty"`
    TimeoutMs int        `json:"timeout_ms,omitempty"`
    SchemaVersion int    `json:"schema_version,omitempty"`
}

type RowResult struct {
    Group   map[string]interface{} `json:"group,omitempty"`
    Metrics map[string]float64    `json:"metrics"`
    // For distributed sketch-based metrics (e.g., approx_percentile)
    Sketches map[string][]byte `json:"sketches,omitempty"`
}

type QueryResponse struct {
    Rows    []RowResult `json:"rows,omitempty"`
    Metrics map[string]float64 `json:"metrics,omitempty"` // when no group by
    Partial bool        `json:"partial"`
    // For non-group-by sketch results
    Sketches map[string][]byte `json:"sketches,omitempty"`
}

// Time bucket group-by
type TimeBucket struct {
    Column string `json:"column"`
    IntervalMs int64 `json:"interval_ms"`
    Alias  string `json:"alias"`
}

// Health
type HealthResponse struct { OK bool `json:"ok"` }
