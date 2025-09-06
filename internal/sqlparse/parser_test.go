package sqlparse

import (
    "reflect"
    "testing"

    "example.com/mariana/internal/api"
)

func schema() map[string]api.TableSchema {
    return map[string]api.TableSchema{
        "events": {
            Name: "events",
            Columns: []api.ColumnDef{{Name:"ts",Type:api.TypeTime},{Name:"service",Type:api.TypeString},{Name:"status",Type:api.TypeInt},{Name:"bytes",Type:api.TypeInt}},
            RetentionSeconds: 3600,
        },
    }
}

func TestParseCountAll(t *testing.T) {
    qr, err := Parse("SELECT COUNT(*) FROM events", schema())
    if err != nil { t.Fatal(err) }
    if qr.Table != "events" || len(qr.Aggregates) != 1 || qr.Aggregates[0].Op != api.AggCount { t.Fatalf("bad: %+v", qr) }
}

func TestParseFilterAndGroupBy(t *testing.T) {
    sql := "SELECT status, COUNT(*) FROM events WHERE service='Auth' AND status >= 200 GROUP BY status"
    qr, err := Parse(sql, schema())
    if err != nil { t.Fatal(err) }
    if !reflect.DeepEqual(qr.GroupBy, []string{"status"}) { t.Fatalf("groupby: %+v", qr.GroupBy) }
    if len(qr.Filters) != 2 { t.Fatalf("filters: %+v", qr.Filters) }
}

func TestParseSumOrderLimit(t *testing.T) {
    sql := "SELECT service, SUM(bytes) AS sum_bytes FROM events GROUP BY service ORDER BY sum_bytes DESC LIMIT 10"
    qr, err := Parse(sql, schema())
    if err != nil { t.Fatal(err) }
    if qr.OrderBy == nil || !qr.OrderBy.Desc || qr.OrderBy.Column != "sum_bytes" { t.Fatalf("orderby: %+v", qr.OrderBy) }
    if qr.Limit != 10 { t.Fatalf("limit: %d", qr.Limit) }
}

func TestParseTimeBucketAndApproxDistinct(t *testing.T) {
    sql := "SELECT time_bucket(ts, '1m') AS m, approx_distinct(service) AS d FROM events GROUP BY m"
    qr, err := Parse(sql, schema())
    if err != nil { t.Fatal(err) }
    if len(qr.GroupByTime) != 1 || qr.GroupByTime[0].Alias != "m" || qr.GroupByTime[0].IntervalMs != 60000 { t.Fatalf("time bucket parse: %+v", qr.GroupByTime) }
    if len(qr.Aggregates) != 1 || qr.Aggregates[0].Op != api.AggApproxDistinct { t.Fatalf("agg parse: %+v", qr.Aggregates) }
}
