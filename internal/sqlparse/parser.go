package sqlparse

import (
    "fmt"
    "strings"

    "example.com/mariana/internal/api"
    sqlp "github.com/xwb1989/sqlparser"
)

// Parse converts a SQL string into an api.QueryRequest (single-table, aggregates only)
func Parse(sql string, schemas map[string]api.TableSchema) (api.QueryRequest, error) {
    stmt, err := sqlp.Parse(sql)
    if err != nil { return api.QueryRequest{}, err }
    sel, ok := stmt.(*sqlp.Select)
    if !ok { return api.QueryRequest{}, fmt.Errorf("only SELECT supported") }

    // Table name
    if len(sel.From) != 1 { return api.QueryRequest{}, fmt.Errorf("must select from single table") }
    ate, ok := sel.From[0].(*sqlp.AliasedTableExpr)
    if !ok { return api.QueryRequest{}, fmt.Errorf("unsupported FROM clause") }
    tn, ok := ate.Expr.(sqlp.TableName)
    if !ok { return api.QueryRequest{}, fmt.Errorf("unsupported table ref") }
    table := tn.Name.String()
    schema, ok := schemas[table]
    if !ok { return api.QueryRequest{}, fmt.Errorf("unknown table %s", table) }

    qr := api.QueryRequest{Table: table}

    // SELECT expressions
    groupSet := map[string]struct{}{}
    for _, expr := range sel.SelectExprs {
        switch e := expr.(type) {
        case *sqlp.AliasedExpr:
            switch xe := e.Expr.(type) {
            case *sqlp.FuncExpr:
                fn := strings.ToLower(xe.Name.Lowered())
                var col string
                if len(xe.Exprs) == 0 {
                    // COUNT(*)
                } else {
                    if aexpr, ok := xe.Exprs[0].(*sqlp.AliasedExpr); ok {
                        if cn, ok := aexpr.Expr.(*sqlp.ColName); ok {
                            col = cn.Name.String()
                        }
                    }
                }
                agg := api.Aggregate{}
                switch fn {
                case "count": agg.Op = api.AggCount
                case "sum": agg.Op = api.AggSum
                case "min": agg.Op = api.AggMin
                case "max": agg.Op = api.AggMax
                case "avg": agg.Op = api.AggAvg
                case "approx_percentile":
                    agg.Op = api.AggApproxPercentile
                    // expect second arg as percentile (0..100 or 0..1). Read if present.
                    if len(xe.Exprs) >= 2 {
                        if a2, ok := xe.Exprs[1].(*sqlp.AliasedExpr); ok {
                            if sv, ok := a2.Expr.(*sqlp.SQLVal); ok {
                                switch sv.Type {
                                case sqlp.IntVal:
                                    var p int; fmt.Sscan(string(sv.Val), &p); agg.Percentile = float64(p)
                                case sqlp.FloatVal:
                                    var f float64; fmt.Sscan(string(sv.Val), &f); if f <= 1.0 { f = f * 100.0 }; agg.Percentile = f
                                default:
                                    return api.QueryRequest{}, fmt.Errorf("invalid percentile arg")
                                }
                            }
                        }
                    } else {
                        return api.QueryRequest{}, fmt.Errorf("approx_percentile requires percentile arg")
                    }
                case "approx_distinct":
                    agg.Op = api.AggApproxDistinct
                    if col == "" { return api.QueryRequest{}, fmt.Errorf("approx_distinct requires a column") }
                case "time_bucket":
                    // Treat as group-by time bucket
                    if col == "" { return api.QueryRequest{}, fmt.Errorf("time_bucket requires time column") }
                    if len(xe.Exprs) < 2 { return api.QueryRequest{}, fmt.Errorf("time_bucket requires interval") }
                    var intervalMs int64
                    if a2, ok := xe.Exprs[1].(*sqlp.AliasedExpr); ok {
                        switch sv := a2.Expr.(type) {
                        case *sqlp.SQLVal:
                            switch sv.Type {
                            case sqlp.IntVal:
                                var v int64; fmt.Sscan(string(sv.Val), &v); intervalMs = v
                            case sqlp.StrVal:
                                var err error
                                intervalMs, err = parseIntervalMs(string(sv.Val))
                                if err != nil { return api.QueryRequest{}, err }
                            default:
                                return api.QueryRequest{}, fmt.Errorf("invalid interval literal")
                            }
                        default:
                            return api.QueryRequest{}, fmt.Errorf("invalid interval")
                        }
                    }
                    alias := e.As.String()
                    if alias == "" { alias = "bucket" }
                    qr.GroupByTime = append(qr.GroupByTime, api.TimeBucket{Column: col, IntervalMs: intervalMs, Alias: alias})
                    continue // do not add as aggregate
                default: return api.QueryRequest{}, fmt.Errorf("unsupported aggregate %s", fn)
                }
                agg.Column = col
                if e.As.String() != "" { agg.Alias = e.As.String() }
                qr.Aggregates = append(qr.Aggregates, agg)
            case *sqlp.ColName:
                // treat as group-by projection
                col := xe.Name.String()
                groupSet[col] = struct{}{}
            default:
                return api.QueryRequest{}, fmt.Errorf("unsupported select expr")
            }
        default:
            return api.QueryRequest{}, fmt.Errorf("unsupported select expr type")
        }
    }

    // WHERE
    if sel.Where != nil {
        filters, err := convertExprToFilters(sel.Where.Expr, schema)
        if err != nil { return api.QueryRequest{}, err }
        qr.Filters = append(qr.Filters, filters...)
    }

    // GROUP BY
    if sel.GroupBy != nil {
        for _, gb := range sel.GroupBy {
            if cn, ok := gb.(*sqlp.ColName); ok {
                qr.GroupBy = append(qr.GroupBy, cn.Name.String())
            } else {
                return api.QueryRequest{}, fmt.Errorf("unsupported group by expr")
            }
        }
    }
    // Ensure groupSet columns are in GroupBy
    for col := range groupSet {
        found := false
        for _, g := range qr.GroupBy { if g == col { found = true; break } }
        if !found { qr.GroupBy = append(qr.GroupBy, col) }
    }

    // ORDER BY
    if sel.OrderBy != nil && len(sel.OrderBy) > 0 {
        ob := sel.OrderBy[0]
        var col string
        if cn, ok := ob.Expr.(*sqlp.ColName); ok {
            col = cn.Name.String()
        } else { return api.QueryRequest{}, fmt.Errorf("unsupported order by expr") }
        qr.OrderBy = &api.OrderBy{Column: col, Desc: ob.Direction == sqlp.DescScr}
    }

    // LIMIT
    if sel.Limit != nil && sel.Limit.Rowcount != nil {
        switch v := sel.Limit.Rowcount.(type) {
        case *sqlp.SQLVal:
            if v.Type == sqlp.IntVal { qr.Limit = atoi(string(v.Val)) }
        }
    }

    return qr, nil
}

func atoi(s string) int { var n int; fmt.Sscan(s, &n); return n }

func convertExprToFilters(expr sqlp.Expr, schema api.TableSchema) ([]api.Filter, error) {
    // Supports simple AND of comparisons and IN
    switch e := expr.(type) {
    case *sqlp.AndExpr:
        l, err := convertExprToFilters(e.Left, schema); if err != nil { return nil, err }
        r, err := convertExprToFilters(e.Right, schema); if err != nil { return nil, err }
        return append(l, r...), nil
    case *sqlp.ComparisonExpr:
        col, ok := e.Left.(*sqlp.ColName); if !ok { return nil, fmt.Errorf("lhs must be column") }
        f := api.Filter{Column: col.Name.String()}
        switch e.Operator {
        case sqlp.EqualStr: f.Op = api.OpEq
        case sqlp.NotEqualStr: f.Op = api.OpNe
        case sqlp.GreaterThanStr: f.Op = api.OpGt
        case sqlp.GreaterEqualStr: f.Op = api.OpGte
        case sqlp.LessThanStr: f.Op = api.OpLt
        case sqlp.LessEqualStr: f.Op = api.OpLte
        case sqlp.InStr:
            f.Op = api.OpIn
            tuplist, ok := e.Right.(sqlp.ValTuple)
            if !ok { return nil, fmt.Errorf("IN expects tuple") }
            vals := make([]interface{}, 0, len(tuplist))
            for _, v := range tuplist {
                val, err := literalValue(v)
                if err != nil { return nil, err }
                vals = append(vals, val)
            }
            f.Value = vals
            return []api.Filter{f}, nil
        default:
            return nil, fmt.Errorf("unsupported operator %s", e.Operator)
        }
        rv, err := literalValue(e.Right); if err != nil { return nil, err }
        f.Value = rv
        return []api.Filter{f}, nil
    default:
        return nil, fmt.Errorf("unsupported where expr")
    }
}

func literalValue(v sqlp.Expr) (interface{}, error) {
    switch x := v.(type) {
    case *sqlp.SQLVal:
        switch x.Type {
        case sqlp.StrVal, sqlp.HexVal, sqlp.BitVal:
            s := string(x.Val)
            // strip quotes if present
            s = strings.Trim(s, "'")
            s = strings.Trim(s, "\"")
            return s, nil
        case sqlp.IntVal:
            var i int64; fmt.Sscan(string(x.Val), &i); return i, nil
        case sqlp.FloatVal:
            var f float64; fmt.Sscan(string(x.Val), &f); return f, nil
        }
    }
    return nil, fmt.Errorf("unsupported literal")
}

// parseIntervalMs supports strings like '1m', '60s', '500ms'
func parseIntervalMs(s string) (int64, error) {
    s = strings.Trim(s, "'\"")
    if len(s) == 0 { return 0, fmt.Errorf("empty interval") }
    // suffixes: ms, s, m, h
    var mult int64 = 1
    switch {
    case strings.HasSuffix(s, "ms"):
        s = strings.TrimSuffix(s, "ms"); mult = 1
    case strings.HasSuffix(s, "s"):
        s = strings.TrimSuffix(s, "s"); mult = 1000
    case strings.HasSuffix(s, "m"):
        s = strings.TrimSuffix(s, "m"); mult = 60*1000
    case strings.HasSuffix(s, "h"):
        s = strings.TrimSuffix(s, "h"); mult = 60*60*1000
    default:
        // assume milliseconds
        mult = 1
    }
    var v int64
    if _, err := fmt.Sscan(s, &v); err != nil { return 0, fmt.Errorf("bad interval") }
    return v * mult, nil
}
