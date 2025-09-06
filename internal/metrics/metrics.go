package metrics

import (
    "fmt"
    "net/http"
    "sync/atomic"
)

type Counter struct{ v uint64 }
func (c *Counter) Inc(delta uint64) { atomic.AddUint64(&c.v, delta) }
func (c *Counter) Get() uint64 { return atomic.LoadUint64(&c.v) }

type Gauge struct{ v uint64 }
func (g *Gauge) Set(v uint64) { atomic.StoreUint64(&g.v, v) }
func (g *Gauge) Get() uint64 { return atomic.LoadUint64(&g.v) }

type Histogram struct{ count uint64; sum uint64 }
func (h *Histogram) Observe(ms uint64) { atomic.AddUint64(&h.count, 1); atomic.AddUint64(&h.sum, ms) }
func (h *Histogram) Count() uint64 { return atomic.LoadUint64(&h.count) }
func (h *Histogram) Sum() uint64 { return atomic.LoadUint64(&h.sum) }

type Exporter struct{
    lines func() []string
}

func NewExporter(lines func() []string) *Exporter { return &Exporter{lines: lines} }

func (e *Exporter) Handler() http.HandlerFunc {
    return func(w http.ResponseWriter, r *http.Request) {
        w.Header().Set("Content-Type", "text/plain; version=0.0.4")
        for _, ln := range e.lines() { fmt.Fprintln(w, ln) }
    }
}
