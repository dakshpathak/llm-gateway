// Package metrics implements the few Prometheus metric types the gateway needs (labelled counters,
// gauges and histograms) and renders them in the Prometheus text exposition format, with no dependencies.
package metrics

import (
	"fmt"
	"io"
	"math"
	"net/http"
	"sort"
	"strings"
	"sync"
)

type kind string

const (
	counter   kind = "counter"
	gauge     kind = "gauge"
	histogram kind = "histogram"
)

type series struct {
	value   float64
	buckets []uint64 // histogram only, non-cumulative
	sum     float64
	count   uint64
}

type family struct {
	name, help string
	kind       kind
	labels     []string
	bounds     []float64
	series     map[string]*series // key: joined label values
}

type Registry struct {
	mu       sync.Mutex
	families []*family
}

func NewRegistry() *Registry { return &Registry{} }

type Vec struct {
	r *Registry
	f *family
}

func (r *Registry) add(name, help string, k kind, labels []string, bounds []float64) *Vec {
	f := &family{name: name, help: help, kind: k, labels: labels, bounds: bounds, series: map[string]*series{}}
	r.mu.Lock()
	r.families = append(r.families, f)
	r.mu.Unlock()
	return &Vec{r: r, f: f}
}

func (r *Registry) Counter(name, help string, labels ...string) *Vec {
	return r.add(name, help, counter, labels, nil)
}

func (r *Registry) Gauge(name, help string, labels ...string) *Vec {
	return r.add(name, help, gauge, labels, nil)
}

func (r *Registry) Histogram(name, help string, bounds []float64, labels ...string) *Vec {
	return r.add(name, help, histogram, labels, bounds)
}

func (v *Vec) get(values []string) *series {
	if len(values) != len(v.f.labels) {
		panic(fmt.Sprintf("metric %s: want %d label values, got %d", v.f.name, len(v.f.labels), len(values)))
	}
	key := strings.Join(values, "\xff")
	s, ok := v.f.series[key]
	if !ok {
		s = &series{}
		if v.f.kind == histogram {
			s.buckets = make([]uint64, len(v.f.bounds))
		}
		v.f.series[key] = s
	}
	return s
}

func (v *Vec) Add(delta float64, values ...string) {
	v.r.mu.Lock()
	defer v.r.mu.Unlock()
	v.get(values).value += delta
}

func (v *Vec) Inc(values ...string) { v.Add(1, values...) }

func (v *Vec) Set(x float64, values ...string) {
	v.r.mu.Lock()
	defer v.r.mu.Unlock()
	v.get(values).value = x
}

func (v *Vec) Observe(x float64, values ...string) {
	v.r.mu.Lock()
	defer v.r.mu.Unlock()
	s := v.get(values)
	for i, b := range v.f.bounds {
		if x <= b {
			s.buckets[i]++
			break
		}
	}
	s.sum += x
	s.count++
}

// Value returns a counter or gauge value (tests).
func (v *Vec) Value(values ...string) float64 {
	v.r.mu.Lock()
	defer v.r.mu.Unlock()
	return v.get(values).value
}

func esc(s string) string {
	return strings.NewReplacer(`\`, `\\`, "\n", `\n`, `"`, `\"`).Replace(s)
}

func labelStr(names, values []string, extra ...string) string {
	parts := make([]string, 0, len(names)+1)
	for i, n := range names {
		parts = append(parts, fmt.Sprintf(`%s="%s"`, n, esc(values[i])))
	}
	if len(extra) == 2 {
		parts = append(parts, fmt.Sprintf(`%s="%s"`, extra[0], extra[1]))
	}
	if len(parts) == 0 {
		return ""
	}
	return "{" + strings.Join(parts, ",") + "}"
}

func fmtFloat(f float64) string {
	if math.IsInf(f, 1) {
		return "+Inf"
	}
	return fmt.Sprintf("%g", f)
}

func (r *Registry) Render(w io.Writer) {
	r.mu.Lock()
	defer r.mu.Unlock()
	for _, f := range r.families {
		fmt.Fprintf(w, "# HELP %s %s\n# TYPE %s %s\n", f.name, f.help, f.name, f.kind)
		keys := make([]string, 0, len(f.series))
		for k := range f.series {
			keys = append(keys, k)
		}
		sort.Strings(keys)
		for _, k := range keys {
			s := f.series[k]
			var values []string
			if len(f.labels) > 0 {
				values = strings.Split(k, "\xff")
			}
			if f.kind != histogram {
				fmt.Fprintf(w, "%s%s %s\n", f.name, labelStr(f.labels, values), fmtFloat(s.value))
				continue
			}
			var cum uint64
			for i, b := range f.bounds {
				cum += s.buckets[i]
				fmt.Fprintf(w, "%s_bucket%s %d\n", f.name, labelStr(f.labels, values, "le", fmtFloat(b)), cum)
			}
			fmt.Fprintf(w, "%s_bucket%s %d\n", f.name, labelStr(f.labels, values, "le", "+Inf"), s.count)
			fmt.Fprintf(w, "%s_sum%s %s\n", f.name, labelStr(f.labels, values), fmtFloat(s.sum))
			fmt.Fprintf(w, "%s_count%s %d\n", f.name, labelStr(f.labels, values), s.count)
		}
	}
}

func (r *Registry) Handler() http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "text/plain; version=0.0.4")
		r.Render(w)
	})
}
