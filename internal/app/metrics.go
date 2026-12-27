package app

import (
	"fmt"
	"io"
	"runtime"
	"sort"
	"strconv"
	"sync"
	"sync/atomic"
	"time"
)

var defaultBuckets = []float64{0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5}

type reqKey struct {
	method string
	route  string
	status int
}

type histSeries struct {
	buckets []uint64 // non-cumulative counts per bucket index; last slot is +Inf overflow
	sumNs   uint64
	count   uint64
}

// Metrics collects Prometheus RED (Rate, Errors, Duration) and Go runtime metrics
// using only the Go standard library.
type Metrics struct {
	startedAt    time.Time
	inFlight     atomic.Int64
	itemsCreated atomic.Uint64

	mu       sync.Mutex
	requests map[reqKey]uint64
	hist     map[string]*histSeries
}

func NewMetrics() *Metrics {
	return &Metrics{
		startedAt: time.Now(),
		requests:  make(map[reqKey]uint64),
		hist:      make(map[string]*histSeries),
	}
}

func (m *Metrics) IncInFlight()   { m.inFlight.Add(1) }
func (m *Metrics) DecInFlight()   { m.inFlight.Add(-1) }
func (m *Metrics) IncItemCreate() { m.itemsCreated.Add(1) }

func (m *Metrics) ObserveHTTP(method, route string, status int, dur time.Duration) {
	sec := dur.Seconds()
	if sec < 0 {
		sec = 0
	}

	m.mu.Lock()
	defer m.mu.Unlock()

	m.requests[reqKey{method: method, route: route, status: status}]++

	hs, ok := m.hist[route]
	if !ok {
		hs = &histSeries{buckets: make([]uint64, len(defaultBuckets)+1)}
		m.hist[route] = hs
	}
	placed := false
	for i, upper := range defaultBuckets {
		if sec <= upper {
			hs.buckets[i]++
			placed = true
			break
		}
	}
	if !placed {
		hs.buckets[len(defaultBuckets)]++
	}
	hs.sumNs += uint64(dur.Nanoseconds())
	hs.count++
}

// WritePrometheus writes valid Prometheus text exposition v0.0.4 output.
func (m *Metrics) WritePrometheus(w io.Writer, version, env, storage string, dbUp bool) {
	m.mu.Lock()
	reqKeys := make([]reqKey, 0, len(m.requests))
	reqSnap := make(map[reqKey]uint64, len(m.requests))
	for k, v := range m.requests {
		reqKeys = append(reqKeys, k)
		reqSnap[k] = v
	}

	routes := make([]string, 0, len(m.hist))
	histSnap := make(map[string]histSeries, len(m.hist))
	for route, hs := range m.hist {
		routes = append(routes, route)
		cp := make([]uint64, len(hs.buckets))
		copy(cp, hs.buckets)
		histSnap[route] = histSeries{buckets: cp, sumNs: hs.sumNs, count: hs.count}
	}
	m.mu.Unlock()

	sort.Slice(reqKeys, func(i, j int) bool {
		if reqKeys[i].route != reqKeys[j].route {
			return reqKeys[i].route < reqKeys[j].route
		}
		if reqKeys[i].method != reqKeys[j].method {
			return reqKeys[i].method < reqKeys[j].method
		}
		return reqKeys[i].status < reqKeys[j].status
	})
	sort.Strings(routes)

	fmt.Fprintln(w, "# HELP app_build_info Build and runtime metadata for OpsBoard.")
	fmt.Fprintln(w, "# TYPE app_build_info gauge")
	fmt.Fprintf(w, "app_build_info{version=%q,environment=%q,storage=%q} 1\n", version, env, storage)

	dbVal := 0
	if dbUp {
		dbVal = 1
	}
	fmt.Fprintln(w, "# HELP app_db_up 1 if database backend ping succeeded, 0 otherwise.")
	fmt.Fprintln(w, "# TYPE app_db_up gauge")
	fmt.Fprintf(w, "app_db_up %d\n", dbVal)

	fmt.Fprintln(w, "# HELP app_http_in_flight_requests Current number of in-flight HTTP requests.")
	fmt.Fprintln(w, "# TYPE app_http_in_flight_requests gauge")
	fmt.Fprintf(w, "app_http_in_flight_requests %d\n", m.inFlight.Load())

	fmt.Fprintln(w, "# HELP app_items_created_total Total operational items created.")
	fmt.Fprintln(w, "# TYPE app_items_created_total counter")
	fmt.Fprintf(w, "app_items_created_total %d\n", m.itemsCreated.Load())

	fmt.Fprintln(w, "# HELP http_requests_total Total HTTP requests processed, partitioned by method, route, and status.")
	fmt.Fprintln(w, "# TYPE http_requests_total counter")
	for _, k := range reqKeys {
		fmt.Fprintf(w, "http_requests_total{method=%q,route=%q,status=%q} %d\n",
			k.method, k.route, strconv.Itoa(k.status), reqSnap[k])
	}

	fmt.Fprintln(w, "# HELP http_request_duration_seconds HTTP request latency distributions in seconds.")
	fmt.Fprintln(w, "# TYPE http_request_duration_seconds histogram")
	for _, route := range routes {
		hs := histSnap[route]
		var cum uint64
		for i, upper := range defaultBuckets {
			cum += hs.buckets[i]
			leStr := strconv.FormatFloat(upper, 'f', -1, 64)
			fmt.Fprintf(w, "http_request_duration_seconds_bucket{route=%q,le=%q} %d\n", route, leStr, cum)
		}
		cum += hs.buckets[len(defaultBuckets)]
		fmt.Fprintf(w, "http_request_duration_seconds_bucket{route=%q,le=\"+Inf\"} %d\n", route, cum)
		sumSec := float64(hs.sumNs) / 1e9
		fmt.Fprintf(w, "http_request_duration_seconds_sum{route=%q} %s\n", route, strconv.FormatFloat(sumSec, 'f', 6, 64))
		fmt.Fprintf(w, "http_request_duration_seconds_count{route=%q} %d\n", route, hs.count)
	}

	var mem runtime.MemStats
	runtime.ReadMemStats(&mem)

	fmt.Fprintln(w, "# HELP go_goroutines Number of goroutines that currently exist.")
	fmt.Fprintln(w, "# TYPE go_goroutines gauge")
	fmt.Fprintf(w, "go_goroutines %d\n", runtime.NumGoroutine())

	fmt.Fprintln(w, "# HELP go_memstats_alloc_bytes Number of bytes allocated and still in use.")
	fmt.Fprintln(w, "# TYPE go_memstats_alloc_bytes gauge")
	fmt.Fprintf(w, "go_memstats_alloc_bytes %d\n", mem.Alloc)

	fmt.Fprintln(w, "# HELP process_uptime_seconds Seconds since the server process started.")
	fmt.Fprintln(w, "# TYPE process_uptime_seconds gauge")
	fmt.Fprintf(w, "process_uptime_seconds %s\n", strconv.FormatFloat(time.Since(m.startedAt).Seconds(), 'f', 2, 64))
}
