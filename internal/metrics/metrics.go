// Package metrics defines the gateway's Prometheus metrics.
package metrics

import (
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/collectors"

	"github.com/dimaland1/switchyard/internal/backend"
)

// Metrics holds every collector, registered on its own registry so that
// several gateways can coexist in one process (tests).
type Metrics struct {
	Registry *prometheus.Registry

	Requests       *prometheus.CounterVec
	Duration       *prometheus.HistogramVec
	TTFT           *prometheus.HistogramVec
	Tokens         *prometheus.CounterVec
	Fallbacks      *prometheus.CounterVec
	UpstreamErrors *prometheus.CounterVec
	Cache          *prometheus.CounterVec
	Rejected       *prometheus.CounterVec
}

// New creates the metrics and gauges that read backend state directly.
func New(backends []*backend.Backend) *Metrics {
	m := &Metrics{
		Registry: prometheus.NewRegistry(),
		Requests: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "switchyard_requests_total",
			Help: "Chat completion requests by public model, backend that answered and HTTP status.",
		}, []string{"model", "backend", "status"}),
		Duration: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Name:    "switchyard_request_duration_seconds",
			Help:    "Time from request received to response complete.",
			Buckets: []float64{.005, .01, .025, .05, .1, .25, .5, 1, 2.5, 5, 10, 30, 60, 120, 300},
		}, []string{"model", "stream"}),
		TTFT: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Name:    "switchyard_time_to_first_token_seconds",
			Help:    "Time from the upstream call to the first chunk (streams) or the full body.",
			Buckets: []float64{.005, .01, .025, .05, .1, .25, .5, 1, 2.5, 5, 10, 30, 60, 120},
		}, []string{"model", "backend"}),
		Tokens: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "switchyard_tokens_total",
			Help: "Tokens reported by backends, by kind (prompt or completion).",
		}, []string{"model", "backend", "kind"}),
		Fallbacks: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "switchyard_fallbacks_total",
			Help: "Requests that moved on to another target after a failure or a busy backend.",
		}, []string{"model"}),
		UpstreamErrors: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "switchyard_upstream_errors_total",
			Help: "Failed backend attempts by kind (connect, timeout, status, busy, stream).",
		}, []string{"backend", "kind"}),
		Cache: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "switchyard_cache_requests_total",
			Help: "Response cache lookups by result (hit, miss, bypass).",
		}, []string{"result"}),
		Rejected: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "switchyard_rejected_total",
			Help: "Requests refused by the gateway itself, by reason (auth, rate_limit, quota).",
		}, []string{"reason"}),
	}
	m.Registry.MustRegister(m.Requests, m.Duration, m.TTFT, m.Tokens, m.Fallbacks, m.UpstreamErrors, m.Cache, m.Rejected,
		collectors.NewGoCollector(), collectors.NewProcessCollector(collectors.ProcessCollectorOpts{}))

	for _, b := range backends {
		labels := prometheus.Labels{"backend": b.Name()}
		m.Registry.MustRegister(
			prometheus.NewGaugeFunc(prometheus.GaugeOpts{
				Name: "switchyard_backend_up", Help: "1 when the backend is considered healthy.", ConstLabels: labels,
			}, func() float64 {
				if b.Healthy() {
					return 1
				}
				return 0
			}),
			prometheus.NewGaugeFunc(prometheus.GaugeOpts{
				Name: "switchyard_backend_in_flight", Help: "Requests currently sent to the backend.", ConstLabels: labels,
			}, func() float64 { return float64(b.InFlight()) }),
		)
	}
	return m
}

// UsageWriterStats is what the usage writer exposes.
type UsageWriterStats interface {
	QueueLen() int
	Dropped() int64
	Written() int64
	FlushErrors() int64
}

// RegisterUsageWriter exports the usage writer's counters.
func (m *Metrics) RegisterUsageWriter(w UsageWriterStats) {
	m.Registry.MustRegister(
		prometheus.NewGaugeFunc(prometheus.GaugeOpts{
			Name: "switchyard_usage_queue_length", Help: "Usage records waiting to be written.",
		}, func() float64 { return float64(w.QueueLen()) }),
		prometheus.NewCounterFunc(prometheus.CounterOpts{
			Name: "switchyard_usage_written_total", Help: "Usage records written to the database.",
		}, func() float64 { return float64(w.Written()) }),
		prometheus.NewCounterFunc(prometheus.CounterOpts{
			Name: "switchyard_usage_dropped_total", Help: "Usage records lost because the queue was full or at shutdown.",
		}, func() float64 { return float64(w.Dropped()) }),
		prometheus.NewCounterFunc(prometheus.CounterOpts{
			Name: "switchyard_usage_flush_errors_total", Help: "Failed attempts to write a batch of usage records.",
		}, func() float64 { return float64(w.FlushErrors()) }),
	)
}

// RelayStats is what the outbox relay exposes.
type RelayStats interface {
	Published() int64
	Failures() int64
	Backlog() int64
}

// RegisterRelay exports the outbox relay's counters.
func (m *Metrics) RegisterRelay(r RelayStats) {
	m.Registry.MustRegister(
		prometheus.NewCounterFunc(prometheus.CounterOpts{
			Name: "switchyard_outbox_published_total", Help: "Outbox events published to JetStream.",
		}, func() float64 { return float64(r.Published()) }),
		prometheus.NewCounterFunc(prometheus.CounterOpts{
			Name: "switchyard_outbox_failures_total", Help: "Failed relay rounds (NATS or database unavailable).",
		}, func() float64 { return float64(r.Failures()) }),
		prometheus.NewGaugeFunc(prometheus.GaugeOpts{
			Name: "switchyard_outbox_backlog", Help: "Outbox events not yet published.",
		}, func() float64 { return float64(r.Backlog()) }),
	)
}
