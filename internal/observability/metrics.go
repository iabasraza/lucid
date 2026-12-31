// Package observability configures official Prometheus metrics and OpenTelemetry
// distributed tracing for the lucid coordinator.
package observability

import (
	"net/http"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/collectors"
	"github.com/prometheus/client_golang/prometheus/promhttp"

	"github.com/iabasraza/lucid/internal/broker"
)

// Metrics owns an isolated Prometheus Registry exposing broker counters/gauges,
// HTTP latency histograms, and Go runtime metrics.
type Metrics struct {
	Registry     *prometheus.Registry
	HTTPDuration *prometheus.HistogramVec
}

// NewMetrics constructs a Prometheus Registry wired to live Broker stats.
func NewMetrics(b *broker.Broker) *Metrics {
	reg := prometheus.NewRegistry()
	reg.MustRegister(
		collectors.NewGoCollector(),
		collectors.NewProcessCollector(collectors.ProcessCollectorOpts{}),
	)
	if b != nil {
		reg.MustRegister(&brokerCollector{broker: b})
	}

	httpDuration := prometheus.NewHistogramVec(
		prometheus.HistogramOpts{
			Name:    "lucid_http_request_duration_seconds",
			Help:    "HTTP request latency distribution for the coordinator API.",
			Buckets: prometheus.DefBuckets,
		},
		[]string{"method", "route", "status"},
	)
	reg.MustRegister(httpDuration)

	return &Metrics{
		Registry:     reg,
		HTTPDuration: httpDuration,
	}
}

// Handler returns the standard Prometheus scrape HTTP handler.
func (m *Metrics) Handler() http.Handler {
	return promhttp.HandlerFor(m.Registry, promhttp.HandlerOpts{})
}

type brokerCollector struct {
	broker *broker.Broker
}

var (
	descRunsTotal = prometheus.NewDesc(
		"lucid_runs_total",
		"Total number of pipeline runs submitted.",
		nil, nil,
	)
	descRunsActive = prometheus.NewDesc(
		"lucid_runs_active",
		"Number of currently pending or running pipeline runs.",
		nil, nil,
	)
	descJobsQueued = prometheus.NewDesc(
		"lucid_jobs_queued",
		"Number of jobs currently waiting in the dispatch queue.",
		nil, nil,
	)
	descJobsLeased = prometheus.NewDesc(
		"lucid_jobs_leased",
		"Number of jobs currently leased to worker agents.",
		nil, nil,
	)
	descJobsSucceeded = prometheus.NewDesc(
		"lucid_jobs_succeeded_total",
		"Total number of jobs completed successfully.",
		nil, nil,
	)
	descJobsFailed = prometheus.NewDesc(
		"lucid_jobs_failed_total",
		"Total number of jobs that ended in failure or timeout.",
		nil, nil,
	)
	descLeasesRequeued = prometheus.NewDesc(
		"lucid_leases_requeued_total",
		"Total number of expired worker leases re-queued for retry.",
		nil, nil,
	)
	descWorkersSeen = prometheus.NewDesc(
		"lucid_workers_seen",
		"Number of distinct worker agents observed by the coordinator.",
		nil, nil,
	)
	descLogEventsTotal = prometheus.NewDesc(
		"lucid_log_events_total",
		"Total number of streamed log events emitted across all runs.",
		nil, nil,
	)
)

func (c *brokerCollector) Describe(ch chan<- *prometheus.Desc) {
	ch <- descRunsTotal
	ch <- descRunsActive
	ch <- descJobsQueued
	ch <- descJobsLeased
	ch <- descJobsSucceeded
	ch <- descJobsFailed
	ch <- descLeasesRequeued
	ch <- descWorkersSeen
	ch <- descLogEventsTotal
}

func (c *brokerCollector) Collect(ch chan<- prometheus.Metric) {
	st := c.broker.Stats()
	ch <- prometheus.MustNewConstMetric(descRunsTotal, prometheus.CounterValue, float64(st.RunsTotal))
	ch <- prometheus.MustNewConstMetric(descRunsActive, prometheus.GaugeValue, float64(st.RunsActive))
	ch <- prometheus.MustNewConstMetric(descJobsQueued, prometheus.GaugeValue, float64(st.JobsQueued))
	ch <- prometheus.MustNewConstMetric(descJobsLeased, prometheus.GaugeValue, float64(st.JobsLeased))
	ch <- prometheus.MustNewConstMetric(descJobsSucceeded, prometheus.CounterValue, float64(st.JobsSucceeded))
	ch <- prometheus.MustNewConstMetric(descJobsFailed, prometheus.CounterValue, float64(st.JobsFailed))
	ch <- prometheus.MustNewConstMetric(descLeasesRequeued, prometheus.CounterValue, float64(st.LeasesRequeued))
	ch <- prometheus.MustNewConstMetric(descWorkersSeen, prometheus.GaugeValue, float64(st.WorkersSeen))
	ch <- prometheus.MustNewConstMetric(descLogEventsTotal, prometheus.CounterValue, float64(st.LogEventsTotal))
}
