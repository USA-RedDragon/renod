// Package metrics holds the Prometheus metrics of renovate-server.
package metrics

import "github.com/prometheus/client_golang/prometheus"

// Metrics are the metrics of renovate-server.
type Metrics struct {
	RunsStarted       *prometheus.CounterVec
	RunsFinished      *prometheus.CounterVec
	Leader            prometheus.Gauge
	Queued            prometheus.Gauge
	Running           prometheus.Gauge
	StartFailures     prometheus.Counter
	Deliveries        *prometheus.CounterVec
	SignatureFailures prometheus.Counter
	Sweeps            *prometheus.CounterVec
	Repositories      prometheus.Gauge
}

// New registers the metrics.
func New(reg prometheus.Registerer) *Metrics {
	const (
		namespace   = "renovate_server"
		resultLabel = "result"
	)
	counter := func(name, help string) prometheus.CounterOpts {
		return prometheus.CounterOpts{Namespace: namespace, Name: name, Help: help}
	}
	gauge := func(name, help string) prometheus.GaugeOpts {
		return prometheus.GaugeOpts{Namespace: namespace, Name: name, Help: help}
	}
	m := &Metrics{
		RunsStarted:       prometheus.NewCounterVec(counter("runs_started_total", "Renovate Jobs started, by trigger."), []string{"trigger"}),
		RunsFinished:      prometheus.NewCounterVec(counter("runs_finished_total", "Renovate Jobs finished, by result."), []string{resultLabel}),
		Leader:            prometheus.NewGauge(gauge("leader", "Whether this replica is leading the queue and sweeps.")),
		Queued:            prometheus.NewGauge(gauge("jobs_queued", "Renovate Jobs waiting to start.")),
		Running:           prometheus.NewGauge(gauge("jobs_running", "Renovate Jobs running.")),
		StartFailures:     prometheus.NewCounter(counter("job_start_failures_total", "Failed attempts to start a queued Job.")),
		Deliveries:        prometheus.NewCounterVec(counter("webhook_deliveries_total", "Webhook deliveries with a valid signature, by event and result."), []string{"event", resultLabel}),
		SignatureFailures: prometheus.NewCounter(counter("webhook_signature_failures_total", "Webhook deliveries with a missing or wrong signature.")),
		Sweeps:            prometheus.NewCounterVec(counter("sweeps_total", "Sweeps of all repositories, by result."), []string{resultLabel}),
		Repositories:      prometheus.NewGauge(gauge("repositories", "Repositories selected by the last sweep.")),
	}
	reg.MustRegister(m.Leader, m.RunsStarted, m.RunsFinished, m.Queued, m.Running, m.StartFailures,
		m.Deliveries, m.SignatureFailures, m.Sweeps, m.Repositories)
	return m
}
