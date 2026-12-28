// Package metrics holds the Prometheus metrics of renovate-server.
package metrics

import "github.com/prometheus/client_golang/prometheus"

// Metrics are the metrics of renovate-server.
type Metrics struct {
	RunsStarted                        *prometheus.CounterVec
	RunsFinished                       *prometheus.CounterVec
	Leader                             prometheus.Gauge
	Queued                             prometheus.Gauge
	Running                            prometheus.Gauge
	StartFailures                      prometheus.Counter
	Deliveries                         *prometheus.CounterVec
	SignatureFailures                  prometheus.Counter
	Sweeps                             *prometheus.CounterVec
	Repositories                       prometheus.Gauge
	RunDuration                        prometheus.Histogram
	QueueWaitDuration                  prometheus.Histogram
	ConcurrencyLimit                   prometheus.Gauge
	WebhookDuration                    prometheus.Histogram
	WebhookRejections                  *prometheus.CounterVec
	SweepDuration                      prometheus.Histogram
	LastSuccessfulSweep                prometheus.Gauge
	CredentialReleaseFailures          prometheus.Counter
	CredentialReleasesPending          prometheus.Gauge
	TransientCredentialReleaseFailures prometheus.Counter
	TransientCredentialReleasesPending prometheus.Gauge
	VCSAPIRequests                     *prometheus.CounterVec
	GitHubRateLimitRemaining           *prometheus.GaugeVec
	KubernetesAPIRequests              *prometheus.CounterVec
	KubernetesClientThrottleDuration   prometheus.Histogram
}

// New registers the metrics.
func New(reg prometheus.Registerer) *Metrics {
	const (
		namespace    = "renovate_server"
		resultLabel  = "result"
		outcomeLabel = "outcome"
	)
	counter := func(name, help string) prometheus.CounterOpts {
		return prometheus.CounterOpts{Namespace: namespace, Name: name, Help: help}
	}
	gauge := func(name, help string) prometheus.GaugeOpts {
		return prometheus.GaugeOpts{Namespace: namespace, Name: name, Help: help}
	}
	histogram := func(name, help string, buckets ...float64) prometheus.Histogram {
		return prometheus.NewHistogram(prometheus.HistogramOpts{Namespace: namespace, Name: name, Help: help, Buckets: buckets})
	}
	m := &Metrics{
		RunsStarted:                        prometheus.NewCounterVec(counter("runs_started_total", "Renovate Jobs started, by trigger."), []string{"trigger"}),
		RunsFinished:                       prometheus.NewCounterVec(counter("runs_finished_total", "Renovate Jobs finished, by result."), []string{resultLabel}),
		Leader:                             prometheus.NewGauge(gauge("leader", "Whether this replica is leading the queue and sweeps.")),
		Queued:                             prometheus.NewGauge(gauge("jobs_queued", "Renovate Jobs eligible by time and waiting to start in the leader's last queue snapshot; zero on followers.")),
		Running:                            prometheus.NewGauge(gauge("jobs_running", "Renovate Jobs running in the leader's last queue snapshot; zero on followers.")),
		StartFailures:                      prometheus.NewCounter(counter("job_start_failures_total", "Failed attempts to start a queued Job.")),
		Deliveries:                         prometheus.NewCounterVec(counter("webhook_deliveries_total", "Webhook deliveries with a valid signature, by event and result."), []string{"event", resultLabel}),
		SignatureFailures:                  prometheus.NewCounter(counter("webhook_signature_failures_total", "Webhook deliveries with a missing or wrong signature.")),
		Sweeps:                             prometheus.NewCounterVec(counter("sweeps_total", "Sweeps of all repositories, by result."), []string{resultLabel}),
		Repositories:                       prometheus.NewGauge(gauge("repositories", "Repositories selected by the last successful sweep of the leader's current term; zero on followers or before a success.")),
		RunDuration:                        histogram("run_duration_seconds", "Elapsed time from runner start to completion of a Renovate run, when both timestamps are available.", 10, 20, 40, 90, 240, 900, 3600),
		QueueWaitDuration:                  histogram("queue_wait_duration_seconds", "Elapsed time from queue entry or retry eligibility to confirmation that the run was dispatched.", 1, 10, 30, 120, 300, 600, 1200),
		ConcurrencyLimit:                   prometheus.NewGauge(gauge("concurrency_limit", "Configured maximum number of concurrent runs, on every replica.")),
		WebhookDuration:                    histogram("webhook_duration_seconds", "Time spent handling a webhook request, including rejected requests.", .001, .01, .05, .25, 1, 3, 7),
		WebhookRejections:                  prometheus.NewCounterVec(counter("webhook_rejections_total", "Webhook requests rejected before decoding the body, excluding invalid signatures."), []string{"reason"}),
		SweepDuration:                      histogram("sweep_duration_seconds", "Time spent listing repositories and queuing a sweep, including failed sweeps.", 1, 5, 15, 60, 180, 600),
		LastSuccessfulSweep:                prometheus.NewGauge(gauge("last_successful_sweep_timestamp_seconds", "Unix timestamp of this replica's last successful sweep, or zero before its first success.")),
		CredentialReleaseFailures:          prometheus.NewCounter(counter("credential_release_failures_total", "Failed attempts to clean up credentials of completed runs.")),
		CredentialReleasesPending:          prometheus.NewGauge(gauge("credential_releases_pending", "Completed runs awaiting credential cleanup retry in the leader's last queue snapshot; zero on followers.")),
		TransientCredentialReleaseFailures: prometheus.NewCounter(counter("transient_credential_release_failures_total", "Failed attempts to release credentials not retained in durable run state.")),
		TransientCredentialReleasesPending: prometheus.NewGauge(gauge("transient_credential_releases_pending", "Distinct transient credentials awaiting release in the leader's shared retry snapshot or unsaved locally; zero on followers.")),
		VCSAPIRequests:                     prometheus.NewCounterVec(counter("vcs_api_requests_total", "Version control API HTTP attempts by provider and outcome."), []string{"provider", outcomeLabel}),
		GitHubRateLimitRemaining:           prometheus.NewGaugeVec(gauge("github_rate_limit_remaining", "Requests remaining in the server GitHub App quota last reported by GitHub."), []string{"scope"}),
		KubernetesAPIRequests:              prometheus.NewCounterVec(counter("kubernetes_api_requests_total", "Kubernetes API HTTP attempts by resource, verb and outcome."), []string{"resource", "verb", outcomeLabel}),
		KubernetesClientThrottleDuration:   histogram("kubernetes_client_throttle_duration_seconds", "Time spent in the Kubernetes client-side rate limiter, including immediate and canceled waits.", .001, .01, .05, .2, 1, 5),
	}
	m.RunsFinished.WithLabelValues("success")
	m.RunsFinished.WithLabelValues("failure")
	reg.MustRegister(m.Leader, m.RunsStarted, m.RunsFinished, m.Queued, m.Running, m.StartFailures,
		m.Deliveries, m.SignatureFailures, m.Sweeps, m.Repositories,
		m.RunDuration, m.QueueWaitDuration, m.ConcurrencyLimit, m.WebhookDuration, m.WebhookRejections,
		m.SweepDuration, m.LastSuccessfulSweep, m.CredentialReleaseFailures, m.CredentialReleasesPending,
		m.TransientCredentialReleaseFailures, m.TransientCredentialReleasesPending,
		m.VCSAPIRequests, m.GitHubRateLimitRemaining, m.KubernetesAPIRequests, m.KubernetesClientThrottleDuration)
	return m
}

// ObserveVCSRequest records a provider API request outcome.
func (m *Metrics) ObserveVCSRequest(provider, outcome string) {
	m.VCSAPIRequests.WithLabelValues(provider, outcome).Inc()
}

// ObserveGitHubAppQuota records the server's App-authenticated quota, not worker or installation quotas.
func (m *Metrics) ObserveGitHubAppQuota(remaining uint64) {
	m.GitHubRateLimitRemaining.WithLabelValues("app").Set(float64(remaining))
}

// RecordTransientCredentialReleaseFailure counts a failed release of an unused credential.
func (m *Metrics) RecordTransientCredentialReleaseFailure() {
	m.TransientCredentialReleaseFailures.Inc()
}

// SetTransientCredentialReleasesPending records the leader's deduplicated retry backlog.
func (m *Metrics) SetTransientCredentialReleasesPending(count int) {
	m.TransientCredentialReleasesPending.Set(float64(count))
}
