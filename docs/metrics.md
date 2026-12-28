# Monitor renod

Scrape `GET /metrics` on each server replica. The Kubernetes example uses port `8080`. Do not scrape a load-balanced Service address: successive scrapes can hit different replicas. Keep the endpoint private and label each installation separately.

Sum per-replica counters for rates. For queue depth, use the leader's snapshot; followers report zero. `renod_concurrency_limit` is reported by every replica, so use `max`, not `sum`, for the configured limit.

## Server metrics

Vector series can be absent until their first observation. renod does not use repository names, delivery IDs, or tokens as metric labels. The [metric definitions](../internal/metrics/metrics.go) are the reference for names, labels, and buckets. Histogram names below use the base name; Prometheus adds `_bucket`, `_sum`, and `_count` series.

| Metric | Type | Labels | What it measures |
| --- | --- | --- | --- |
| `renod_leader` | Gauge | None | `1` while this replica holds leadership. |
| `renod_jobs_queued`, `renod_jobs_running` | Gauge | None | Waiting and running work in the leader's last snapshot. Waiting excludes retries in cooldown. For Kubernetes, running includes unsuspended Jobs with pending Pods. |
| `renod_concurrency_limit` | Gauge | None | Configured concurrent run limit. |
| `renod_job_start_failures_total` | Counter | None | Failed attempts to start queued runs. |
| `renod_runs_started_total` | Counter | `trigger` | Confirmed starts by `schedule`, `webhook`, `manual`, or `retry`. A Kubernetes start means unsuspension, not that the Pod started. |
| `renod_runs_finished_total` | Counter | `result` | Recorded completions, `success` or `failure`. Credential cleanup may still be pending. |
| `renod_run_duration_seconds`, `renod_queue_wait_duration_seconds` | Histogram | None | Start to completion when both times are available, and queue entry to confirmed dispatch. For a delayed retry, queue wait starts when the cooldown ends. A webhook or manual request that promotes it starts that wait at promotion. |
| `renod_webhook_deliveries_total` | Counter | `event`, `result` | Authenticated deliveries, grouped by event and result. |
| `renod_webhook_signature_failures_total` | Counter | None | Deliveries with missing or incorrect authentication. |
| `renod_webhook_rejections_total` | Counter | `reason` | Requests rejected before decoding, excluding signature failures. |
| `renod_webhook_duration_seconds` | Histogram | None | Request handling time, including rejections. |
| `renod_sweeps_total`, `renod_sweep_duration_seconds` | Counter; histogram | `result` (counter only) | Sweep outcomes and elapsed time. A failed sweep can still queue some runs. |
| `renod_repositories` | Gauge | None | Repositories selected by the leader's last successful sweep in this term. |
| `renod_last_successful_sweep_timestamp_seconds` | Gauge | None | Last successful sweep time on this replica; zero before its first success. |
| `renod_credential_release_failures_total`, `renod_credential_releases_pending` | Counter; gauge | None | Failed cleanup attempts for completed runs, and the leader's backlog of those runs. |
| `renod_transient_credential_release_failures_total`, `renod_transient_credential_releases_pending` | Counter; gauge | None | Failed release attempts for credentials not retained in run state, and the leader's retry backlog. |
| `renod_vcs_api_requests_total` | Counter | `provider`, `outcome` | Forge API HTTP attempts. |
| `renod_github_rate_limit_remaining` | Gauge | `scope` | The server's last reported GitHub App quota (`scope="app"`), not worker or installation quotas. |
| `renod_kubernetes_api_requests_total` | Counter | `resource`, `verb`, `outcome` | Kubernetes API HTTP attempts. |
| `renod_kubernetes_client_throttle_duration_seconds` | Histogram | None | Waits in the Kubernetes client's request limiter. |

Go and process collectors report on the server process, not the workers. Available process metrics depend on the host OS. Monitor worker CPU, memory, and logs separately.

## Alert examples

These expressions assume the scrape label `job="renod"` identifies one installation. Set durations and thresholds for your workload.

- No leader or more than one leader: `(sum(renod_leader{job="renod"}) or vector(0)) != 1`. Check scrapes and leadership before replacing replicas.
- Waiting runs: `max(renod_jobs_queued{job="renod"}) > 0`. If sustained, check starts and occupied slots before raising concurrency.
- Start failures: `sum(increase(renod_job_start_failures_total{job="renod"}[10m])) > 0`. Check the server log for the runner or forge error.
- Failed cleanup: `sum(increase(renod_credential_release_failures_total{job="renod"}[10m])) > 0`. Check the cleanup backlog and provider reachability. Do not delete records to clear the alert.
- Rejected authentication: `sum(increase(renod_webhook_signature_failures_total{job="renod"}[10m])) > 0`. Check provider delivery settings and proxy headers.
