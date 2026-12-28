# renod

[![coverage](https://raw.githubusercontent.com/USA-RedDragon/renod/main/.github/badges/coverage.svg)](https://github.com/USA-RedDragon/renod/actions)

renod runs [Renovate](https://github.com/renovatebot/renovate) one repository at a time per worker. It queues runs from webhooks, scheduled sweeps, and manual requests. It supports GitHub Apps, Gitea, Forgejo, and GitLab. You supply the Renovate config that decides which dependency updates to make.

## Quick start

1. Pick one test repository and [set up your provider](docs/webhooks.md).
2. [Deploy on Kubernetes](docs/install.md), or [choose a runner](docs/runners.md) for a single host. Use the local runner only for trusted repositories and tools.
3. Queue one dry run and read its worker log. Then enable writes and configure the triggers you want.

## How runs are queued

Kubernetes is the default runner. A waiting run is a suspended Job. The Docker and local runners use a private directory on the server's host instead. No runner needs a database.

Each repository can have at most one waiting run and one running run. A manual request or webhook during an active run can record one follow-up. Manual runs and webhooks take priority over sweeps. Within each priority, older requests go first. Only the leader starts runs, up to the configured concurrency limit.

GitHub workers receive repository-scoped App installation tokens. Gitea, Forgejo, and GitLab workers receive copies of a shared bot token. Use a separate account and installation for each group of repositories that can trust each other.

## Guides

- [Install on Kubernetes](docs/install.md): manifests, credentials, and the first dry run.
- [Set up providers and webhooks](docs/webhooks.md): GitHub, Gitea, Forgejo, and [GitLab](docs/gitlab.md).
- [Choose a runner](docs/runners.md): Kubernetes, Docker or rootless Podman, and local processes.
- [Configure a Kubernetes Job](docs/job-template.md): worker image, template fields, and Job history.
- [Operate renod](docs/operations.md): queue runs, read logs, and roll out changes.
- [Monitor renod](docs/metrics.md): scrape metrics and set alerts.
- [Limit access](docs/security.md): protect credentials and restrict worker egress.
- [Troubleshoot a run](docs/troubleshooting.md): readiness, deliveries, and worker failures.

## Configuration

Copy [config.example.yaml](config.example.yaml) to `config.yaml` or pass a path with `--config`. Environment variables override the file and command-line flags override both. Keep secrets out of files you commit and out of command-line arguments.

<!-- configulator:begin -->

| Key                        | Type           | Default                  | Environment                | Flag                         | Description                                                                                                                                |
|----------------------------|----------------|--------------------------|----------------------------|------------------------------|--------------------------------------------------------------------------------------------------------------------------------------------|
| `log-level`                | string         | `info`                   | `LOG_LEVEL`                | `--log-level`                | Logging level for the application. One of debug, info, warn, or error                                                                      |
| `http.bind`                | string         | `[::]`                   | `HTTP_BIND`                | `--http.bind`                | Address to listen on. The default, [::], listens on all interfaces                                                                         |
| `http.port`                | integer        | `8080`                   | `HTTP_PORT`                | `--http.port`                | Port to listen on (1-65535)                                                                                                                |
| `provider`                 | string         | `github`                 | `PROVIDER`                 | `--provider`                 | Version control provider: github, gitea, forgejo or gitlab                                                                                 |
| `forgejo.endpoint`         | string         |                          | `FORGEJO_ENDPOINT`         | `--forgejo.endpoint`         | HTTPS instance root, including any subpath, without /api/v1 (required when selected)                                                       |
| `forgejo.token`            | string         |                          | `FORGEJO_TOKEN`            | `--forgejo.token`            | Dedicated bot access token (required when selected) (secret)                                                                               |
| `forgejo.webhook-secret`   | string         |                          | `FORGEJO_WEBHOOK_SECRET`   | `--forgejo.webhook-secret`   | Native JSON webhook signing secret (required when selected) (secret)                                                                       |
| `forgejo.ca-file`          | string         |                          | `FORGEJO_CA_FILE`          | `--forgejo.ca-file`          | Optional path to a PEM CA bundle for the server's API requests                                                                             |
| `gitea.endpoint`           | string         |                          | `GITEA_ENDPOINT`           | `--gitea.endpoint`           | HTTPS instance root, including any subpath, without /api/v1 (required when selected)                                                       |
| `gitea.token`              | string         |                          | `GITEA_TOKEN`              | `--gitea.token`              | Dedicated bot access token (required when selected) (secret)                                                                               |
| `gitea.webhook-secret`     | string         |                          | `GITEA_WEBHOOK_SECRET`     | `--gitea.webhook-secret`     | Native JSON webhook signing secret (required when selected) (secret)                                                                       |
| `gitea.ca-file`            | string         |                          | `GITEA_CA_FILE`            | `--gitea.ca-file`            | Optional path to a PEM CA bundle for the server's API requests                                                                             |
| `github.endpoint`          | string         | `https://api.github.com` | `GITHUB_ENDPOINT`          | `--github.endpoint`          | Absolute HTTP(S) GitHub REST API URL without credentials, query or fragment                                                                |
| `github.app-id`            | integer        |                          | `GITHUB_APP_ID`            | `--github.app-id`            | GitHub App ID (required for github)                                                                                                        |
| `github.private-key`       | string         |                          | `GITHUB_PRIVATE_KEY`       | `--github.private-key`       | GitHub App private key in PEM form (required for github) (secret)                                                                          |
| `github.webhook-secret`    | string         |                          | `GITHUB_WEBHOOK_SECRET`    | `--github.webhook-secret`    | Secret that GitHub signs webhook deliveries with (required for github) (secret)                                                            |
| `github.ignore-bots`       | boolean        | `false`                  | `GITHUB_IGNORE_BOTS`       | `--github.ignore-bots`       | Ignore issue and pull request webhook events sent by other bots                                                                            |
| `gitlab.endpoint`          | string         |                          | `GITLAB_ENDPOINT`          | `--gitlab.endpoint`          | HTTPS GitLab API v4 root, including any instance subpath (required for gitlab)                                                             |
| `gitlab.token`             | string         |                          | `GITLAB_TOKEN`             | `--gitlab.token`             | Dedicated GitLab worker token with Developer role and api scope (required for gitlab) (secret)                                             |
| `gitlab.webhook-mode`      | string         | `signing`                | `GITLAB_WEBHOOK_MODE`      | `--gitlab.webhook-mode`      | GitLab webhook authentication: signing, token (legacy), or disabled                                                                        |
| `gitlab.webhook-secret`    | string         |                          | `GITLAB_WEBHOOK_SECRET`    | `--gitlab.webhook-secret`    | GitLab signing token or legacy secret matching webhook-mode (required unless disabled) (secret)                                            |
| `gitlab.ca-file`           | string         |                          | `GITLAB_CA_FILE`           | `--gitlab.ca-file`           | Optional PEM CA bundle for the server's GitLab API requests                                                                                |
| `repositories`             | list of string |                          | `REPOSITORIES`             | `--repositories`             | At least one repository glob, such as example-org/*. Matching ignores case (required)                                                      |
| `forks`                    | boolean        | `true`                   | `FORKS`                    | `--forks`                    | Run on repositories that are forks                                                                                                         |
| `schedule.enabled`         | boolean        | `true`                   | `SCHEDULE_ENABLED`         | `--schedule.enabled`         | Queue every repository at startup and then once per interval                                                                               |
| `schedule.interval`        | string         | `1h`                     | `SCHEDULE_INTERVAL`        | `--schedule.interval`        | Time between sweeps                                                                                                                        |
| `jobs.runner`              | string         | `kubernetes`             | `JOBS_RUNNER`              | `--jobs.runner`              | Execution backend: kubernetes, docker or local (trusted repositories only)                                                                 |
| `jobs.docker.socket`       | string         | `/var/run/docker.sock`   | `JOBS_DOCKER_SOCKET`       | `--jobs.docker.socket`       | Absolute path to the local Docker Engine Unix socket                                                                                       |
| `jobs.docker.image`        | string         |                          | `JOBS_DOCKER_IMAGE`        | `--jobs.docker.image`        | Preloaded worker image: registry/path@sha256:digest or full local sha256:ID. Never pulled                                                  |
| `jobs.docker.network`      | string         |                          | `JOBS_DOCKER_NETWORK`      | `--jobs.docker.network`      | Name of a precreated, dedicated worker network                                                                                             |
| `jobs.docker.memory`       | string         | `12Gi`                   | `JOBS_DOCKER_MEMORY`       | `--jobs.docker.memory`       | Container memory limit in whole Mi or Gi                                                                                                   |
| `jobs.docker.tmp-size`     | string         | `2Gi`                    | `JOBS_DOCKER_TMP_SIZE`     | `--jobs.docker.tmp-size`     | Worker tmpfs limit in whole Mi or Gi, below the memory limit                                                                               |
| `jobs.docker.cpu-millis`   | integer        | `0`                      | `JOBS_DOCKER_CPU_MILLIS`   | `--jobs.docker.cpu-millis`   | CPU quota in thousandths of a core (0 sets no quota)                                                                                       |
| `jobs.docker.pids-limit`   | integer        | `0`                      | `JOBS_DOCKER_PIDS_LIMIT`   | `--jobs.docker.pids-limit`   | Process limit (0 uses the engine default)                                                                                                  |
| `jobs.state-dir`           | string         |                          | `JOBS_STATE_DIR`           | `--jobs.state-dir`           | Local and Docker: absolute path to a private persistent queue directory on this host                                                       |
| `jobs.deadline`            | string         |                          | `JOBS_DEADLINE`            | `--jobs.deadline`            | Local and Docker: positive run deadline up to the platform token lifetime (default one hour)                                               |
| `jobs.retention`           | string         | `0s`                     | `JOBS_RETENTION`           | `--jobs.retention`           | Local and Docker: keep settled runs and worker logs for this long after completion                                                         |
| `jobs.command`             | list of string | `renovate`               | `JOBS_COMMAND`             | `--jobs.command`             | Local and Docker: renovate or an absolute executable, followed by literal arguments                                                        |
| `jobs.env`                 | map of string  |                          | —                          | —                            | Local and Docker, file only: nonsecret LOG_LEVEL, LOG_FORMAT, RENOVATE_DRY_RUN or RENOVATE_BINARY_SOURCE literals                          |
| `jobs.worker-config`       | string         |                          | `JOBS_WORKER_CONFIG`       | `--jobs.worker-config`       | Local and Docker: absolute path to a trusted standalone Renovate configuration, not the server configuration                               |
| `jobs.retry-on-rate-limit` | boolean        | `false`                  | `JOBS_RETRY_ON_RATE_LIMIT` | `--jobs.retry-on-rate-limit` | Local and Docker: retry runs when Renovate reports a rate limit. For Kubernetes, use the renod/retry-on-rate-limit Job template annotation |
| `jobs.template`            | string         | `job.yaml`               | `JOBS_TEMPLATE`            | `--jobs.template`            | Path of the Kubernetes Job manifest that each run is made from                                                                             |
| `jobs.concurrency`         | integer        | `2`                      | `JOBS_CONCURRENCY`         | `--jobs.concurrency`         | Number of Renovate Jobs that run at the same time                                                                                          |
| `kubernetes.namespace`     | string         |                          | `KUBERNETES_NAMESPACE`     | `--kubernetes.namespace`     | Namespace of the Jobs. Defaults to the namespace of the pod                                                                                |
| `kubernetes.kubeconfig`    | string         |                          | `KUBERNETES_KUBECONFIG`    | `--kubernetes.kubeconfig`    | Path of a kubeconfig file. Defaults to the service account of the pod                                                                      |

<!-- configulator:end -->

## License

[MIT](LICENSE)
