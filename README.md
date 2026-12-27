# renovate-server

[![coverage](https://raw.githubusercontent.com/USA-RedDragon/renovate-server/main/.github/badges/coverage.svg)](https://github.com/USA-RedDragon/renovate-server/actions)

Runs the [Renovate](https://github.com/renovatebot/renovate) CLI in Kubernetes Jobs for the repositories of a GitHub App, on a timer and when GitHub sends a webhook.

## Configuration

Configuration is read from `config.yaml` in the working directory (or the file passed with `--config`), environment variables, and command-line flags. Copy [config.example.yaml](config.example.yaml) to `config.yaml` to get started.

<!-- configulator:begin -->

| Key                     | Type           | Default                  | Environment             | Flag                      | Description                                                                                  |
|-------------------------|----------------|--------------------------|-------------------------|---------------------------|----------------------------------------------------------------------------------------------|
| `log-level`             | string         | `info`                   | `LOG_LEVEL`             | `--log-level`             | Logging level for the application. One of debug, info, warn, or error                        |
| `http.bind`             | string         | `[::]`                   | `HTTP_BIND`             | `--http.bind`             | Address to listen on. The default, [::], listens on all interfaces                           |
| `http.port`             | integer        | `8080`                   | `HTTP_PORT`             | `--http.port`             | Port to listen on                                                                            |
| `github.endpoint`       | string         | `https://api.github.com` | `GITHUB_ENDPOINT`       | `--github.endpoint`       | GitHub REST API URL                                                                          |
| `github.app-id`         | integer        |                          | `GITHUB_APP_ID`         | `--github.app-id`         | GitHub App ID (required)                                                                     |
| `github.private-key`    | string         |                          | `GITHUB_PRIVATE_KEY`    | `--github.private-key`    | GitHub App private key in PEM form (required) (secret)                                       |
| `github.webhook-secret` | string         |                          | `GITHUB_WEBHOOK_SECRET` | `--github.webhook-secret` | Secret that GitHub signs webhook deliveries with (required) (secret)                         |
| `repositories`          | list of string |                          | `REPOSITORIES`          | `--repositories`          | Globs of the repositories to run on, such as example-org/*. Matching ignores case (required) |
| `forks`                 | boolean        | `true`                   | `FORKS`                 | `--forks`                 | Run on repositories that are forks                                                           |
| `schedule.enabled`      | boolean        | `true`                   | `SCHEDULE_ENABLED`      | `--schedule.enabled`      | Queue every repository at startup and then once per interval                                 |
| `schedule.interval`     | string         | `15m`                    | `SCHEDULE_INTERVAL`     | `--schedule.interval`     | Time between sweeps                                                                          |
| `jobs.template`         | string         | `job.yaml`               | `JOBS_TEMPLATE`         | `--jobs.template`         | Path of the Kubernetes Job manifest that each run is made from                               |
| `jobs.concurrency`      | integer        | `2`                      | `JOBS_CONCURRENCY`      | `--jobs.concurrency`      | Number of Renovate Jobs that run at the same time                                            |
| `jobs.poll-interval`    | string         | `10s`                    | `JOBS_POLL_INTERVAL`    | `--jobs.poll-interval`    | Time between checks for finished Jobs                                                        |
| `kubernetes.namespace`  | string         |                          | `KUBERNETES_NAMESPACE`  | `--kubernetes.namespace`  | Namespace of the Jobs. Defaults to the namespace of the pod                                  |
| `kubernetes.kubeconfig` | string         |                          | `KUBERNETES_KUBECONFIG` | `--kubernetes.kubeconfig` | Path of a kubeconfig file. Defaults to the service account of the pod                        |

<!-- configulator:end -->

## License

[MIT](LICENSE)