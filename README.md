# renovate-server

[![coverage](https://raw.githubusercontent.com/USA-RedDragon/renovate-server/main/.github/badges/coverage.svg)](https://github.com/USA-RedDragon/renovate-server/actions)

Runs the [Renovate](https://github.com/renovatebot/renovate) CLI in Kubernetes Jobs for the repositories of a GitHub App, on a timer and when GitHub sends a webhook.

## Configuration

Configuration is read from `config.yaml` in the working directory (or the file passed with `--config`), environment variables, and command-line flags. Copy [config.example.yaml](config.example.yaml) to `config.yaml` to get started.

<!-- configulator:begin -->

| Key         | Type    | Default | Environment | Flag          | Description                                                           |
|-------------|---------|---------|-------------|---------------|-----------------------------------------------------------------------|
| `log-level` | string  | `info`  | `LOG_LEVEL` | `--log-level` | Logging level for the application. One of debug, info, warn, or error |
| `http.bind` | string  | `[::]`  | `HTTP_BIND` | `--http.bind` | Address to listen on. The default, [::], listens on all interfaces    |
| `http.port` | integer | `8080`  | `HTTP_PORT` | `--http.port` | Port to listen on                                                     |

<!-- configulator:end -->

## License

[MIT](LICENSE)