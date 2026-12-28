# renovate-server

[![coverage](https://raw.githubusercontent.com/USA-RedDragon/renovate-server/main/.github/badges/coverage.svg)](https://github.com/USA-RedDragon/renovate-server/actions)

Runs the [Renovate](https://github.com/renovatebot/renovate) CLI for GitHub Apps (default), Gitea, Forgejo or GitLab on a timer, by webhook or on demand. Kubernetes Jobs are the default. On one Linux host, use the [Docker runner](#docker-runner) for container workers. For development and demos with trusted repositories, use the [local runner](#local-runner).

## How it works

In Kubernetes each run is a Job made from a manifest you supply. A waiting run is a suspended Job, so the Kubernetes API holds the whole queue. The local and Docker runners use files instead. No runner needs a database.

- A repository has at most one waiting Job and one running Job. A webhook or manual request that arrives during a run queues another run after it.
- Webhook and manual runs start before scheduled ones. Otherwise the oldest starts first.
- On GitHub, each Job gets a repository-scoped token that the server revokes when the Job finishes. On Gitea, Forgejo and GitLab, each Job gets a copy of a shared token that is never revoked by the server. In all cases, the server deletes the per-Job Kubernetes Secret or private credential file at cleanup.

The leader watches for changes to managed Jobs, including runs queued by another replica or the `run` command. Each change wakes the queue. The leader reads the current Jobs from Kubernetes before deciding what to start or settle. Failed starts are retried after one minute. A check after five quiet minutes catches missed changes without repeatedly listing Jobs while the queue is idle.

## Rolling updates

Run two replicas behind a Service. Use a Deployment with `strategy.type: RollingUpdate`, `maxUnavailable: 0`, `maxSurge: 1` and `terminationGracePeriodSeconds: 45` on the pod. Probe `/healthz` for liveness and `/readyz` for readiness.

Every replica accepts webhooks. Only the holder of the `renovate-server` Lease in the Jobs namespace starts and settles Jobs and runs scheduled sweeps. The server creates the Lease automatically. `renovate_server_leader` is 1 on the leader; other replicas report zero for the leader, queued and running gauges. On loss of leadership the replica stops its workers and rejoins the election without interrupting webhooks.

On SIGTERM the pod fails readiness, keeps serving for five seconds while routes change, then allows ten seconds for open requests to finish. No `preStop` hook is needed. In parallel, the leader stops both workers before releasing the Lease. After a crash, a standby waits for the last advertised Lease duration (six seconds) and its next election retry. A restarted server container can reclaim its own Lease immediately if `POD_UID` is set from `metadata.uid` through the downward API. Set it only on a single server container running one server process per Pod. Without it, each process uses a random identity.

A second Lease, `renovate-server-start`, records the one Job whose start may still be in flight. Before reusing its slot, the server checks whether that Job started or changes its resource version so that a delayed start cannot succeed. Leave both Leases in place while replicas are running.

## Gitea and Forgejo

Choose the native provider for the instance. For Forgejo use `provider: forgejo`, the `forgejo` config section and the `FORGEJO_` environment prefix in place of `GITEA_`. A repository-selected Forgejo token cannot do the authenticated `/user` lookup; limit access through account memberships instead. Use a unique signing secret for each instance: Forgejo also sends Gitea compatibility headers.

For Gitea set `provider: gitea`, `gitea.endpoint` to the HTTPS instance root (for example `https://git.example.com/`, not `/api/v1`), and `repositories` to an explicit list of allowed names or globs such as `example-org/*`. The endpoint must match the published HTTPS clone URLs. Set `GITEA_TOKEN` and `GITEA_WEBHOOK_SECRET` from separate secrets. For a private CA, point `gitea.ca-file` at a PEM bundle. This affects only the server. Mount trust roots independently in the worker and configure Node (`NODE_EXTRA_CA_CERTS`) and Git (`GIT_SSL_CAINFO`) there.

Use a dedicated non-admin account with write access only to the intended repositories. Grant `read:user`, `read:organization`, `write:repository` and `write:issue`. Enable issues for the dashboard. Each worker gets the **same token** and can access everything that account can access, not just the repository being processed. The allowlist limits scheduling, not token permissions. Separate mutually untrusted repositories into different accounts and deployments. The server deletes each Job’s token Secret but never revokes this token. Rotate by rolling out a new token for the same account, waiting for old Jobs to finish and revoking the old token at the forge.

Configure a native JSON webhook at `POST /webhook` with the signing secret and select pushes, issues and pull requests. A changed default-branch push, a body edit to an issue opened by the bot, or a body edit or closure of a `renovate/` pull request queues a run. The bot’s own edits and closures are ignored by numeric sender ID; other bots count. The handler budgets four seconds for delivery. Failed deliveries are not automatically retried: keep the hourly sweep enabled to catch missed work and new grants. The server checks current write access, repository state and the allowlist before starting, including for manual requests.

## GitLab

For GitLab, see [GitLab setup](docs/gitlab.md).

## GitHub webhooks

Point the GitHub App at `POST /webhook` and set `github.webhook-secret` to its webhook secret. A delivery without a valid `X-Hub-Signature-256` gets a 401. These events queue a run:

| Event | When |
| --- | --- |
| `push` | To the default branch |
| `issues` | Someone other than this GitHub App edits the body of an issue opened by this App, such as checking a box in the Dependency Dashboard |
| `pull_request` | Someone other than this GitHub App closes a pull request of a `renovate/` branch or edits its body |
| `installation` | The App is installed |
| `installation_repositories` | Repositories are added to the App |

The server always ignores `issues` and `pull_request` events sent by its own GitHub App so Renovate cannot trigger itself. Other bots can trigger runs by default. Set `github.ignore-bots` to `true` to ignore those bots for these two events too. This setting does not affect pushes, installation events, or which issue authors qualify.

The server looks up its App’s bot account on the first qualifying delivery. If GitHub is unavailable before that lookup succeeds, qualifying issue and pull request deliveries get a 503 without queuing a run; the next qualifying delivery tries again. Pushes and installation events do not depend on this lookup.

If Renovate adopts a dashboard opened by someone else with `ignorePrAuthor`, edits to that issue do not trigger a run.

## Job template

`jobs.template` is the path of a Job manifest with a container named `renovate`. [job.example.yaml](job.example.yaml) is a starting point. It reads Renovate's own configuration from a ConfigMap named `renovate-config`.

The pinned full image runs as UID `12021` with group `0` and a read-only root filesystem. Keep the writable `/tmp` `emptyDir`: Renovate stores checkouts and its cache under `/tmp/renovate`, and the image redirects Go, npm and Cargo caches into `/tmp/containerbase/cache`. `fsGroup: 0` lets Renovate write to the volume without running as root. With `RENOVATE_BINARY_SOURCE=global`, Renovate uses the tools already in the image instead of installing them at runtime.

The server sets the name, `suspend` and these variables of the `renovate` container:

- `RENOVATE_PLATFORM`
- `RENOVATE_ENDPOINT`
- `RENOVATE_REPOSITORIES`
- `RENOVATE_TOKEN`

If the manifest leaves them out, `backoffLimit` is 0, `activeDeadlineSeconds` is 3600, `ttlSecondsAfterFinished` is 0, `restartPolicy` is `Never` and the service account token is not mounted. GitHub tokens expire after an hour, so a longer deadline does not help.

The example sets `RENOVATE_EXIT_CODE_FOR_ERRORS` to `"true"` on the worker. With Renovate 45.56.1, this opts into its [experimental repository error exit codes](https://github.com/renovatebot/renovate/blob/45.56.1/docs/usage/self-hosted-configuration.md#exitcodeforerrors). These [repository results](https://github.com/renovatebot/renovate/blob/45.56.1/lib/workers/repository/error.ts#L129-L239) change a successful exit to a failed exit when no separate error-level message was logged:

| Result | Exit without → with opt-in |
| --- | --- |
| `out-of-memory` | 0 → 3 |
| `authentication-error`, `bad-credentials`, `integration-unauthorized`, `rate-limit-exceeded` | 0 → 4 |
| `config-validation` (warning only), `config-secrets-exposed` | 0 → 5 |
| `no-vulnerability-alerts`, `repository-changed`, `temporary-error` | 0 → 6 |
| `external-host-error`, `lockfile-error`, `missing-api-credentials` | 0 → 7 |

With the default `backoffLimit: 0`, a nonzero worker exit makes the Job a failed run. Onboarding, disabled, empty and forbidden results still map to exit 0 unless Renovate separately reports an error. Lookup warnings and nonfatal artifact warnings alone do not change the exit status. An inaccessible repository reported as `not-found` already fails with exit 1 because Renovate logs it at error level.

The example's worker wrapper translates exit 4 to exit 75 only when Renovate's private JSON log also confirms `rate-limit-exceeded` for that repository. It passes other exits and the normal stdout/stderr logs through; it does not depend on a log collector. The Job opts in with `renovate-server/retry-on-rate-limit: "true"` and a single `FailJob` rule for exit 75 of the `renovate` container. The server checks that rule and the Job's `PodFailurePolicy` failure reason; it does not read Pods or logs. The example needs Kubernetes with `podFailurePolicy` enabled (beta from 1.26, stable from 1.31), and requires `restartPolicy: Never`, the server's default. The wrapper uses Node from the pinned Renovate image and retains that image's entrypoint.

Each rate-limited attempt counts as a failure. A suspended retry Job stores its earliest start time and attempt number, so replacing the server or leader does not reset the delay or consume a worker slot. The first retry waits five minutes plus up to one minute of jitter; the second waits ten minutes plus jitter. After two retries the next sweep can try again. Renovate's result does not report GitHub's `Retry-After`. A newer webhook or manual request takes over the waiting retry and can start without its delay. Cooling retries are not counted in the queued Jobs gauge, and their queue wait starts when the cooldown ends.

The server does not add the exit-code variable, wrapper, opt-in annotation or policy to existing templates. It writes the reserved `renovate-server/not-before` and `renovate-server/retry-count` annotations only to delayed retry Jobs. For failure reporting without automatic retries, keep `RENOVATE_EXIT_CODE_FOR_ERRORS` and use the original command, without the wrapper, retry annotation or exit-75 policy. Leave the variable off to retain Renovate's original exit behavior. A custom worker command must preserve Renovate's exit status and must not use exit 75 with the retry policy unless that exit means a confirmed rate-limit abort.

If GitHub is unavailable, the server keeps the Secret and retries revocation once a minute until the token expires. A requested rerun can start in the meantime. The server enables `ttlSecondsAfterFinished` only after deleting the Secret and queueing any requested rerun. Kubernetes measures the TTL from the time the Job finished. The default of 0 keeps no finished Jobs, so collect the pod logs elsewhere, or set a number of seconds in the manifest to keep them longer.

The `renovate-server-revocations` Secret holds unused tokens that the server could not revoke. The leader checks it on election and every 15 seconds. If a replica cannot record a failed revocation because the Secret is damaged or full, it pauses new runs until it can save or revoke the token. Repair a damaged Secret without discarding live entries. Delete it only while the server is stopped and the record is empty or **every entry** is over an hour old. The age of the Secret itself does not tell you when a token was added.

## Queue identity and migration

Use one provider, endpoint and bot account per namespace. The server records that identity in the immutable `renovate-server-provider` Secret. It contains no credentials. Rotating the same account’s key or token does not change its identity. The server stays unready and rejects webhooks while it retries temporary Kubernetes errors. A mismatched identity stops startup.

For the first upgrade, keep the original GitHub App ID and API endpoint on every replica. Only GitHub can adopt unlabelled Jobs and Secrets from the previous release. Those records do not identify their App ID; check your settings before the upgrade. Do not roll a GitHub-only binary into a namespace used by another provider.

Prefer a fresh namespace when changing App, account or endpoint. To reuse one:

1. Disable incoming webhooks, manual requests and scheduled runs. Leave the old server running until all waiting runs, active runs, reruns and credential cleanup finish. Remove any retained, settled Job history before switching.
2. Check that `renovate-server-revocations` is absent or its `pending.json` is `[]`. Do not print the record: it may contain live tokens. Stop all replicas, then recheck the queue and record. If there is still work, restart the old server to finish it.
3. Delete the empty revocation Secret if present, then delete `renovate-server-provider`. Draining alone does not remove the binding.
4. Start the new server, check readiness, then enable its webhooks and schedule. For mirrored repositories, enable writes on only one forge.

## Permissions

The server reads token Secrets by name to revoke tokens even after a restart. This Role lets it read any Secret by name in its namespace, so use a dedicated namespace:

<!-- docgen:code file=role.example.yaml -->
```yaml
apiVersion: rbac.authorization.k8s.io/v1
kind: Role
metadata:
  name: renovate-server
rules:
  - apiGroups: [coordination.k8s.io]
    resources: [leases]
    verbs: [create, get, update]
  - apiGroups: [batch]
    resources: [jobs]
    verbs: [create, get, list, watch, patch, delete]
  - apiGroups: [""]
    resources: [secrets]
    verbs: [create, get, update, delete]
```
<!-- /docgen:code -->

The server needs the verbs shown above. The `run` command needs `list`, `create` and `patch` on Jobs and `get` on `renovate-server-provider`. Run the server first. Only GitHub can initialize an unbound namespace from `run`; that also needs `get` on `renovate-server-revocations` and `create` on Secrets. Prefer a pre-bound namespace to granting the CLI those additional permissions.

## Manual runs

```sh
renovate-server run example-org/app
```

This queues a run without taking leadership or requesting a token. It does not wait for a server to be running. Use the same configuration as the server: run it in the server's container for Kubernetes, or as the same user on the same host for local and Docker runs. GitHub manual requests do not apply repository globs. Gitea, Forgejo and GitLab enforce the allowlist. The server verifies the worker’s access before starting the run. For both host runners, start the server once before using `run`: a manual client can join an existing queue, not initialize one.

## Local runner

**Only use trusted repositories and tools.** The local runner is for development and demos on Linux and macOS. It runs as the server user, not in a sandbox. Use a dedicated disposable account. A worker can read same-user files, process environments and sockets, change queue state, escape its process group and reach internal networks. There are no built-in CPU, memory or egress limits. Do not use this mode if workers must be unable to access server credentials.

Install Renovate and its tools on the host. Keep your provider settings, restrict `repositories` to trusted projects, and replace the `jobs` section in your server configuration. For example, to preview changes without opening PRs:

```yaml
jobs:
  runner: local
  state-dir: /home/demo/.local/state/renovate-server
  command: [/usr/local/bin/renovate]
  env: {RENOVATE_DRY_RUN: full}
  retention: 10m
```

Use a private, persistent directory on a local disk, with an absolute path and no symlinks. The server creates it with mode `0700`. Use one directory per installation; never copy, replace or share a live queue across hosts. All instances and `run` must agree on the provider, endpoint and worker settings. The server binds the directory to the provider instance and authenticated App or bot account. For a different identity, drain the old queue and use a new directory. A file lock elects one leader for sweeps and dispatch. It watches the queue directory and checks capacity again before each worker starts.

For rolling restarts, use separate ports behind a readiness-aware proxy. Wait for the follower to become ready before stopping the leader. A hung leader keeps its lock; there is no timed takeover. Use compatible versions and immutable command and config paths until old work drains. Back up only after draining. File and directory sync protect against server crashes, not loss of the host or disk; do not assume power-loss durability on macOS.

The command runs directly with literal arguments. The default `renovate` is resolved on `/opt/homebrew/bin:/usr/local/bin:/usr/bin:/bin`. Workers get a fresh working directory, home, temp and cache, JSON logging, global tools and the same four managed Renovate variables as Kubernetes. They do not inherit the server environment. Use only nonsecret arguments and `jobs.env` literals: queue records store them. If set, `jobs.worker-config` must point to a separate trusted standalone Renovate file without credentials or relative imports. Paths are saved at enqueue, not the contents of those files.

A detached supervisor enforces `jobs.deadline` from launch, not enqueue (default and maximum one hour). It sends TERM to the worker process group, then KILL after up to ten seconds. Failures and timeouts do not automatically rerun. Under `attempts/<attempt>` the supervisor rotates `stdout.log` and `stderr.log` at 1 MiB each, keeping one previous file per stream. Treat logs as sensitive. The server keeps the repository token in a separate private file until cleanup, not for history. After cleanup and rerun handling, it deletes the attempt and logs by default. Positive retention runs from completion. Both host runners retry unused GitHub credentials that could not be revoked from a private `releases.json` file. A crash before token persistence can leave a grant valid until expiry. Gitea, Forgejo and GitLab use a shared bot token, which is never revoked by the server.

Restart only the server process to keep runs alive; configure your service manager not to kill supervisors with it. A new leader adopts running work. If a supervisor disappears without recording completion and its lock is free, a changed host boot ID proves the worker has stopped. The server then marks the attempt failed, clears scratch, and handles token cleanup and any requested rerun. A container restart is not a host reboot. Use the host's stable boot ID, never a per-container replacement. If either boot ID is missing, unreadable or unchanged, the server logs the attempt ID and keeps its slot occupied. Do not assume the deadline stopped the worker. Verify the worker and all descendants have stopped, for example after a host reboot. `worker.json` is diagnostic only; never signal a PID from it without verifying identity. **Only after confirming termination**, put the exact attempt ID in a mode `0600` file named `attempts/<attempt>/confirmed-stopped` under the state directory. On its next active-run check the leader marks that attempt failed and resumes cleanup. Never delete lock files to force a restart.

## Docker runner

Run the server and Docker Engine on the same Linux host. **Access to a rootful Docker socket is effectively root access to the host**, even if the socket is mounted read-only. Use a dedicated host and give the socket to the server, never to a worker. For rootless Podman use the same `docker` runner and point `jobs.docker.socket` at the user's API socket (for example `/run/user/1000/podman/podman.sock`). That socket grants control as the Podman user. The engine must support Docker API v1.40. Tested with Docker 29.9.0 and rootless Podman 6.1.3 using a small probe image, not the Renovate image.

Add this `jobs` section to your GitHub App and repository settings. Replace the image pin with one you have already loaded into that engine:

```yaml
jobs:
  runner: docker
  state-dir: /srv/renovate-server
  docker:
    socket: /var/run/docker.sock
    image: ghcr.io/renovatebot/renovate@sha256:4e435675102f4823a918e08d90593acc6fe8fddd83a3d636d44dfec450727c47
    network: renovate-egress
    memory: 12Gi
    tmp-size: 2Gi
```

1. Use a static Linux server binary built for the worker architecture (`CGO_ENABLED=0`). It also runs inside the worker, so the filesystem holding the helper must allow execution. The image must provide `renovate` or the absolute executable in `jobs.command`. The image must not declare volumes or an active health check. The server never pulls images. Use a fully qualified digest pin or the complete local image ID (`sha256:` followed by 64 lowercase hex digits), not a tag alone. Check the reference with `docker image inspect` on the same engine.
2. Give the server user a private persistent directory (`0700`) on local disk, without symlinks. It holds queue state and credentials. If the server runs in a container, bind the directory at **the same absolute path** inside and outside the container. Docker resolves bind sources on the daemon host. Use one directory and one engine per installation. For a rolling restart, share both between replicas and follow the local runner's proxy and locking instructions.
3. Create the dedicated network before starting work. **A Docker network does not guarantee internet-only egress.** Enforce policy outside the server, with a firewall or egress gateway. Allow controlled DNS and public destinations; block peers, the host, metadata services, internal and link-local ranges, cluster networks and Tailscale. Test IPv4 and IPv6 from the worker network before enabling sweeps.
4. Budget memory per concurrent worker. The writable tmpfs consumes part of the container's memory limit. Set `cpu-millis` and `pids-limit` under `jobs.docker` to cap CPU and process count. Keep secrets out of arguments, `jobs.env` and worker config. Treat worker logs as sensitive; external log stores can outlive `jobs.retention`.

Workers run as `12021:0` with a read-only root, no capabilities, no new privileges, seccomp filtering and private scratch space. The server starts a waiting helper, records its container ID, claims the slot and only then delivers a repository token over a private read-only bind mount. The token is visible to worker code, not stored in engine metadata. The helper redacts the literal token from child output, not encoded or deliberately disguised copies. Use trusted images and review worker configuration.

A replacement server adopts active containers. The helper enforces the deadline even without a leader. Keep a server running to revoke credentials and remove completed jobs. By default no history remains after cleanup. With `jobs.retention` set, read retained output with `docker logs` or `podman logs`; the job's private files are not retained with the logs. Do not restart containers by hand or switch storage behind the API socket. Podman identity uses the host name, storage driver and graph root because its compatibility ID changes between requests.

`/readyz` checks the queue and the engine's API version, ping and identity. The runner checks the image and network at dispatch, not during readiness probes. If readiness passes but jobs fail to start, verify the exact image reference and `docker network inspect renovate-egress` on the configured engine.

Both host runners reserve one slot for a damaged repository history until it can be read again. Do not delete the file to free capacity: its worker may still be running. If the engine is reachable but a particular container cannot be identified or inspected, the leader keeps its slot and credential and retries automatically. Other repositories can still use the remaining slots. A failed engine identity or connectivity check blocks dispatch across the installation.

## Endpoints

| Path | Use |
| --- | --- |
| `POST /webhook` | Webhook deliveries for the selected provider |
| `GET /healthz` | Liveness |
| `GET /readyz` | Requires a bound queue and a Kubernetes Jobs list or a writable host queue. Docker also checks the engine. Fails while draining |
| `GET /metrics` | Prometheus metrics |

If webhooks are enabled, only `/webhook` has to be reachable from the configured forge.

## Configuration

Configuration is read from `config.yaml` in the working directory (or the file passed with `--config`), environment variables, and command-line flags. Copy [config.example.yaml](config.example.yaml) to `config.yaml` to get started.

<!-- configulator:begin -->

| Key                      | Type           | Default                  | Environment              | Flag                       | Description                                                                                                       |
|--------------------------|----------------|--------------------------|--------------------------|----------------------------|-------------------------------------------------------------------------------------------------------------------|
| `log-level`              | string         | `info`                   | `LOG_LEVEL`              | `--log-level`              | Logging level for the application. One of debug, info, warn, or error                                             |
| `http.bind`              | string         | `[::]`                   | `HTTP_BIND`              | `--http.bind`              | Address to listen on. The default, [::], listens on all interfaces                                                |
| `http.port`              | integer        | `8080`                   | `HTTP_PORT`              | `--http.port`              | Port to listen on (1-65535)                                                                                       |
| `provider`               | string         | `github`                 | `PROVIDER`               | `--provider`               | Version control provider: github, gitea, forgejo or gitlab                                                        |
| `forgejo.endpoint`       | string         |                          | `FORGEJO_ENDPOINT`       | `--forgejo.endpoint`       | HTTPS instance root, including any subpath, without /api/v1 (required when selected)                              |
| `forgejo.token`          | string         |                          | `FORGEJO_TOKEN`          | `--forgejo.token`          | Dedicated bot access token (required when selected) (secret)                                                      |
| `forgejo.webhook-secret` | string         |                          | `FORGEJO_WEBHOOK_SECRET` | `--forgejo.webhook-secret` | Native JSON webhook signing secret (required when selected) (secret)                                              |
| `forgejo.ca-file`        | string         |                          | `FORGEJO_CA_FILE`        | `--forgejo.ca-file`        | Optional path to a PEM CA bundle for the server's API requests                                                    |
| `gitea.endpoint`         | string         |                          | `GITEA_ENDPOINT`         | `--gitea.endpoint`         | HTTPS instance root, including any subpath, without /api/v1 (required when selected)                              |
| `gitea.token`            | string         |                          | `GITEA_TOKEN`            | `--gitea.token`            | Dedicated bot access token (required when selected) (secret)                                                      |
| `gitea.webhook-secret`   | string         |                          | `GITEA_WEBHOOK_SECRET`   | `--gitea.webhook-secret`   | Native JSON webhook signing secret (required when selected) (secret)                                              |
| `gitea.ca-file`          | string         |                          | `GITEA_CA_FILE`          | `--gitea.ca-file`          | Optional path to a PEM CA bundle for the server's API requests                                                    |
| `github.endpoint`        | string         | `https://api.github.com` | `GITHUB_ENDPOINT`        | `--github.endpoint`        | Absolute HTTP(S) GitHub REST API URL without credentials, query or fragment                                       |
| `github.app-id`          | integer        |                          | `GITHUB_APP_ID`          | `--github.app-id`          | GitHub App ID (required for github)                                                                               |
| `github.private-key`     | string         |                          | `GITHUB_PRIVATE_KEY`     | `--github.private-key`     | GitHub App private key in PEM form (required for github) (secret)                                                 |
| `github.webhook-secret`  | string         |                          | `GITHUB_WEBHOOK_SECRET`  | `--github.webhook-secret`  | Secret that GitHub signs webhook deliveries with (required for github) (secret)                                   |
| `github.ignore-bots`     | boolean        | `false`                  | `GITHUB_IGNORE_BOTS`     | `--github.ignore-bots`     | Ignore issue and pull request webhook events sent by other bots                                                   |
| `gitlab.endpoint`        | string         |                          | `GITLAB_ENDPOINT`        | `--gitlab.endpoint`        | HTTPS GitLab API v4 root, including any instance subpath (required for gitlab)                                    |
| `gitlab.token`           | string         |                          | `GITLAB_TOKEN`           | `--gitlab.token`           | Dedicated GitLab worker token with Developer role and api scope (required for gitlab) (secret)                    |
| `gitlab.webhook-mode`    | string         | `signing`                | `GITLAB_WEBHOOK_MODE`    | `--gitlab.webhook-mode`    | GitLab webhook authentication: signing, token (legacy), or disabled                                               |
| `gitlab.webhook-secret`  | string         |                          | `GITLAB_WEBHOOK_SECRET`  | `--gitlab.webhook-secret`  | GitLab signing token or legacy secret matching webhook-mode (required unless disabled) (secret)                   |
| `gitlab.ca-file`         | string         |                          | `GITLAB_CA_FILE`         | `--gitlab.ca-file`         | Optional PEM CA bundle for the server's GitLab API requests                                                       |
| `repositories`           | list of string |                          | `REPOSITORIES`           | `--repositories`           | At least one repository glob, such as example-org/*. Matching ignores case (required)                             |
| `forks`                  | boolean        | `true`                   | `FORKS`                  | `--forks`                  | Run on repositories that are forks                                                                                |
| `schedule.enabled`       | boolean        | `true`                   | `SCHEDULE_ENABLED`       | `--schedule.enabled`       | Queue every repository at startup and then once per interval                                                      |
| `schedule.interval`      | string         | `1h`                     | `SCHEDULE_INTERVAL`      | `--schedule.interval`      | Time between sweeps                                                                                               |
| `jobs.runner`            | string         | `kubernetes`             | `JOBS_RUNNER`            | `--jobs.runner`            | Execution backend: kubernetes, docker or local (trusted repositories only)                                        |
| `jobs.docker.socket`     | string         | `/var/run/docker.sock`   | `JOBS_DOCKER_SOCKET`     | `--jobs.docker.socket`     | Absolute path to the local Docker Engine Unix socket                                                              |
| `jobs.docker.image`      | string         |                          | `JOBS_DOCKER_IMAGE`      | `--jobs.docker.image`      | Preloaded worker image: registry/path@sha256:digest or full local sha256:ID. Never pulled                         |
| `jobs.docker.network`    | string         |                          | `JOBS_DOCKER_NETWORK`    | `--jobs.docker.network`    | Name of a precreated, dedicated worker network                                                                    |
| `jobs.docker.memory`     | string         | `12Gi`                   | `JOBS_DOCKER_MEMORY`     | `--jobs.docker.memory`     | Container memory limit in whole Mi or Gi                                                                          |
| `jobs.docker.tmp-size`   | string         | `2Gi`                    | `JOBS_DOCKER_TMP_SIZE`   | `--jobs.docker.tmp-size`   | Worker tmpfs limit in whole Mi or Gi, below the memory limit                                                      |
| `jobs.docker.cpu-millis` | integer        | `0`                      | `JOBS_DOCKER_CPU_MILLIS` | `--jobs.docker.cpu-millis` | CPU quota in thousandths of a core (0 sets no quota)                                                              |
| `jobs.docker.pids-limit` | integer        | `0`                      | `JOBS_DOCKER_PIDS_LIMIT` | `--jobs.docker.pids-limit` | Process limit (0 uses the engine default)                                                                         |
| `jobs.state-dir`         | string         |                          | `JOBS_STATE_DIR`         | `--jobs.state-dir`         | Local and Docker: absolute path to a private persistent queue directory on this host                              |
| `jobs.deadline`          | string         |                          | `JOBS_DEADLINE`          | `--jobs.deadline`          | Local and Docker: positive run deadline up to the platform token lifetime (default one hour)                      |
| `jobs.retention`         | string         | `0s`                     | `JOBS_RETENTION`         | `--jobs.retention`         | Local and Docker: keep settled runs and worker logs for this long after completion                                |
| `jobs.command`           | list of string | `renovate`               | `JOBS_COMMAND`           | `--jobs.command`           | Local and Docker: renovate or an absolute executable, followed by literal arguments                               |
| `jobs.env`               | map of string  |                          | —                        | —                          | Local and Docker, file only: nonsecret LOG_LEVEL, LOG_FORMAT, RENOVATE_DRY_RUN or RENOVATE_BINARY_SOURCE literals |
| `jobs.worker-config`     | string         |                          | `JOBS_WORKER_CONFIG`     | `--jobs.worker-config`     | Local and Docker: absolute path to a trusted standalone Renovate configuration, not the server configuration      |
| `jobs.template`          | string         | `job.yaml`               | `JOBS_TEMPLATE`          | `--jobs.template`          | Path of the Kubernetes Job manifest that each run is made from                                                    |
| `jobs.concurrency`       | integer        | `2`                      | `JOBS_CONCURRENCY`       | `--jobs.concurrency`       | Number of Renovate Jobs that run at the same time                                                                 |
| `kubernetes.namespace`   | string         |                          | `KUBERNETES_NAMESPACE`   | `--kubernetes.namespace`   | Namespace of the Jobs. Defaults to the namespace of the pod                                                       |
| `kubernetes.kubeconfig`  | string         |                          | `KUBERNETES_KUBECONFIG`  | `--kubernetes.kubeconfig`  | Path of a kubeconfig file. Defaults to the service account of the pod                                             |

<!-- configulator:end -->

## License

[MIT](LICENSE)