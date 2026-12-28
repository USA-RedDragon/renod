# Choose a runner

Set `jobs.runner` to `kubernetes`, `docker`, or `local`. All three support webhooks, sweeps, and manual runs. Use one queue per provider, endpoint, and App or bot account.

## Kubernetes

Kubernetes is the default. It stores waiting runs as suspended Jobs and elects one server replica to start and settle them. Follow [Install on Kubernetes](install.md) for the namespaces, RBAC, Deployment, and first dry run. Set worker options and history in the [Job template](job-template.md).

## Host runners

The Docker and local runners use a private, persistent queue on a local disk. Set `jobs.state-dir` to a clean absolute path without symlinks. The server creates the directory with mode `0700`. Never copy, replace, or share a live queue across hosts. Start the server before using `renod run`; the command can join an existing host queue but cannot initialize it. Run it as the same user, with the same provider and queue settings.

A file lock elects one leader. A hung leader keeps the lock until the process exits. For a rolling restart, run two processes on separate ports behind a readiness-aware proxy. Wait for the replacement to become ready before stopping the first. Keep compatible versions and worker paths in place until old runs drain. Back up only after draining. File and directory sync protect against server crashes, not loss of the host or disk. Do not assume power-loss durability on macOS.

`jobs.command` is an executable followed by literal arguments, not a shell command. Use `renovate` or an absolute executable path. Use only nonsecret arguments and `jobs.env` values. The queue stores them. If set, `jobs.worker-config` points to a trusted standalone Renovate config, not the renod config. The queue stores its path, not its contents. Avoid relative imports and credentials in that file.

`jobs.deadline` starts at worker launch, not enqueue. The default and maximum are one hour. `jobs.retention` keeps settled records and logs for the configured time after completion. The default is no retention after cleanup. Keep a server running to finish credential cleanup. Both host runners retry unused GitHub credentials saved in the private `releases.json` file. Shared forge tokens are never revoked by renod.

Set `jobs.retry-on-rate-limit: true` to opt in for either host runner. The worker needs Node.js (`node` on the worker PATH) and a Renovate version that supports `RENOVATE_EXIT_CODE_FOR_ERRORS`; renod wraps the configured command and enables that variable for each opted-in run. Other platform failures count as failures without a retry. Confirmed rate limits use the same [two-retry schedule as Kubernetes](job-template.md#retry-rate-limited-jobs), stored in the host queue across restarts; webhook or manual requests can skip the delay.

## Docker and Podman

Run renod and the engine on the same Linux host. Use a dedicated host and give the local engine socket to the server, never to workers. A rootful Docker socket grants root-equivalent access, even in a read-only mount. A rootless Podman socket grants control as the Podman user.

The engine must support Docker API v1.40. Docker 29.9.0 and rootless Podman 6.1.3 were tested with a probe image, not the Renovate image. Validate your worker image and egress policy before enabling real runs.

Add the following to your provider settings. Replace the image with a digest pin or a complete local image ID already loaded on your engine. renod does not pull images.

```yaml
jobs:
  runner: docker
  state-dir: /srv/renod
  docker:
    socket: /var/run/docker.sock
    image: ghcr.io/renovatebot/renovate@sha256:4e435675102f4823a918e08d90593acc6fe8fddd83a3d636d44dfec450727c47
    network: renod-egress
    memory: 12Gi
    tmp-size: 2Gi
  env:
    RENOVATE_DRY_RUN: full
  retention: 10m
```

1. For rootless Podman, keep `runner: docker` and set `jobs.docker.socket` to the absolute path of your user API socket. In a user session it is normally `$XDG_RUNTIME_DIR/podman/podman.sock`. Expand that path before writing the config. Use the same engine and store for both replicas and for `renod run`. Do not switch engines or stores behind the socket.
2. Use a static Linux renod binary built for the worker architecture with `CGO_ENABLED=0`. The binary also runs inside the worker, so the helper filesystem must allow execution. The image must provide the configured executable and must not declare volumes or an active health check. Use `docker image inspect` or `podman image inspect` to verify the pin.
3. If renod runs in a container, mount the queue directory at the same absolute path as on the engine host. The engine resolves bind sources on its host. Do not use a shared network filesystem for state.
4. Create the dedicated worker network before dispatch. A dedicated network does not by itself restrict egress. [Limit and test network access](security.md#limit-network-access) before allowing jobs. The writable tmpfs uses part of the container memory limit. Set `cpu-millis` and `pids-limit` under `jobs.docker` if you need those limits.
5. Start `renod --config config.yaml`. Wait for `/readyz`, then use `renod --config config.yaml run example-org/app`. Read retained worker output with `docker logs` or `podman logs`. Check the dry-run output before removing `RENOVATE_DRY_RUN`. `/readyz` checks the queue and engine, not the configured worker image or network.

Workers run as UID `12021`, GID `0`, with a read-only root, no capabilities, no new privileges, a seccomp filter, and private scratch space. The helper waits for the server to claim a slot before it receives the token through a read-only bind mount. Worker code can read the token. The helper redacts its literal value from child output, not encoded or deliberately disguised copies. Treat logs as sensitive.

A replacement server adopts running containers. The helper enforces the deadline even without a leader. Do not restart worker containers yourself. See [host runner troubleshooting](troubleshooting.md#host-runners) if a container cannot be inspected or dispatch stops.

## Local runner

**Use only trusted repositories and tools.** The local runner is for development and demos on Linux and macOS. Workers run as the server user, not in a sandbox. They can read same-user files, environments, and sockets; alter queue state; leave the process group; or reach internal networks. There are no built-in CPU, memory, or egress limits. Use a dedicated disposable account. Do not use this runner if workers must be kept away from server credentials.

Install Renovate and its tools on the host. Keep your provider settings and replace your `jobs` section with a dry-run configuration:

```yaml
jobs:
  runner: local
  state-dir: /srv/renod
  command: [/usr/local/bin/renovate]
  env:
    RENOVATE_DRY_RUN: full
  retention: 10m
```

Choose a private directory writable by your server user and use the actual executable path. A command of `renovate` resolves on `/opt/homebrew/bin:/usr/local/bin:/usr/bin:/bin`. Workers get a fresh working directory, home, temp and cache directories, and the [managed Renovate variables](job-template.md#template-fields). They do not inherit the server environment.

Start `renod --config config.yaml`. Wait for `/readyz`, then use `renod --config config.yaml run example-org/app`. Read `stdout.log` and `stderr.log` under `attempts/<attempt>` in the queue directory. The supervisor rotates each stream at 1 MiB and keeps one previous file. Treat logs as sensitive. Check the dry-run output before removing `RENOVATE_DRY_RUN`.

A detached supervisor enforces the deadline. It sends TERM to the worker process group, then KILL after up to ten seconds. Restart only the server process if you want active runs to survive. Configure your service manager not to kill the supervisors with it. A new leader adopts active attempts. See [host runner troubleshooting](troubleshooting.md#host-runners) before intervening in a stuck attempt.
