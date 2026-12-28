# Configure a Renovate Job

Edit [the example Job template](../deploy/example/job.yaml) rather than creating Jobs yourself. The server reads the template at startup. After changing it, [apply and restart the server](install.md#apply-config-changes). Existing Jobs keep the template they were created with.

## Template fields

Use a `batch/v1` Job with a container named <!-- docgen:const pkg=internal/job/kubernetes name=containerName -->`renovate`<!-- /docgen:const -->. The server supplies the Job name, namespace, queue labels and `suspend` value. It sets four variables on that container:

| Variable | Value |
| --- | --- |
| `RENOVATE_PLATFORM` | The selected provider (`github`, `gitea`, `forgejo`, or `gitlab`) |
| `RENOVATE_ENDPOINT` | The selected provider's endpoint for Renovate |
| `RENOVATE_REPOSITORIES` | The single repository assigned to this run |
| `RENOVATE_TOKEN` | The token from a Secret with the same name as the Job |

Do not set these in the template or hard-code them in Renovate's config. The server replaces them in the template. Set Renovate options in `renovate-config.js`, which the Job mounts from a ConfigMap in the Jobs namespace.

If omitted, `backoffLimit` is `0`, `restartPolicy` is `Never`, and `automountServiceAccountToken` is `false`. `activeDeadlineSeconds` defaults to one hour for each provider.
A run's GitHub token expires after one hour. Setting a longer deadline does not extend the token, and Pod scheduling and image pulls take time from that hour.

## Harden the Pod

1. Keep the Jobs namespace on the restricted Pod Security profile. Use a non-root user, `RuntimeDefault` seccomp, no privilege escalation, and drop all capabilities. Keep the Kubernetes service account token unmounted.
2. Keep the root filesystem read-only. The example uses the full Renovate image as UID `12021`. A writable `emptyDir` at `/tmp` holds checkouts and caches; `fsGroup: 0` makes that volume writable without running the process as root.
3. Keep `RENOVATE_BINARY_SOURCE=global` if you want Renovate to use tools already in the image instead of installing them during the run. Set resource requests and limits for your workloads. A Job stays pending if no node can meet its requests.
4. Do not mount cluster credentials, Docker sockets, host paths or unrelated Secrets. See [Security](security.md#limit-network-access) for network controls.

The install ConfigMap uses [this Job template](../deploy/example/job.yaml). The root `job.example.yaml` is a symlink to the same file. Edit the template, not a live Job.

## Retry rate-limited Jobs

The template sets `RENOVATE_EXIT_CODE_FOR_ERRORS: "true"`. In Renovate 45.56.1 this enables [experimental error exit codes](https://github.com/renovatebot/renovate/blob/45.56.1/docs/usage/self-hosted-configuration.md#exitcodeforerrors). These [results](https://github.com/renovatebot/renovate/blob/45.56.1/lib/workers/repository/error.ts#L129-L239) would otherwise exit 0 when Renovate logs no separate error:

| Renovate result | Exit with opt-in |
| --- | --- |
| `out-of-memory` | 3 |
| `authentication-error`, `bad-credentials`, `integration-unauthorized`, `rate-limit-exceeded` | 4 |
| `config-validation` (warning only), `config-secrets-exposed` | 5 |
| `no-vulnerability-alerts`, `repository-changed`, `temporary-error` | 6 |
| `external-host-error`, `lockfile-error`, `missing-api-credentials` | 7 |

With `backoffLimit: 0`, a nonzero exit fails the Job. Onboarding, disabled, empty, and forbidden results still exit 0 unless Renovate reports a separate error. Lookup and nonfatal artifact warnings do not fail a run on their own. An inaccessible repository reported as `not-found` already exits 1.

The example keeps the Renovate image's entrypoint and uses Node from that image to wrap the command. The wrapper turns exit 4 into exit 75 only if a private JSON log confirms `rate-limit-exceeded` for the same repository. It passes through other exits and normal worker output. No log collector is needed.

The template opts in with `renod/retry-on-rate-limit: "true"` and one `FailJob` rule for exit 75 of the `renovate` container. Use `restartPolicy: Never`, the server default. The cluster must support `podFailurePolicy` (beta in Kubernetes 1.26, stable in 1.31). renod checks the rule and the Job's `PodFailurePolicy` failure reason. It does not read Pods or logs.

<!-- docgen:code file=deploy/example/job.yaml symbol=spec.podFailurePolicy -->
```yaml
podFailurePolicy:
  rules:
    - action: FailJob
      onExitCodes:
        containerName: renovate
        operator: In
        values: [75]
```
<!-- /docgen:code -->

Each rate-limited attempt counts as a failure. The first retry waits five minutes plus up to one minute of jitter. The second waits ten minutes plus up to one minute of jitter. After two retries, the next sweep can try again. Renovate's result does not report GitHub's `Retry-After`. The suspended retry Job records its earliest start and retry count across server or leader restarts. It does not take a worker slot while waiting. A newer webhook or manual request can promote it and skip the delay.

Existing templates do not change by themselves. To opt in, include the exit-code variable, wrapper, annotation, and policy. renod writes the reserved `renod/not-before` and `renod/retry-count` annotations to delayed retry Jobs. For failure reporting without automatic retries, keep only the exit-code variable and use the original worker command. Leave the variable off for Renovate's original exit behavior. A custom command with the policy must reserve exit 75 for confirmed rate-limit failures.

## Keep Job history

Set `spec.ttlSecondsAfterFinished` in the template to a positive number of seconds. The server removes the TTL when it starts a Job and restores it after cleaning up its token and recording any rerun. Kubernetes counts from when the Job finished, not when cleanup finished. The server default is <!-- docgen:const pkg=internal/job/kubernetes name=defaultTTLSeconds -->`0`<!-- /docgen:const -->, so Kubernetes can delete a Job and its Pods as soon as cleanup finishes. A failed release may stay in the queue and be retried. See [Token lifetime and failure windows](security.md#token-lifetime-and-failure-windows).
