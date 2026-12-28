# Operate renod

## Scheduled and manual runs

A sweep lists repositories visible to the configured App or bot and applies the repository and fork filters. With `schedule.enabled: true`, the leader sweeps on taking leadership and at `schedule.interval`. See the [configuration table](../README.md#configuration) for defaults.

```sh
renod --config config.yaml run example-org/app
```

On Kubernetes, run it [inside the server container](install.md#run-one-repository-manually). On a host runner, use the same user, host, and queue as the server. Start the server first. You can pass several repositories. The command queues work without taking leadership or minting a worker token. GitHub manual requests bypass the repository and fork filters but still require an App installation on the repository. Gitea, Forgejo, and GitLab enforce the repository allowlist. The server checks the worker's access before start.

- `queued`: the runner created a waiting entry.
- `already queued`: the runner reused a waiting entry.
- `rerun after the current run`: the runner recorded one follow-up, not one run per request.

Sweeps skip repositories already running. Manual and webhook requests start before sweeps. Within a priority, older requests go first. A Kubernetes Job takes a slot from unsuspension until it reaches a terminal state, including while its Pod is pending. The concurrency setting applies across replicas of the same installation.

## Read logs

`Run started` and `Run finished` include the repository and run name. The server does not copy the worker's output. On Kubernetes, read all server replicas and use the Job name to match worker logs:

```sh
kubectl -n renod logs -l app.kubernetes.io/name=renod \
  --all-containers=true --prefix=true --tail=100
```

Use [Job logs](install.md#run-one-repository-manually) for Kubernetes or the [runner guide](runners.md) for host worker logs. Logs may already be gone after cleanup. Set temporary retention during testing or use a log collector with access controls.

## Rolling updates and leadership

On Kubernetes, run two replicas behind a Service. The example uses `maxUnavailable: 0`, `maxSurge: 1`, a 45-second termination grace period, and a PodDisruptionBudget. Reserve capacity for a surge Pod. See [host runners](runners.md#host-runners) for single-host restarts.

Any ready replica accepts webhooks. Only the holder of the `renod` Lease reconciles Jobs and runs sweeps. Job changes wake the leader, which reads current Jobs before deciding what to start or settle. The `renod-start` Lease tracks a start whose outcome may still be unknown. Before reusing that slot, the leader confirms the Job started or prevents the delayed start from succeeding. Do not remove either Lease while the server is running.

```sh
kubectl -n renod-jobs get lease renod renod-start
```

On SIGTERM the replica fails readiness, waits five seconds for routes to change, and gives open requests up to ten more seconds to finish. The leader stops its work before releasing the Lease. After a crash, a different replica waits for the advertised lease duration (six seconds by default) and another election attempt. With `POD_UID` set, the sole server process restarting within the same Pod can take back its own Lease sooner. These settings support planned updates but do not guarantee that requests survive a crash or a slow route change.

Use [apply and restart](install.md#apply-config-changes) for Kubernetes config changes. Do not change the queue identity in a rolling update. If you change the worker image, use a single dry-run repository to test its user, filesystem, and tools. Existing Jobs retain the worker image from enqueue time. Changing it does not upgrade the server.

## Change the provider identity

Use a fresh Jobs namespace or host state directory if the provider, endpoint, App, or bot account changes. Rotating credentials for the same identity does not change the binding.

To reuse a Kubernetes namespace, stop incoming webhooks, manual requests, and sweeps. Let ready replicas finish all waiting runs, active runs, reruns, and credential cleanup. Remove any retained, settled Jobs before switching. Check that `renod-revocations` is absent or its `pending.json` is exactly `[]`, without printing its records. Stop all replicas and recheck the queue and revocation record. If there is still work, restart the old deployment to finish it. Remove the empty revocation Secret if present, then remove `renod-provider`. Start the new deployment and confirm readiness before enabling triggers. Enable writes on only one provider for mirrored repositories.

## Move from v0.3.x to renod

For Kubernetes installations of the released `renovate-server` v0.3.x, treat this as a cutover, not a rolling image change. renod does not take over the old queue, Leases, or records. The two deployments elect leaders independently and do not deduplicate runs between them.

1. Stop old webhooks, manual requests, and sweeps. Leave the old server running until it has no Jobs left, including reruns and cleanup. Let retained Jobs expire or remove only settled history.
2. In the old Jobs namespace, check that `renovate-server-revocations` is absent or its `pending.json` decodes to exactly `[]`. Do not print the record; it can contain tokens. Check the old server logs for unresolved revocation errors.
3. Scale the old deployment down gracefully. Recheck the Secret after shutdown because draining can add a record. If an entry remains, restart the old server with triggers still disabled and let it finish, or wait until every entry is over an hour old. Do not judge this by the Secret's creation time. If you cannot determine whether an entry has expired, have the old server resolve it before proceeding.
4. Start renod in a fresh Jobs namespace. Once it is ready, direct webhooks to it and enable any sweeps you want. Never let both deployments accept webhooks, manual work, or sweeps at the same time.
