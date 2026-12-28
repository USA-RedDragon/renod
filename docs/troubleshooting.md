# Troubleshoot a run

Start with the [server logs](operations.md#read-logs). Check the provider's delivery history for webhook failures. For Kubernetes worker logs and Pod events, use the Jobs namespace. A finished worker may already be gone; [keep Job history](job-template.md#keep-job-history) or set host retention while testing.

## Server not ready

| Symptom | What to check |
| --- | --- |
| GitHub App key is rejected | Check that `private-key` contains the downloaded RSA PEM, not a filename, public key, or escaped lines. Check the numeric App ID, not the Client ID or installation ID. Update the Secret and restart. |
| Repository configuration is rejected | Set `repositories` to at least one provider-appropriate path or glob. For GitLab subgroups, use the full path. |
| `read the Job template` or `invalid Job template` | Check the path in `jobs.template` and the ConfigMap mount. Use a `batch/v1` Job with a container named `renovate` and a worker image. |
| Queue belongs to a different provider, endpoint or principal | Match the existing deployment or follow [Change the provider identity](operations.md#change-the-provider-identity). Do not delete the binding to bypass the check. |
| `/readyz` returns `503` | The server may be draining or unable to bind or check the queue. Use logs to distinguish forge account lookup, a Kubernetes Job list or RBAC failure, an unwritable state directory, and a Docker engine failure. |

`GET /healthz` checks HTTP liveness, not dispatch. `GET /readyz` checks that the queue is bound and usable. Docker readiness also checks the engine. A healthy follower need not hold leadership.

## Webhooks

- `401`: Check that the provider uses the same webhook secret and expected auth mode. Preserve the original request body and provider headers. After rotating the server Secret, restart all replicas before redelivering.
- `404`: Check the path and routing. GitLab explicitly returns `404` when webhooks are disabled.
- `204`: The delivery did not queue work. Check the event, action, branch, repository filters, and bot identity in [provider setup](webhooks.md). A GitHub `ping` returns `204` and does not start Renovate.
- `202`: Work was accepted. It may reuse a waiting run or record one follow-up behind a running worker. Check the queue and server logs before resending.
- `503` or another failure: Check readiness, forge API access, the bot identity lookup, and the queue. A failed delivery can have queued some of its work. Fix the cause, then redeliver or rely on the next sweep.

If GitHub reports a missing installation ID, use an App webhook, not a repository or organization webhook. If the App bot identity lookup fails, check GitHub API access and the configured App before retrying. For a signing or version mismatch on GitLab, see [GitLab setup](gitlab.md).

## Kubernetes Jobs

1. A suspended Job is waiting. Check the Lease holder, [queue gauges](metrics.md), and occupied slots. If the server logs `job start could not be confirmed`, check API connectivity and `spec.suspend`. Let the leader reconcile the start. Do not unsuspend the Job yourself.
2. If an unsuspended Job has a pending Pod, check Pod events for image pulls, admission errors, and resources.
3. For a dropped GitHub run, check that the App is installed on the specific repository. Queue again after correcting access. For a token Secret error, check the Role and whether an unrelated Secret has the same name. Do not print its contents.
4. For a completed Job with failed credential cleanup, check GitHub API access. The leader retries. Do not delete the Job or its Secret just to clear the error.

## Host runners

A damaged repository history holds one slot until it can be read. Do not delete the file to free capacity; a worker may still be running. For Docker or Podman, a change in engine identity or loss of engine access blocks dispatch. If the engine responds but one container cannot be inspected, renod holds that container's slot and credential and retries. Other repositories can use the remaining slots. If readiness passes but Docker starts fail, verify the configured worker image and inspect the dedicated network on that same engine.

For a local run, a missing supervisor with no completion record is not proof the worker stopped. A changed, verified host boot ID and a free attempt lock let the server recover it. If the boot ID is missing, unreadable, or unchanged, the server holds the slot. A container restart is not a host reboot. Never signal a PID from `worker.json` without checking its identity.

Only after verifying that the worker and all descendants have stopped, put the exact attempt ID in a mode `0600` file named `attempts/<attempt>/confirmed-stopped` in the queue directory. The leader can then fail the run, clean up the credential, and process a pending rerun. Never delete lock files to force a restart.

## Worker exits unsuccessfully

Read the worker log for the first error. Check repository permissions, trust roots, checkout, and registry access from that runner. A Kubernetes Job can queue a delayed retry only for a [confirmed rate-limit failure with retries enabled](job-template.md#retry-rate-limited-jobs). Other failures do not trigger retries. After fixing the cause, request a new run [manually](operations.md#scheduled-and-manual-runs).
