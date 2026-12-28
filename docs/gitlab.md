# GitLab setup

Use an HTTPS GitLab REST API root ending in `/api/v4/`. Keep any instance subpath in the URL. This example restricts renod to one test project in a subgroup:

```yaml
provider: gitlab
repositories:
  - example-org/team/library
gitlab:
  endpoint: https://git.example.com/api/v4/
  webhook-mode: signing
```

## Worker token and queue binding

1. Create a dedicated [project access token](https://docs.gitlab.com/user/project/settings/project_access_tokens/) for one project or a [group access token](https://docs.gitlab.com/user/group/settings/group_access_tokens/) for projects in a group. Use at least Developer access (`30`) and the `api` scope. Renovate documents `read_api` for [dry runs](https://github.com/renovatebot/renovate/blob/45.56.1/lib/modules/platform/gitlab/readme.md), not production writes; renod checks the bot's project role before launch regardless of the worker's dry-run setting. The `api` scope also permits [GraphQL reads](https://docs.gitlab.com/api/graphql/#token-scopes) if you turn off forks. On GitLab.com, project and group access tokens require Premium or Ultimate; on Self-Managed and Dedicated they are available with any license. Give hook administrators separate credentials. Protected-branch automerge also requires that the bot be allowed to merge.
2. Set `GITLAB_TOKEN` through your secret store. Set `GITLAB_WEBHOOK_SECRET` separately if enabling webhooks. Wait for `/readyz` before testing. At startup renod looks up the bot's numeric user ID and binds the queue. On Kubernetes, renod writes `renod-provider` in the Jobs namespace; it is an immutable identity record, not the credentials Secret. See [Queue binding](webhooks.md#queue-binding) for switching accounts, endpoints or runners.
3. Keep the allowlist narrow. It limits scheduling, not what the token can access. Every worker gets the same token. renod removes the per-run credential copy at cleanup without revoking the token in GitLab. Restrict the bot's access at GitLab, separate mutually untrusted projects into different bots and queues, and enable writes on only one forge for a mirrored repository. Rotate before expiry using the same bot identity. Before rotating a token that GitLab will invalidate immediately, pause new runs and wait for active runs to finish. Creating a separate resource access token can create a new bot ID, which needs a new queue binding.

## Webhooks

Register a [project webhook](https://docs.gitlab.com/user/project/integrations/webhooks/) for `https://renod.example.com/webhook`. Use the default JSON payload, keep TLS verification on, and select **Push**, **Work item** and **Merge request** events. Select the confidential work item trigger as well if the dashboard is confidential. On Premium and Ultimate you can use a group webhook instead for projects in that group and its subgroups. renod does not consume project-creation events; use a periodic sweep to discover new projects and catch missed deliveries.

| `gitlab.webhook-mode` | Configuration and behavior |
| --- | --- |
| `signing` (default) | Use the hook's **Signing token** (`whsec_...`) as `GITLAB_WEBHOOK_SECRET`. GitLab 19.1 made signing generally available; 19.0 provides it under a feature flag. Preserve the exact body, `X-Gitlab-Event`, `Webhook-Id`, `Webhook-Timestamp` and `Webhook-Signature`. renod rejects timestamps more than five minutes from its clock and does not fall back to the legacy token. It does not deduplicate by message ID. |
| `token` | Legacy mode, for instances without signing. Use the hook's **Secret token** as `GITLAB_WEBHOOK_SECRET`. Preserve `X-Gitlab-Event` and the single `X-Gitlab-Token` header. This does not sign the payload; use HTTPS, and do not also configure a signing token on this hook. GitLab 18.11 is the documented baseline for this mode, not a live-test result. |
| `disabled` | Leave `GITLAB_WEBHOOK_SECRET` unset. `POST /webhook` returns `404`. Use scheduled or manual runs instead. |

Enabled hooks return `503` until renod has confirmed the GitLab bot identity and bound the queue. The event header must match the event in the JSON payload, and the project IDs in the payload must be consistent. See [Webhook responses](webhooks.md#responses-and-delivery-checks) and [Troubleshooting](troubleshooting.md) for delivery errors.

| GitLab event | When it requests a run |
| --- | --- |
| Push | A push to the current default branch, including a push by the worker, but not a branch deletion. |
| Work item (issue) | An issue authored by the worker bot gets a real description change, such as a Dependency Dashboard checkbox edit. Title-only edits, incidents and other non-issue work items do not trigger a run. |
| Merge request | Close, merge or a real description edit on a `renovate/` source branch. |

For issue and merge request events, renod ignores its own worker, events without a user ID and system-initiated actions. Another bot can trigger a run. A merge event and its default-branch push can coalesce.

## Discovery, trust and networking

Discovery lists projects with at least Developer access, including subgroups. Repository globs match each path component: `example-org/*` does not match `example-org/team/library`. Use `example-org/team/*` for that subgroup. renod skips archived, empty, mirrored or pending-deletion projects, projects without a default branch, and projects with the repository or merge requests disabled. It rechecks access and project eligibility before handing a worker its token.

With `forks: true` (default), otherwise eligible forks can run. With `forks: false`, use GitLab 19.2 or later. GitLab's REST API can omit the upstream when the bot cannot see it. renod then needs [`Project.isForked`](https://github.com/gitlabhq/gitlabhq/blob/v19.2.0/app/graphql/types/project_type.rb) from the GraphQL API to distinguish a hidden fork from an ordinary project. It does not queue or issue a worker token for a project it cannot classify.

Set `gitlab.ca-file` to a mounted PEM bundle if GitLab uses a private CA. This adds to renod's system trust roots, not the worker's. Mount CA certificates separately for Renovate (`NODE_EXTRA_CA_CERTS`) and Git (`GIT_SSL_CAINFO`, including the public roots Git still needs). Confirm that the worker can reach the API and GitLab's advertised HTTPS clone URL. Follow the [worker network guidance](security.md) rather than allowing all private-network or overlay traffic.

## Verify on a test project

1. Start with a disposable project and a dependency with an available update. Check that a manual dry run can read it. Use a dry run until you are ready to test writes, and keep webhook TLS verification on.
2. Test a real default-branch push when the queue is idle. Expect `202`, then check worker logs separately. A feature-branch push or branch deletion should return `204`. In a disposable receiver, check that a wrong or missing credential gets `401` and, in signing mode, a legacy token cannot authenticate a request on its own.
3. When testing writes, confirm Renovate's branch, merge request and Dependency Dashboard are authored by the configured bot. Edit a dashboard checkbox or a `renovate/` merge request description as a human and verify a run is requested. A title-only edit or the worker's own description edit should not queue one.
4. If you require `forks: false`, verify a fork of a private upstream the bot cannot read is excluded. If using a shared group token, verify it still works after a worker finishes and its credential copy is removed. Test protected-branch automerge separately before enabling it.

Use GitLab CE 19.2.0 as the tested baseline for project hooks in signing and legacy-token modes. Verify your runner, TLS setup, and token with the steps above before enabling writes. Do not assume the same behavior on older GitLab releases, with paid group hooks, or with protected-branch automerge.
