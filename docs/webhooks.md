# Provider setup and webhooks

Choose one provider per renod server and queue. The forge sends JSON to `POST /webhook`, for example `https://renod.example.com/webhook`. Use HTTPS and keep certificate verification on. Expose only that POST route to the forge, not `/metrics`, `/healthz` or `/readyz`. Forward the path, raw body and provider headers unchanged. The URL the forge calls is separate from the API endpoint renod uses to reach the forge.

- [GitHub App](#github)
- [Gitea and Forgejo bot accounts](#gitea-and-forgejo)
- [GitLab access tokens and webhooks](gitlab.md)

## GitHub

1. In the account or organization that will own the App, open **Settings**, **Developer settings**, **GitHub Apps**, then **New GitHub App**. Give it a name and homepage URL. Leave user authorization and device flow off; renod authenticates as the App. Leave the webhook inactive while setting up the first test repository. See [GitHub's App registration guide](https://docs.github.com/en/apps/creating-github-apps/registering-a-github-app/registering-a-github-app).
2. Set the [permissions Renovate needs](https://docs.renovatebot.com/modules/platform/github/#running-as-a-github-app):

   | Scope | Access | Permissions |
   | --- | --- | --- |
   | Repository | Read-only | Administration, Dependabot alerts, Metadata (automatically selected) |
   | Repository | Read and write | Checks, Commit statuses, Contents, Issues, Pull requests |
   | Repository | Read and write, if used | Merge queues for merge queue support, Workflows to update workflow files |
   | Organization | Read-only | Members |

3. Record the numeric **App ID** (not the client ID or installation ID). Under **Private keys**, generate and download a PEM. Install the App on the test account with **Only select repositories**, choosing just the test repository. Get organization approval if required. Set `provider: github` and list that repository in `repositories`, for example `example-org/app`.
4. Pass the App ID, PEM and a separate webhook secret as `GITHUB_APP_ID`, `GITHUB_PRIVATE_KEY` and `GITHUB_WEBHOOK_SECRET`. See [Create the credentials Secret](install.md#create-the-credentials-secret) for the Kubernetes example. `github.endpoint` defaults to `https://api.github.com`. For GitHub Enterprise Server, supply its REST API URL, for example `https://git.example.com/api/v3`, not the web UI root. renod uses the PEM to authenticate installation operations, requests Metadata-only tokens for its repository and App bot lookups, and mints a short-lived installation token scoped to one repository per worker run. It does not pass the PEM to the worker.
5. After the first manual dry run, turn on **Webhook active**, enter the HTTPS webhook URL and the same webhook secret, and keep SSL verification on. Subscribe to **Push**, **Issues** and **Pull request**. GitHub sends installation and installation-repository events to the App automatically. Issue comments are not needed for Dependency Dashboard checkbox edits. Preserve `X-Hub-Signature-256` and `X-GitHub-Event`.
6. In the App's **Advanced** settings, inspect recent deliveries. A valid `ping` returns `204`. Push a commit to the default branch of the allowed test repository and look for `202`, then check the worker run separately. This tests delivery even if the worker is still in dry-run mode.

| GitHub event | When it requests a run |
| --- | --- |
| `push` | A push to the default branch, not deletion of that branch. |
| `issues` | `edited` with a body change in the payload, when the App bot authored the issue. This includes Dependency Dashboard checkbox edits. |
| `pull_request` | `closed` or `edited` with a body change in the payload, if the head branch starts with `renovate/`. |
| `installation` | `created`, for repositories in the delivery that the installation can still access. If the `repositories` list is omitted or null, renod uses the current installation list. |
| `installation_repositories` | `added`, for added repositories that the installation can still access. |

For `issues` and `pull_request`, renod ignores events from its own App bot or without a sender ID. Other bots can trigger runs unless you set `github.ignore-bots: true` (`GITHUB_IGNORE_BOTS=true`). This does not affect pushes or installation events. An unavailable App bot lookup can return `503` on an otherwise qualifying issue or pull request; pushes and installation events do not depend on that lookup. Renovate's `ignorePrAuthor` setting does not change which issue authors qualify for webhooks.

## Gitea and Forgejo

Use the native provider for the instance. For example, this Gitea instance is installed under `/forge/`:

```yaml
provider: gitea
repositories:
  - example-org/app
gitea:
  endpoint: https://git.example.com/forge/
```

For Forgejo, replace `provider: gitea` with `provider: forgejo` and `gitea:` with `forgejo:`. Use the HTTPS instance root, including any subpath, without `/api/v1`. The instance must advertise exact HTTPS clone URLs under that root, such as `https://git.example.com/forge/example-org/app.git` for the example. renod passes the root to Renovate and adds `/api/v1` for its own API requests.

Create a dedicated non-admin bot and grant it write access only to the intended repositories. In the bot's application settings, generate a personal access token with `read:user`, `read:organization`, `write:repository` and `write:issue`. renod needs `read:user` for its authenticated `/user` lookup. Forgejo tokens restricted to **Specific repositories** cannot perform that lookup; restrict the bot's memberships instead. Enable pull requests for the target repositories and issues if you use the Dependency Dashboard. See Renovate's [Gitea](https://docs.renovatebot.com/modules/platform/gitea/) and [Forgejo](https://docs.renovatebot.com/modules/platform/forgejo/) platform guides for optional scopes such as package access.

Set `GITEA_TOKEN` and `GITEA_WEBHOOK_SECRET`, or `FORGEJO_TOKEN` and `FORGEJO_WEBHOOK_SECRET`, from your secret store. Use a distinct webhook secret for each instance, separate from the token. Every run receives a copy of the same token; `repositories` limits what renod queues, not what a worker can access with that token. renod removes the per-run credential copy but does not revoke the shared token. Use a separate bot and queue for each trust boundary. When rotating, use the same bot identity and account for active runs that still hold the old token.

If the forge uses a private CA, set `gitea.ca-file` or `forgejo.ca-file` to a PEM bundle available to renod. This does not configure worker trust. Supply the worker with its own CA bundle for Node (`NODE_EXTRA_CA_CERTS`) and Git (`GIT_SSL_CAINFO`, including any public roots Git needs). Follow the [worker network guidance](security.md#limit-network-access) when allowing access to the forge.

In repository webhook settings, add a native **Gitea** or **Forgejo** hook, not the GitHub compatibility hook. Use the same URL and secret, set the content type to `application/json`, and select **Push**, **Issues** and **Pull requests**. Preserve the `X-Gitea-Signature`, `X-Gitea-Event` and `X-Gitea-Event-Type` headers for Gitea, or the `X-Forgejo-*` equivalents for Forgejo. renod requires both native event headers to name the same supported event. Forgejo also sends Gitea compatibility headers; configure `forgejo` rather than relying on those aliases. Use a real push to verify delivery; a UI test send that does not match the event rules may return `204`.

| Gitea or Forgejo event | When it requests a run |
| --- | --- |
| `push` | A changed default-branch push, not deletion of that branch. |
| `issues` | `edited` if the body actually changed and the worker bot authored the issue. |
| `pull_request` | `closed` or `edited` with an actual body change, if the head branch starts with `renovate/`. |

For issue and pull request deliveries, renod ignores the worker bot and missing sender IDs. Other bots can trigger runs. renod looks up the repository again to check its ID, state and current read and write access. An empty or mirrored repository, or one with pull requests disabled, is not eligible. Keep the periodic sweep enabled to discover newly accessible repositories and catch missed deliveries.

## Queue binding

An authenticated server binds its queue to the selected provider, API endpoint and principal. With Kubernetes it creates the immutable `renod-provider` Secret in the **Jobs namespace**. Do not create it by hand or confuse it with the server's credentials Secret. It contains `instance` (a fingerprint of the provider and endpoint) and `principal` (the numeric GitHub App ID or the numeric bot account ID on the other forges), not the App key, API token or webhook secret. With the Docker or local runner the queue binding lives in `jobs.state-dir` instead. See [Runners](runners.md).

Changing keys or tokens for the same principal does not change the binding. Use a fresh queue when changing provider, endpoint or principal. Do not roll the old `renovate-server` binary and `renod` together against the same Kubernetes queue: they use different Job labels, Lease names and Secret names. See [Operations](operations.md) for changing or migrating a deployment.

## Responses and delivery checks

renod filters repositories by `repositories`, excludes archived and disabled repositories, and excludes forks if `forks: false`. Delivery, scheduling and execution are separate: `202` does not mean the worker has started or finished. A webhook can promote a waiting scheduled run or request a rerun while one is active.

| HTTP status | Meaning |
| --- | --- |
| `202` | At least one run request was accepted. It may update an existing queue entry. |
| `204` | No run requested, for example a valid GitHub `ping` or a delivery that does not match the event or repository rules. |
| `400` | Unreadable body, invalid JSON or invalid event data, such as a missing installation ID on a GitHub installation event that requires it. |
| `401` | Missing, malformed or incorrect webhook authentication. For Gitea and Forgejo, the content type must also be JSON. |
| `404` | No handler for this path, or GitLab webhooks are disabled. |
| `413` | Body exceeds 25 MiB. Your proxy may impose a lower limit. |
| `500` | renod could not process or queue at least one run request. |
| `502` | A required forge API lookup failed, such as listing GitHub installation repositories. |
| `503` | Queue binding is not ready, a required identity lookup is unavailable, or delivery processing could not finish in time. |

A failed multi-repository delivery may have queued some repositories already. Redelivering from the forge can request another run if a previous run has finished. Examine the delivery and server logs before redelivery. See [Troubleshooting](troubleshooting.md).
