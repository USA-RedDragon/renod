# Install renod on Kubernetes

Start with one GitHub test repository. This example runs Renovate in dry-run mode and leaves sweeps and webhooks off. For another forge, see [provider setup](webhooks.md). For a single host, see [runners](runners.md).

You need Bash, OpenSSL, `kubectl` with Kustomize support, and access to create namespaces, RBAC and workloads. The example uses [Kubernetes Job failure policies](job-template.md#retry-rate-limited-jobs), stable in Kubernetes 1.31. Your cluster must be able to pull the server and worker images. The server needs the Kubernetes and GitHub APIs. Before running a worker, [check worker egress](security.md#limit-network-access). For webhooks you also need an ingress or gateway and a reachable HTTPS hostname.

## Prepare the manifests

1. Check out or unpack a copy of the source that matches your renod image. Open Bash at the repository root. Set `KUBECONFIG` and make sure the context is the one you want:

   ```sh
   : "${KUBECONFIG:?Set KUBECONFIG to your target cluster file}"
   export KUBECONFIG
   kubectl config current-context
   ```

2. Make a private copy of the [example manifests](../deploy/example/). Keep this Bash session open so `INSTALL_DIR` stays set:

   ```sh
   umask 077
   INSTALL_DIR=$(mktemp -d "${INSTALL_ROOT:-$HOME}/renod.XXXXXXXX")
   cp -R deploy/example "$INSTALL_DIR/example"
   openssl rand -hex 32 | tr -d '\n' > "$INSTALL_DIR/webhook-secret"
   ```

3. In `example/server-config.yaml`, replace `example-org/app` with your test repository's `owner/name`. Pick one with a dependency you expect Renovate to update. Keep `schedule.enabled: false`.
4. In `example/job.yaml`, set `spec.ttlSecondsAfterFinished: 600` so you have time to read the first Job's logs. Leave `dryRun: 'full'` in `example/renovate-config.js`. This file configures the worker, not the server. The example disables onboarding and allows a test repository without its own Renovate config.
5. Replace the placeholder in `example/server.yaml` with a pullable renod image for your cluster architecture. Use a tagged [renod release image](https://github.com/USA-RedDragon/renod/pkgs/container/renod) if available, or an image built from the checkout with the [Dockerfile](../Dockerfile). Pin the image by digest for a repeatable deployment. An image from before the rename does not have the `/renod` binary.

   The line to replace is:

<!-- docgen:code file=deploy/example/server.yaml region=server-image -->
```yaml
image: registry.example.com/example-org/renod:replace-me
```
<!-- /docgen:code -->

The `renod` namespace holds the server and its App credentials. The `renod-jobs` namespace holds the Jobs, per-Job token Secrets and coordination records. The Jobs namespace enforces the restricted Pod Security profile. The example includes a Service but does not install an ingress, a TLS certificate or a network policy.

## Create the credentials Secret

[Register and install a GitHub App](webhooks.md#github) on the test repository. Leave its webhook inactive. Save the downloaded private key as `$INSTALL_DIR/github-app.pem`.

Enter the numeric **App ID**, not the Client ID or installation ID. This command replaces the placeholder manifest without creating a Kubernetes resource. It writes encoded, not encrypted, credentials to the private copy. Do not commit it.

```sh
read -r -p 'GitHub App ID: ' APP_ID
chmod 600 "$INSTALL_DIR/github-app.pem"
kubectl -n renod create secret generic renod-github \
  --from-literal="app-id=$APP_ID" \
  --from-file="private-key=$INSTALL_DIR/github-app.pem" \
  --from-file="webhook-secret=$INSTALL_DIR/webhook-secret" \
  --dry-run=client -o yaml > "$INSTALL_DIR/example/credentials.yaml"
```

The Deployment reads that Secret into `GITHUB_APP_ID`, `GITHUB_PRIVATE_KEY` and `GITHUB_WEBHOOK_SECRET`. It is not the queue binding Secret.

For another provider, replace `provider: github` and add that provider's endpoint settings in `example/server-config.yaml`. Replace the App credential keys and the matching `secretKeyRef` entries in `example/server.yaml` with the token and webhook settings from [provider setup](webhooks.md). Keep `POD_UID` and the Role unchanged. Use a separate Jobs namespace if another provider already uses this queue.

## Deploy without writes

```sh
kubectl apply --server-side -k "$INSTALL_DIR/example"
kubectl -n renod rollout status deployment/renod --timeout=180s
kubectl -n renod-jobs get secret renod-provider
```

The server creates <!-- docgen:const pkg=internal/job/kubernetes name=bindingName -->`renod-provider`<!-- /docgen:const --> before it becomes ready. This immutable binding Secret records the provider instance and App or bot account. It does not store a token or private key. Do not supply your own binding or delete it while a deployment is using the queue. The [example RBAC](../deploy/example/rbac.yaml) allows the server to create the binding and manage Leases, Jobs and token Secrets in `renod-jobs`.

The example uses two replicas and sets `POD_UID` from `metadata.uid`. A server container restarting in the same Pod can take back its own Lease without waiting for the lease duration to elapse. A replacement Pod has a new UID and cannot do that. Keep `POD_UID` scoped to one server process in each Pod.

## Run one repository manually

Use the same `owner/name` as in the server config. `queued` means the request was recorded, not that the worker succeeded.

```sh
kubectl -n renod exec deployment/renod -- \
  /renod --config /etc/renod/config.yaml run example-org/app
```

Pick the test Job from the list. If there are several, match the Job name in the server's `Run started` log. If the wait fails, see [troubleshooting](troubleshooting.md).

```sh
kubectl -n renod-jobs get jobs
read -r -p 'Job name: ' JOB_NAME
kubectl -n renod-jobs wait --for=condition=complete "job/$JOB_NAME" --timeout=300s
kubectl -n renod-jobs logs "job/$JOB_NAME" -c renovate --tail=100
```

Check the log for the dependency and update you expected. A completed Job does not prove there were updates. Verify that no branches, pull requests or issues changed on GitHub. For more detail, set the worker's `LOG_LEVEL` to `debug` in the template, [apply the change](#apply-config-changes), and run the test again. Remove the debug setting afterward.

## Go live

1. Leave sweeps and webhooks off and stop sending manual requests. Wait for all queued and running test Jobs to finish. A waiting Job keeps its Pod template but gets the contents of its named ConfigMap when the Pod mounts it.
2. Remove `dryRun: 'full'` from `example/renovate-config.js`. Decide whether to require repository config or enable onboarding. [Apply the changes](#apply-config-changes), run the same test repository manually and check what Renovate wrote. To stop writes again, pause new triggers, let runs finish, restore dry-run mode and apply it. This does not undo changes already made on GitHub.
3. Remove the test TTL for the default of no finished Job history, or [set a retention period](job-template.md#keep-job-history). Enable `schedule.enabled` if you want sweeps. Keep the App installation and `repositories` restricted to the test repository until you are ready to expand. [Apply the changes](#apply-config-changes).
4. For webhooks, route `https://renod.example.com/webhook` to Service `renod`, port `8080`, in namespace `renod`. Forward the exact path, body and provider headers. Keep `/metrics`, `/healthz` and `/readyz` private. In the App settings, use the same URL and the value in `$INSTALL_DIR/webhook-secret`. Follow the [GitHub delivery checks](webhooks.md#github) before widening access.
5. Store the App PEM and signing secret in your secret manager. Keep the nonsecret config for later upgrades. Remove the local credential copies when you no longer need them.

## Apply config changes

The example uses stable ConfigMap names. Restart the server after changing its config or Job template. The restart also loads changed credentials from the server Secret. Keep provider identity, namespace and queue settings the same on both replicas during a rollout.

```sh
kubectl apply --server-side -k "$INSTALL_DIR/example"
kubectl -n renod rollout restart deployment/renod
kubectl -n renod rollout status deployment/renod --timeout=180s
```

The binding and RBAC for the renamed deployment, the first Job, webhooks, and the rollout still need a fresh cluster run. The earlier v0.3.0 install procedure was exercised on kind.
