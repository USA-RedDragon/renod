# Limit what renod and workers can access

## Separate credentials and workloads

1. Keep the App private key or bot token and webhook secret in the server namespace. Limit who can read them, exec into the server, or change its Deployment. Store credentials outside Git. Use Kubernetes Secret encryption at rest and restrict backup access.
2. Dedicate the Jobs namespace to one queue. The [example RoleBinding](../deploy/example/rbac.yaml) grants the server ServiceAccount access in `renod-jobs`, not cluster-wide. The Role omits Secret listing but allows reading Secrets by name. Anyone allowed to create Jobs there can mount Secrets from the namespace. Do not grant that access to ordinary users or put unrelated credentials there.
3. Do not mount the Kubernetes service account token into workers. Use the restricted Pod Security profile and the [worker template controls](job-template.md#harden-the-pod). Do not mount host paths, engine sockets, or unrelated Secrets.
4. On a host runner, protect the private queue and credential files. Give the engine socket to renod only. The [local runner](runners.md#local-runner) runs as the server user and does not isolate repositories from credentials or other files.

## Kubernetes permissions

The server needs the verbs in the example Role:

<!-- docgen:code file=role.example.yaml -->
```yaml
apiVersion: rbac.authorization.k8s.io/v1
kind: Role
metadata:
  name: renod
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

The `run` command on a bound Kubernetes installation needs `list`, `create`, and `patch` on Jobs and `get` on the `renod-provider` Secret. Let the server create the binding. The GitHub `run` command can initialize an unbound queue, but that requires reading `renod-revocations` and creating the binding Secret. Do not grant the extra permissions if the CLI only uses an existing queue.

## Token lifetime and failure windows

- GitHub workers get a repository-scoped App installation token. The server saves it before starting the run and revokes it at cleanup before deleting the stored copy. A failed revocation can keep the copy in storage until the server retries or the token expires. A requested rerun can start while cleanup is pending.
- GitHub repository discovery and App bot identity lookup use installation-wide Metadata-read tokens. The server attempts to revoke them too. Failed releases of unused tokens can be saved for retry, in `renod-revocations` on Kubernetes or `releases.json` on a host runner. A crash before persistence, a lost mint response, or deletion of an active Job or its Secret can leave a token valid until expiry. Do not delete run records to revoke a token.
- The GitHub App token lifetime is one hour. Repair a damaged revocation record without discarding live entries. Delete the record only while the server is stopped and it is empty or every entry is over an hour old. The age of the file or Secret does not tell you when an individual token was added.
- Gitea, Forgejo, and GitLab workers get copies of a shared bot token and can access everything that token can. Repository globs restrict scheduling, not token permissions. Separate repositories that do not trust each other into different deployments and accounts. renod removes worker copies but never revokes the shared token. To rotate it, replace it in the server, wait for old jobs to finish, then revoke the old token at the forge.

## Limit network access

1. Expose only `POST /webhook` to the forge through your HTTPS ingress or gateway. Terminate TLS there and preserve the original body and headers. Keep `/healthz`, `/readyz`, and `/metrics` private. Restrict server egress to required APIs and DNS.
2. Give workers no incoming connections. Start with deny-by-default egress using a Kubernetes CNI that enforces NetworkPolicy, or a firewall or egress gateway for the Docker network. Allow controlled DNS, the forge and its clone endpoint, required registries, and other endpoints used by your package managers. Worker containers do not need the Kubernetes API or Docker socket.
3. Block private and internal networks, Pod and Service networks, node addresses, link-local and metadata services, and overlay or VPN ranges such as Tailscale. Make narrow exceptions if an approved forge or registry is private. Enforce both IPv4 and IPv6. Standard NetworkPolicy has no hostname allowlist, and NAT can change how CIDR rules match. Verify allowed and blocked destinations from a sample worker before running real jobs. The install example does not supply these controls.
