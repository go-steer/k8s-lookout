# The triage eval on GKE

The hosted GKE MCP arm (#921) reaches clusters through the GKE API, so it
can't see the kind cluster. These scripts bring up a small GKE cluster in
the current project for the whole eval to run on. Every arm runs there, so
the comparison stays like for like.

```sh
dev/evals/triage/gke/up          # cluster and examples stack
dev/evals/triage/gke/grant-iam   # the IAM step: review it, then run it yourself
# export the KUBECONFIG / LOOKOUT_EXAMPLES_CONTEXT / TRIAGE_GKE_* lines up prints
dev/evals/triage/run run ...     # as on kind
dev/evals/triage/gke/down        # deletes everything up and grant-iam created
```

- **Cluster:** zonal Standard, 2 × e2-standard-4, named `triage-eval-gke`,
  labelled `purpose=triage-eval-gke`. It's Standard, not Autopilot, because
  cases use hostPorts, DaemonSet nodeSelectors and node-pinned pods.
  `ZONE`, `CLUSTER` and `PROJECT` in `env` can be overridden.
- **Kubeconfig:** written to its own file (`$OUT/kubeconfig`), never to
  `~/.kube/config`. The runner refuses any context but the one in
  `LOOKOUT_EXAMPLES_CONTEXT`.
- **The arm's identity:** the Kubernetes service account
  `triage-eval/gke-mcp-reader`, used as a Workload Identity Federation
  principal. There's no Google service account, no impersonation and no
  key; this is the scheme core-agent's `examples/gke-deploy` uses. For each
  run the runner mints a short-lived token for that service account, and
  core-agent swaps it for a Google token through STS.
  - **IAM:** the principal holds `roles/mcp.toolUser`,
    `roles/container.clusterViewer` and `roles/aiplatform.user`, the three
    roles the example gives its agent. core-agent has one Google identity
    per process, so its Vertex model calls go out as this principal too.
    None of the three grants Kubernetes object reads.
  - **RBAC:** the API server sees the principal as the user
    `serviceAccount:<project>.svc.id.goog[triage-eval/gke-mcp-reader]`. The
    runner binds that user to the same grants as `triage-eval-reader`, so it
    reads exactly what the other arms read.
  - **Why not an impersonated service account:** the first version did
    that, and in `gke-demos-345619` an org policy denies people
    `iam.serviceAccounts.getAccessToken` even with the role granted.
- **Kind-only cases:** cases with `requires = ["kind"]` name the kind
  cluster's nodes or its custom zone label, or stop a node container. The
  runner allows `kind` on its own against the kind cluster and skips those
  cases anywhere else. `ho3-spread-label`'s fault, a spread constraint on
  `topology.kubernetes.io/zone`, isn't a fault on GKE at all, because every
  GKE node carries that label.
- **Sentinel image:** the runner can't build the sentinel from the tree
  here, because GKE nodes can't pull a local image and it pushes to no
  registry. It runs the released image (`examples/sentinel/up`'s default),
  warns on stderr, and records `"source": "released"` in `meta.json`. Pass
  `--sentinel-image` with an image the nodes can pull to run other code
  (#920; see the main README's "The sentinel's image").
