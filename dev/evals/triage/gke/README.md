# The triage eval on GKE

The hosted GKE MCP arm (#921) reaches clusters through the GKE API, so it
can't see the kind cluster. These scripts bring up a small GKE cluster in
the current project for the whole eval to run on. Every arm runs there, so
the comparison stays like for like.

```sh
dev/evals/triage/gke/up          # cluster, examples stack, the arm's service account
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
- **The arm's identity:** the service account `triage-eval-gke-reader`. In
  IAM it holds `roles/mcp.toolUser`, `roles/container.clusterViewer` and
  `roles/aiplatform.user`, the three roles core-agent's `examples/gke-deploy`
  gives its agent. core-agent has one Google identity per process, so its
  Vertex model calls go out as this account too. None of the three grants
  Kubernetes object reads. The eval runner binds the account in RBAC to the
  same grants as `triage-eval-reader`, so it reads exactly what the other
  arms read. The operator gets `serviceAccountTokenCreator` on that one
  account to mint its tokens. No key is created.
- **Kind-only cases:** cases with `requires = ["kind"]` name the kind
  cluster's nodes or its custom zone label, or stop a node container. The
  runner allows `kind` on its own against the kind cluster and skips those
  cases anywhere else. `ho3-spread-label`'s fault, a spread constraint on
  `topology.kubernetes.io/zone`, isn't a fault on GKE at all, because every
  GKE node carries that label.
- **Sentinel image:** `examples/sentinel/up`'s default, the released image,
  as on kind (#920).
