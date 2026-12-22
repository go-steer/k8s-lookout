# Changelog

All notable, user-visible changes to k8s-lookout.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

## [0.49.0] - 2026-12-22

**This release changes one instruction in the triage skill, so agents check the workload before blaming the dependency an error names.** An `applogs.error_surge` incident quotes the errors a workload saw, and a 429 or a deadline in them names the service it called. In the watch-path eval, agents took that as the cause and blamed the dependency instead of what changed in the workload. The skill told them to follow the dependency the errors name; it now says the quoted errors are what the workload saw, to check what changed in the workload first (its rollout and its pods' effective limits), and to confirm the dependency's own limits and health before blaming it. No code, flag, output or deploy change.

### Changed

- **The `k8s-triage` skill's app-logs guidance checks the workload before the dependency.** It no longer tells agents to follow the dependency the quoted errors name; it says to check what changed in the workload first (`lookout triage changes`, the pods' effective limits), then confirm the dependency's own limits and health with `bundle`. Not yet measured: the eval arms that load `skills/` didn't run the affected cases. (#960)

## [0.48.0] - 2026-12-18

**This release makes the sentinel open the right session, with the evidence to explain it.** A new opt-in source, `app-logs` (experimental), catches faults that only show up in application error logs, where every pod stays Running and Ready and nothing restarts. It reads each workload's logs on a fixed request budget, judges each workload's error share against its own baseline, and opens a critical session with the workload's bundle and the masked error templates. In the watch-path eval on the blind ho5 set it raised detection from 7 to 10 of 12 faults and opened no sessions on the planted noise. The incident enrichment is now exactly the `lookout bundle` output, and the bundle names a Service's callers and the Services a workload calls, with the client pods that started while the service was down. A storm keyed on something that explains nothing carries the bundles of the workloads it grouped. Fewer false sessions: `degradation.capacity` no longer fires on a scale-up, a rollout surge or a scale-down, and a readiness probe failing while a container starts, while a pod shuts down, or during a run that crashed (`--unhealthy-startup-grace`) no longer opens one. Deploy: the watcher role gains `get` on ConfigMaps and `list` on LimitRanges for the enrichment; the app-logs source uses the `pods/log` `get` the role already holds.

### Added

- **`lookout watch --sources=…,app-logs`: an opt-in source for faults visible only in application error logs (#950, experimental).** Some failures leave every pod Running and Ready with no restart, failed probe or event: a client that fell back to a degraded path, a pool that hits its ceiling, a dependency returning errors. The source reads each workload's logs, one pod per workload per poll and rotating across replicas, under a fixed request budget (`--app-logs-qps`, default 20; workloads with a pod created in the last 15 minutes go first, up to half the budget). It counts error-level lines per minute in-process with the `triage logs` classifier. When a workload's error share rises at least 10 points and 3× above its own 30-minute baseline in at least 3 of the last 8 minutes, it emits `applogs.error_surge` (reason `error_rate_jump`, critical, so it opens a session with the workload's bundle), keyed on the top controller. Critical because the bundle carries the cause where the quoted errors do not: they name the dependency the workload called, and in the watch-path eval (#921) agents given only the alert text blamed that dependency (graded passes 54/108 as a watchboard warning, 69/108 with the bundle, 64/108 for a plain question). `--severity applogs.error_surge=warning` routes it to the watchboard digest instead. The message carries the top masked error templates, never raw lines. A workload that errors from its first line, or above 25% for its whole baseline, never arms. The source clears after 10 quiet minutes. It is never auto-enabled. It reads `pods/log` continuously with the `get` the watcher role already holds, so naming it is the opt-in. New flags `--app-logs-interval`, `--app-logs-window`, `--app-logs-min-baseline` and `--app-logs-qps`. New metrics `lookout_applogs_*` show reads, lines, bytes, cycle time, overruns, and how stale the oldest workload's read is. Benchmarked at about 3 µs per line on 500 workloads × 1000 lines per cycle. One new kind in the v1 ledger (60 names).
- **The bundle names the Services a workload calls: `radius.neighbor relation=callee via=env service=Service/<ns>/<name> env_vars=… ready=R/N` (#941).** This is the other side of the caller lines. Each Service the target's container env names as a host, and that exists, gets a line naming the workload behind it and how many of its pods are Ready now. The same matching rules apply: `<svc>.<ns>[.svc…]` in any namespace, a bare `<svc>` in the target's own, and the host must start the value or follow `//`, `@`, a comma, a semicolon or whitespace. A bundle about a client now shows the service it depends on and whether that service is up, with no need to follow the URL by hand. A Service in another namespace costs one Service List and one pod List there. A refused read is `skipped=callees`, and the bundle is partial. The sentinel looks only in the namespaces it watches. At most 10 lines, then `more_callees=N`.
- **Start timing on both sides of a call: `started_before_target_ready=` on a caller line, `target_started_before_ready=` on a callee line (#940, #941).** Each names the client pods whose containers last started after the service's current pods were created and before any of them was first Ready. With a Recreate rollout or a single replica, that window is the outage. A client that loads a dependency only at startup and falls back when it is down stays degraded after such a start, with every pod Ready and identical in spec. In the blind `ho5-stuck-fallback` case, the one `offers-api` pod that started while `segment-store` was restarting is what kubectl agents found by comparing start times by hand. Caller lines also carry `pods=N`, so "1 of 5" is visible. No new reads. A window is claimed only when the Service existed a minute before it opened: on a first deploy every client starts beside the service it calls, which is no outage.
- **A storm whose key explains nothing carries the bundles of the workloads it grouped (#939).** The storm inject used to bundle its ancestor only. A storm keyed on a Ready, schedulable Node with no pressure, on a Namespace, or on a key that names no object (the cluster, a registry host) now carries the bundles of the distinct top workloads of its representative incidents instead: up to 3, in arrival order, sharing `--enrich-cap`. The head says which (`members_bundled=`), and for a Node that it is Ready (`node_ready=True`). In the watch-path run of `ho5-conn-ceiling` on GKE, the failing `wishlist-api` pod and an unrelated flapping pod shared a node. The storm inject was the 21 KB node bundle, and root-cause recall fell from 31/36 with a plain question to 18/36. A Namespace storm's inject was a single header line. A NotReady, pressured or cordoned Node, a workload, and an object with a blast radius are bundled as before.

- **The bundle names a target Service's callers: `radius.neighbor relation=caller via=env calls=Service/<ns>/<name> env_vars=…`, one line per workload whose pods address the Service in an env value.**
  - In the watch-path run of the blind `ho5` cases, the agents saw a store's connection ceiling but not which workload opened the connections, because nothing in the target's namespace pointed back at the caller. A kubectl agent finds it by grepping every pod's env.
  - A caller is a pod outside the target whose container env holds the Service's address as a literal value: `<svc>.<ns>` (with or without `.svc` and the cluster domain) from any namespace, or the bare `<svc>` host from the Service's own namespace. Pods fold into their controller (a ReplicaSet's pods into its Deployment); a bare pod is named as itself. The search covers the Services in the target's namespace that select its pods, plus the target itself when it is a Service. At most 10 callers, sorted, then `more_callers=N` on the last line. Names only: the line carries the variable names, never their values.
  - The search lists pods cluster-wide, once per bundle, shared with the host-port check. A bundle whose target no Service selects reads nothing more. A refused List is `skipped=callers` on the head, and the bundle is partial. The sentinel's enrichment searches only the namespaces it watches.

### Changed

- **`degradation.capacity` no longer fires on a scale-up, a rollout surge or a scale-down.** The source measured the ready ratio, and a Service that grows adds endpoints before they are Ready: 4/4 → 4/6 during a 4 → 8 scale-up read as a 33% capacity decline, though no ready endpoint was lost. In the watch-path eval (#921), two of the seven detected blind faults were detected only this way: a decoy rollout's surge and the scale-up that triggered a logs-only fault. A step now counts as downward only when the ready count and the ratio both fall. The loss is the smaller of the ratio drop and the share of the window's peak ready endpoints gone, so a total that grows cannot inflate it. With a constant total nothing changes: 5/5 → 4/5 → 3/5 fires as before. Losing ready endpoints during a scale-up still fires, and a ready count back at its peak also clears the incident. The message reports `lost` where it reported `drop`. Terminating endpoints are left out of both counts: the API always reports a deleted pod's endpoint not Ready during its grace period, so a scale-down 6 → 2 still read as 2/6 until the pods were gone (seen live in the eval's `ho5-replica-fight`, where it paged critical).

- **`lookout watch` no longer opens a session for a readiness probe failing while its container is still starting (`--unhealthy-startup-grace`, default 2m, experimental).** The kubelet probes a port nothing listens on yet several times in a container's first seconds, so the 3-event debounce alone was crossed by every slow-starting pod of every rollout. In the watch-path eval it opened 6 sessions while the fixtures were still deploying. An `Unhealthy` event is now dropped when its container has not been Ready since it last started and the failures fall within the grace of that start, or when they all came before its first Ready, or belong to a run that crashed within the grace (the restart is the crash-loop gates' signal). A readiness failure from a pod being deleted, or already gone, is dropped too: a rollout's last probe of the pod it replaced (`gate="unhealthy_shutdown"`). A container still not Ready past the grace fires as before, liveness failures are never dropped, and anything the pod cache cannot confirm goes through. Counted on `lookout_events_filtered_total{gate="unhealthy_warmup"}`; `0` disables it.

- **The sentinel's incident enrichment is now the `lookout bundle` output: the same function builds both (`bundle.Build`), and a test pins them equal.**
  - Enrichment had its own assembly, which predated most of the bundle's work. It lacked the ConfigMap values the pods read, the HorizontalPodAutoscalers and `scale.foreign_writer`, LimitRange defaults, revisions, deletions and folding, and with `--storm=on` its live-graph path skipped the events and edges sections. An agent opened from an inject now starts from what it would get by running `lookout bundle` on the same target, cut to `--enrich-cap` at section boundaries as before.
  - Storm sessions get the bundle of what the storm grouped under: a workload ancestor (a ReplicaSet whose pods all failed, a Deployment) gets its top workload's full bundle, a Node ancestor the node bundle. Other ancestors keep the blast radius from the live graph. Before, every storm carried the radius alone.
  - Deploy: the watcher role gains `get` on ConfigMaps (for the values; `list` already returned them) and `list` on LimitRanges, in the base manifests, the Helm chart, and the `scope-namespaced` and `no-secrets` components. Without them the enrichment degrades to a bundle without those lines.

## [0.47.0] - 2026-12-15

**This release puts the whole object in front of a troubleshooting agent in one lookout call.** `triage spec` and the bundle (MCP `k8s_triage_workload`) now carry the target's complete spec (`spec=`: every field the object sets, minus the API server's defaults, #918) and its complete status (`status=`), plus `quantity_notes=` when a request or limit almost certainly has the wrong unit, such as a `512m` memory limit. They also show ConfigMap values: `triage spec ConfigMap/…` and the bundle, for every ConfigMap the target's pods use, with credential lines in config files masked; Secrets stay keys-only. The sentinel's incident enrichment carries the complete spec and status whenever they fit `--enrich-cap`. The bundle now names a writer of the replica count other than the HorizontalPodAutoscaler (`scale.foreign_writer`), such as a GitOps sync or a CronJob fighting the autoscaler. Other additions say what holds a stuck deletion, which placement term or host port keeps a pod Unschedulable, which source wins for a variable set twice, and what a refused ServiceAccount is bound to. The default bundle is smaller (`--verbose` restores the old output), and Go 1.26.12 with `golang.org/x/net` v0.64.0 clears five advisories.

### Added

- **The bundle names a writer of the replica count other than the workload's HorizontalPodAutoscaler: `scale.foreign_writer` in the delta section.**
  - A GitOps sync, a CronJob or a `kubectl scale` that keeps setting `spec.replicas` fights the autoscaler: every write scales the workload down, the autoscaler scales it back, and every scale-down deletes pods and their connections with nothing crashing. In the blind `ho5-replica-fight` case every lookout run with Sonnet blamed the HPA's own configuration, while the agents that listed CronJobs cluster-wide found the sync job.
  - The evidence: a scale-down of the current ReplicaSet to a size no `SuccessfulRescale` event of the autoscaler announced (`foreign_scales=`), or, when the event aggregator has combined the Deployment's scale events and the scale-down is gone from them, the autoscaler scaling up to a size it already reached while announcing no scale-down (`hpa_scale_ups=`). managedFields name the writer at the moment of the scale-down (`writer=`), else the object's recent writers (`recent_writers=`), and the current owner of `spec.replicas` (`replicas_owner=`). A server-side-apply manager owning `spec.replicas` under an autoscaler with no fight yet is an info line.
  - The autoscaler's own writes are recognized by manager: `kube-controller-manager` upstream, `vpa-recommender` on GKE, both through the scale subresource. The bundle now lists the namespace's HorizontalPodAutoscalers; a refused List is a `skipped=horizontalpodautoscalers` note on the head.
- **`status=` beside `spec=`: the target's complete status, flattened the same way, and `quantity_notes=` on `spec.container` for a request or limit whose unit is almost certainly a mistake.**
  - `status=` carries what the dedicated details pick from: every condition with its reason and message (healthy ones too; `spec.condition` lines still list only the abnormal ones), each container's state, last state, restart count and readiness, an indexed Job's `completedIndexes` and `failedIndexes`, a rollout's replica counts. Same kinds as `spec=`, same 64 KiB guard; a container status's repeated `volumeMounts` and `user`, and the plural `hostIPs`/`podIPs`, are left out. In the watch path's incident enrichment it rides with `spec=` when the bundle fits (below).
  - `quantity_notes=` states the arithmetic a reader skips: `limits.memory=512m is 0.512 bytes (m = milli; MiB is Mi)`, memory with no unit under 1 MiB is bytes, cpu with no unit at 64 or more is whole cores. In the blind held-out runs a `512m` memory limit was read as 512 MiB by every model on every surface but raw kubectl YAML, and not always there either.
- **ConfigMap values: `triage spec ConfigMap/…` renders each data key with its value on a `spec.config_data` line, and the bundle's spec section carries the values of every ConfigMap the target's pods use.**
  - Until now a ConfigMap rendered as key names and byte sizes only. In the blind held-out runs on GKE, after the complete spec (#918) closed the other gaps, the cases lookout still lost to kubectl were the ones whose answer was in a ConfigMap value: a bind address of `127.0.0.1`, an index list a Job reads. kubectl agents read the value; lookout agents could not.
  - The bundle reads with a Get each ConfigMap the pod template uses through a volume (plain or projected), `envFrom` or an env `configMapKeyRef`, so the value is in the first call. Beside `env_shadows=`, the shadowed ConfigMap value is now on the page too. The cluster CA bundle (`kube-root-ca.crt`) is left out. A bundle told not to read ConfigMaps (`--lists=all,-configmaps`) or refused the Get shows none, and the watch path's incident enrichment is unchanged.
  - Secrets stay keys-only. ConfigMap values pass the sanitizer as before (a credential-named key's value is `[REDACTED]`), and now also a line-by-line pass for config files (`emit.MaskConfigText`): a `password: …`, `db.password = …` or `"client_secret": "…"` line inside an `app.yaml`, `.properties`, `.env` or JSON value is masked by its key, which `MaskString` alone documented as a recall gap. A value past 64 KiB is cut at a line boundary with `…(truncated, NB more)`.
- **`triage spec` and the bundle's spec section now carry the target's complete spec: `spec=` on its `spec.resource` line, every field the object sets as `path=value` pairs, with the API server's defaults left out (#918).**
  - lookout's dedicated renderers pick fields, and a model reading the bundle took a field none of them picked as one that isn't set. In the blind held-out runs on kind and GKE, most of the cases lookout lost to kubectl came down to such a field: a rollout that added `dnsPolicy: Default`, a `512m` memory limit, a Job's `backoffLimitPerIndex`, a StatefulSet's `OrderedReady` pod management, a ConfigMap volume's `items` list, a paused Deployment. kubectl and code-mode agents read the whole object, so they never had this blind spot. Adding renderers one field at a time would not close it, so the spec section now carries everything and the dedicated details stay beside it as what lookout derives.
  - For a Pod, Deployment, ReplicaSet, StatefulSet, DaemonSet, Job, CronJob or Service, a value is left out only when it equals the default the API server would have written (`dnsPolicy: ClusterFirst`, `terminationMessagePath`, probe timings, the 25%/25% rolling update, …), plus what admission adds to every pod: the projected ServiceAccount token volume and the 300s not-ready/unreachable tolerations. A field the table does not know is always rendered, so a field absent from `spec=` is at its default, never hidden. A few defaults stay because they explain behavior on their own: a StatefulSet's `podManagementPolicy`, a Job's `backoffLimit`, `parallelism` and `completions`, and `replicas`. Every other kind keeps rendering its whole sanitized spec, as before.
  - Secrets are masked exactly as on every other output path; the sanitizer already masks env values, credential flags and Secret data on the object itself, before any rendering. There is no size cap short of a 64 KiB guard against a pathological custom resource (it was 4 KiB, for the kinds without a renderer): on a GKE cluster the largest pod template, a system DaemonSet, flattens to about 19 KiB, and an application workload to 0.5–2 KiB.
  - `rollout.revision`'s `changed=` now names any pod-template field that differs between revisions, not only the rendered ones. The existing names stay (`keeper:command`, `image_pull_secrets`); other fields follow by their own names (`dnsPolicy`, `keeper:securityContext`, `annotations` for a `kubectl rollout restart`). Names only, never values. The `pod-template-hash` label every ReplicaSet gets is not a change.
  - In the sentinel's incident payloads, `spec=` (and `status=`) ship when the whole enrichment bundle fits `--enrich-cap` with them, and are the first thing dropped when it does not, before any section is cut (see Changed).
  - The tool descriptions no longer call `triage spec` "kubectl describe, but…", which suggested completeness it did not have.
- **A container that sets the same variable more than once now says which source wins: `env_shadows=DB_HOST(env over ConfigMap/reconciler-config)` on its `spec.container` line (#910, part of #907).**
  - In the blind `ho2-reconciler` case the bundle showed both the `env` entry and the `envFrom` ConfigMap, but not that the first hides the second. Every lookout-only Haiku run hedged on precedence, and some advised editing the ConfigMap, which changes nothing. The kubelet's rule is fixed (envFrom sources in order, then env entries in order, each over everything before it), so lookout now applies it and puts the result beside `env=` and `env_from=`.
  - It covers an `env` entry over an `envFrom` ConfigMap or Secret key (the source's `prefix` applied), one `envFrom` source over an earlier one, and duplicate `env` entries, where the last wins (`env over earlier env`). Names only: no value is read for it. The ConfigMap and Secret key names come from the objects the bundle's one List pass already reads for `state edges`' missing-key check, which keeps key names and drops values at List time, so no new read and no new RBAC. Only data keys count, since the kubelet never puts a ConfigMap's binaryData into the environment. Capped at 8 variables then `+N more`, and omitted when every variable is set once.
  - Where the keys are not known, the detail is left out rather than guessed. A source whose List was refused (the bundle head's `skipped=` names it) adds nothing. `triage spec`, which reads only its target, reports duplicate `env` entries alone. The sentinel's enrichment bundle carries the same field. `rollout.revision`'s `changed=` ignores it, because a change to it is already a change to `env`.
- **A stuck deletion now says what holds it: every object lookout reports while it is being deleted carries `finalizers=` and `deleting_for=`, and a pod held in deletion is a finding of its own (#908, part of #907).**
  - In the blind `ho2` set, every lookout-only run on a StatefulSet whose pod was held by a finalizer got as far as "stuck terminating, StatefulSet blocked" and then guessed between a finalizer, the kubelet and a volume detach; several recommended a force delete, which clears none of them. A kubectl user's next read is the pod's `metadata.finalizers`; the bundle now carries it next to the symptom.
  - New `pod.terminating` in `triage delta` (so in `scan`, `health`'s crashloops category, and the bundle's delta section): a deleted pod that still exists more than a minute past its `deletionTimestamp`, which for a pod is the end of its grace period. It is reported whatever the phase reads. The kubelet sets a terminal phase once the containers exit, so a pod held only by a finalizer read Succeeded (silent) or Failed (`pod.failed`, as if it had crashed). It replaces any other pod finding for that pod. Details: `deleting_for=`, `finalizers=` (raw names, which identify the controller that should remove them), `running=N/M` (containers, sidecars included, the kubelet last reported running: `0/M` means it is done and only the finalizers or its final confirmation remain), `node=`, and `node_ready=False|Unknown|missing` when the Nodes were read and that node cannot confirm the deletion. The message is the reading of those fields; they stay beside it.
  - A StatefulSet's `workload.rollout` names its pods stuck in deletion in `terminating_pods=` (first three, then `+N more`): the controller recreates an ordinal only after the old pod object is gone, so the two findings are one story.
  - Any object being deleted carries the same `deleting_for=` and `finalizers=`: `spec.resource` in `triage spec` (so a bundle target being deleted), every `triage list` row (where kubectl shows Terminating, including a PVC held by `kubernetes.io/pvc-protection`), a bundle radius neighbor, and `state kcc`'s DeletionBlocked findings (`finalizers=` beside its existing `age=`). A finalizer on an object nobody deleted is not shown.
  - The bundle lists the namespace's PersistentVolumeClaims when the target's pods mount one, as it reads LimitRanges only when a pod needs one, so the claim a stuck ordinal holds is in its radius section with what holds it. A claim being deleted is never folded into `radius.healthy`. A refused claims List adds `skipped=persistentvolumeclaims` to the head and leaves each claim `observed=unknown`.
  - No new RBAC: the shipped ClusterRole and the built-in view role already list PersistentVolumeClaims.
- **An Unschedulable pod's `placement=` now judges the host ports it asks for, and names the pod already holding one (#909, part of #907).**
  - The scheduler's "2 node(s) didn't have free ports for the requested pod ports" names neither the port nor who holds it. In a blind eval case of exactly this, Haiku with lookout only blamed an unrelated crash loop or leftover rollout pods in two runs of three: the bundle found the Pending pod but not the port. A kubectl user reads the pod's ports, then the pods on the nodes; that join now sits on the symptom.
  - After `<k>/<n> nodes pass nodeSelector, node affinity and taints`, each hostPort the pod asks for that a running pod already binds on those nodes reads `hostPort 8080/TCP: free on 0/2 schedulable nodes (held by maps/geo-api-…)`, naming up to two holders. Ports are compared as the scheduler's NodePorts filter does (protocol, port, and host IP with `0.0.0.0` matching any; containers and sidecar init containers; a hostNetwork pod binds its container ports). Only the nodes the node terms admit are counted, so a node a taint already excludes is never blamed on a port, and a port free on every one of them is left out. When a port is free on none, `not evaluated here` is dropped, since the reason is found.
  - It is honest about what was read. A cluster-wide `triage delta` (and `scan`, `health`) reads every pod, so a port with no holder is free. A namespace-scoped scan knows a holder in its namespace for certain but not one elsewhere: the count becomes `free on at most 1/2 … (…; pods outside maps not read)`, and a port no pod there holds reads `not judged` rather than free. A port held on every admitted node by pods that were read needs no hedge. Where no pods were read, every host port is `not judged`.
  - The bundle (and the watch enrichment) lists only the target's namespace, so when that leaves a hostPort hedged it lists every pod once, for this join alone, and judges definitively; a bundle with no such pod pays nothing. Under a namespace-scoped role that List is refused, and the hedge stays with the reason: `pods outside maps not read: cluster-wide pod list forbidden`.
  - `spec.container` shows a container port's hostPort when set, as `http:8080/TCP@hostPort:8080` (`@hostPort:<hostIP>:<port>` when it binds one address), so the spec section carries the raw fact the derivation rests on.

- **An Unschedulable pod now says which of its own placement terms the nodes fail, and the pod template shows its placement constraints (#898, part of #897).**
  - On a held-out set of faults, every lookout-only agent stopped at the scheduler's "2 node(s) didn't match Pod's node affinity/selector": the bundle found the Pending pod but not the term behind it, while a kubectl agent read the affinity and the node labels in one `get -o yaml`. The evidence now sits next to the symptom, in the same call.
  - A critical `pod.pending` (`reason=Unschedulable`) gains `placement=`: the pod's required placement evaluated against the current Nodes, term by term. Each nodeSelector entry and required node-affinity requirement that some node fails reads `requires <term>: <m>/<n> nodes match (node values: …)`, naming the distinct values the nodes carry for that label (or `none`), the ones no node satisfies first. A multi-term affinity, whose terms are alternatives, is one term. Each NoSchedule/NoExecute taint the pod does not tolerate reads `untolerated taint <taint> on <m>/<n> nodes`; a cordoned node counts as `node.kubernetes.io/unschedulable`. Then how many nodes pass all of them, and, on a cluster-wide scan that read every pod, how many of those have room for the pod's CPU and memory requests. Constraints it does not evaluate (required pod affinity or anti-affinity, DoNotSchedule topology spread, PVC volume node affinity) are named rather than guessed at. Terms every node satisfies are left out, and the scheduler's message stays the finding's message, so the derivation can be checked against the raw fact.
  - It lives in `triage delta`, so `scan`, `health` and the bundle's delta section all carry it. `triage delta` reuses the Nodes its nodes class lists; a namespace-scoped scan, or `--only=pods`, lists them once for this alone. The bundle evaluates against the Nodes its List pass already read, and does not judge room, since it has not listed every pod on those nodes. A refused Nodes read leaves the finding without the detail and says so: `triage delta`'s `read.unavailable` record names `placement= not computed on Unschedulable pods`, and the bundle head's `skipped=` already names `nodes`.
  - `spec.pod_template` (the bundle's spec section and `triage spec` on a workload controller) and a Pod's `spec.resource` gain `node_selector`, `node_affinity` (required alternatives, then weighted preferences), `tolerations`, `topology_spread`, `pod_affinity` and `pod_anti_affinity`, each only when set, in label-selector syntax (`zone in (a,b)`, `!spot`, `gen>3`). On a live Pod the tolerations the platform adds to every pod are left out. Because `rollout.revision`'s `changed=` diffs this same rendering, a rollout that changed a nodeSelector or a toleration now says so.

- **A workload refused by the Kubernetes API now gets the whole authz join in one bundle: what its ServiceAccount is bound to, the refused verb and resource from its logs, and any binding whose ServiceAccount subject does not exist (#901, part of #897).**
  - In the held-out eval, an app crash-looped on a 403 because its RoleBinding named the wrong ServiceAccount. The bundle showed `service_account=` and the crash loop, but no triage tool showed what that ServiceAccount was bound to, so every lookout-only run ended guessing between a missing verb and a wrong binding. A kubectl user's next read is the bindings; the bundle now makes it.
  - `spec.pod_template` (a Pod's `spec.resource`) gains `sa_grants=`: the RoleBindings in the workload's namespace and the ClusterRoleBindings naming the pods' ServiceAccount, as `RoleBinding/<name>->Role/<name>` pairs, with `(missing)` on a roleRef that does not exist and `(group)` on a grant through `system:serviceaccounts[:<ns>]`. It says `none` when nothing binds it and `unknown` when a binding List was refused, and `sa_missing=true` when the ServiceAccount object does not exist. Role rules stay out: the role names are the join, and the logs say which verb was refused. The bootstrap `system:*` group grants every cluster has are left out, and so is the implicit `default` ServiceAccount when nothing binds it, so a workload that never calls the API reads as before; once the logs section holds an API refusal naming `default`, the spec shows its grants (most likely `none`), because that is when they are the answer. Jobs and CronJobs get a `spec.pod_template` line to carry it. The sentinel's enrichment bundle carries the same fields (its spec stage runs before its logs stage, so there an unbound `default` stays quiet).
  - `triage logs`, and the bundle's logs section, recognize the API server's refusal (`… is forbidden: User "system:serviceaccount:<ns>:<sa>" cannot <verb> resource "<r>" in API group "<g>" in the namespace "<ns>"`, JSON-escaped or not) and three client-side bare-403 shapes (client-go, the Python client, fabric8). The template gets `reason=APIForbidden` and `service_account`, `user` (for a non-ServiceAccount identity such as `system:anonymous`), `verb`, `resource` (as `resource[.group]`) and `api_scope` fields, parsed per raw line before Drain clustering so a wildcarded template keeps them. A refusal is error-ish whatever level the app logged it at, so the template cap cannot drop it. An application's own HTTP 403 responses are not matched.
  - New `edge.rbac_subject_missing`: a RoleBinding or ClusterRoleBinding subject (a ServiceAccount, or the User `system:serviceaccount:<ns>:<name>`) naming a ServiceAccount that does not exist. It is a warning when a running workload in that namespace uses a ServiceAccount no binding names directly, and it names that ServiceAccount (`likely_service_account=`, `used_by=`): a binding nobody runs as beside a workload nobody binds is the shape of a typo or rename. Otherwise it is info, because bindings applied before their ServiceAccount are common. With `--workload` (and so in the bundle and `scan`'s drill-down) it is reported only when the target's own ServiceAccount is the unbound one, so a bound workload's bundle never lists other teams' RBAC. The target-free sweep (`state edges --namespace`/`-A`) reports every one. Neither form counts a workload on the implicit `default` ServiceAccount as unbound: nearly every namespace has pods running as an unbound `default` that never call the API. `scan` does not run the namespace-wide sweep: a dangling subject is not an incident by itself, and the mixup it causes shows up as a failing workload, which is what scan drills into. Bindings the addon manager reconciles are skipped, as in `audit rbac`.
  - No new RBAC. The shipped ClusterRole already lists ServiceAccounts and the four RBAC kinds for the edges section. Under a role that may not list bindings (the built-in view), the bundle reports `sa_grants=unknown` with the refusal on its head and `state edges` emits `read.unavailable` records. Without the ServiceAccounts List (the `no-secrets` component withholds it), `sa_missing` is omitted rather than guessed. Either way the subject check stays silent.

- **Agent triage eval (`dev/evals/triage/`): measures whether lookout makes an LLM agent better at diagnosing real faults, not just whether lookout's output is correct.**
  - Each case pairs an `examples/scenarios/*` fault with an operator question and an answer key (`cases/*.toml`: reference diagnosis, critical and supporting facts, plausible wrong conclusions). The 23 cases are written from each scenario's `inject` script and must not reward reading fixture source.
  - Per case, the runner injects the fault, gates on the scenario's `verify`, and asks the same question under each tool arm: `kubectl` only (the control), `kubectl` + lookout CLI, `kubectl` + `lookout mcp --profile=triage`, the triage profile with no shell (the shell-less agent shape), plus opt-in full-surface MCP and CLI + `skills/` arms. Arms can name their harness and pin a model (`claude-code:kubectl@claude-haiku-4-5,core-agent:mcp-only-triage`) to compare agents and models against one injected fault. Proxy arms wrap `lookout mcp` in a stdio script (`proxies/`) to measure a tool-surface change before it is made; `mcp-only-triage-lean` moves the output-field glossary behind an on-demand tool (#878). Incident cases get the sentinel's real inject payload prepended.
  - An LLM judge grades each final answer blind to the arm. The pass rule and the transcript metrics (model turns, cluster reads executed, tool output read, tokens, cost, wall time, identity-escape and sentinel-access attempts) are deterministic.
  - Agents run under a read-only ServiceAccount that cannot read the sentinel's or stub daemon's logs (which hold lookout's own diagnoses), in an empty directory with no file tools and no operator config. Harness adapters cover Claude Code and core-agent. Each case runs on a freshly restarted sentinel (a long-lived one reroutes faults through stale dedup and storm state), and the runner waits for reverted namespaces to finish terminating before the next case. Human-run only (live cluster + paid model calls); hermetic unit tests in `test_eval.py`. Findings are tracked in #886.

- **`lookout scan` and target-free `state edges` now judge every `kubernetes.io/tls` Secret in scope for certificate expiry, including Secrets nothing in the cluster mounts (#882, part of #886).**
  - Before this, the read path reached a certificate only through a workload's mounts or an Ingress. A cert served by an external load balancer, or staged for a future Gateway, was invisible to `scan -A --cert-warn=336h` and `state edges -A`, while the watch path's `expiry` source, which sweeps whole namespaces, caught it. In the triage eval's cert-expiry case a lookout-only agent asked exactly the right question and was told nothing was wrong.
  - The sweep lives in the target-free half of `state edges` (`Cluster.EdgeSweepFindings`), which `scan` already runs as stage 2. That half exists for faults no workload owns (#331), and an unmounted certificate is one. It needs no new List and no new RBAC: the one List pass already reads every Secret in scope, trimmed to `tls.crt`, and the sweep filters on `type=kubernetes.io/tls`. It follows `--namespace`/`-A`, `--cert-warn`, and `--max-drilldown=0`, which turns stage 2 off whole.
  - Findings use the existing `edge.cert_expired`, `edge.cert_expiring` and `edge.cert_invalid` kinds, with the new `referenced_by=` detail: the workloads (by pod template, so a CronJob between runs counts), bare pods and Ingresses that reference the Secret, or `none`. It says `unknown` when a List those references come from was refused. With nothing referencing it, an expired certificate is a warning rather than critical (a long-dead leftover is the commonest shape) and an unparseable one is info. Expiring stays a warning. A Secret the workload pass already reported in the same invocation is not reported again; the attributed finding, which names the workload, is the one kept.
  - Every certificate finding gains `sans=`, the subject alternative names capped at five. No certificate or key bytes enter a finding.
  - Under a role that may not list Secrets (the built-in view), `scan` now emits a `read.unavailable` record saying the TLS Secret sweep did not run, with the grant that fixes it, and names `state edges` in `unavailable=`. Before, that gap appeared only in the `drilldown_skipped=` note.
  - One certificate parser for the whole tree: the new `pkg/tlscert` replaces the copies in the `expiry` source, `state edges` and `health`'s certs category. The read-path copies judged a bundle by its first PEM block, and now judge it by the certificate in it that expires first, as the watch path always did. A chain whose intermediate lapses before the leaf now reports the intermediate.

- **The bundle (MCP `k8s_triage_workload`) now shows the pod-template fields a shell-less agent could not read anywhere else: command and args, pull secrets, volumes and mounts, and the recent rollout history (#881, part of #886).**
  - In the eval, the answer often turned on exactly these fields. The crashloop and bad-rollout faults were a changed command. The secret-workload agents concluded `keeper` did not use `vault-pull`, which is its imagePullSecret. And in image-pull, no agent could name the image a rollback would restore. A kubectl agent reads all of that with `get -o yaml`. A lookout-only agent had no way to.
  - `spec.container` gains `command`, `args` and `mounts`. Command and args are rendered from the sanitized object, so credential flags (`--db-password=…`, `--token <value>`) are masked as before. The sanitizer now also masks an argument that is secret-shaped on its own, either a bare positional or the value of `--flag=`, the same rule it already applies to env values. Paths are exempt. Values are cut at 240 bytes. `triage spec` renders the same fields, because the bundle's spec section is `triage spec`.
  - New `spec.pod_template` finding for workload controllers: `service_account`, `image_pull_secrets`, and `volumes` as `name:source/name`. A Pod's own spec line gains `image_pull_secrets`. These are references only. No Secret or ConfigMap payload is ever read.
  - The radius section's ConfigMap and Secret neighbors carry `via=env|envFrom|volume|imagePullSecret`. imagePullSecrets, from the pod spec or inherited from the ServiceAccount (`service_account=`), are now neighbors in their own right. The graph has no edge for them, so the relation comes from the same reference walk `state edges` validates. It is not derived a second time.
  - For a Deployment, the delta section ends with up to three `rollout.revision` lines, newest first. Each carries the revision, images, desired/ready replicas, age, and `changed=`: the pod-template fields that differ from the revision before it (`keeper:command`, `keeper:image`, `volumes`, …). `changed=` is computed over the same sanitized rendering as the spec section, so it names fields and never carries values. StatefulSet and DaemonSet history lives in ControllerRevisions, which the bundle does not list, so those targets get no revision lines.

- **`triage delta` reports readiness flapping as `pod.probe_flap`, the read-path counterpart of the watch path's `degradation.probe_flap` (#880). Part of #886.**
  - A pod whose readiness probe keeps failing and recovering reads as down on about half of all polls and healthy on the rest: in the triage eval, `ready=0` and `Available=False` next to one Unhealthy event led agents to diagnose an outage, and `scan`/`delta` said nothing. The finding is built from the kubelet's readiness-failure events read against the probe's `periodSeconds` and the pod's Ready condition. It requires failures that recur within the last 15 minutes without holding the pod down (at most nine tenths of the probes in their span failed: the kubelet freezes its readiness events after a burst of 25, often opening with startup failures, so the probe-flap scenario reads 77% live), a Ready transition within the last 3m45s that came after the failures began, and no container restart since then. Each clause excludes a look-alike: a pod failing readiness only until it first comes up, a pod that went down and stayed down (`pod.notready`), and a crash loop (`pod.crashloop`, judged first). The window and the four-flip phase bound mirror `degradation.probe_flap`'s defaults.
  - It is a warning with `reason=Unhealthy`, so its §8 fingerprint is the one the sentinel stamps on the Unhealthy event it pushes for the same pod. Details: `readiness` (the one sample this read saw), `last_flip`, `probe_failures` (a floor: the kubelet's event spam filter stops counting at 25), `period_seconds`, `age`. It is not held back by `--pending-age`.
  - `scan` and `health` carry it through `triage delta`. The `bundle` delta section now judges pods with the Events its events section already lists, so it carries it too, from the same List.

- **A Service whose targetPort reaches no container is now a finding, and a bundle resolved from a Service keeps that Service in view (#900, part of #897).**
  - In the held-out eval, a Service's named `targetPort: http` matched no container port (the containers named it `http-api`). The selector matched, the pods were Ready, and the EndpointSlices listed them, so every edge check was silent. The bundle resolved the Service to its Deployment and dropped the Service, so the agent saw the container ports but never the targetPort, and every lookout-only run hedged between a selector and a port mismatch.
  - New `edge.target_port_unresolved` in `state edges`, so also in the bundle's edges section, `scan` and `health`'s Service routing category. Each Service port's targetPort is resolved against the selected pods' container ports the way the EndpointSlice controller does it: by name, with the Service port's protocol, in app containers and sidecar (restartable init) containers. A pod where a named port fails still gets an endpoint, but without that port, so no traffic reaches it on that port. It is critical only when the Service routes nowhere: the port resolves on none of the selected pods and no other port of the Service reaches them all, as in `targetPort http (port web:80): resolves on 0/2 pods (containers expose http-api:8080)`. When another port does route (the main port works and only a metrics port is broken), the unresolved port is a warning with `other_ports=resolved`. Unresolved on some pods only is a warning too, for example a rollout that renamed a port. Details: `port`, `target_port`, `selected`, `resolved`, `other_ports`, and `container_ports` (the declared ports, capped at five), so the fix can be read off the finding. It is target-free, so `scan` and `state edges -A` report it with no workload flagged, once even when the drill-down also reaches it. The addon manager's Services are skipped in the sweep, as for `edge.selector_empty`.
  - A numeric targetPort that no container declares is only a hint, because declaring container ports is optional and the controller uses the number as-is. It is reported at info (`TargetPortUndeclared`), and only from a workload's own edges pass (`state edges --workload`, the bundle, and scan's drill-down into a flagged workload), and only when the containers declare other ports. A workload that declares no ports never triggers it, and the target-free sweep leaves it out.
  - The existing endpoint findings are unchanged. `edge.endpoints_missing` means a selecting Service has no EndpointSlices at all, and a targetPort that doesn't resolve doesn't cause that: the controller still writes the slice, with the endpoints and without the port.
  - `bundle --workload=Service/<ns>/<name>`, and an `--incident` opened on a Service, now carry the Service's own `spec.resource` line in the spec section, after the workload's: `type` when not ClusterIP, `selector`, and `ports` as `name:port->targetPort/proto`. That is the same rendering as `triage spec Service/…`. A Service that is only a radius neighbor adds nothing unless one of its ports fails to resolve.

- **A restart finding now carries the field that explains it: an OOM kill names the live Pod's memory limit and where it came from, and a probe kill names the probe and its budget against how long the container ran (#899, part of #897).**
  - On the held-out faults lookout was never tuned for, the bundle found the symptom and stopped one join short. In one, a LimitRange had defaulted a 96Mi limit the Deployment never set; the bundle showed the template (no limit) and `pod.oomkilled`, and two of three agents could only guess at the ceiling. In another, the agent found a liveness probe killing a slow starter but could not quantify it.
  - **Effective limits.** `pod.oomkilled`, and `pod.crashloop` when `last_state=OOMKilled`, carry `limit=` and `request=` (the container's memory on the *live* Pod, after admission) and `limit_source=spec|LimitRange/<name>`. The source is the Pod's `kubernetes.io/limit-ranger` annotation, which LimitRanger writes when it fills in a default. The annotation does not name the LimitRange, so lookout lists the namespace's LimitRanges, only when a finding needs the name, and names the one whose default equals the Pod's value. `limit=none` means the container had no memory limit and the node ran out of memory. A credential that may not list LimitRanges gets a bare `limit_source=LimitRange` and a `read.unavailable` record naming the grant (`triage delta`), or `skipped=limitranges` on the bundle head.
  - `triage top` rows above `--top-warn` (`top.saturation`, CPU throttling and memory near the limit) carry `request=`, and `limit_source=LimitRange/<name>` when a LimitRange set the limit. A limit the manifest set adds no `limit_source` there: a top row is read in bulk, and the manifest is what a reader assumes. On the OOM findings `limit_source=spec` stays, because "the manifest set this" is the fact that rules the LimitRange out.
  - **Template versus live Pod.** The bundle's spec section renders the controller's template. When the live pods run with different requests or limits, the `spec.container` line now says so with `live_requests=` / `live_limits=` (only the half that differs), `live_source=LimitRange/<name>` when LimitRanger recorded setting them, and `live_pods=N/M` when not every pod agrees. The apiserver's copy of a limit into an unset request is applied to the template first, so it is not reported as a difference. Pods that match add nothing.
  - **Probe kills.** `pod.crashloop` and `pod.restarts` carry `killed_by=liveness|startup` when the kubelet restarted the container for that probe: its Killing event ("failed liveness probe, will be restarted"), or, when the event spam filter ate that, the probe's Unhealthy events in the run that ended with exit code 0, 137 or 143. Beside it: `liveness_budget=` as `total(delay+thresholdxinterval)`, e.g. `40s(10s+3x10s)`, where the interval is `periodSeconds` or `timeoutSeconds` if longer; `startup_probe=none|<budget>`; and `ran=`, the last run's length from `lastState`. The probe's latest failure output becomes the finding's message, so "connection refused" (not listening yet) and a timeout (stopped answering) are told apart without another call. `ran` close to the budget with `startup_probe=none` is a start slower than the probe allows.
  - `triage delta` reads pod Events for one more case: a Running pod with a container restarted in the last hour under a liveness or startup probe. A container without a readiness probe reads Ready the moment it restarts, so status alone never sent it for evidence. The hour is the API server's default Event retention. The bundle already hands the pods class the Events its events section lists. The watch sentinel's in-process enrichment hands it none, so its delta section carries the OOM limit (with an unnamed `limit_source=LimitRange` when defaulted) but not `killed_by=`; and since the sentinel's informer cache drops probes, a pod read from it would get `killed_by=` and `ran=` without the budgets rather than a claim that it has no startup probe.
  - No new kinds and no new RBAC: these are additive details on existing findings, declared in each command's glossary. The `kubernetes.io/limit-ranger` parser lives in `pkg/kube`, and the LimitRange matching extends the existing index in `pkg/checks/state` (`LimitSource`).

### Changed

- **The sentinel's incident enrichment carries the target's complete spec and status (`spec=`, `status=`) whenever the whole bundle fits `--enrich-cap` with them.** When it does not, the spec section falls back to its previous form first, so a tight budget costs the complete spec, never the delta, edges or logs sections behind it. At the default 4 KiB cap a small workload's bundle now fits whole; a large one ships as before. Raising `--enrich-cap` and `--inject-max-bytes` together lets more fit; the agent's per-inject limit must allow it (core-agent's `attach.max_inject_bytes`, 64 KiB by default from go-steer/core-agent#1676; 8 KiB fixed before).
- **The default bundle (MCP `k8s_triage_workload`) leaves out the lines another line of the same bundle already says, and renders a Job's spec as its knobs instead of a 2.7 KB flatten. `--verbose` (MCP `verbose=true`) brings back the old output (#911, part of #907).**
  - Measured on the 199 bundle calls of the core eval set, the envelope every line carries (`kind`, `severity`, `namespace`, `kind_of_object`, `name`, `section`) was 40% of the bytes, so the lever is lines, not fields: the lines cut here are repeats. Checked against those runs' answers, no fact an answer quoted lives only on a cut line (the Job knobs are renamed: `spec.activeDeadlineSeconds=45` reads `active_deadline=45s`). Replayed over those calls, the median bundle drops from 3,739 to 2,794 bytes (25%), the total by 21%. The bundle goldens shrink 9–57%, the Job one most.
  - **Events. Old:** every Warning event on its own line; one line per pod. **New:** a Warning event a delta finding on the same object already explains is left out: the same reason (the kubelet's CrashLoopBackOff beside `pod.crashloop`), the delta line's `event=` (FailedScheduling beside `pod.pending event=FailedScheduling`), or the same message. When those are the workload's only events, they stay, so a missing events section still means no events were recorded. The same event on several of the workload's pods (same reason, and the same message once the pod's own name, IPs and UIDs are taken out) is one line naming the pod seen last, with its message, `pods=N`, the summed `count` and the widest first/last seen. The routine SuccessfulCreate/SuccessfulDelete summary of the target's own ReplicaSets goes, since the Deployment's ScalingReplicaSet lines and `rollout.revision` say it with counts. The kubelet's ` in pod <name>_<ns>(<uid>)` tail comes off a message whose line already names the pod.
  - **Radius. Old:** the target's own ReplicaSets, and neighbors a delta or edges finding names, were listed as `radius.neighbor`. **New:** neither is: the ReplicaSets are the target itself (`rollout.revision` lists them), and the flagged Service, or ConfigMap, already has its edges line, as does an unhealthy EndpointSlice of a flagged Service. `radius.missing` and every other unhealthy or unjudgeable neighbor stay listed. `radius.healthy` loses its fixed `message` (92 bytes on every bundle) and no longer counts the target's own ReplicaSets.
  - **Spec. Old:** a Job or CronJob target rendered as the generic `spec=` path flatten: every defaulted field, the controller-uid labels three times, the container as indexed paths. **New:** the head carries `backoff_limit`, `active_deadline`, `restart_policy`, and, only when set or not the default, `parallelism`, `completions`, `completion_mode`, `ttl_after_finished` and `suspend` (a CronJob adds `schedule`, `concurrency_policy`, `starting_deadline`), followed by the same `spec.pod_template` and `spec.container` lines a Deployment gets. Conditions with one reason and message (a Job's FailureTarget=True and Failed=True; a Pod's Ready=False and ContainersReady=False) are one line, `condition=` joining them. The Deployment controller's stock `Deployment does not have minimum availability.` message, which only restates `reason=MinimumReplicasUnavailable`, is left out. So is the projected ServiceAccount token volume the admission controller adds to every pod (`kube-api-access-*` in `volumes=` and `mounts=`). An inline script's base64 payload in `command=`/`args=` keeps its first 12 characters.
  - Kept, as compact as before: every symptom-explaining join, including `placement=`, `limit_source`/`killed_by`, `target_port`, `sa_grants`, `live_*`, `rollout.revision`'s `changed=`, the logs section, and the spec's container fields. The sentinel's in-process enrichment bundle and `triage spec` are unchanged; both keep the full listing.
  - `--verbose` on `bundle` restores every line and rendering left out here, together with the #885 folds.

- **`lookout mcp --profile=triage` now serves `k8s_resource_spec` (`triage spec`) as the long-tail fallback (#898, part of #897).**
  - The bundle joins what a workload incident usually needs, but a shell-less agent with only the triage profile had no way to read the one object it does not: a Node, a PersistentVolumeClaim or StorageClass, a NetworkPolicy, a custom resource. `k8s_resource_spec` reads any one object, CRDs included, in one call. The bundle's own error for a Node target already pointed agents at it.
  - Under the triage profile its description says to call it after `k8s_triage_workload`, for an object the bundle names but does not join, so an agent does not open with it. The same view hides `diff`, which is not implemented and only ever returns a usage error; it stays accepted when passed. The full surface keeps the declared description and every parameter.
  - **Old:** the triage profile advertised 8 tools, 18,643 bytes of schema (`--store` adds `k8s_findings_diff`). **New:** 9 tools, 20,853 bytes. The old surface stays reachable with `--profile=triage --tools=-k8s_resource_spec`.

- **`triage top` no longer fails when it may not list LimitRanges; it degrades with a `read.unavailable` record (#899, part of #897).**
  - **Old:** when the unlimited/unrequested censuses needed the scope's LimitRanges and the List was forbidden, `top` exited 1 and returned no rows at all. **New:** every row is still emitted; one `read.unavailable` record names the refused `list limitranges`, the grant that fixes it, and what was lost: the censuses are not qualified by LimitRange defaults, and a defaulted limit reads `limit_source=LimitRange` without its name. Any other List error still fails the command.
  - The LimitRange read is an annotation input, and losing an annotation should cost the annotation, not the answer. That is the rule every other optional read in lookout follows. The old behavior has no flag to restore it: an identity that cannot list LimitRanges got nothing from `top` before, and gets everything but the names now.

- **The bundle folds routine Normal events and healthy radius neighbors, and a whole-cluster `triage list` (MCP `k8s_list_resources`) returns counts instead of every object. `--verbose` (MCP `verbose=true`) brings back the old output (#885, part of #886).**
  - Lookout-only agents in the eval read 2–2.5× the tool output kubectl agents did. `event.normal` made up 30% of a bundle and `radius.neighbor` 28%, and whole-cluster listings returned 120–133 `inventory.object` rows.
  - **Events. Old:** one `event.normal` line per (object, reason) family. **New:** each object's routine Normal families fold into one `event.normal_summary` line with the summed `count`, the `reasons`, and first/last seen. Every warning stays one line, and so do the Normal reasons a diagnosis reads as evidence: ScalingReplicaSet, Killing, DeploymentRollback/Paused/Resumed, Preempted, TaintManagerEviction, TriggeredScaleUp and NotTriggerScaleUp. The fold runs before the section's 25-entry bound, so it frees room rather than hiding entries.
  - **Radius. Old:** one `radius.neighbor` line per neighbor. **New:** a neighbor is folded into one `radius.healthy` line (`neighbors=`, `kinds=Kind:count,…`) only when its own status says healthy and no delta or edges finding in the same bundle names it. A Node must be Ready, schedulable and free of pressure. A Pod must be Running and Ready, or Succeeded. A controller must have every desired replica ready and updated. An EndpointSlice needs at least one endpoint, all of them ready. A PVC must be Bound. A ConfigMap, Secret or Service only has to exist, since their failure modes are the edges section's findings. Anything without a rule stays listed: Ingress, NetworkPolicy, CronJob, the derived Zone, `radius.missing`, and `observed=unknown`.
  - **`triage list`. Old:** one `inventory.object` row per object, even with neither `--kinds` nor `--namespace`. **New:** such a call returns one `inventory.count` row per namespace and kind, plus a `counts_only=true` summary note. Passing `--namespace` or `--kinds` gives rows as before. `--max` caps count rows the same way it caps objects.
  - `--verbose` on `bundle` and `triage list` restores the old output exactly. `event.normal`, `radius.neighbor` and `inventory.object` are unchanged and still appear in default mode for every case that is not folded. The watch sentinel's in-process enrichment bundle is unchanged too: it keeps the full listing.

- **MCP tool descriptions no longer inline the output-field glossary; the new server-native `k8s_explain_fields` tool serves it on demand (`internal/mcpserver`, #878).**
  - The glossary ("Fields beyond the shared envelope …") was about 80% of the tool schema and was re-sent on every model call. Each description now ends with `Field definitions: k8s_explain_fields tool=<name>.` The triage profile's `--list-tools` schema falls from 69,873 to 16,395 bytes. In the triage eval, the same change measured as a proxy cut the cost per investigation 37% with accuracy unchanged, and agents never once called the explain tool.
  - `k8s_explain_fields` takes `tool` (an enum of the served tools that declare output fields) and an optional comma-separated `fields`. An unknown tool or field returns a tool error that names the valid ones. It is advertised whenever an advertised tool has a glossary, follows `--profile`/`--tools`, is read-only, and is counted by `--list-tools` and `mcp --help`. Clients that count tools see one more.
  - `--help`, the skill references and the site reference pages still render the glossary inline. Only the MCP surface changed.

- **`lookout mcp --profile=triage` now serves `k8s_resource_top` and stops advertising parameters that pull an incident agent off course (#884, part of #886).**
  - `k8s_resource_top` (`triage top`) joins the triage profile. Nothing else in it reads live usage, and the triage eval's cpu-pressure case (one container pinned at its CPU limit, another near its memory limit) failed for every MCP-only agent, which could only infer that a container was near its limit.
  - The triage profile leaves these out of the tool schemas: `include` on `k8s_scan`; `cert_warn`, `store_cluster`, `lists` and `lists_preflight` on `k8s_triage_workload`, and `cron_grace` and `hpa_grace` on `k8s_triage_delta`. Agents that are offered a knob use it. 16 of 73 eval `scan` calls passed `include=audit` mid-incident, each getting about 50 KB of posture findings with nothing about the fault in them, and 7 bundle calls were rejected for invented `lists` values. The `k8s_scan` description now points at `--profile=audit` for posture instead of listing the opt-in groups. The triage schema goes from 16,395 bytes to 16,755 with one more tool.
  - Before, the triage profile advertised every parameter of its tools. Now those parameters are hidden but still accepted. A client that passes one is served exactly as before, with the same validation, never "unknown argument". The MCP surface follows the CLI stability policy, and these parameters shipped in releases. The tool schemas do not set `additionalProperties: false`, so a client that validates arguments against the schema lets them through too. The old presentation stays reachable: the full surface (no `--profile`) shows every parameter, and so does any tool added by name with `--tools`.
  - Commands declare this per profile (`checks.Command.MCPProfileViews`), next to their profile membership. A parameter stays advertised if any selected profile that includes the tool shows it. So `--profile=triage --tools=audit`, which `deploy/mcp` and the chart serve, keeps `k8s_scan include`, because posture is the audit profile's job. `--list-tools` and `mcp --help` measure the trimmed schemas.

- **The MCP intake accepts four argument shapes it used to reject even though the intent was clear (#883, part of #886).** Across 177 eval runs, each rejection cost the agent a model turn, with the whole tool prefix re-sent.
  - `triage logs --workload` accepts a `--namespace` that matches the workload's own namespace. Only a contradiction is rejected now, which is what every other workload-scoped command already did. This was the most common rejection, 15 calls (`workload carries its own namespace; drop namespace/all_namespaces`). `-A` with `--workload` is still a usage error, now with its own message.
  - `bundle --workload=Service/<ns>/<name>` (8 rejected calls) resolves the way `state edges` and `bundle --incident` already read a Service. When the selector selects exactly one workload, that workload is bundled and the head carries `resolved_from=Service/<ns>/<name>`, a new additive field. Several workloads give a usage error that lists each one as a ready-to-paste `--workload=`. A Service that selects nothing, or has no selector, gets a plain error saying so: that is usually the fault itself, and the error points at `state edges --workload=Service/…` (`k8s_state_edges`).
  - `bundle --workload=Pod/<ns>/<name>` with no pod of that name, where exactly one Deployment, StatefulSet, DaemonSet, Job, CronJob or ReplicaSet has it (4 rejected calls), bundles that workload with `resolved_from=Pod/<ns>/<name>`. Controller-made pods carry generated suffixes, so the slip is the likely reading, and the name and namespace still have to match exactly. Two such workloads of different kinds give a usage error listing both.
  - `--workload=Node/<name>` is still refused by every command, since no workload-scoped read takes a node and the CLI bundle has no node form (only the sentinel's enrichment does, #376). The error now names the reads that do take a node, `triage spec Node/<name>` and the node views of `triage delta -A` and `triage top -A`, with their MCP tool names, instead of only restating `<Kind>/<namespace>/<name>`.

### Fixed

- **The bundle no longer reports the PersistentVolumeClaims its pods mount as missing, and `triage spec` reads a terminating Namespace's remaining-content conditions the right way round (#908, part of #907).**
  - The bundle's List pass does not read claims, but its topology graph holds the pods' references to them and, on a full load, treats every kind as read. So every claim a target's pods mount (every StatefulSet volume) came out as `radius.missing` "referenced by the neighborhood but not observed on the API server", about a claim that exists. The bundle now reads the claims itself (see Added); a claim that really does not exist is still `radius.missing`. `triage radius` (not in the triage MCP profile) still has the old behavior.
  - `NamespaceContentRemaining` and `NamespaceFinalizersRemaining` are abnormal at True, when content still holds the namespace's deletion. `triage spec` treated them as healthy at True, so it hid them while the namespace was stuck and showed them once they had cleared. A stuck Namespace now carries a `spec.condition` line for each, whose message names the remaining resources and their finalizers.
- **The bundle no longer reports an existing ConfigMap as `radius.missing` when a Job with no live pods reaches it through `envFrom` (#911, part of #907).**
  - The radius section looked every reference the graph has no edge for up as a Secret, which was right when imagePullSecrets were the only ones. A finished Job's envFrom ConfigMap is reached only through that walk, so it was reported missing (`ReferencedNotFound`) while it existed; in the eval, an agent called it out as a false positive. The reference's own kind is now looked up. In default and `--verbose` output alike.

- **`triage delta` and `scan` no longer report a clean cluster for a fault younger than `--pending-age`, and `--pending-age=0` now means "no grace" instead of a usage error (#879). Part of #886.**
  - The 5-minute grace exists to absorb normal startup, but it hid everything young. In the eval, a deleted ConfigMap left four Deployments' new pods in ContainerCreating with FailedMount events, `scan` and `triage delta` reported nothing, and a shell-less agent trusted that and stopped. A Pending pod is now reported at any age when a fresh Warning event (seen within 5 minutes, the longest kubelet retry interval) names a failure it is still in: FailedScheduling while unscheduled and the cluster autoscaler has not said it is adding a node, FailedMount, FailedAttachVolume or FailedCreatePodSandBox while no container has started, or an image-pull failure. A not-ready container in a Running pod is reported at any age when the pod had been Ready and a fresh readiness failure took it down. Readiness failures before a pod's first Ready are normal startup and stay under the grace. The event's reason rides along as `event=` (also on findings past the grace), its message fills an empty `message`, and the finding's reason, and so its fingerprint, does not change when the pod crosses the grace.
  - Pods the grace alone holds back are counted on the summary line as `young=<n>` (omitted at 0) by `triage delta`, `scan` and `health`, so a quiet answer never silently means "too new to judge".
  - `--pending-age=0` (MCP `pending_age: "0s"`) judges every pod as it stands. Agents in the eval hit `pending_age must be positive, got 0s` seven times trying to do exactly that. Negative values remain a usage error. The flag's 5m default is unchanged; what changes at the default is that a young pod with such an event now produces a finding where it produced none.
  - To get the evidence, the pods class lists Pod Events once (field-selected to `involvedObject.kind=Pod`), only when a pod needs it: a Pending pod, a not-ready container, or a readiness change within the flap window. A cluster with none pays nothing. `scanned=` does not count events. A refused Events read (the built-in `view` role grants it) degrades to a `read.unavailable` record that says what it cost, `health` names it as `unverified` on its `crashloops` and `pending` lines, and those pods fall back to the grace.

- **Scenario fixtures no longer give their answer away in cluster state, and two stale `verify` gates pass again (`examples/scenarios/`).**
  - `probe-flap` ships its flapping HTTP handler as an opaque zlib+base64 blob, and `oom` mounts the leaker script gzipped (`binaryData`). Both had been readable with `kubectl get deploy/cm -o yaml`: the handler's 20-second 503/200 cycle and the leaker docstring ("appends 1-MiB blocks … before the OOM kill") were the diagnosis, available to a kubectl-reading agent but not a lookout-reading one. Behavior is unchanged. The readable source stays in `flapper.yaml` as a comment (YAML comments never reach the API server), and `dev/drills/memory-leaker.py` is still the single source.
  - `broken-workloads/verify` matched `kind=health.category category=…` exactly, which stopped matching when `health` added `severity=` between the two fields. It also expected `pending=degraded` for a pod younger than `--pending-age`. Nothing ran it (UAT injects the fixture and asserts on its own), so it rotted silently. It now uses the UAT case's patterns: `crashloops` and `rollouts total=2` degraded.
  - `crashloop/verify` accepts `kind=storm` as well as a bare `k8s-event`, as `failed-mount` and `bad-rollout` already do. The crash loop also trips `restart_burst`, `probe_flap` and `progress_deadline` on the same Deployment, and the sentinel folds them into one storm for the ancestor.

- **Restore full-registry enumeration in CLI UAT and add `--list-tools` flag-combination matrix coverage (`examples/uat-lib.sh`, `examples/uat-cases/10-mcp.sh`, `cmd/lookout/mcp_test.go`, #867).**
  - Updates `uat_read_commands` and `uat_tool_names` in `examples/uat-lib.sh` to invoke `lookout mcp --store=/dev/null --exemptions=/dev/null --list-tools` so `00-contract.sh` and `10-mcp.sh` enumerate all 43 read-path CLI commands (including `findings diff` and `audit exemptions`, which bare `--list-tools` intentionally omits after `#867`).
  - Expands `examples/uat-cases/10-mcp.sh` and adds `TestMCPListTools_FlagMatrix` in `cmd/lookout/mcp_test.go` covering the full `--list-tools` and live `tools/list` combination matrix across `--exemptions`, `--store`, `--probe-from-image`, `--profile`, `--tools`, `--clusters` / `--clusters-from=auto`, `--google-auth=injected` / `--kubeconfig` / `--context`, and live `#867` default-scope and stripped-property behavior.

### Security

- **Go toolchain 1.26.12 and `golang.org/x/net` v0.64.0** (with the `golang.org/x/crypto` v0.60.0 it requires), clearing five advisories that `govulncheck` reaches from lookout's HTTP servers and clients. The first two are in both the standard library and `x/net`:
  - GO-2026-7052: excessive CPU in `httputil.ReverseProxy` when forwarding many trailers;
  - GO-2026-7051: excessive CPU in IDNA processing in `net/http`;
  - GO-2026-7049: an HTTPS-proxy HTTP/2 connection pooled under the target's authority in `net/http`;
  - GO-2026-7039: small field names pinning large Content-Disposition headers in memory in `mime/multipart`;
  - GO-2026-7037: excessive allocations in media type parsing in `net/http` and `mime/multipart`.

  No lookout code changes; `govulncheck` is clean again.

## [0.46.0] - 2026-11-26

**This release improves `lookout mcp` ergonomics for interactive and flat-agent callers (#867).** MCP errors drop CLI `--help` hints and translate flag names to JSON property names; namespace-scoped audit tools default to `all_namespaces: true` over MCP; inapplicable scope properties (`namespace`, `all_namespaces`, `workload`, `since`) are omitted from tool schemas and rejected cleanly; unconfigured server-flag tools (`k8s_audit_exemptions` without `--exemptions`, `k8s_findings_diff` without `--store`) are hidden from advertising; single-caller stdio queues excess per-cluster calls instead of rejecting them; non-timeline responses sort worst-first by severity before `--max-response-bytes` truncation; and multi-cluster elicitation emits structured `elicit=cluster` access-log entries.

### Changed

- **MCP surface ergonomics: MCP-worded errors and descriptions, default `all_namespaces: true` on namespace-scoped audit tools, stripped inapplicable scope properties, omitted unconfigured server-flag tools, stdio per-cluster queueing, severity-sorted response truncation, and elicitation access logging (#867).**
  - **MCP-worded diagnostics & descriptions:** Adds `emit.RunConfig.OmitHelpHint` so `lookout mcp` suppresses `Run 'lookout <cmd> --help' for usage.` on JSON-RPC `InvalidParams` usage errors while leaving CLI stderr unchanged, and translates CLI flag tokens (`-A`, `--namespace`, `--workload`, `for flag -<name>`, and command `--<flag>` flags) to MCP JSON property names (`all_namespaces`, `namespace`, `workload`, snake_case property names) in MCP tool descriptions, schema property descriptions, and usage errors while keeping server-scoped `lookout mcp` flags (`--exemptions`, `--store`) CLI-worded and sanitized via `emit.MaskString`.
  - **MCP default `all_namespaces: true` for namespace-scoped audit tools:** Amends `docs/DESIGN.md` §4.3 and sets `MCPDefaultAllNamespaces: true` on `k8s_audit_all`, `k8s_audit_workloads`, `k8s_audit_hardening`, `k8s_audit_rbac`, `k8s_audit_netpol`, `k8s_audit_namespaces`, `k8s_audit_computeclass`, and `k8s_audit_ai`, advertising `default: true` on `all_namespaces` and injecting `--A=true` on MCP when none of `namespace`, `all_namespaces`, or `workload` (or `target` alias) is supplied. Explicit `namespace`, `workload`, or `all_namespaces: false` overrides the default; CLI defaults remain untouched.
  - **Strip inapplicable common scope properties & tailor narrowing hints:** Adds `checks.Command.InapplicableCommonFlags` across commands that reject `namespace`, `-A`, `workload`, or `since` (including `k8s_audit_cluster`, `k8s_audit_upgrades`, `k8s_audit_policy`, `k8s_audit_all`, `k8s_audit_hardening`, `k8s_audit_namespaces`, `k8s_audit_netpol`, `k8s_audit_rbac`, `k8s_scan`, and non-workload `health`/`state`/`stab`/`perf`/`cloud`/`net`/`triage` checks), omitting rejected properties from MCP `inputSchema`, rejecting them (including the `target` alias when `workload` is inapplicable), and ensuring `response_hint` only suggests narrowing properties the tool accepts.
  - **Omit unconfigured server-flag tools:** Adds `checks.Command.MCPRequiresServerFlag`, `mcpserver.ServerFlags`, `mcpserver.ResolveToolsFor`, `mcpserver.AdvertisedFor`, and `mcpserver.ToolListingFor` so `k8s_audit_exemptions` is omitted when `--exemptions` is unset and `k8s_findings_diff` is omitted when `--store` is unset (while `k8s_triage_status`, `k8s_cluster_health`, and `k8s_findings_ack` stay advertised, `-<tool>` removals stay valid no-ops, and explicit positive `--tools=<tool>` without the required flag exits 2 naming the missing flag).
  - **Stdio-only per-cluster concurrency queueing:** Preserves fail-fast per-cluster rejection on multi-tenant HTTP (`--listen` / `--mtls-listen`, `docs/mcp-multi-tenant-design.md`) while queueing excess calls to the same cluster on single-caller stdio (`callerLimit.waitAcquireUpTo`) with `ctx.Done()` cancellation and idempotent `sync.Once` slot release so parallel stdio tool fan-out does not fail prematurely.
  - **Severity-sorted `--max-response-bytes` truncation & elicitation access logging:** For non-`NewestLast` commands, `fitResponse` stably sorts findings worst-first by `emit.SeverityRank` (`critical`, `warning`, `info`) before truncating at `--max-response-bytes` so severe findings in later namespaces survive truncation ahead of alphabetical-first `info` findings (`NewestLast` timelines keep chronological order). When multi-cluster choice emits `elicitation/create`, `AccessLog` immediately writes a structured logfmt line with `elicit=cluster` (no arguments or candidate lists) before waiting on the client.

## [0.45.0] - 2026-11-24

**This release removes the in-tree leeway implementation and makes `lookout mcp` run unmodified inside a credential-less agent task.** BREAKING: the `topology-drift` and `compute-class` watch sources, their 23 `--topology-*` / `--compute-class-*` flags, `cmd/leeway`, the `LeewayPolicy` / `ClusterLeewayPolicy` CRDs and RBAC rules, and the eight `leeway.*` signal kinds are gone (#842); use [`github.com/go-steer/leeway`](https://github.com/go-steer/leeway) for placement-skew and ComputeClass rank posture. `lookout mcp` and the CLI gain injected Google auth and `CREDENTIAL_PROXY_URL` routing with no metadata-server or `kubectl` dependency, accept GKE resource paths as `cluster` everywhere, widen scope on demand, and answer `tools/list` with no network (#858). `lookout audit all` now runs `audit computeclass` and `audit ai` (#845). `lookout watch` gates `FailedScheduling` on autoscaler verdicts (#835), reads `events.k8s.io/v1` `Series` counts (#833), and adds opt-in `--settle` (#834) and hot-reloadable `--alert-excludes` (#836). Deployment manifests become composable Kustomize components with Helm parity; the top-level `deploy-*` overlays and root `deploy/*.yaml` paths are deprecated but still shipped (#852).

### Added

- **Injected Google auth, `CREDENTIAL_PROXY_URL` routing, uniform GKE cluster references, lazy scope widening, offline `tools/list`, and prompt stdio `SIGTERM` exit (#858, refs go-steer/shipmind#127, go-steer/shipmind#137).**
  - **Injected Google auth (`--google-auth=auto|adc|injected`):** Adds `--google-auth` across every read-path CLI command (`lookout audit`, `triage`, `state`, `scan`, `health`, etc.) and `lookout mcp`, honoring `LOOKOUT_GOOGLE_AUTH=injected` as well as upstream Agent Substrate task switches (`CORE_AGENT_GOOGLE_AUTH=injected`, `MAST_GOOGLE_AUTH=injected`). When active, both GKE Cloud API calls (`pkg/cloud/gke`) and GKE control-plane DNS Kubernetes calls send the static `Bearer placeholder` token expected by Substrate's egress gateway with zero GCE metadata lookups (`GCE_METADATA_HOST` untouched) and `NoAutoInCluster` enabled so `KUBERNETES_SERVICE_HOST` inside an agent task pod is never mistaken for a target cluster.
  - **`CREDENTIAL_PROXY_URL` (+ `CREDENTIAL_PROXY_TOKEN_FILE`) and GET-only visibility fallback:** `internal/fleet`, `pkg/cloud/gke`, and `pkg/kube` natively route Google REST discovery/lookup requests through `<CREDENTIAL_PROXY_URL>/v1/gcp/<service>.googleapis.com/...` and per-cluster Kubernetes API traffic through `<CREDENTIAL_PROXY_URL>/v1/k8s/<project>/<location>/<cluster>` (re-reading rotated `CREDENTIAL_PROXY_TOKEN_FILE` tokens per request while refusing cross-origin redirects, supporting private clusters without `dnsEndpointConfig`, and failing gRPC-only Google APIs fast with `CredentialsUnavailableError` rather than hanging on blocked direct egress). When `POST SelfSubjectAccessReview` is refused (HTTP `405`, or `403` under `CREDENTIAL_PROXY_URL`), `internal/mcpserver`'s cluster visibility check falls back to `GET /api/v1/pods?limit=1` (`200` -> `read`, structured Kubernetes `Status` `403` -> `limited`, non-Kubernetes/VPC-SC/ACL `403` or `5xx` -> `unreachable`).
  - **Uniform GKE cluster reference normalization & lazy/widenable scope:** Accepts `projects/<p>/locations/<l>/clusters/<c>` (and `zones/<l>` / `container.googleapis.com` self-links), `gke_<p>_<l>_<c>`, `<p>/<l>/<c>`, `name@project`, `name@project/location`, and bare cluster names uniformly across cloud scopes, `CREDENTIAL_PROXY_URL`, `kubeconfig[:<path>]` (including renamed contexts pointing at `gke_<p>_<l>_<c>` cluster entries), `--clusters`, and CLI `--context` / `--contexts` (sharing `--timeout` across kubeconfig-free resolution and check execution). `lookout mcp` adds `--clusters-from=auto` and `LOOKOUT_CLUSTERS_FROM` (auto-enabled when injected auth or `CREDENTIAL_PROXY_URL` is active without `--kubeconfig`/`--context`, while keeping default single-cluster `lookout mcp` unchanged) and resolves out-of-scope fully qualified GKE cluster references on demand (bounded to 64 dynamic entries with config eviction, 1 m negative-cache cooldown on `ErrClusterNotFound` only, isolated from local `--store`/`--report` stems, and gated by `--workload-rules`).
  - **Offline `initialize` / `tools/list` and prompt stdio `SIGTERM` shutdown:** `lookout mcp` defers multi-cluster discovery and `localClusterName` resolution lazily until the first `k8s_list_clusters` or tool call so `initialize` and `tools/list` succeed completely offline before any cluster is reachable, and wraps stdio reads in a context-cancelable reader while binding server shutdown cancellation before `Connect` so `SIGTERM` cancels in-flight tool calls and exits cleanly with code `0` even while `os.Stdin` remains open.
- **Hermetic Mermaid architecture & data-flow diagrams on the Starlight docs site (#848).**
  - Bundles `mermaid` locally into the Astro Starlight documentation site (`docs/site/src/scripts/mermaid-render.js` and `ThemeProvider.astro`, dynamically imported only on pages containing ```` ```mermaid ```` blocks with zero external CDN requests, responsive SVG scaling, a full-viewport expand modal, and collapsible source blocks).
  - Adds end-to-end architecture and pipeline diagrams across `docs/site/src/content/docs/`: the read-path and reactive sentinel pipelines (`concepts/architecture.md`), `lookout mcp` transports, authentication modes, and caller-scoped execution (`getting-started/mcp.md`), the shared-snapshot posture sweep, four-layer policy engine, exemptions, `PostureFingerprint`, and `findings diff` / `findings ack` pipeline (`guides/posture-audit.md`), SQLite table writers and readers across pruned and durable tables (`operations/store.md`), and Kustomize `deploy/base/`, composable `deploy/components/*` tiers, `deploy/mcp/` Gateway, AX sink, and Helm parity (`getting-started/deploy.md`), while replacing the duplicate ASCII sketches in [`docs/repo-map.md`](./docs/repo-map.md#the-two-data-paths) with links to the site diagrams.
  - Adds CI drift guards in `internal/sitedoc/diagrams_test.go` and `dev/tools/docs-lint` verifying Mermaid diagram source names, sink names, active SQLite tables, CLI flags, MCP tools, `audit` subcommands, and `deploy/components/*` directories against the live registries and rejecting retired `#842` leeway identifiers.
- **Composable Kustomize `Component`s under `deploy/components/`, `deploy/base/`, `deploy/mcp/`, and Helm chart `sink` + `mcp` parity (#852).**
  - Moves the cluster-wide sentinel base under [`deploy/base/`](./deploy/base/) and converts every sentinel variant into a composable Kustomize `Component` under `deploy/components/` (`sink-ax`, `no-secrets`, `scope-namespaced`, `scope-namespaced-strict`, `probe-from`) so operators can combine orthogonal choices (such as `sink-ax` + `no-secrets` or `scope-namespaced` + `no-secrets`) in a single `components:` list, and moves the standalone `lookout mcp` Gateway bundle under [`deploy/mcp/`](./deploy/mcp/) (with `deploy/mcp/domain/` and `deploy/mcp/oauth/`).
  - Replaces fragile positional JSON 6902 patches (`/rules/22`, `/rules/23`, `/args/0`, `/args/9`, and array-overwriting `/volumes` in `oauth`) with strategic-merge patches and flag-matching `replacements` (`containers.[name=watcher].args.[=--daemon-url=]`, `[=--storm=on]`), guarded by `pkg/checks/state/rbac_test.go`.
  - Extends [`deploy/chart/`](./deploy/chart/) with `sink.type` (`core-agent` / `webhook` / `ax`, including content-hashed `lookout-ax-task-*` ConfigMap rollouts and Substrate v0.6+ router mTLS mounts) and `mode=mcp` (including `mcp.oauth.enabled=true`), and extends `dev/tools/verify-helm-parity` to diff every single-component, composed multi-component, legacy-alias, and `mcp` render against Kustomize.
  - Adds a concise `README.md` in every deployment and component directory plus a unified `## Deployment variants` directory ledger in [`docs/repo-map.md`](./docs/repo-map.md#deployment-variants), verified against the live `deploy*` directory listing by `internal/sitedoc/deploy_variants_test.go` and `dev/tools/docs-lint`.
- **Separate `--ax-watchboard-task-template` flag for the AX watchboard task (#847).**
  - Under `--sink=ax` (`--ax-task-scope=incident`), critical incidents and storms open single-diagnosis tasks (`lookout-<hash16>`) while warning digests accumulate across up to `--watchboard-rotate` flushes in one long-lived watchboard task per cluster (`lookout-wb-<cluster>-<hash8>`). Previously both shapes stamped from the single `--ax-task-template` manifest, forcing watchboard sessions to run under prompts and step budgets tuned for one-shot incident triage.
  - Adds the Stable `--ax-watchboard-task-template=<path>` flag to `lookout watch`, defaulting to `--ax-task-template` when unset so existing deployments behave identically. When set, startup decodes and validates the manifest with the same strict `Task` schema checks as `--ax-task-template` (rejecting non-`--sink=ax` sinks and `--ax-task-scope=cluster` with exit code 2), and `internal/axsink` stamps `lookout-wb-<cluster>-<hash8>` from the watchboard template (honoring its own `metadata.atespace` and `spec.idle.suspendAfter`) while critical incident and storm tasks continue using `--ax-task-template`.
- **Opt-in `--settle` age gate, repeat-blip start clamping, and `lookout_watch_gate_outcomes_total` counter (#834, closes #837).**
  - Adds the `(experimental)` `--settle` flag (default `0` / disabled; opt in with e.g. `--settle=2m`) and `GateSettle = "settle"` in `pkg/engine/filter.go`, running after the count debounces so settle-family failures must both repeat and span `LastSeen - FirstSeen >= --settle` (zero timestamps fail open). Scope is strictly canonical `CrashLoopBackOff` plus two allowlisted transient `Failed` startup-race messages (`"Error: host IP unknown; known addresses:"` prefix and `"Error: open "` + `"/etc-hosts: no such file or directory"` suffix); `FailedMount`, `Unhealthy`, `ImagePullBackOff`, `FailedScheduling`, `OOMKilled`, `Evicted`, `NodeNotReady`, `NetworkNotReady`, and non-allowlisted `Failed` remain explicitly exempt.
  - Adds a bounded 4,096-entry per-cluster settle hold tracker in `internal/watch` that sweeps keys unsighted for `--settle + 5m` as `self_resolved`, clamps repeat blips inside the 1 h Event TTL using cleared tombstones and a read-only `DedupCache.LastRetiredTS(key)` lookup (preserving `#816` replay tombstones untouched; failing open on sentinel restart), and exports `lookout_watch_gate_outcomes_total{gate,outcome}` (`forwarded|self_resolved`; silent at `--settle=0`).
  - Adds optional `SETTLE` env wiring to `examples/sentinel/up` (keeping smoke-tier `crashloop` on default `0`), adds the weekly negative scenario `examples/scenarios/crash-blip` (4 exits under `SETTLE=2m`, calibrated against live GKE 1.37 `shipmind-stage` `BackOff` cadence of `count=4` at `99s`), and adds `crash-blip` alongside `pending-scaleup` in `.github/workflows/e2e-kind.yml`'s weekly/manual full runs while preserving the 3-scenario `push` smoke tier.
- **Hot-reloadable `--alert-excludes <file>` rules that route matching `lookout watch` signals to `severity=info` (#836, refs #837).**
  - Adds the `(experimental)` `--alert-excludes <file>` flag to `lookout watch`, letting operators silence noisy workloads or namespaces without dropping them from the watch (`--exclude-namespace`) or demoting an entire signal kind cluster-wide (`--severity`). Matching signals downgrade to `SeverityInfo` (`RouteStore`) — persisted to `--store` when configured, or counted and logged via `info-drop` when `--store` is unset — without opening a session or watchboard entry.
  - Enforces a strict YAML schema requiring a top-level `excludes:` wrapper (unknown keys rejected), involved-object `kind` (case-insensitive) plus at least one narrowing matcher (`namespace`, `reason` matching wire or canonical reason case-insensitively, or `name` exact or trailing `*` prefix), optional multi-cluster `cluster`/`project`/`location`, and load-time rejection of `kind`-only rules, bare/mid-string `*`, and autoscaler verdict reasons (`TriggeredScaleUp`, `NotTriggerScaleUp`, `FailedScaleUp`). Missing, unreadable, or malformed files at startup, or combining `--alert-excludes` with `--mode=shared`, exit 2.
  - Evaluates rules after `d.routing.Classify` and `d.triage.Apply` (so operator exclude files always outrank agent `status=escalated` triage records), hot-reloads every 1 m and on `SIGHUP` without restarting (keeping prior valid rules in force and setting `lookout_watch_alert_exclude_refused=1` on a bad reload), logs every active rule on its own line at startup and on reload, and exports `lookout_watch_alert_excluded_total`, `lookout_watch_alert_exclude_rules`, and `lookout_watch_alert_exclude_refused`.
  - Adds optional `ALERT_EXCLUDES` ConfigMap + `--store` wiring to `examples/sentinel/up` and the `examples/scenarios/alert-excludes` UAT fixture.

### Deprecated

- **Top-level `deploy-*` Kustomize overlay directories and root `deploy/*.yaml` vendor paths (#852).**
  - `deploy-ax/`, `deploy-mcp-gemini/` (including `domain/` and `oauth/`), `deploy-mcp-gemini-gateway/`, `deploy-namespaced/`, `deploy-namespaced-strict/`, `deploy-no-secrets/`, and `deploy-probe/` remain as thin Kustomize compatibility aliases rendering byte-identically to `deploy/base/`, `deploy/components/*`, and `deploy/mcp/` through the `docs/cli-stability-policy.md` deprecation window (`deploy/` likewise aliases `deploy/base/`).
  - External manifest vendor consumers (such as `go-steer/shipmind`) should migrate pinned manifest paths from `deploy/12-clusterrole-watcher.yaml` and `deploy/14-role-watcher-capacity.yaml` to `deploy/base/12-clusterrole-watcher.yaml` and `deploy/base/14-role-watcher-capacity.yaml`; byte-identical compatibility copies remain at the root `deploy/` paths during the transition window and are enforced by `dev/tools/verify-helm-parity` and `pkg/checks/state/rbac_test.go`.

### Changed

- **Drop `topology-drift` and `compute-class` from `lookout watch --sources=auto` and switch surviving callers to `github.com/go-steer/leeway` (#842).**
  - `lookout watch --sources=auto` (`internal/watch/auto.go`, `docs/cli-stability-policy.md` Rule 4) resolves only reactive and leading incident sources (`k8s-events`, `object-state`, `rollout`, `workload`, `autoscaling`, `saturation`, `degradation`, `expiry`, `capacity`, `ingress`, `gateway`) instead of starting resident placement-skew and `ComputeClass` rank trackers, SQLite EWMA baselines, and `cloud.google.com/v1` `ComputeClass` watches.
  - `lookout audit computeclass` (`pkg/checks/audit/computeclass.go`) and `capacity` autoscaler scale-up verdict tracking (`pkg/sources/capacity/verdicts.go`) now import `github.com/go-steer/leeway/pkg/leeway` (`v0.1.7`, pure Go over `k8s.io/api` and `k8s.io/apimachinery` with zero `client-go` or cloud SDK linkage) rather than the removed in-tree `pkg/leeway` copy.
- **Gate `FailedScheduling` events on cluster-autoscaler verdicts, pod scheduling state, and count/span backstop, plus Autopilot scale-to-zero hold (#835, refs #837).**
  - Previously, `lookout watch` forwarded every `k8s-event` `FailedScheduling` signal on event #1 at `SeverityCritical`, opening sessions for ordinary node scale-ups and transient churn. When the `capacity` source is enabled, `pkg/engine.Filter` now gates `FailedScheduling` in order: (1) an O(1) fail-open pod-state point lookup on `capacity`'s synced `podLister` (`failedscheduling_not_pending` on bound/non-Pending/absent/UID-mismatched pods, closing `#833`'s two pre-`MarkResolved` `finishSeries` residuals for `FailedScheduling`; immediate fail-open pass on Pending + `PodScheduled=False` with `Reason != Unschedulable` such as `SchedulerError`; Pending cache-lag treated as `Unschedulable`), (2) stale sighting hold (`> 15m`, `failedscheduling_stale`), (3) per-pod autoscaler verdict lookup recorded pre- and post-arming in `pkg/sources/capacity` from `cluster-autoscaler` `TriggeredScaleUp`, `NotTriggerScaleUp`, and `FailedScaleUp` Pod events (4,096-entry `(namespace, uid)` memo with per-namespace fair eviction, `FailedScaleUp` aligned as declined with `pkg/leeway/scaleup.go`, same-second trigger-wins tie, 1 s truncation for decline short-circuiting, `--scaleup-hold` measured as `sig.LastSeen - verdict.At`, unexpected reporters rejected, logged, and counted via `lookout_watch_scaleup_verdicts_rejected_total`), (4) Phase 2 Autopilot scale-to-zero hold (`autopilot_scale_to_zero`) via `pkg/cloud.Provider`'s `ClusterConfig.Autopilot` on exact trimmed message `"no nodes available to schedule pods"` with no verdict (failing open with a startup log line when no provider is linked or `ClusterConfig` is unavailable), and (5) count + span backstops (`failedscheduling_min_count`, `failedscheduling_min_span`, failing open on zero count / zero timestamps).
  - Adds four `(experimental)` `lookout watch` flags: `--failedscheduling-min-count` (default `5`; `1` disables), `--failedscheduling-min-span` (default `2m`; `0` disables), `--scaleup-hold` (default `15m`; `0` disables), and `--autopilot-scale-to-zero-hold` (default `true`). Disabling all four knobs (`--failedscheduling-min-count=1 --failedscheduling-min-span=0 --scaleup-hold=0 --autopilot-scale-to-zero-hold=false`) disables the entire gate and restores event-#1 pass-through. Whenever the `capacity` source is disabled, the entire gate auto-disables with a loud startup log line so `FailedScheduling` is never held without `capacity.pending-aged` (15 m critical) running as the safety net (which also bounds any forged `TriggeredScaleUp` mute at 15 m). Per-pod gate decisions log at most once per 15 m unless the decision changes while `lookout_events_filtered_total{gate}` counts every sighting.
  - Updates `examples/scenarios/pending/verify` to assert `k8s-event` is held before `capacity.pending-aged` with `lookout_events_filtered_total{gate="failedscheduling_min_count"} >= 1`, and adds the `examples/scenarios/pending-scaleup` scenario covering `scaleup_hold`, wrong-reporter rejection, `NotTriggerScaleUp` short-circuiting, and live `Event.Series` `count >= 1`.

### Removed

- **BREAKING: Remove in-tree leeway watch sources (`topology-drift`, `compute-class`), 23 `--topology-*` / `--compute-class-*` flags, `cmd/leeway`, `LeewayPolicy` / `ClusterLeewayPolicy` CRDs, and retire `leeway.*` v1 signal kinds (#842).**
  - Removes in-tree `pkg/leeway`, `pkg/sources/topologydrift`, `pkg/sources/computeclass`, `pkg/store/{leeway,leewaybaseline}.go` (keeping SQLite schema migrations v7 and v8 intact so existing `--store` databases upgrade cleanly without migration renumbering), `cmd/leeway` (and `/leeway` from the container image), `topology-drift` and `compute-class` from `lookout watch --sources`, all 17 `--topology-*` and 6 `--compute-class-*` flags, `deploy/crds/leewaypolicies.yaml`, Helm `leewayPolicyCRD`, `leeway.lookout.go-steer.io` RBAC rules, `deploy/dashboards/leeway.json`, `examples/scenarios/{placement-drift,zone-unavailable}`, `examples/kwok/leeway-scale`, and `dev/soak/leeway-fp/`.
  - Retires the eight `leeway.*` wire kinds in signal-schema v1 (`leeway.domain_unavailable`, `leeway.contract_violated`, `leeway.placement_drift`, `leeway.baseline_breach`, `leeway.rank_wedged`, `leeway.rank_degraded`, `leeway.rank_no_migration`, `leeway.rank_tier_unused`) as `Retired: true` in `pkg/inject/schema` (**retired, name reserved, never reused**; `docs/signal-schema-v1.md` dated 2026-11-23).
  - **Repository owner deprecation-window waiver:** Per the repository owner's (`garisingh`) explicit decision recorded on the `go-steer/shipmind#134` follow-up — because the owner/team are the sole consumers of `k8s-lookout` — the time-based deprecation window in `docs/cli-stability-policy.md` Rule 3 (`>= 2` minor releases and `>= 60` calendar days) was explicitly waived for `#842` only, keeping `docs/cli-stability-policy.md` intact as general policy.
  - **Migration & report-mode trade-offs:** Use standalone [`github.com/go-steer/leeway`](https://github.com/go-steer/leeway) (`leeway report` for scheduled or on-demand placement-skew and `ComputeClass` fallback sweeps, plus `lookout audit computeclass` for static spec posture). Moving from resident `lookout watch` leeway sources to one-shot `leeway report` trades away learned per-workload EWMA history (`leeway.baseline_breach`), live rollout suppression, stateful breach/resolve dwell timers, and closed-loop injected `resolved` outcome records.

### Fixed

- **Align contradicted documentation statements with the live tree and add `docs-lint` + Markdown link guards (#850).**
  - Fixes seven verified documentation drift items: replaces the wrong `k8s-lookout.dev` domain in `README.md` with `https://go-steer.github.io/k8s-lookout/`, removes hardcoded scenario and `lookout watch` flag counts from `README.md`, `examples/README.md`, and `docs/site/src/content/docs/getting-started/deploy.md`, updates `docs/repo-map.md` (59-kind v1 schema inventory of 51 active + 8 retired kinds, root `go.mod` `steward`/`purser` dependencies vs the standalone `ge-token-spike` module, and all eight top-level `deploy*` directories), updates `docs/adding-a-check.md` to document the `pkg/checks/crd` discovery-gated CRD check pattern (`state gateway`, `state keda`, `state kcc`), and updates a stale milestone link in `docs/milestones/M4.md`.
  - Extends `dev/tools/docs-lint` to fail presubmit on `k8s-lookout.dev`, hardcoded flag and scenario counts, and drifted or unguarded kind counts, and extends `scripts/verify-internal-links.py` (invoked from both `dev/tools/docs-lint` and the Docs build) to verify relative and internal Markdown links across `README.md` and `docs/**`.
- **Include sanitized, 512-byte-capped signal `message` on `watchboard.digest` entries (#846).**
  - Previously, `digestPayload` (`internal/watch/watchboard.go`) read `Signal.Message` only to compute `ReasonClass` and omitted it from `inject.WatchboardEntry`, so warning-class signals (`degradation.probe_flap`, `objectstate.restart_burst`, `expiry.warning`, etc.) reached the watchboard session as bare object coordinates with no symptom text to act on.
  - Appends `Message string` (`json:"message,omitempty"`) at the end of `inject.WatchboardEntry` per signal-schema v1 additive evolution (`pkg/inject/payload.go`, `pkg/inject/schema_freeze_test.go`, `docs/signal-schema-v1.md`), populates it in `digestPayload` after running `emit.MaskString` (§6.5 — masking before truncation so credentials spanning the cut point cannot lose their closing delimiter) and capping at `inject.MaxWatchboardMessageBytes = 512` UTF-8 bytes on a rune boundary (`inject.CapWatchboardMessage`, appending `"…[truncated]"` when shortened) so a default `--watchboard-batch=5` digest stays comfortably inside the 8,192-byte per-inject ceiling, and extends `MaskPayload` (`internal/watch/mask.go`) plus golden sanitization tests (`internal/watch/testdata/watchboard_sanitize.golden`) to cover `WatchboardDigestPayload`.
- **Run `audit computeclass` and `audit ai` inside `lookout audit all` (#845).** `pkg/checks/audit/all.go` (`composedCommands`) pre-marked `"audit ai"` and `"audit computeclass"` in `seen` while `allKinds` and `allOutput` appended both commands separately, so `lookout audit all` declared their finding kinds and output fields without executing either detector. `composedCommands` now builds and runs `ComputeClassCommand(deps)` and `AICommand(deps)` over the shared `audit.Snapshot` alongside the other seven posture detectors (9 detectors by default, 10 with `--exemptions`), aligns `audit ai` `--skip-system-namespaces` handling on explicit `--namespace` scopes with its sibling detectors, keeps cached `Snapshot` `NetworkPolicies` and RBAC slices immutable under `--skip-system-namespaces`, and adds regression tests guarding that every non-meta command in the `audit` group is composed and executed.
- **Read `events.k8s.io/v1` `Series` counts and timestamps, fail count gates open on `Count == 0`, and suppress post-resolve `finishSeries` flushes (#833, #218).**
  - `pkg/sources/k8sevents` (`toTriageEvent`) and `pkg/checks/events` (`lookout triage events`) now fall back to `ev.Series.Count` and `ev.Series.LastObservedTime` whenever legacy `core/v1` `Count` / `LastTimestamp` are unset (as emitted by upstream `kube-scheduler` and GKE 1.37 Standard schedulers), and count a series first occurrence (`Series == nil` with `EventTime` set) as `1` instead of `0`. Legacy `Count` and `LastTimestamp` still win when populated. Repeats on series-only Events now advance `LastSeen` so `#599` repeat backoff and `triage events --since` see them rather than classifying every repeat as an unchanged replay.
  - `pkg/engine/filter.go` (`Filter.Decide`) now guards all three count debounces (`Unhealthy`, `CrashLoopBackOff`, retryable `ImagePullBackOff`) with `sig.Count > 0 && sig.Count < min`, failing open when an emitter leaves count unpopulated instead of silencing incidents forever.
  - `pkg/engine/dedup.go` records `ResolvedAt` on resolved entries (persisted via `--dedup-persist` as additive `resolved_at`) and carries it onto `#816` replay tombstones so `client-go`'s delayed 6–12 m `finishSeries` flush (whose `Series.LastObservedTime` predates resolution) stays suppressed as `Replay` and refreshes the tombstone's TTL anchor once for the API server's renewed 1-hour Event lease instead of reopening a session for an already-resolved workload. Genuinely new activity with `LastSeen > ResolvedAt` still opens a fresh incident. Two residuals where `MarkResolved` has not run yet remain until `#835`'s pre-dedup `failedscheduling_not_pending` pod-state lookup lands: with recovery tracking disabled (`--recovery-stable-for=0` or missing pod-read RBAC), a post-window `finishSeries` flush falls through to Case 3; and when a flush lands while the recovery tracker is still `clearing`, Case 2 sends a reminder into the existing session.

## [0.44.0] - 2026-11-20

**This release scales every cluster-wide read command and `lookout watch` to 4,000 nodes and 200,500 S8-padded pods without changing any shipped `--timeout`, `--kube-qps`, or `--kube-burst` defaults.** Typed Kubernetes clients negotiate Protobuf by default (#824), high-cardinality lists paginate, trim, and stream across sharded HTTP/2 connections (#825, #830, #831), `pkg/graph` copy-on-write hub-edge slices remove quadratic allocation on dense namespaces (#831), and `pkg/checks/inventory` moves all 22 built-in resources to typed Protobuf listers (#830). At 200,500 pods (`examples/kwok/kwokctl-run 4000 5000 50`, closing #495), all 26/26 read-path commands finish inside their shipped timeouts (`health` 44.7s → 16.4s, `scan` 15.6s, `audit all -A` 11.7s, `triage list -A` 8.5s, `triage events -A` 2.4s), `lookout watch` `/readyz` drops from 333.2s to 43.8s at 6.61 GiB peak RSS, and `leeway` sustains 1,578.5 pod lifecycles/s at 28.80 KiB/pod marginal resident memory. It also moves the Go toolchain to 1.26.11 (#826, clearing GO-2026-6859) and updates 25 Go dependencies (#827).

### Changed

- **Scale all 26 cluster-wide read-path commands and `lookout watch` to 4,000 nodes and 200,500 S8-padded pods within shipped `--timeout`, `--kube-qps=50`, and `--kube-burst=100` defaults (#830, #831, closes #495).**
  - `pkg/kube`: raises `DefaultPageLimit` to `5000`, adds parallel per-namespace pod and event streaming (`StreamClusterPods`, `ListClusterPodsMap`, `StreamClusterEvents`) sharded across up to 8 HTTP/2 TLS connections sharing one `50` QPS / `100` burst rate limiter with `2,500`-pod namespace pages (~86 requests at 200.5k pods), runs `TrimReadPod`, `ListClusterPodsMap`, and pre-sized `ListClusterPodsTrim` inside worker goroutines immediately after Protobuf decode, and adds singleflight `WithListCache` (`kube.DefaultSource()`) so concurrent compositions (`health`, `scan`) share one pod/node snapshot.
  - `pkg/graph`: adds per-batch copy-on-write edge slice ownership, a monotonic tail fast-path in `findEdge`, and `!hadPod` O(1) append in `applyPod` to eliminate O(N²) hub-edge slice reallocation on 22k-pod namespaces, cutting `health` from `44.7s` to `16.4s` and `lookout watch` `/readyz` from `333.2s` to `43.8s` (`6.61 GiB` peak RSS across all portable sources and the `--storm` graph).
  - `pkg/checks` and `pkg/emit`: replaces unstructured dynamic reads with typed Protobuf listers/formatters for all 22 built-in GVRs in `pkg/checks/inventory` (`triage list -A`: `125.9s` → `5.7s` at 100.5k pods, `8.5s` at 200.5k pods), fixes O(N² log N) event rollup in `pkg/checks/events` (`435.9s` → `1.4s` at 107k events, `2.4s` at 209k events), shares one `audit.Snapshot` across `audit all` while streaming naked pods without retaining owned pods, projects pods per page into compact domain records across `delta`, `stab` (`drain`, `scaledown`), and `state/volumes` (`1.5–1.8 GiB` peak RSS at 200.5k pods), parallelizes independent list steps across `audit`, `delta`, `inventory`, `stab/drain`, and `state/{edges,volumes}`, and adds lossless byte/substring pre-filters in `pkg/emit` `MaskString`. All 26/26 read-path commands pass `BENCH_REQUIRE_DEFAULT_TIMEOUT=1` at 200,500 S8-padded pods.
- **Standalone `kwokctl` 200k-pod scale runner and `#491` watch-event counter in `leeway-scale` (#828, #829, #830, #831).** `examples/kwok/kwokctl-up`, `kwokctl-down`, and `kwokctl-run` boot an isolated `kwokctl --runtime=binary` control plane (`$STATE_DIR/kwokctl.kubeconfig`, auto `32 GiB` etcd quota above 120k pods, 64 kwok pod workers, 50 controller workers) to run 100k–200.5k S8-padded-pod benchmarks without Docker or root. `examples/kwok/leeway-scale` now differences `lookout_leeway_watch_events_total{resource,outcome}` (#491) alongside evaluation duration to report raw watch-event rate, `applied` vs `inert` share, coalescer folding ratio, and per-watch-event CPU split (`28.80 KiB/pod` marginal resident, `1,578.5` pod lifecycles/s, `1,893.4` watch events/s, `79.7` events/evaluation, `0` counter mismatches at 200,500 pods). `examples/kwok/bench` adds `ru_maxrss` child peak-RSS measurement and `BENCH_REQUIRE_DEFAULT_TIMEOUT` / `BENCH_MAX_PEAK_MB` CI regression guards.
- **Paginate remaining Kubernetes list calls and trim/stream pages in flight on large clusters (#825).** One-shot and saturation list paths (`triage top`, `triage logs`, `triage changes`, and the `saturation` pod/node fetchers) now chunk `Pods`, `Nodes`, and `Events` reads with `Continue` pagination (`Limit=500` in #825, raised to `DefaultPageLimit=5000` in #830) and single-restart HTTP `410 Gone` recovery instead of issuing unpaged `List` calls. Added `kube.ListAllPagesTrim`, `kube.ListAllPagesMap`, and `kube.ListPagesStream`, plus safe read-path trimmers (`kube.TrimReadPod`, `kube.TrimReadNode`) applied per page across `kube.WrapClient`, `delta`, `audit.Snapshot`, `stab drain`, and `state` checks; `health`, `bundle`, `triage changes`, `triage top`, `triage list`, and `saturation` now stream or project pages without buffering full untrimmed objects across the cluster, and `state edges` drops Secret/ConfigMap payload values (preserving key names and `tls.crt`) per page.
- **Typed Kubernetes clients now negotiate Protobuf by default
  (`pkg/kube/client.go`, #824).** `BuildConfig` and `BuildClientFromConfig` now set
  `AcceptContentTypes` to `application/vnd.kubernetes.protobuf,application/json`
  and `ContentType` to `application/vnd.kubernetes.protobuf` whenever the caller
  did not specify an override (landing the `docs/leeway-design.md` §6.1 client
  setting across every typed Kubernetes path: CLI checks, `lookout mcp`,
  `lookout watch`, and standalone `cmd/leeway`). Built-in resources decode via
  generated Protobuf unmarshalers rather than `encoding/json` reflection —
  cutting deserialization CPU, transient allocations, apiserver JSON
  re-encoding, and wire payload size — while still falling back transparently to
  JSON for endpoints that only speak JSON. Dynamic clients (`BuildDynamicClient`
  / `BuildDynamicClientFromConfig`) continue using JSON for CRDs, and the raw
  kubelet `/stats/summary` proxy call in `pkg/sources/saturation` explicitly
  requests `application/json`.
- **Go module dependencies (#827).** Updates 25 direct dependencies across
  `k8s.io/{api,apimachinery,client-go,metrics}` (`v0.37.2`),
  `cloud.google.com/go/*`, `google.golang.org/{api,grpc}`,
  `go.opentelemetry.io/otel/*` (`v1.47.0`),
  `github.com/prometheus/client_golang` (`v1.25.0`),
  `github.com/spiffe/go-spiffe/v2` (`v2.9.0`), `golang.org/x/oauth2`
  (`v0.38.0`), and `modernc.org/sqlite` (`v1.62.0`).

### Security

- **Go toolchain 1.26.11 (#826)**, clearing GO-2026-6859 (`net/http` HTTP/1 server
  crash due to `MaxBytesReader` header race). No lookout code changes;
  `govulncheck` is clean again.

## [0.43.2] - 2026-11-01

**This release stops generic MCP clients, signed in through lookout's authorization server under vault custody, from being sent back to browser sign-in around the hourly token refresh.** It carries steward v0.4.0 (#819), which never force-refreshes a vault-held Google token that Google still accepts and waits out a nearly spent one before the refresh token rotates. A front end needs a request timeout of at least 2 minutes; `deploy-mcp-gemini` allows 300 s. No flags, tools or manifests change beyond the version pins.

### Fixed

- **Generic MCP clients signed in through lookout's authorization server
  no longer go back to browser sign-in every hour under vault custody.**
  steward v0.3.0 force-refreshed a vault-held Google token with under 5
  minutes left. The vault answers a forced refresh of a token Google
  still accepts by asking for consent, so an active client's hourly
  refresh got `server_error`, and the MCP TypeScript SDK answers that by
  starting a new interactive sign-in. steward v0.4.0
  ([go-steer/steward#23](https://github.com/go-steer/steward/pull/23))
  never forces a token Google accepts, and waits out a nearly spent one
  (up to about 93 s) before the refresh token rotates. **Upgrade note:**
  `/token` and the sign-in callback can now take that long, so whatever
  fronts lookout needs a request timeout of at least 2 minutes:
  `deploy-mcp-gemini`'s `GCPBackendPolicy` allows 300 s, and lookout's
  own server sets no `WriteTimeout`. Also from steward v0.4.0: on Path A
  only Google's own `400 invalid_token` verdict is a refusal (401), and
  another 400, such as an egress proxy's, is a retryable 503; consent
  pages clean client names; a recreated allow-listed group's members are
  let back in without waiting out the hour-long name cache.

## [0.43.1] - 2026-11-01

**This release stops a resolved incident from re-opening from its own Kubernetes Event.** lookout recognised an Event it had already handled only while the incident was still in its dedup cache, and dropped a resolved incident from that cache a few minutes after its last activity, while the Event itself lives on for an hour. Every relist after that re-delivered the unchanged Event as new, so the incident opened again; with the ax sink that kept the incident's task from ever idle-suspending and re-created it after it was deleted. A resolved incident now leaves a tombstone that keeps recognising its Event for an hour, and the event source ignores re-deliveries that carry no change. Genuinely new activity still opens the incident as before.

### Fixed

- **A resolved incident no longer re-opens from its own unchanged Event
  (#816).** lookout recognises a Kubernetes Event it has already
  processed by the Event's `LastTimestamp`, but it kept that record only
  for as long as the incident's dedup entry lived. A resolved entry was
  dropped one `--dedup-window` after its last activity, while the Event
  stays in the API server for an hour. Every informer relist after that
  re-delivered the unchanged Event as if it were new, so the incident
  opened again. With the ax sink, that re-woke the incident's task about
  every ten minutes, so it never idle-suspended, and it re-created the
  task once it had been deleted. That is how shipmind-stage's nightly
  scenario failed on 2026-11-01. A retired resolved entry now leaves a
  replay tombstone for an hour, and a replay that hits it is suppressed
  without retrying an open. The `k8s-events` source also stops emitting
  informer updates that carry no change (same `ResourceVersion`). An
  Event whose `last_seen` really advances still opens the incident. This
  code is the same as in v0.36.0: what changed on stage was how often
  Events were re-delivered, not lookout.

## [0.43.0] - 2026-10-31

**This release moves the ax sink to Agent Substrate v1.0: lookout reaches the router over mutual TLS and speaks the v1.0 port of the ax fork.** Substrate v0.6 removed the router's plaintext ingress, so an https router URL is now the default and is dialled with the pod's own certificate from Substrate's podidentity signer, verifying the router against the servicedns trust bundle; an explicit `http://` URL keeps the old behaviour for clusters still on v0.5. The vendored ax API follows the fork's v1.0 port, with one `workspace` per task, explicit resource limits in templates, and a task whose actor is gone recognised as gone. Upgrade lookout and ax-server together.

### Changed

- **`--ax-router-url` defaults to `https://atenet-router.ate-system.svc.cluster.local`,
  and an https router is mutual TLS (#809).** Agent Substrate v0.6
  removed the router's plaintext ingress, and v1.0 has no way to turn it
  back on: the router answers only on 443, only to a client presenting a
  pod certificate from Substrate's podidentity signer whose SPIFFE ID is
  on the router's allowlist. With the old `http://` default, every
  incident open against such a router timed out in its readiness wait
  after two minutes. The ax sink now reads the pod certificate and the
  router's trust bundle from two projected volumes, at the paths
  Substrate's own components use, and re-reads both as they rotate (a
  pod certificate lasts at most a day). The old behaviour is one flag
  away: an explicit `--ax-router-url=http://…` is plaintext exactly as
  before, for a Substrate v0.5 or earlier router. A v0.5 deployment that
  relied on the default now fails at startup, naming the missing
  credential file and that flag, rather than failing every incident.
  Two things to do when moving to Substrate v1.0: mount the two volumes
  (`deploy-ax/` shows them), and add the pod's SPIFFE ID,
  `spiffe://cluster.local/ns/<namespace>/sa/<serviceaccount>`, to
  Substrate's `ingressAllowedSPIFFEIDs`.
- **The ax sink speaks the AX API of the Substrate v1.0 ax fork
  (`mastersingh24/ax` `substrate-v1-12dbe16`); upgrade lookout and
  ax-server together (#809).** The fork rebased onto an upstream that
  took `TaskSpec` field 7 for `config`, so its own fields moved to 100
  and up: `egress` 100, `http` 101, `idle` 102, `onCompletion` 103.
  Field numbers are the wire, so lookout v0.42 against the new server
  would put a task's egress rules where the server reads `config` and
  lose the `http.port` pass-through; this release against an older
  ax-server has the mirror-image problem. The YAML keys are unchanged
  except one: **`spec.workspaces` (a list) is now `spec.workspace`, a
  single `{name, path}` binding**, and a template still using the list
  fails at startup with an error that says so. Set
  `spec.resources.limits` in the template while you are there: AX
  refuses `requests`, and unset limits give every task 1 CPU and 512Mi
  (`deploy-ax/task.yaml` uses 500m and 1Gi).
- **A task whose actor was removed counts as gone.** The new AX reports
  such a task as `Failed` with Ready reason `ActorNotFound`. ResumeTask
  would recreate the actor, but as a fresh agent with none of the old
  sessions, so a reminder for it now answers 404 instead of being held,
  and the incident re-opens into a new session. A delivery that fails
  with anything but 404 or 410 asks AX once whether the actor is gone
  and, if it is, reports the same 404. A phase of `Unknown`, which AX
  reports when it cannot reach Substrate, is never taken as gone: the
  sink's own record of recent deliveries decides, as for a failed
  `GetTask`.

### Added

- **`--ax-router-credential-bundle`, `--ax-router-trust-bundle` and
  `--ax-router-server-name`** (#809). They default to
  `/run/podidentity.podcert.ate.dev/credential-bundle.pem`,
  `/run/servicedns-ca/trust-bundle.pem` and `atenet-router.ate-system.svc`,
  so a manifest that mounts the volumes where Substrate does needs none
  of them. The server name matters more than it looks: the router's
  certificate names only `atenet-router.ate-system.svc`, not the
  `.cluster.local` form the URL uses, and every Service in the cluster
  can get a certificate from the same CA for its own name, so the name
  check is what tells the router apart from them. An empty credential
  bundle keeps the previous https behaviour, one-way TLS on the system
  roots, for a front that terminates TLS itself. A flag the chosen mode
  would ignore is a usage error.
- **`deploy-ax/`**, `deploy/` with the ax sink: `--sink=ax`, a task
  template ConfigMap, and the two projected volumes. It is the first
  in-repo manifest for the ax sink.

### Fixed

- **An ax-sink readiness timeout says why.** The sink polls the task's
  `/readyz` through the router for up to two minutes after resuming it,
  and used to report only "context deadline exceeded". The error now
  carries the last attempt's outcome, so an untrusted certificate, a
  name mismatch or a router refusal shows up in the first incident's
  open error instead of looking like a slow task.

### Security

- **Go toolchain 1.26.10**, clearing GO-2026-6809 (`crypto/x509`
  certificate verification, reachable through every TLS client in the
  binary). No lookout code changes; `govulncheck` is clean again.

## [0.42.0] - 2026-10-20

**This release closes an SSRF in `lookout mcp`'s authorization server and stops authentication outages from looking like bad credentials.** steward v0.3.0 refuses zoned IPv6 literals when it fetches a client's metadata document, so a self-registering client can no longer point the server at an internal address. When Google, the Cloud Identity directory or the groups service account can't answer, callers now get a 503 with `Retry-After` instead of a 401, so MCP clients retry rather than send every user back through sign-in.

### Security

- **`lookout mcp --oauth-issuer`: client metadata fetches refuse zoned IPv6
  addresses (steward v0.3.0, steward#12).** With `--oauth-open-registration`,
  a client registers by naming a metadata URL that lookout's authorization
  server fetches. steward's fetch filter compared addresses against its
  special-purpose ranges in a way that a zoned IPv6 literal such as
  `https://[64:ff9b::a9fe:a9fe%25eth0]/c.json` slipped past. An
  unauthenticated caller could then make the server connect to a NAT64,
  6to4 or Teredo address embedding an internal IPv4 one (for example
  169.254.169.254) on networks that route them. A zoned address is now
  never public, and the filter refuses several more reserved ranges.
  Endpoints without `--oauth-issuer` were not affected.

### Fixed

- **An authentication outage is a 503, not a 401 (purser#23).** lookout
  now builds on purser v0.3.1 and steward v0.3.0. On `lookout mcp`, when
  Google can't verify a token, the Cloud Identity directory doesn't
  answer a group check, or lookout can't mint the groups service
  account's token, the caller gets `503` with `Retry-After` and no
  sign-in challenge, where it used to get `401`. MCP clients answer a
  401 by signing in again, so an outage on Google's side sent every user
  back through sign-in for a credential that was fine. Bad, expired or
  unadmitted credentials are still `401`. purser now logs each outage at
  Warn, with the caller's credential scrubbed from the message.

## [0.41.0] - 2026-10-19

**This release lets a shared MCP endpoint admit people by Google group, keeps timelines short on busy clusters, and stops `cloud orphans` from recommending the release of an IP that DNS still points at.** `--google-allow` and `--google-allow-write` accept `group:<email>` entries for both Gemini Enterprise and generic MCP clients, checked through Cloud Identity as a dedicated service account. Rolled-up event timelines fold a pod owner's start and stop events into `PodsStarted` and `PodsStopped` and roll up controller events across objects: a busy cluster's hour is now about 120 entries (47 KB) where it was 2,800 (860 KB). The response-size limit now also covers `k8s_list_clusters`, and its hint suggests `since` only for tools that use a time window. `orphan.address` reads the project's Cloud DNS records first: an address a record still resolves to is reported as info (`ReferencedByDNS`) with the records named, not as a cleanup candidate. Sink HTTP clients get their own connection pool, and three intermittent test failures are fixed at the root.

### Added

- **Google groups in `lookout mcp`'s allow-lists.** `--google-allow`
  and `--google-allow-write` take `group:<group email>` entries,
  admitting every member directly or through nested groups, for Gemini
  Enterprise tokens and for sign-ins through lookout's own authorization
  server alike. Membership is checked in the Cloud Identity Groups API
  as the new `--google-groups-service-account`, which lookout
  impersonates for those calls only with the read-only groups scope (it
  holds the Groups Reader admin role; lookout's principal needs
  `roles/iam.serviceAccountTokenCreator` on it; `-tags gke`). Editions
  without the transitive check get a nested-group walk. A verdict is
  reused for five minutes, so a removal takes effect within about ten
  (a generic client's reads within about 25, at its next token
  refresh). A group entry without the flag, or the flag without one, is
  a usage error; a failed mint at startup is a warning. The
  `deploy-mcp-gemini` overlay gains `GOOGLE_GROUPS_SERVICE_ACCOUNT`
  (empty: off), and the Deploy demo workflow passes it through.

### Changed

- **Rolled-up timelines also fold pod stop events and roll up
  controller events (#760).** A rolled-up owner's Normal Killing,
  ScaleDown and Preempting events become one `PodsStopped` entry, as
  start events became `PodsStarted`. Normal events on DaemonSets,
  ReplicaSets, Jobs and StatefulSets (`SuccessfulCreate` and the like)
  roll up across objects of the kind, as Node events do; their warnings
  stay per object. Live, a busy cluster's hour went from 2,807 entries
  (860 KB) to 124 (47 KB).

- **A rolled-up timeline folds a pod owner's start events into one
  entry (#754).** In namespace and `-A` timelines, an owner's Normal
  Scheduled, Pulling, Pulled, Created and Started events become one
  `PodsStarted` entry, with the folded reasons in `variants=`. Its
  `objects=` and `examples=` count distinct pods, as do the rollup
  thresholds. Warnings are never folded. Owners under the threshold,
  `--per-object` and `--workload` timelines keep every reason. Live, a
  busy cluster's hour went from 1,616 entries (495 KB) to 159 (57 KB);
  the start events alone went from about 90 entries to 15.
- **`lookout mcp --max-response-bytes` now covers `k8s_list_clusters`
  (#755).** An oversize cluster list keeps its first clusters (those
  readable cluster-wide come first), whole lines only, every
  discovery-scope line and the summary, with `clusters=` set to the
  clusters returned, `response_truncated=` to those left out, and a
  `response_hint` that points at `filter`. The access log records the
  bytes returned and `truncated=` as for every other tool.

### Fixed

- **Sink HTTP clients have their own connection pool (#759).** The
  injector, webhook and ax sinks shared `http.DefaultTransport`, so
  anything in the process calling `CloseIdleConnections` on it could
  break an inject already in flight. POSTs aren't retried, so that
  inject was lost. Each sink now uses a clone of the default transport
  with the same settings.
- **The truncation hint offers `since` only for tools that read a time
  window (#756).** `response_hint` suggested `since` for every tool,
  though most ignore it, so a model that followed it got the same
  oversize answer back. Commands now declare whether they honour
  `--since` (`UsesSince` on the command: `triage events`, `triage
  changes`, `triage logs`, `bundle`, `perf probe`, `cloud stockout`),
  and a contract test holds the declaration to the code.
- **`cloud orphans` no longer recommends releasing an idle static IP
  that DNS still points at (#716).** Releasing such an address leaves
  every name that resolves to it dangling, and whoever is next given
  the IP receives their traffic. Before reporting an address, the sweep
  now reads the project's Cloud DNS zones (public and private): A/AAAA
  records, routing-policy targets, wildcards and CNAME chains through
  the project's own records. An address a record resolves to stays
  listed as `orphan.address` at severity info, with `reason=ReferencedByDNS`,
  the records in `dns_records=` (`<name> <type> in zone <zone>`), and a
  message saying it is not a cleanup candidate. Every address record
  carries `dns_check=` (`referenced`, `none_found` or `unavailable`).
  When DNS cannot be read (no `dns.managedZones.list` /
  `dns.resourceRecordSets.list`, the API disabled, any provider error),
  the address keeps its warning, `dns_unavailable=` says why, the
  message says to verify DNS before releasing, and the summary's
  `unavailable=` note gains `addresses: DNS check not run (...)`. DNS
  hosted outside the project's Cloud DNS is not checked, and the
  message says so. The `-gke` image's IAM list gains `roles/dns.reader`.

## [0.40.0] - 2026-10-19

**This release makes lookout's answers fit a model: they explain more and are much smaller.** When pods are unschedulable, `autoscaler.scaleup_blocked` (in `triage delta`, `scan` and `health`) now accounts for every node against them, from objects the pass already read: the taints they do not tolerate (one set on a node alone, with who set it and when), the room left where they could go, the largest requests there, and DaemonSets created in the last week. It is critical when the only pools that can grow are ones whose nodes the pods cannot use and node auto-provisioning is off. On a live cluster this took a model from a wrong story to the right answer in three small calls. Namespace and cluster-wide event timelines roll each pod owner's repeated events into one entry (a busy cluster's hour: 561 KB to 76 KB, every reason and warning kept; `--per-object` restores the old output). And `lookout mcp --max-response-bytes` (default 100000) caps any tool result at whole lines, keeping the summary and saying what was dropped, by severity, with a hint to narrow the call.

### Added

- **`autoscaler.scaleup_blocked` says why unschedulable pods fit on no
  node (#748).** With Nodes and Pods read cluster-wide (`triage delta`,
  `scan`, `health`), it accounts for each Ready node against the pending
  pods from what the pass already listed, with no extra API calls:
  - the taints the pods do not tolerate (`taints=`), and in the message
    a taint set on a node alone rather than by its pool, with the
    managedFields manager and time that last wrote it;
  - the room left on the nodes they could use against the smallest
    request (`full_nodes=`), and the largest requests there
    (`largest_requests=`);
  - DaemonSets created in the last 7 days (`new_daemonsets=`).

  It is critical (`NoPoolCanGrow`) when the only pools that can grow are
  ones whose nodes the pods cannot use (a compute class's pools, for pods
  that select no class) and node auto-provisioning is off
  (`auto_provisioning=`, read from the cluster record), because nothing
  will be added for them. Sidecar init containers now count toward a
  pod's request. Live, a cluster whose two pods had been Pending for
  hours went from "the pods' own constraints are the likelier cause" to
  naming a sandbox taint added with `kubectl taint` nine days earlier on
  one of three generic nodes, the 27m and 22m CPU left on the other two,
  and the DaemonSet created two days earlier that requests 130m on every
  node.
- **`lookout mcp --max-response-bytes` cuts oversize tool results
  deliberately (#747).** Default 100000 bytes, about the 25k-token cap
  MCP clients such as Claude Code apply; `0` disables it. A result over
  the limit loses whole finding lines, never part of one, and keeps its
  summary line: the first findings for commands that emit the worst
  first, the newest for the timelines `triage events` and `triage
  changes` (declared per command with the new `checks.Command.NewestLast`).
  The summary's `findings=` counts what was returned, so the output
  contract still holds, and new notes say what was left out:
  `response_truncated=<n>`,
  `response_truncated_severity=critical:<n>,warning:<n>,info:<n>`, and a
  `response_hint` naming which end was kept and the `namespace`,
  `workload` or `since` arguments that would narrow the call. Both
  logfmt and `--format=json` results are cut. The access log's `bytes=`
  is what was returned, plus `truncated=<n>` when a result was cut. The
  CLI is unchanged. Previously a fan-out over about 20 clusters returned
  answers of up to 1.04 MB, which the client cut or rejected wherever it
  liked, and the model never knew.

### Changed

- **Namespace and cluster-wide event timelines roll up (#747).**
  `triage events --namespace`/`-A` (`k8s_event_timeline`) merges a pod
  owner's shared reason into one entry: pods group by the owner their
  generated names encode (DaemonSet, Deployment, StatefulSet, CronJob),
  Nodes by reason. A group rolls up at 3 or more objects for Normal
  events and 5 for warnings. The entry keeps the kind, summed count and
  first/last seen, and adds `objects=` and the newest names in
  `examples=` (3, or 5 for warnings, so a warning group at the threshold
  still names every object). Its name is `<owner>-*` or `*`. Smaller
  groups, `--workload` timelines and the new `--per-object` flag list
  every object as before; event kinds are unchanged. Live, a busy
  Autopilot cluster's hour went from 1,830 entries (561 KB) to 202
  (76 KB) with every reason, owner and warning kept.

## [0.39.0] - 2026-10-17

**This release completes the shared MCP endpoint: besides Gemini Enterprise users, people on generic MCP clients and machine callers can now use it, each with their own identity.** Claude Code, gemini-cli and IDEs sign people in with Google through lookout's own OAuth authorization server (`--oauth-issuer`, built on steward v0.2.0), and every call reads as that person, exactly as for Gemini Enterprise, on the same endpoint; the person's Google grant can be held by the Agent Identity credential vault. Workloads (core-agent daemons, incident sessions) authenticate with a SPIFFE or CA-issued client certificate on a separate mTLS listener, or with OAuth client credentials, governed by a `--workload-rules` file of tools, clusters, write grants and an optional service account to read as. `deploy-mcp-gemini/oauth` turns generic-client sign-in on for the Gemini Enterprise deployment. And a `health` category holding only info findings now scores healthy, so GKE's own webhook posture no longer marks every GKE cluster's webhooks degraded.

### Added

- **`deploy-mcp-gemini/oauth`: an optional component that lets generic
  MCP clients sign in to the Gemini Enterprise endpoint too.** It adds
  the `--oauth-*` flags (open registration, issuer at the domain) and
  mounts two Secrets, `lookout-oauth-client` (the OAuth client JSON) and
  `lookout-oauth-keys` (the token keyring); custody comes from
  `OAUTH_CUSTODY` / `OAUTH_VAULT_AUTH_PROVIDER` in `config.yaml`. Deploy
  demo turns it on when the `OAUTH_CUSTODY` environment variable is set.
  Without it the overlay renders as before.

- **Generic MCP clients (Claude Code, gemini-cli, IDEs) sign people in
  to `lookout mcp` through lookout's own OAuth authorization server
  (#702).** `--oauth-issuer` mounts steward's authorization server on the
  `--listen` handler beside Google-token mode, whose flags it requires:
  clients discover it from the RFC 9728 metadata, register (pre-registered
  in `--oauth-clients-file`, or by themselves with
  `--oauth-open-registration`, off by default), and send the person
  through Google sign-in (`--google-client-secret-file`, whose redirect
  URIs must include `<issuer>/callback`, printed at startup). The same
  `--google-allow` list admits them, and each call reads as the person
  with their own Google token, exactly as with a Gemini Enterprise token,
  which keeps working on the same endpoint. `--oauth-custody` picks who
  holds each person's Google grant: `vault` (the Agent Identity credential
  vault, `--oauth-vault-auth-provider`, `-tags gke`) or `sealed`. Tokens
  are sealed with a keyring from `--oauth-keys-file` (re-read as it
  changes) or `--oauth-keys-secret` (Secret Manager, `-tags gke`), so any
  replica verifies them. Tokens carry `lookout:read` (the default) and
  `lookout:write`: a state-changing tool needs `lookout:write` as well as
  `--google-allow-write`. Client-credentials clients are workloads
  (`client:<id>`) governed by `--workload-rules`, which no longer needs
  `--mtls-listen` for them; a write needs `write: true` and
  `lookout:write`. Refresh-token reuse is detected per replica. steward is
  bumped to v0.2.0.
- **Workload callers authenticate to `lookout mcp` with their workload
  identity (#701).** `--mtls-listen` opens a second listener, beside
  `--listen`, that terminates TLS and requires a client certificate in
  the handshake, verified by purser's mTLS authenticators: SPIFFE
  (`--spiffe-trust-domain`, reading GKE managed workload identity's
  rotating credentials by default, or `--spiffe-credentials-dir`) or a
  standard CA (`--tls-cert-file`, `--tls-key-file`, `--client-ca-file`;
  the identity is the certificate's URI SAN). A missing or untrusted
  certificate is a refused connection. `--workload-rules` (YAML, strict
  keys) grants each workload, matched by exact identity or by SPIFFE
  trust domain and path prefix, its tools (the `--tools` syntax), the
  tools that change state only with `write: true`, its clusters on a
  multi-cluster endpoint, and optionally a `service_account` it reads as
  through IAM Credentials `generateAccessToken` (`-tags gke`); a failed
  impersonation fails the call, never falling back to lookout's
  identity. The access log names the workload (`caller=<SPIFFE ID>`),
  per-caller limits apply, triage records and acks name it
  (`recorded_by`), and its store reads are not filtered. People keep
  reaching `--listen` through a Gateway; existing flags are unchanged.

### Changed

- **A `health` category with only info findings scores healthy.** It
  still names them (`total=`, `top=`) and prints their detail lines,
  but no longer reads as `degraded`. Every GKE cluster carries info
  `webhook.slow_risk` findings for GKE's own URL-backed webhooks, so the
  webhooks category was degraded everywhere and a model answering "is
  this cluster healthy?" had to explain a non-problem.

## [0.38.0] - 2026-10-17

**This release lets one `lookout mcp` endpoint serve many clusters across projects, with each caller choosing among only the clusters they can read.** `--clusters-from` takes projects, GKE fleets, folders and organizations (Cloud Asset Inventory, with a Resource Manager fallback); in Google-token mode discovery runs as each caller, every tool takes an optional `cluster` argument, and a call that names none is answered from the caller's access (readable clusters first, namespace-only access still counted), a default, or an elicitation. `deploy-mcp-gemini/` is now the Gateway overlay (the Ingress variant is gone, `deploy-mcp-gemini-gateway/` is a deprecated alias), spreads replicas one per zone, and can serve many clusters (`CLUSTERS_FROM`). Unschedulable pods now come with the reason no node is coming (`autoscaler.scaleup_blocked`), and an idle Autopilot cluster, at 0 nodes by design, is reported as one info finding by `triage delta`, `scan` and `health` instead of an outage. Verified live on Gemini Enterprise across an organization of 48 clusters.

### Added

- **One `lookout mcp` endpoint serves many clusters, across projects
  (#700).** `--clusters` (name=endpoint pairs) or `--clusters-from` (the
  same mixed scopes as `watch`: projects, GKE fleets, folders,
  organizations, or a kubeconfig) turn on multi-cluster mode. Every tool
  gains a `cluster` argument, a string checked on the server
  rather than an enum (whose cost would grow with the fleet), and
  `k8s_list_clusters` lists the names a caller can pass, with a filter.
  Names are bare where unique, `name@project` (then
  `name@project/location`) where they repeat, and `project/location/name`
  always works. In Google-token mode discovery runs as each caller, with
  their token, cached five minutes, so a caller sees only clusters they
  can read and lookout needs no IAM; otherwise it runs as lookout at
  startup and every `--rediscover` (default 10m), and an unknown name
  rediscovers at most once a minute. Each call's Kubernetes clients and
  cloud provider identity follow the named cluster, its summary line
  says which (`context=<canonical>`), and the access log records it
  (`cluster=`). `--store` and `--report` become per-cluster stems,
  reading the files a multi-cluster `watch` writes (not in Google-token
  mode, whose per-caller sets cannot prove a bare file name unique);
  `net probe`, which measures from lookout's own pod, is refused for any
  cluster but the one lookout runs in; each cluster's calls in flight
  are capped (`--max-concurrency-per-cluster`, default the global limit
  over the number of clusters, at least 2); and the endpoint serves
  stateless HTTP, so replicas need no sticky sessions. Single-cluster
  schemas and behavior are unchanged.

- **`--clusters-from` discovers across projects, fleets, folders and
  organizations (#700).** `lookout watch --clusters-from` takes a
  comma-separated list of scopes that may be mixed:
  `project[/location]` as before, `fleet:<host-project>` (a GKE fleet's
  member clusters, which can span projects), and `folders/<id>` /
  `organizations/<id>` (every cluster beneath, through Cloud Asset
  Inventory, or a Resource Manager walk of the folder tree when that API
  is off or unsearchable). Each scope logs what it found and how,
  including a fallback and what it skipped (projects with the API off,
  projects whose clusters cannot be listed, non-GKE fleet members), and
  a cluster found by two scopes is watched once. One scope failing among
  several is logged, not fatal. The resolver now lives in
  `internal/fleet`, ready for `lookout mcp` to share. `kubeconfig`,
  `fleet:`, `folders/` and `organizations/` are reserved and cannot name
  a project.

- **A multi-cluster endpoint chooses the cluster with the caller, not
  for them (#700).** In a live test a model asked about "my cluster"
  picked one of 48 the caller could list but not read, and got nothing
  but permission refusals. Now each discovery also checks, once per
  cluster and as the caller, whether they may list pods cluster-wide;
  `k8s_list_clusters` shows `access=read|limited|unreachable`, clusters
  readable cluster-wide first. `limited` is not "no access": a caller
  whose RoleBindings cover only some namespaces cannot list pods
  cluster-wide, and Kubernetes has no cheap way to ask which namespaces
  they may read, so those clusters rank after the readable ones but are
  still chosen and suggested; only unreachable ones are left out.
  `cluster` becomes optional: a call that names none reads
  `--default-cluster` (unless unreachable), else the caller's only
  cluster in `--default-project`, else their only cluster (counting
  clusters readable cluster-wide when there are any, limited ones when
  there are not), and is otherwise answered with candidates. An unknown
  name is answered with the closest names, and a bare name repeated
  across projects resolves to `--default-project`'s.
  Clients that support elicitation on a stateful session are asked which
  cluster (MCP multi-round-trip requests). `--folder-discovery=auto|
  asset|resourcemanager` decides whether folder and organization scopes
  use Cloud Asset Inventory.

- **`deploy-mcp-gemini` can serve many clusters (#700).** `CLUSTERS_FROM`
  in `config.yaml` (empty by default: the cluster lookout runs in) takes
  the `--clusters-from` scopes; each Gemini Enterprise caller then sees,
  and can name, only the clusters they can read. The Deploy demo
  workflow passes an optional `CLUSTERS_FROM` environment variable
  through.

- **`triage delta` says why the autoscaler didn't add a node (#733).**
  When pods are unschedulable it consults the cloud provider once and
  emits `autoscaler.scaleup_blocked` for the cluster: each node pool with
  its autoscaling bounds and node count, the pools that cannot grow
  (autoscaling off, maximum 0), and the autoscaler's own `noScaleUp`
  refusals of the last hour, per pool. Critical when no pool can grow or
  no node is Ready; info when nothing blocks, pointing at the pods' own
  constraints. Without a provider or permission, the summary says so
  (`autoscaler=unavailable: …`). `scan` includes it. Live, it answered a
  cluster idle at 0 nodes for eleven hours in one line: all three pools
  had autoscaling off. `audit cluster` also flags a pool with autoscaling
  on and a maximum of 0 (`audit.nodepool_cannot_grow`).

- **An idle Autopilot cluster is not reported as an outage (#735).** An
  Autopilot cluster with no workloads of its own scales to 0 nodes by
  design, leaving GKE's system pods Pending. `triage delta` now
  recognizes it (the provider says Autopilot, the Node list is empty,
  and every finding is in a GKE-managed namespace) and reports one info
  finding, `cluster.autopilot_idle`, in place of the findings that state
  causes. `scan` also folds the GKE-managed webhooks whose backend
  cannot run for the same reason, counted in `autopilot_idle_folded=`.
  One finding in a user namespace keeps the full incident path. Live,
  an idle cluster's 42 criticals and warnings plus 4 critical webhooks
  became one info line; a Standard cluster at 0 nodes still reports
  `NoPoolCanGrow`.

- **`health` recognizes an idle Autopilot cluster too (#735).** The
  scorecard leads with the `cluster.autopilot_idle` finding, and the
  categories its findings would have degraded (pending, rollouts,
  add-ons, disruption, GKE-managed webhooks) score healthy with
  `idle_folded=N`. Elsewhere the `pending` category now carries
  `autoscaler.scaleup_blocked` (#733), with delta's `autoscaler=`
  summary note when the provider cannot answer. Live, Gemini Enterprise
  had called the idle demo cluster "not healthy" from this tool.

### Changed

- **`deploy-mcp-gemini/` is now the Gateway overlay; the Ingress variant
  is gone.** It serves through a `gke-l7-global-external-managed`
  Gateway with TLS from a Certificate Manager map (static IP
  `lookout-mcp-ip` and map `lookout-mcp` by default; the guide shows how
  to create both, or point at your own). `deploy-mcp-gemini-gateway/`,
  which shipped as the Gateway variant in 0.37.0, remains as a
  deprecated alias building exactly the same objects. Replicas now
  spread one per zone: behind a Gateway a zone reaches the load
  balancer only minutes after its first pod, and GKE counts a pod in a
  not-yet-attached zone as ready. The first automated deploy answered
  503 for three and a half minutes for exactly that reason.

- **Deploy demo fails a deploy that dropped requests.** It probes the
  endpoint throughout the rollout and fails on any answer but `200`,
  rather than passing once the endpoint recovered. It uses server-side
  apply, so an unchanged HTTPRoute no longer reports changed on every
  run.

### Fixed

- **`webhook.failing_closed` says what it blocks (#735).** The message
  names the operations and resources the webhook's rules match, and that
  other requests are unaffected; an agent had read a webhook gating one
  CRD as an API server lockout.

- **The GKE provider no longer borrows a workstation's project (#735).**
  On a GCE VM that is not a GKE node (a Cloud Workstation), the metadata
  server answered the VM's project, which was combined with the
  kubeconfig's cluster name and location, so cloud reads asked for the
  cluster in the wrong project. The kubeconfig's GKE context now
  supplies all three; the VM's project is only a fallback.

## [0.37.0] - 2026-10-16

**This release lets a Gemini Enterprise app call lookout with every read running as the signed-in person: their own Google token, their own Kubernetes RBAC and Cloud IAM, nothing on lookout's identity.** `lookout mcp --google-client-id` verifies each caller's Google token per request (via go-steer `steward`), passes it to every Kubernetes and Google Cloud client the read path builds, filters rows read from lookout's own files by the caller's access (`hidden=<n>`), and records who wrote triage records (`recorded_by`, store migration v11: upgrade the sentinel with or before the MCP server). Two ready-to-apply GKE deployments ship with it, `deploy-mcp-gemini/` (Ingress and managed certificate) and `deploy-mcp-gemini-gateway/` (Gateway and Certificate Manager map), both on the `-gke` image with zero-downtime rollouts, plus a "Gemini Enterprise" getting-started guide. Verified live end to end, including Cloud API reads as the caller. Cloud-backed checks now answer for the cluster selected with `--context`/`--kubeconfig` rather than the one lookout runs in; `scan` says what `--include=cloud` covers; and GKE's deliberately empty addon Services are no longer reported as critical.

### Added

- **`deploy-mcp-gemini/`: lookout mcp for a Gemini Enterprise app (#699).** A
  standalone overlay running `lookout mcp` in Google-token mode behind a GKE
  external HTTPS load balancer: two stateless replicas, a ServiceAccount
  with no RBAC and no Workload Identity (every read is the caller's own),
  the `triage` and `audit` tool profiles plus six incident reads (health,
  recent changes, events, spec, blast radius, top; 19 tools, minus
  `findings diff`, which needs a store),
  the access log on stdout, and an HTTPS-only Ingress with a
  Google-managed certificate on a reserved static IP. One file to edit
  (`config.yaml`: domain, OAuth client, allow-lists); the domain reaches
  the certificate, Ingress host and `--resource-url` by the `domain`
  component, which a kustomization setting the values from outside lists
  itself (with a `configMapGenerator` merge, so the copy sees its value).
  `deploy-mcp-gemini-gateway/` serves the same pods behind a GKE Gateway
  with a Certificate Manager map instead. Rollouts keep a serving pod
  behind the load balancer (preStop sleep, `maxUnavailable: 0`). The new
  "Gemini Enterprise" page walks from OAuth client to data store. It runs
  the `-gke` image, since the cloud checks call Cloud APIs with the
  caller's token (an `images:` entry swaps it). Its image pin is checked
  against deploy/51 plus `-gke` by `verify-helm-parity`, which
  also checks the Gateway overlay drops the whole Ingress path, and the
  release checklist bumps it.

- **`lookout mcp` can read as each caller instead of as itself (#699).**
  With `--google-client-id`, a Gemini Enterprise app calling lookout as a
  Custom MCP Server sends each person's own Google access token, and every
  tool call reads the cluster and Google Cloud with it, so what a person
  sees is what their own Kubernetes RBAC and Cloud IAM allow; lookout's
  identity reads nothing on their behalf, and a call with no verified
  caller is refused rather than run as lookout. Tokens must be issued to
  the configured OAuth client and carry `cloud-platform`; `--google-allow`
  admits exact emails or `@domain` (matched on Google's Workspace domain,
  never the email suffix), and `--google-allow-write` gates tools that
  change state (the triage-status write, `findings diff`/`ack`, and
  `k8s_net_probe_from` when served). The mode serves
  stateless HTTP only at the `--resource-url` path (Gemini Enterprise
  opens a session per interaction and closes none) and RFC 9728 metadata
  at the URL given by `--resource-url`, counts as authentication for an
  off-host bind, limits each caller to four calls in flight, and adds
  `caller=` to the access log. The caller's token is only ever sent to an
  `https` API server with verified TLS. Underneath, every Kubernetes and
  Google API client the read path builds now takes the caller's token
  when one is present (#707), guarded by a test that fails on any Google
  client built without it. Tools that answer from rows lookout reads as
  itself (`triage status`, `findings diff`/`ack`, and graph history in
  `triage changes`/`radius`) show a row only if the caller may list pods
  in its namespace (all namespaces for a cluster-scoped object), checked
  with the caller's own token under the call's `--timeout`; withheld rows
  are counted on the summary line as `hidden=<n>`, a failed check hides
  the row, and a history target in a namespace the caller cannot see is
  refused before lookup. Live reads are not filtered: the API server
  already applied the caller's RBAC. Callers cannot pass `store_cluster`;
  a caller's `findings diff` never persists; `findings ack` is limited to
  visible namespaces and recorded as the caller. A triage-status write is
  refused for a namespace the caller cannot see, and records gain
  `recorded_by` (the caller's email; store migration v11, empty for writes
  with no authenticated caller; upgrade the sentinel first, since older
  binaries refuse a migrated store). Built on
  [steward](https://github.com/go-steer/steward) v0.1.0; the approach was
  proven against a real Gemini Enterprise app first (#698).

- **Cloud-backed checks now answer for the cluster you selected, not the one
  lookout runs in (#694).** Inside a GKE pod, `--context` or `--kubeconfig`
  pointed at another cluster sent the Kubernetes reads there, but the GKE
  provider took project, location and cluster from the node's metadata server
  first, so `cloud orphans`, `cloud ipspace`, `audit cluster`,
  `stab drift --identity` and the cloud-backed `health` categories reported on
  lookout's own cluster under the selected cluster's name. This applied on the
  CLI and over `lookout mcp --context`. An explicit selection now outranks the
  metadata server, which describes where lookout runs and not what it was
  asked about. A selection whose context does not follow GKE's
  `gke_<project>_<location>_<cluster>` naming no longer borrows the pod's
  identity either: cluster-scoped capabilities report the explicit
  `unavailable` reason instead, while `GOOGLE_CLOUD_PROJECT` /
  `CLOUDSDK_CORE_PROJECT` still set the project. Without a selection nothing
  changes.

### Changed

- **`scan` says what each opt-in group answers (#717).** The summary and
  the `--include` help name the questions behind `cloud` (quota
  headroom, zone stockouts, subnet IP space, orphaned disks and static
  IPs), `audit` and `perf`, so an agent asked about quota or capacity
  reaches `--include=cloud`. In a live test it had answered from
  `triage delta` instead. "Need a provider build" is now what actually
  happens: an explicit unavailable finding where the cloud can't be
  reached.

### Fixed

- **`edge.selector_empty` no longer calls a deliberately empty Service
  critical (#715).** On a stock GKE cluster, `scan` led with three
  "dead" Services the platform runs empty on purpose. The target-free
  sweep now skips Services the addon manager reconciles
  (`addonmanager.kubernetes.io/mode=Reconcile`, the rule `audit rbac`
  already uses); naming one as the target still reports it. A Service
  whose matching Deployments or StatefulSets all ask for zero replicas
  (scaled down, KEDA at zero) is now info with reason
  `BackendScaledToZero` and a `scaled_to_zero=` field naming them. One
  matching workload that should be running keeps it critical.

## [0.36.0] - 2026-10-12

**This release completes a repository-wide architecture, reliability, and security hardening sweep alongside GKE cloud provider resilience, cross-cluster AX TLS authentication, storm topology isolation, and watchboard session recovery.** Informer handlers now decouple event delivery from downstream processing through non-blocking queues, graph ingress and snapshot compaction stay lock-contention-free at 100k-pod scale, and repeat incident followups coalesce onto their canonical bound session without dropping first-lapse material changes. On the cloud and sink boundary, broken GKE Workload Identity bindings, regional/global HTTP(S) load balancers in `cloud orphans`, managed control-plane `perf probe --pack=etcd` 404s, off-cluster `gke_` kubeconfig contexts, and `compute.instances.insert` stockout operations now degrade cleanly and preserve full diagnostic fidelity; `lookout watch` verifies cross-cluster AX server certificates (`--ax-ca-file`), refreshes per-RPC bearer credentials (`--ax-token-env`), ignores auto-published `kube-root-ca.crt` ConfigMap ancestors during storm correlation, and automatically reopens and retries warning digests on a new watchboard session when a prior session disappears (`404`/`410`).

### Security

- **Webhook sink error paths no longer leak URL credentials (#632).**
  `WebhookSink.post` and `RedactedURL` now strip `user:password@` userinfo from
  all formatted request-build, transport (`*url.Error`), and non-2xx HTTP status
  errors while continuing to send full credentials on outbound requests.
- **MCP server input, transport, concurrency, and error-surface hardening (#633).**
  - Host file and cluster credential flags (`kubeconfig`, `context`,
    `exemptions`, `store`, `report`) are omitted from MCP tool schemas and
    rejected when passed by MCP clients; operators pin them once at startup via
    `lookout mcp --kubeconfig/--context/--exemptions/--store` (`WithSelection`,
    `WithExemptions`, `WithStore`).
  - MCP tool invocations replace `Stdin` with a non-blocking error reader so
    default `-` stdin flags can never hang or corrupt the stdio JSON-RPC stream.
  - The MCP HTTP transport enforces a 1 MiB request body cap
    (`http.MaxBytesReader`), bounded `ReadTimeout` (30s) and `IdleTimeout`
    (120s), bounded concurrent tool executions (`WithMaxConcurrency`, default
    8), and `remote=<addr>` client attribution in `--access-log`.
  - Check runtime errors pass through `emit.MaskString` before reaching `stderr`
    or MCP `IsError` tool diagnostics.

### Fixed

- **Informer queuing, client rate limits, pod/workload transforms, and source lifecycle hardening (#623–#629, #678).** Decoupled informer handlers from downstream signal processing via `AsyncEmitter`, switched `saturation` to shared pod listers + bounded worker pools, raised client defaults to `QPS=50`/`Burst=100` (`--kube-qps`/`--kube-burst`), moved `cmd/leeway` onto `TransformingFactory` + `AccessWatch` preflight, scrubbed `last-applied-configuration` annotations in controller informers, and canonicalized event reasons before allow-list filtering.
- **Sanitizer inline key=value redaction, pre-open fit guard, store path validation, and AX gRPC sink hardening (#634–#638, #679).** Masked inline `secret=...`/`token=...`/`API_KEY=...` assignments while preserving Kubernetes metadata selectors (`secretKeyRef:`/`configMapKeyRef:`/`fieldRef:`), added pre-open payload budgeting on initial injects, hardened SQLite `--store` directory validation, bounded AX sink session map eviction, and enforced AX gRPC response caps and `--ax-insecure` explicit TLS opt-in.
- **Repeat backoff coalescing, non-blocking incident dispatch, bounded daemon maps, graph interner compaction, batched store pruning, and triage join scoping (#641–#643, #657–#659, #681).** Emitted material class/rate changes at the first 5m lapse, coalesced sibling-folded schedules onto the canonical bound session, moved slow enrichment/sink I/O out of global `injectLock`/`board.mu`, added accurate `ActiveBoundCount()` metrics, compacted dead graph interner strings at snapshot boundaries, batched SQLite TTL deletes while preserving snapshot base history, and added `canonical_reason` + `cluster` join scoping on `triage_status`.
- **Health per-category RBAC degradation, detector precision, `ListPages` 410 recovery, and bundle `events` section (#649–#653, #680).** Degraded `lookout health` per category on RBAC 403 refusals instead of returning zero findings, excluded `Terminating` endpoints from `state edges`, tightened `CrashLoopBackOff`/`NotReady` detectors against startup windows and unscheduled pods, added 410 Gone resourceVersion expiry recovery across `kube.ListPages`, and added bounded workload event timelines (`section=events`) across CLI and watch bundles.
- **Watch architecture decomposition, deterministic `topologydrift` clocks, full watch flag contract golden, decoupled graph snapshot queues, check detection boundary suites, MCP UAT parity, `k8s-audit` skill, structured logging, and lint complexity ceilings (#630, #644, #645, #654, #660, #671, #672, #676, #682, #683).** Injected virtual clocks across `topologydrift`, decomposed `runner.run`/`DispatchSignal`/`repeatState`, pinned all 109 `lookout watch` flags in `watch_flags.golden`, decoupled graph `Apply` ingress locks (`19k–25k deltas/s` at 50k–100k pods), added per-check boundary contract suites, added `--report` operator flag on `lookout mcp`, added `skills/k8s-audit/SKILL.md`, added `internal/watch/log.go`, and enabled `funlen`/`gocognit` lint ceilings.
- **GKE `perf probe --pack=etcd` 404 degradation, `cloud stockout` machine-type join, `-gke` off-cluster kubeconfig fallback & RBAC/IAM docs (#613, #615, #616, #350).** Mapped Cloud Monitoring HTTP 404 series errors to `perf.pack_unavailable` (`exit 0`) on GKE managed control planes, joined `compute.instances.insert` stockout errors to `operation.first: true` audit log entries by `operation.id` to recover machine types and suggest same-region clean zones, added `gke_<project>_<location>_<cluster>` kubeconfig context fallback for off-cluster workstation cloud reads, granted `storage.k8s.io/volumeattachments` `list` on `lookout-watch`, documented required read-only GCP IAM roles and operator-hold inject queue semantics (`core-agent >= 1.11.0`).
- **Watchboard automatic session reopen and single retry on HTTP 404/410 (`#689`).** When the target watchboard session disappears or becomes unrestorable on the sink (`sessionGone`), `flush` now forgets the dead session ID, increments `lookout_watchboard_sessions_lost_total`, opens a next-generation session without emitting a `watchboard.rotated` pointer into the dead session, and retries the digest batch once so warning batches are preserved without restarting `lookout watch`.
- **Storm `kube-root-ca.crt` correlation guard and cross-cluster AX TLS + per-RPC bearer authentication (#589, #580, #688).** Excluded auto-injected `kube-api-access-*` and `kube-root-ca.crt` ConfigMap ancestors at the storm correlation boundary while preserving full `pkg/graph` `Mounts` topology edges for `triage radius` and `lookout bundle`, added `--ax-token-env` per-RPC bearer auth + system/CA certificate bundle verification (`--ax-ca-file`), and warned on plaintext non-cluster-local `--ax-router-url` targets.
- **`cloud orphans` no longer fails in projects with a global HTTP(S)
  load balancer (#612).** The load-balancer sweep fetched a regional
  instance group behind a global backend service as if it were zonal,
  with an empty zone; Compute answered 400, and the error ended the
  whole command with exit 1 after the disk findings, so the address
  sweep never ran. Backends are now fetched where they live (zonal or
  regional instance groups; zonal, regional or global NEGs), and URL
  maps are followed through route rules and weighted backends too. A
  rule is reported only when every backend it routes to was counted
  and all were empty: serverless and Private Service Connect NEGs,
  backend buckets and redirect-only URL maps have no endpoint count to
  judge, so their rules are skipped rather than called orphans.
  Separately, any provider error in one class's sweep now degrades that
  class alone, the way a refused permission already did: a
  `cloud.unavailable` record with `reason=SweepFailed`, the `class`,
  and the provider's message in a new `error` field, a `lbs: sweep
  failed` fragment in the summary's `unavailable=` note, the other
  classes still swept, and exit 0. A `--timeout` that expires is still
  exit 1. Within the load-balancer sweep, one rule whose backend chain
  fails (a backend service deleted mid-sweep by Ingress churn, a 403
  on another project's object) now costs that rule alone: a
  `cloud.unavailable` record with `reason=RuleUnresolved` names it
  (at most 20 such records; the summary's `lbs: N rules unresolved`
  counts them all), and the other rules are still judged. Objects that
  rules share, such as the URL map behind an Ingress's HTTP and HTTPS
  rules, are fetched once per run. The load-balancer sweep now runs
  after the disk, address and node-pool sweeps and stops a little
  before `--timeout`, so a slow one degrades to `SweepFailed` instead
  of costing the others. A refused `--only=nodepools` cluster read now
  names its `capability` as `cluster-config` instead of `orphans`.
- **A broken Workload Identity for lookout itself no longer crashes the
  cloud commands (#614).** When lookout's own Kubernetes service account
  could not act as its Google service account, the GKE metadata server
  refused to hand out a token and every cloud-backed command exited 1
  with a multi-line raw auth error. `state wi`, the command for
  diagnosing broken Workload Identity, failed that way too. Now that
  failure is recognised and reported like any other unavailable cloud
  capability: exit 0 and one `cloud.unavailable` record with
  `reason=CredentialsUnavailable`, whose message says lookout's own
  identity could not get a token and names the fix (grant the
  Kubernetes service account `roles/iam.workloadIdentityUser` on its
  Google service account, or check the node's service account when
  Workload Identity is off), plus the summary's `unavailable=` note.
  This covers `state wi` (which then reports no `wi.*` verdicts it
  could not check), `cloud quota`, `cloud orphans`, `cloud ipspace`,
  `cloud stockout`, `perf probe`, `audit cluster`, `audit upgrades`,
  and `triage top --history`. `stab drift --identity` reports it in its
  `identity=` note, and `health` reports its control-plane category as
  unavailable. In `lookout watch`, the quota source no longer exits at
  startup over it, which took the whole sentinel into a crash loop; the
  quota, capacity, and notifications sources each log it once, keep
  retrying, and log once more when the binding is in place. In
  `cloud orphans`, a refused token on any load balancer's lookups is
  one `CredentialsUnavailable` record, not a `RuleUnresolved` record
  per rule. A token server that is down or rate-limiting (5xx, 408,
  429), and a `--timeout` that expires while a token is being fetched,
  are still runtime errors. Cluster discovery for a multi-cluster
  `lookout watch` is not covered: with no token there is no cluster to
  watch, so startup still fails with the raw error.
- **Informer node transform (`#622`).** Retain `MemoryPressure`, `DiskPressure`, and `PIDPressure` conditions on cached `Node` objects in `kube.Transform` so `objectstate.node_pressure`, pressure clearance, and eviction escalation fire reliably.
- **Storm & recovery delivery resilience (`#608`, `#640`).** Clear dead storm session IDs on HTTP `404`/`410` across all storm append paths so replacement sessions open cleanly; exclude resolved entries from `DedupCache.Bindings()` across `--dedup-persist` restarts; and defer local `resolved` commit until sink delivery succeeds so transient `5xx` errors retry on the next tick.
- **`findings diff` void-stream protection (`#647`).** Require a valid terminating `scanned=... findings=... elapsed=...` summary line and cross-check parsed record counts before mutating stored finding state.
- **CronJob default timezone (`#648`).** Evaluate unset `CronJob.Spec.TimeZone` schedules in `UTC` (`CRON_TZ=UTC`) instead of the CLI/MCP host's local timezone.
- **Graph history namespace ordering & gap replay (`#656`).** Intern `Namespace` nodes before child object keys on first sight in `pkg/graph` and extend `Replayer.nodeNew` across keyed ID gaps so `--at` queries stay valid when new namespaces appear between snapshots.
- **Enforce Pod Security Standards `restricted` security context on sentinel deployments (#662).** Both [`deploy/51-deployment-watcher.yaml`](./deploy/51-deployment-watcher.yaml) and the Helm chart default [`values.yaml`](./deploy/chart/values.yaml) now set `seccompProfile: {type: RuntimeDefault}` along with container-level `allowPrivilegeEscalation: false`, `readOnlyRootFilesystem: true`, and `capabilities.drop: [ALL]`.
- **Harden workflow, image, and scanner supply-chain pins (#663).** Pin all GitHub Action `uses:` directives to full 40-char commit SHAs, pin both `Dockerfile` base images to multi-arch SHA256 digests, verify `kustomize` v5.6.0 archive checksum in CI instead of piping a script from `master`, enable `provenance: mode=max` on published image builds, and pin `govulncheck` to `v1.1.4`.
- **Run static analysis across `-tags allproviders` and guard `Dockerfile` builder stage in CI (#664).** `dev/tools/vet`, `dev/tools/lint-go`, and `dev/tools/verify-vuln` now pass `allproviders` build tags whenever cloud provider dependencies resolve, and CI builds the `Dockerfile` `builder` target directly instead of ignoring `Dockerfile` / `.dockerignore` changes.
- **Fix sentinel quickstart command in `README.md` (#668).** Replace `kubectl apply -f deploy/` (which failed on `kustomization.yaml`) with `kubectl apply -k deploy/` alongside the `helm install` quickstart command.

## [0.35.0] - 2026-10-11

**This release stops a failure that stays broken from re-paging its
agent, and keeps rollouts in one session even with storm correlation
off.** Until now, an incident that nobody fixed was opened again every
time its dedup window ran out: in a 24-hour soak, one pod that could
never schedule opened 225 sessions. A repeat of an incident that is
still open now arrives in its existing session as a followup carrying a
new `repeat_count` field, spaced 5, 10, 20, 40 minutes and then hourly;
a real change is sent no later than the next reminder would be. The ax sink
goes further and holds those reminders while the agent's task is idle,
so a stuck incident no longer keeps a task awake. A rolling restart's
crash-looping old and new pods are now one incident with `--storm=off`
too, and recovery judges a rolled-out pod against its Deployment's
current ReplicaSet, so a stuck rollout no longer reads as recovered.
lookout can reach an AX in another cluster over TLS, commands degrade
instead of failing under custom roles that refuse a core read, leeway
no longer blames a skew on a drain that started after it, and the Go
toolchain moves to 1.26.9 to clear new standard-library advisories.

### Added

- **`--ax-task-scope=incident|cluster` for the ax sink (#590).** `cluster`
  runs one long-lived AX task per cluster, named from the cluster name,
  with a session per incident inside it, for clusters where Substrate
  workers are too scarce for a task per incident. `incident` stays the
  default.
- **TLS for an AX in another cluster (#580).** `--ax-server-tls` dials the
  AX API over TLS, verified against the system roots, and `--ax-ca-file`
  swaps those for a private CA bundle; both are off by default, so
  in-cluster deployments are unchanged. An `https://` `--ax-router-url`
  works as is, and lookout now warns at startup when the router URL is
  plain http to a host outside the cluster, because the `--token-env`
  bearer token would cross the network unencrypted. AX itself checks no
  credentials, so there is no per-RPC credential flag yet; see the
  Cross-cluster section of `docs/ax-sink-design.md`.
- **The ax sink no longer wakes an idle task just to remind it (#599).**
  A pure reminder (`repeat_count` above 0) for a task that has had no
  real inject within its idle window (the template's
  `spec.idle.suspendAfter`, else ten minutes), or that AX records as
  suspended, is held instead of sent, so the task can go idle and be
  suspended. Only the latest reminder per session is kept, and it is
  delivered just ahead of the next real inject to that task: a change, a
  new incident in the same task, or the resolution. Anything that isn't
  a pure reminder goes straight through as before, and the core-agent
  and webhook sinks are unchanged. A reminder is never held when it
  could be the agent's first word on the incident (its open or last
  change failed to deliver), and a reminder for a task AX no longer has
  answers 404, so the incident is reopened rather than left waiting. Held reminders live in memory (at
  most 4096, none older than three hours) and are lost on restart. New
  metric `lookout_ax_reminders_total{outcome}`.

### Changed

- **The vendored AX API is re-copied from upstream (#593)**, so task
  templates can use AX's idle and on-completion suspend, which the ax
  sink's reminder hold relies on. No lookout flag or payload changes.

### Fixed

- **A failure that stays broken no longer reopens its incident every
  dedup window (#599).** When an incident's `--dedup-window` lapsed
  while it was still failing, lookout opened it again, so a pod the
  scheduler re-queues every five minutes opened a new incident every
  five minutes (225 in one 24h soak) and the agent re-diagnosed it each
  time. Now, while recovery tracking still holds the incident open, the
  lapse is a followup into the incident's existing session (the storm's,
  if a storm owns it): `k8s-event-followup` for a k8s event, the
  source's own kind otherwise, with a new `repeat_count` field. A
  `repeat_count` above 0 is a pure reminder — still failing, nothing
  changed — and reminders back off from the window, doubling, to one an
  hour (5m, 10m, 20m, 40m, 1h at the default); occurrences in between
  are counted, not sent. A followup without `repeat_count` means the
  signal changed (a new message shape or severity, or a jump of 4× or
  more in how often it fires) and restarts the schedule; message and
  severity changes are sent no more often than the reminders would be. A warning from
  another source on the same key (such as `capacity.pending` on a
  `FailedScheduling` incident) no longer splits the incident. If the
  agent has lost the session, the incident reopens in a new one; other
  delivery failures are retried on the next occurrence, and an open
  whose first delivery failed is re-sent in full rather than as a
  reminder. A resolved incident's recurrence still opens fresh, and
  without recovery tracking every lapse reopens as before. The schedule
  survives restarts through `--dedup-persist`. New metric
  `lookout_repeat_followups_total{type=reminder|change|open}`; the
  skills now tell agents to let a diagnosis stand on a reminder.
- **Leeway no longer blames a skew on a drain that started after it
  (#604).** A `leeway.placement_drift` finding named `taint_exclusion`
  whenever a node in an under-filled domain was cordoned, even if the
  cordon came minutes after the skew had already begun; in the #585 soak
  a drain nine and a half minutes into `hard-1`'s skew took the blame.
  A cordon now counts only if it began no more than 30 seconds after the
  episode's `firstSeenAt`, the slack covering the API server's and
  lookout's clocks disagreeing. Such a drift now falls through to
  whatever else explains it, often `unknown`. Because the cause is part
  of the reason and the fingerprint, an affected finding gets a
  different fingerprint than it would have before; the fingerprint
  recipe itself is unchanged. §7.6's drain relaxation is unchanged.
- **Recovery picks a Deployment's current ReplicaSet more reliably
  (#600, #601).** When a ReplicaSet's revision annotation is missing,
  unparseable or tied, the newest ReplicaSet by creation time now counts
  as current, so a Ready replacement there resolves the incident
  instead of leaving it open forever. A ReplicaSet now belongs to a
  Deployment only if it points at the live Deployment's UID, so after a
  Deployment is deleted and recreated under the same name, the old
  ReplicaSets waiting for garbage collection no longer decide whether
  the new one's incidents have recovered. Without the deployments
  list/watch grant (shipped by default) lookout logs this at startup and
  matches by name, as before.
- **The webhook plain-http warning no longer prints a password embedded in
  `--sink-url` (#580).** The same masking now applies to the webhook and ax
  startup lines and to the flag errors that echo `--sink-url` or
  `--ax-router-url`.
- **A rollout's crash-looping old and new pods are one incident with
  `--storm=off` too (#583).** The fold from #579 found the pods'
  Deployment in the storm topology graph, so with storm off it did
  nothing and opened two sessions. The k8s-events source now fills
  `context.controller_ref` on pod events from the pod and ReplicaSet
  informers the sentinel already runs (the Deployment for a
  ReplicaSet's pod; the StatefulSet, DaemonSet or Job otherwise), and
  the fold uses it when there is no graph. Payloads for pod events
  carry that `controller_ref` where it used to be empty.
- **A crash-looping pod replaced by a rollout now resolves as
  recovered, not `object_deleted` (#583).** When a pod's incident was
  judged after the pod was gone, recovery only looked for a Ready
  replacement under the pod's own ReplicaSet, and a rollout puts the
  replacement under a new one. It now looks across all of the
  Deployment's ReplicaSets, both for a pod deleted while the sentinel
  runs and for an incident restored after a restart. Any of them shows
  the workload still has pods, so `object_deleted` now means the
  Deployment has no pods left. Only a Ready pod in the pod's own
  ReplicaSet or the Deployment's current one (highest revision) counts
  as recovered, so a stuck rollout whose old pods stay Ready does not
  clear the new pods' crash loop. An incident restored after a restart
  with a StatefulSet or DaemonSet `controller_ref` is now judged by any
  Ready pod of that workload, as a pod deleted while the sentinel runs
  already was. No new permissions: both
  fixes use the existing pods and ReplicaSets list/watch grants, and
  log at startup if either is missing.
- **ax sink: tasks are named from the incident, not its class (#590).**
  The task name used to hash the payload's `fingerprint`, which is the
  incident class. A later, unrelated storm of the same class in the same
  zone went into an old storm's task, and every watchboard digest made a
  new task and held another worker. lookout now passes its own incident
  identity to the sink: the cluster plus the dedup key (UID and reason
  class) for an incident, the shared ancestor for a storm, and one
  watchboard task per cluster. Task names change on upgrade, so open
  incidents get new tasks once.
- **ax sink: an incident that comes back reopens into its earlier
  session (#590).** It used to get a new session in its task, so the
  agent started cold. With `--store` this survives a restart (new
  `sink_sessions` table, store migration v9); without it, sessions are
  remembered in memory only. If the agent no longer has the session, a
  new one is opened.
- **Custom roles that refuse a read `view` grants no longer fail
  commands that can answer without it (#584).** The `view`-role work
  (#546) covered the reads `view` leaves out. A custom role that also
  refuses pods, events, PDBs or a workload kind still made most
  commands exit 1. Now `triage events`, `triage changes`,
  `audit hardening`, `audit workloads`, `stab drift`, `bundle` and the
  rest report the refused read as a `read.unavailable` record in the
  shared wording, skip only the claims that needed it, and exit 0.
  Claims that would come out wrong without the read are skipped, not
  guessed: `audit workloads` does not report `audit.no_pdb` without the
  PDBs, and does not judge the replica floor without the HPAs. A
  command that cannot answer without one read still exits 1: the target
  of `--workload`, `events` for `triage events`, `pods` and the drain
  blockers for `stab drain` and `stab scaledown`, and the policies,
  namespaces and pod templates for `audit netpol`. Its stderr and its
  MCP tool error now give the same refusal line (what was refused, why,
  and the grant that fixes it) instead of the API server's bare
  "is forbidden". A target whose kind could not be listed is reported
  as refused, not "not found". The per-command table is in
  `operations/scoping.md`.
- **`triage list` and `bundle` say why a read was refused (#584).**
  `triage list` keeps its `skipped=Secret:forbidden` note and adds one
  `read.unavailable` record per refused kind. `bundle` adds the
  refusal lines to its head finding's message. When the namespace
  probe is refused, `triage list` says that an empty listing cannot be
  told apart from a missing namespace.

### Security

- **Go toolchain 1.26.9 and `golang.org/x/net` v0.60.0**, clearing the
  standard-library and `x/net` advisories GO-2026-6605 through
  GO-2026-6617 that `govulncheck` started reporting against 1.26.6 and
  v0.59.0. No source change; `govulncheck` reports zero again. Like any
  toolchain fix, it reaches users only through the released images and
  binaries.

## [0.34.0] - 2026-10-08

**This release tells agents what kind of failure an event is, and keeps
one fault in one session.** kubelet reports a crash loop as `BackOff`,
the same reason it uses for image-pull retries. Event payloads now carry
`reason_class` next to the untouched `reason`, holding the class lookout
already worked out, for example `CrashLoopBackOff`. Agents can route on
it directly instead of repeating lookout's message matching. When a
rolling restart leaves both the old and the new pod crash-looping, the
second pod's failure now joins the first incident's session instead of
opening a second one. This needs storm correlation, which is on by
default where its grants exist. The ax sink names a fingerprint-less
task by `reason_class`, and warns at startup when it can't tell the
agent which project and location the cluster is in. No flags, grants or
existing fields changed.

### Added

- **`reason_class` on event payloads: a crash loop now says so
  (#574).** kubelet reports a crash loop as `reason: BackOff`, and uses
  the same `BackOff` for image-pull retries; a pull failure arrives as
  `Failed`. lookout already read the message to tell these apart, but
  only used the answer internally, so a consumer routing on `reason`
  sent a crash loop to its generic BackOff handler. Payloads now carry
  that answer next to the untouched `reason`:
  `{"reason":"BackOff", …, "reason_class":"CrashLoopBackOff"}`.
  `k8s-event` and `k8s-event-followup` always carry it, even when it
  equals `reason`, so consumers can route on `reason_class` alone.
  Other kinds carry it only when their reason maps to a known family
  (`capacity.pending` → `FailedScheduling`). It also rides
  `triage.regressed`, storm member references and watchboard digest
  entries. Additive and omitempty, appended as the last field of each
  struct: `reason`, every other field and every fingerprint are
  unchanged.

### Fixed

- ax sink: a payload with no fingerprint now names its AX task from
  `reason_class` rather than the raw reason. An image-pull problem that
  kubelet reports as both `Failed` and `BackOff` therefore stays in one
  task. `--sink=ax` also logs a startup `WARNING` when no project or
  location is known: the agent in each task needs both to address the
  cluster, and without them it guessed project IDs in the #569 test
  run.
- **A rollout of a crash-looping Deployment no longer opens two
  incidents.** When the old ReplicaSet's pod was still backing off and
  the new one's started too, `lookout watch` opened a session for each
  pod, though it is one fault on one Deployment. A new incident of the
  same kind and reason class as a live one on the same workload
  (Deployment, StatefulSet, DaemonSet, Job, CronJob, or ReplicaSet) now
  goes into the existing session as a `family.member` followup naming
  the shared owner. Different workloads failing the same way stay
  separate unless storm correlation groups them, and a burst of three
  or more still forms a storm. Needs storm correlation (`--storm`,
  `auto` by default), which supplies the owner chain. The fingerprint
  and every payload field are unchanged.

## [0.33.0] - 2026-10-07

**This release lets the sentinel run for chosen namespaces only, adds an
opt-in way to probe the network from inside a pod, and adds a sink that
runs each incident in its own Agent Executor task.** `lookout watch
--watch-scope=namespace --namespace=a,b,c` watches only the listed
namespaces, under a Role in each. The default `deploy-namespaced/` tier
adds a small ClusterRole for nodes and PersistentVolumes, which keeps
topology-drift, capacity and storm correlation working.
`deploy-namespaced-strict/` drops even that ClusterRole. Only under
`--watch-scope=namespace` is `--namespace` a watch scope and a security
boundary; without it, `--namespace` is still just an output filter.
`lookout net probe-from --pod ns/name` runs `net probe` from inside a
named pod through an ephemeral container. It is **privileged and off
unless deployed**: the permission comes only from the `deploy-probe/`
overlay or Helm `rbac.probeFrom=true`, and an admission policy limits it
to lookout's own probe container. The command refuses to run if that
policy is missing. `--sink=ax` delivers each incident to its own Agent
Executor task on Agent Substrate. The default deploy and every existing
default are unchanged.

### Added

- **`--sink=ax`: each incident runs in its own Agent Executor (AX) task
  (#567).** The ax sink creates, or reuses, one AX task per incident from
  an operator-provided template (`--ax-task-template`). It reaches the
  agent inside the task through Agent Substrate's router
  (`--ax-router-url`), speaking the same core-agent session calls, so the
  payloads are unchanged. `--ax-server` names the AX API (plaintext
  gRPC). A quiet task is suspended and woken by the next request, so an
  open incident with nothing happening costs storage, not compute.
  Design: `docs/ax-sink-design.md`. `google.golang.org/grpc`, already an
  indirect dependency, becomes a direct one.
- **`lookout net probe-from`: an opt-in, PRIVILEGED probe from inside a
  named pod (#539).** `net probe` only probes from wherever lookout
  runs, so a fault on one caller's path (a one-way partition from it,
  a DNS failure only it sees) looks healthy. `lookout net probe-from
  --pod=<ns>/<name> --image=<repo>@sha256:<digest> --dns/--tcp/--http`
  runs the same probes from inside that pod's network by adding an
  ephemeral container to it. **This changes the pod: the container
  stays in its spec until the pod is replaced** (at most ten per pod).
  Results use `net probe`'s kinds and fields plus
  `vantage=pod:<ns>/<name>` and `probe_container=`. It is off unless
  you turn it on:
  - it needs `patch pods/ephemeralcontainers`, which only the new
    `deploy-probe/` overlay (Helm `rbac.probeFrom=true`, default
    `false`) grants, together with a ValidatingAdmissionPolicy
    (Kubernetes 1.30+) that lets lookout's ServiceAccount add only the
    digest-pinned lookout probe container. `deploy/` and the chart's
    defaults are unchanged and grant no write;
  - without the grant it changes nothing and answers one
    `probe.refused` record in the shared refusal wording, exit 0;
  - it also refuses (`reason=PolicyMissing`, pod unchanged) unless the
    admission policy that guards the grant, and a `Deny` binding for
    it, are installed and cover its own identity, so a grant left
    unguarded (for example by `kubectl apply -k` on a cluster older than
    1.30, which is unsupported) is never used. The policy matches the
    ServiceAccount by name, so re-namespacing the overlay keeps it in
    force. Once enabled, a probe can reach whatever the probed pod can;
    narrow it with RoleBindings;
  - it is not on the MCP surface unless `lookout mcp` is started with
    `--probe-from-image=<repo>@sha256:<digest>`, which also fixes the
    image (the tool has no image argument). A plain `lookout mcp`, and
    k8s-sre-agent's read-only guard, see no change;
  - `scan`, `health`, `bundle` and the sentinel never run it.

  Design, mechanism choice and security review:
  `docs/in-pod-probe-design.md`; DESIGN §5 amendment of 2026-10-07.
- `net probe` results now carry `vantage=local`, so they can be told
  apart from `net probe-from` results. Additive; nothing else changes.
- **`lookout watch` can watch a list of namespaces instead of the
  whole cluster (#407).** `--watch-scope=namespace
  --namespace=team-a,team-b` watches exactly those namespaces, so
  nothing from any other namespace is loaded. With this flag,
  `--namespace` is a real watch scope and a security boundary; without
  it, it is still only an output filter. The default,
  `--watch-scope=cluster`, changes nothing.
  - **How it runs:** each listed namespace gets its own watch, but
    there is still one copy of each source, one dedup cache, one store
    and one topology graph. A node failure across several listed
    namespaces is one storm incident.
  - **Errors:** `namespace` without a `--namespace` value exits 2. A
    listed namespace whose Role is missing is skipped with one log line
    and counted on the new `lookout_namespace_errors_total` metric; if
    every namespace is refused, startup fails. In multi-cluster mode the
    scope applies to every cluster.
  - **Manifests:** two tiers ship. `deploy-namespaced/` (Helm:
    `rbac.scope=namespace`, with `rbac.namespaces` for the list) is the
    documented default. It adds a Role per namespace and one ClusterRole
    that can only read nodes and persistent volumes. Everything except
    the `expiry` and `compute-class` sources keeps working.
    `deploy-namespaced-strict/` (Helm: add `rbac.nodes=false`) has no
    cluster-wide grant at all. There `--sources=auto` also skips
    `object-state`, `saturation`, `capacity` and `topology-drift`, and
    `--storm=auto` turns off, with one log line each. The README beside
    the overlays has the full table.
  - **Startup checks:** `compute-class` now also declares the pod and
    node grants its informers wait on, so a deployment missing them
    fails the startup check instead of hanging.

## [0.32.0] - 2026-10-07

**This release finishes the read-only `view` story, lets a LeewayPolicy
page for its own workloads, and teaches `health` about cert-manager.**
Every read-path command now exits 0 under the built-in `view`
ClusterRole. Each refused read now says why it was refused and how to
grant it, for example *forbidden: list nodes — cluster-scoped, not
granted by the built-in view role; grant list on nodes (core) via a
ClusterRole*. That wording changes the message text of existing
`read.unavailable` lines; no kinds or fields change. A LeewayPolicy can
set `topologyKeys[].thresholds.severity`, for example to promote a
workload's Tier B drift to critical so it opens a session. The global
`--severity` flag still wins over a policy. `lookout health` judges
cert-manager Certificates alongside TLS Secrets, reporting
`cert.never_issued` and `cert.renewal_failed`. `cloud orphans
--only=nodepools` reports node pools with nodes but no workload pods, as
info. It is opt-in and the default sweep is unchanged. No grants or
flags changed.

### Added

- **A LeewayPolicy can now set the severity of its subjects' leeway
  findings (#543).** Before this, the only way to page on one
  workload's Tier B `leeway.placement_drift` was
  `lookout watch --severity leeway.placement_drift=critical`, which
  is per kind and applies to the whole cluster. The new field is
  `thresholds.severity` on a `topologyKeys[]` entry, as the leeway
  design (§10.1) specified. It takes `info`, `warning` or
  `critical`, and replaces the level the tier implies for every
  finding on that axis, so it can promote or demote. Setting
  `critical` on a Tier B finding opens an incident session for that
  policy's workloads only. The tier on the finding stays the same,
  the payload gains `severityFromPolicy: true`, and the message ends
  `severity critical set by policy`. A `--severity` override for the
  same kind still wins, so the sentinel operator can cap what a
  namespaced policy asks for. A policy severity also counts as the
  Tier C opt-in for the subjects it covers. Transient-state
  suppression still silences the finding. Invalid values, and a
  severity on a `mode: Ignore` key, are rejected by the CRD enum and
  by the decoder. The change is additive to the optional CRD
  (`deploy/crds/leewaypolicies.yaml` and the chart copy): re-apply it
  to use the field. The fingerprint and signal schema v1 are
  unchanged.

- **`cloud orphans --only=nodepools` reports idle node pools (#557).**
  This is opt-in: the default `--only` stays `disks,lbs,addresses`. A
  pool is idle when it has at least one node and no workload pod on any
  of them. DaemonSet-owned and mirror (static) pods don't count as
  workload. The check is judged on one observation, so a batch pool
  between runs also looks idle, and the new `orphan.nodepool` kind is
  info.
  - Each finding carries `node_count`, `excluded_pods`, `machine_type`
    and `autoscaling`. It also carries the autoscaler bounds:
    `min_node_count`/`max_node_count`, or the `total_*` pair for pools
    that set total limits.
  - The reason names the remedy. `IdleNotAutoscaled` means nothing will
    shrink the pool. `IdleMinNodeCount` means a non-zero minimum holds
    it up. `IdleAwaitingScaleDown` means the floor is zero, and
    `stab scaledown` shows what blocks the scale-down.
  - A pool at zero nodes stays silent. An Autopilot cluster is not
    swept, and a `nodepools_skipped` note says so.
  - To mark a pool you keep warm on purpose as reviewed, add an
    `--exemptions` entry (`kind: orphan.nodepool`, `name: <pool>`). The
    finding is still emitted.
  - The class reads the GKE cluster record plus a Node and a Pod List.
    The default ClusterRole already grants both Lists. A 403 on
    `container.clusters.get` degrades the class alone, with a
    `cloud.unavailable` naming that permission. A forbidden Node or Pod
    List gives a `read.unavailable` record instead of a guess.

- **`lookout health`'s `certs` category now reads cert-manager
  Certificates.** Before, it judged TLS Secrets only, so a
  Certificate that never issued had no Secret to judge and scored
  `healthy`. On a cluster where `cert-manager.io/v1` Certificates are
  served, each one is judged with the expiry source's own logic, now
  shared through a small `pkg/certmanager` package, so the scan and
  the sentinel agree on what a Certificate's status means. Grading
  follows how the category already grades a Secret: broken now is
  critical, at risk is a warning.
  - `cert.never_issued` (new, critical): `Ready=False` with no
    `status.notAfter`, past the 15m first-issuance grace (the
    `--expiry-acme-grace` default), or with a recorded failure. The
    message uses the expiry source's wording, `certificate never
    issued: <Ready reason>`. A Certificate inside the grace does not
    count against health.
  - `cert.renewal_failed` (new, warning): the last issuance failed
    while the current certificate is still valid.
  - `cert.expired` / `cert.expiring` now also cover a Certificate's
    `status.notAfter`, with the same `--cert-warn` window.

  The Secret a Certificate writes is judged as that Certificate and
  not again as a Secret, so one problem gives one finding. Without the
  CRD nothing changes. The ClusterRole already grants `list` on
  `certificates` for the expiry source. If that list is refused,
  Secrets are still judged and the line carries `unverified=`. If
  Secrets are refused but Certificates are readable, the category
  scores from the Certificates and `unverified=` names the unmanaged
  Secrets. Only when both are refused does it answer `unavailable`.
  Every refusal is worded by the shared refusal formatter.

### Changed

- **Every forbidden-read line now says why the read was refused and
  what fixes it** (#546). The `read.unavailable` messages, `health`'s
  unavailable category reasons and its `unverified=` blind spots all
  use one shared wording. It names the refused verb and resource with
  its API group, and whether the resource is cluster-scoped. It says
  "not granted by the built-in view role" only when the resource
  really is outside `view` (otherwise "this identity lacks it"). It
  names the grant that fixes it, adding "as lookout's shipped
  ClusterRole does" only where that role grants it:
  `forbidden: list nodes — cluster-scoped, not granted by the built-in
  view role; grant list on nodes (core) via a ClusterRole, as lookout's
  shipped ClusterRole does — node.* findings not checked`. The text
  after the last dash still says what went unchecked. Only message
  text changes: the kind, `reason` and `resource=` fields are as
  before. `scan`'s `drilldown_skipped=` note stays a short resource
  list, and its glossary entry now gives the fix.

### Fixed

- **Every remaining read-path command now answers under the built-in
  `view` role instead of exiting 1** (#546). Each refused read becomes
  one `read.unavailable` record, on the CLI and over MCP:
  - `triage delta` (whole cluster): `nodes`, and only the `node.*`
    findings drop out;
  - `triage top`: `pods.metrics.k8s.io` when metrics are not granted,
    which empties the answer. With metrics granted, `-A` drops just the
    node view (`nodes`). `--workload` no longer needs Secrets, RBAC or
    Nodes;
  - `triage spec`: a Node or Secret target;
  - `state webhooks`: the webhook configurations, which empties the
    answer;
  - `state volumes`: `persistentvolumes`, `volumeattachments` and
    `nodes`. RWO multi-attach and unconsumed claims still answer, and
    an attachment whose PV or node was unreadable is not called
    orphaned;
  - `state storage`: `storageclasses` and `persistentvolumes`;
  - `stab drain`: `nodes`. The node set is taken from the pods, so
    every blocker is still found;
  - `stab scaledown`: `nodes`, and no node is judged;
  - `audit rbac`: each RBAC kind, and no judgment;
  - `audit workloads`: `nodes`. Only `audit.rigid_scheduling` and the
    `nodes=` note drop out.

  In `scan` these stages now report their gaps instead of failing as
  `scan.check_failed`. A new hermetic test
  (`pkg/checks/all/viewrole_test.go`) runs every read-path command
  against exactly `view` and pins what each one reports as refused.
  It also fails if a new command is neither run nor excused.
  Separately, `bundle` now declares the `observed` field its radius
  section already emitted. Errors other than Forbidden still exit 1.
  No flags or grants changed.

## [0.31.0] - 2026-10-07

**This release makes lookout useful under a read-only `view` role, sees
cert-manager issuance stalls, and adds cost and waste checks. It adds
optional grants and changes one default.** Under the built-in `view`
ClusterRole, `health`, `state edges`, `triage radius`, `triage events`,
`triage changes` and `scan` now answer what they can and name each read
they were refused, rather than exiting 1. The sentinel reports cert-manager
ACME Challenges and Orders that stall or fail, as
`expiry.challenge_stuck` and `expiry.order_failed`, inside the owning
Certificate's session. For that it gains optional `list`/`watch` grants
on `acme.cert-manager.io` `challenges` and `orders`. A Certificate that
never issued is now reported as never issued, after a first-issuance
grace, not as expired in 1970. New checks report claims nothing mounts
(`volume.unconsumed_pvc`), reserved external IPs nothing uses
(`orphan.address`) and nodes the autoscaler cannot remove
(`lookout stab scaledown`). **`cloud orphans` now sweeps addresses by
default**, which needs `compute.addresses.list`. Without it, that class
reports `unavailable` and the other classes are still swept;
`--only=disks,lbs` restores the old sweep. `leeway.rank_wedged` no longer
fires while a fallback node is still provisioning.

### Added

- **The expiry source now says why a cert-manager Certificate is not
  being issued (#542). This needs one new ClusterRole grant:
  `list`/`watch` on `challenges` and `orders` in
  `acme.cert-manager.io`.** Before this, only the Certificate itself
  was watched. An issuance stuck on an ACME challenge for a DNS name
  nobody controls showed up only as `Ready=False`, never with the
  challenge's own reason. Two new wire kinds are added. Both are
  warnings and both carry the ACME reason and the DNS names:
  - `expiry.challenge_stuck` fires for a Challenge still pending
    past `--expiry-acme-grace` (new flag, default 15m, timed from
    creation). A Challenge that reached `invalid`, `errored` or
    `expired` fires as soon as it is seen.
  - `expiry.order_failed` fires for an Order in one of those failure
    states. It also fires for an Order still pending past the grace
    with no Challenge created, which usually means no solver matches
    the name.

  Each signal names its Certificate in `controller_ref`
  (`Certificate/<name>`). The stall joins the Certificate's incident
  as a `family.member` followup and does not open a second session.
  It also prompts an immediate re-read of the Certificate, so that
  incident exists without waiting for the next `--expiry-interval`
  scan. Reattachment needs the graph feed (`--storm`, on under the
  default `auto` whenever its grants are present). Without
  cert-manager, the dimension skips itself with one log line. The
  grant is optional. A sentinel without it, for example one still
  on an older ClusterRole, starts normally and logs that ACME stall
  detection is off. The rule ships in `deploy/`, `deploy-no-secrets/`
  (inherited) and the Helm chart. Under `deploy-no-secrets` the
  expiry source stays skipped, so these kinds are not emitted there.
  The signal schema grows from 57 to 59 kinds, additive only.

- A `gateway-cert` kind scenario: a Gateway's HTTPS listener waits on
  a cert-manager Certificate that never issues. It is the first
  scenario for the `gateway` source and the expiry source's
  cert-manager handling. It asserts a critical `expiry.warning`
  (`renewal=FAILED`) for the Certificate, `gateway.programming_failed`
  and `gateway.route_rejected` for the Gateway, and that
  `state gateway` blames only the HTTPS listener. It installs pinned
  cert-manager and Envoy Gateway releases, so it runs in the weekly
  E2E rather than the post-merge smoke subset. `examples/sentinel/up`
  now enables the gateway source when the Gateway API CRDs are served,
  and sets `--gateway-grace=60s` (#541).

- **Fleet-audit cost and waste checks (#231).** Three new finding kinds
  cover the cost/waste stream of the fleet audit. Each one turns on a
  state the API reports, not on a guess about intent:
  - `volume.unconsumed_pvc` (info) in `state volumes`: a Bound claim
    that no pod mounts and nothing references. Several look-alikes are
    left out: a claim used by a pod in any phase, scheduled or not; a
    claim named by a workload template, such as a Deployment scaled to
    zero or a CronJob between runs; a claim kept by a live
    StatefulSet's claim templates at any ordinal, including after a
    scale-down; a claim owned by a Pod or StatefulSet; and a claim
    younger than an hour. Claims left behind by a deleted StatefulSet
    are reported. Consumers outside the built-in workload kinds, such
    as a VM operator, are not visible, so the kind is info. To support
    this, `state volumes` now also lists Deployments, StatefulSets,
    DaemonSets, ReplicaSets, Jobs and CronJobs, which the shipped
    ClusterRole already grants. If one of those lists is refused, only
    this judgment is skipped and a `read.unavailable` record says why.
    The other volume checks still run.
  - `orphan.address` (warning) in `cloud orphans`: an external static
    IP that is reserved, has no users and has been held longer than
    `--min-age`. Internal addresses are not billed while idle, so they
    are never reported. The check goes through the existing `orphans`
    provider capability. On a build without a provider it reports
    `cloud.unavailable`, never an all-clear. On GKE it needs
    `compute.addresses.list`, which `roles/compute.viewer` already
    includes alongside the disk and forwarding-rule permissions.
    Without it, the address class reports `cloud.unavailable` and the
    other classes are still swept (see Changed).
  - `scaledown.blocked` (warning) from a new command,
    `lookout stab scaledown` (MCP `k8s_scaledown_blockers`). It reports
    a node the cluster autoscaler would remove for being underused but
    cannot. "Underused" uses the autoscaler's own measure: requests
    over allocatable, compared with `--utilization` (default 50, the
    autoscaler's default threshold). "Cannot" reuses the `stab drain`
    blockers the autoscaler also respects (a zero-disruption PDB, a
    pod with no controller unless it is annotated `safe-to-evict=true`)
    and adds pods annotated `safe-to-evict=false`. Control-plane
    nodes, nodes annotated `scale-down-disabled` and nodes already
    being deleted are not judged. A bare `lookout scan` does not run
    it.

  The issue's `orphan-pv` slug was already covered by
  `storage.pv_released` / `storage.pv_failed` in `state storage`,
  which carry `reclaim_policy`. A Released volume under
  `reclaimPolicy: Delete` no longer claims it "was retained". Its
  message now says the delete is pending, or stuck if the volume is
  still there later. `idle-nodepool` is split off to #557
  because it needs an agreed idle threshold.

### Changed

- **`cloud orphans` now sweeps addresses by default.** `--only` defaults
  to `disks,lbs,addresses` instead of `disks,lbs`. Pass
  `--only=disks,lbs` for the previous sweep (#231). An identity that
  lacks `compute.addresses.list` still gets exit 0 from the default
  invocation: its disk and load-balancer findings, plus one
  `cloud.unavailable` finding (`reason=PermissionDenied`,
  `class=addresses`, `permission=compute.addresses.list`) and a
  summary note `unavailable="addresses: needs compute.addresses.list"`.
  The same applies to every class: a 403 on the disk or forwarding-rule
  sweep degrades that class alone, and only a non-permission error
  (a 500, a timeout, a throttled or disabled API) exits 1. Before,
  any refused sweep failed the whole command. `cloud.unavailable`
  gains two fields, `class` and `permission`, additive only.

### Fixed

- **A cert-manager Certificate that never issued is no longer
  reported as expired in 1970** (#552). With no `status.notAfter`,
  the expiry source used the Unix epoch as a stand-in, so the
  `expiry.warning` read `certificate EXPIRED 497590h0m0s ago (notAfter
  1970-01-01T00:00:00Z)`, `days_left=-20732`, with a 1970
  `forecast.eta`. It now reads `certificate never issued: <Ready
  reason and message>`, with no `days_left` and no `forecast`. It is
  still critical, the `renewal=FAILED` detail is unchanged, and the
  fingerprint does not move.
  - A brand-new Certificate is no longer paged as a failed renewal
    while its first issuance is still running. With no `notAfter`, no
    `lastFailureTime`, and `Ready=False` reason `DoesNotExist` or
    `Issuing`, it is held for `--expiry-acme-grace` (default 15m) from
    its creation. The flag's help now says it covers this too. A
    recorded failure (`lastFailureTime`, or `Issuing=False` reason
    `Failed`) still fires at once, as does a Certificate named by an
    `expiry.challenge_stuck` / `expiry.order_failed`, so the
    Certificate's session still opens before the stall joins it.
  - `examples/sentinel/up` passes `--expiry-acme-grace=60s` when
    cert-manager is installed, and the `gateway-cert` scenario now
    checks for the `certificate never issued` wording.

- **A forbidden read degrades the answer instead of failing the
  command** (#546). The built-in `view` ClusterRole grants no Secrets,
  no RBAC objects and no cluster-scoped kinds such as Nodes. Under it,
  `health`, `state edges --workload=…`, `triage radius`, `triage
  changes` and `triage events --workload=…` exited 1 with no output.
  Now each reports what it could check and says what it could not,
  with the reason; this holds on the CLI and over MCP.
  - `health`: each category degrades on its own. Under `view`,
    `nodes`, `certs` and `webhooks` answer `unavailable` with the
    refused read (`forbidden: list nodes`), and the other categories
    score as usual. `services` still scores and names its blind spots
    as `unverified=` on its line.
  - `state edges`: a new `read.unavailable` finding for each refused
    list that affects an edge (`resource=secrets`, the RBAC kinds,
    `ingressclasses`, `storageclasses`), naming the edges it did not
    verify. Every other edge is verified as before.
  - `triage radius`: one `read.unavailable` each for Nodes and
    Secrets. A mounted Secret it could not read is shown as
    `observed=unknown`, not as `radius.missing`. The bundle's radius
    section gets the same fix.
  - `triage changes`: one `read.unavailable` for Nodes, whose labels
    give the zone neighbors. Every other change is reported as before.
  - `triage events`: the owner tree now reads only pods and workload
    objects, so it never needed the refused lists. Its output is
    unchanged.
  - `scan`: the edge drill-down already skipped lists it could not
    read; the summary line now names them as `drilldown_skipped=`.

  Errors other than Forbidden still fail the command. No flags or
  grants changed. Still failing under plain `view`: cluster-wide
  `triage delta`, `state webhooks`, `state volumes`, `state storage`,
  `stab drain` and the node view of `triage top`. In `scan` these
  become `scan.check_failed` findings and the scan carries on.
- leeway: `leeway.rank_wedged` no longer fires for a pod whose fallback
  node is still provisioning (#532). The rule counted every Pending pod
  on a `DoNotScaleUp` compute class. It could not tell a class with no
  satisfiable priority from one whose fallback node was a few minutes
  away. With a dwell under about 5 minutes, or a slow shape such as a
  GPU or a stockout-and-retry, it raised a critical finding claiming
  "no priority can be satisfied". The `compute-class` source now reads
  each Pending pod's latest cluster-autoscaler verdict Event. A pod
  whose latest verdict is `TriggeredScaleUp` is provisioning and does
  not count; a later `FailedScaleUp` or `NotTriggerScaleUp` makes it
  count again. A pod with no verdict still counts, so a sentinel that
  cannot read Events keeps the previous behaviour instead of going
  silent. The message now says only what was observed: how many pods
  the autoscaler declined to scale up for, and how many have no
  verdict. It uses the Event stream the sentinel already watches, so
  there is no new watch and no new RBAC.

## [0.30.0] - 2026-10-06

**This release is leeway, proven against live clusters and corrected
where it was wrong.** A 72-hour false-positive soak under benign churn,
two new kind scenarios and the first live compute-class drill found six
defects, all fixed here. An unlabelled schedulable node such as a kind or
kubeadm control plane no longer makes every evenly spread workload look
skewed. A placement within its declared `DoNotSchedule` maxSkew no
longer raises drift. Pods pinned to one host by required affinity no
longer get the assumed zone spread. A zone whose nodes all go NotReady is
now an outage, which holds findings and keeps baselines. A long-finished
cordon is no longer blamed for later drift. Skew that Kubernetes itself
leaves behind after a rollout, scale-down or drain still pages at Tier A,
by design: spread constraints are enforced only when pods are placed. On
upgrade, compute-class `pods` and `pod_time` drop to count only workload
pods, which moves rank shares with them. No flags, grants or wire fields
changed.

### Added

- Two kind scenarios now show leeway catching real placement problems
  on a live cluster, from the scheduler through to the wire. Before
  this, its detection was proven only by unit and fixture tests. Both
  run in the weekly E2E (#416 follow-up).
  - `placement-drift` holds zone-b behind a taint while two spread
    workloads place, then lifts the taint. It asserts
    `leeway.contract_violated` for the `DoNotSchedule` workload,
    `leeway.placement_drift` for the `ScheduleAnyway` one, and no
    `leeway.domain_unavailable`.
  - `zone-unavailable` cordons zone-b's only node. It asserts exactly
    one `leeway.domain_unavailable` (cause `taint_exclusion`) and no
    per-workload finding.
  - To support them, the examples sentinel enables `topology-drift`
    with a 60s `--topology-dwell`, and the kind workers carry a
    `lookout-examples/zone` label. It is a custom axis so that
    storm-correlation keys stay as they were.
- `dev/drills/compute-class-fallback.md` is a human-run GKE drill for
  the `compute-class` source. Each class makes its rank 0 impossible
  by shape (`n4`, spot, 128 cores), which needs no stockout luck. The
  drill forces two findings:
  - `leeway.rank_wedged`, from a class where no priority fits. This
    part provisions nothing.
  - `leeway.rank_degraded` (`last-rank`), from a class that falls back
    to `n2`. This part costs one small node.

  It gives the expected timeline from the source and the measured GKE
  timings. It also covers a negative: the wedged rule can't tell a
  class that fits nothing from one whose fallback node is still
  booting, so the dwell has to outlast provisioning. The reference
  run (2026-10-02, `std-simian-test`) saw `rank_wedged` at T0+8m16s
  and `rank_degraded` at T0+11m16s, with no false wedge.
- `dev/soak/leeway-fp` is a soak harness for leeway false positives
  (#416 follow-up). It runs the sentinel at production leeway defaults
  against a seven-node, three-zone kind cluster with 36 workloads, under
  seeded benign churn: rollouts, scaling, pod deletions, node drains and
  node blips. Every leeway finding is listed with the churn that
  preceded it and the placement at the time. It runs on a spare machine
  or a GCE VM that powers itself off, and is not part of CI. Its first
  72-hour run (2026-10-01 to 10-04, 2,295 churn actions) found the
  false positives fixed below and no others.

### Fixed

- leeway: one schedulable node without the topology label no longer
  causes false findings on every evenly spread workload. A typical
  example is a kubeadm or kind control plane. Leeway counted such nodes
  as an `__unknown__` domain and expected each workload to place a
  share there. kube-scheduler never spreads onto a node without the
  key, so a `DoNotSchedule` 3/3/3 workload read as skew 3 (a critical
  Tier A `contract_violated`), and the others as drift. The bucket is
  now scored only for a workload that actually has pods on unlabelled
  nodes. Found by the leeway false-positive soak.
- leeway: a workload with a required `podAffinity` on
  `kubernetes.io/hostname` is no longer judged against the assumed
  cluster-default zone spread. Its pods must share a node with what the
  affinity names, so they share that node's zone too. With
  `--topology-cluster-defaults` unset, six such replicas on their
  anchor's node read as zone skew 6/0/0 against the assumed `maxSkew`
  5, which raised a Tier B `rollout_bias`. The assumed default now
  stands aside on any axis containing the colocated one (hostname
  inside zone and region, zone inside region). A spread the pod, a
  policy or an operator declared still applies. Found by the leeway
  false-positive soak.
- leeway: a zone whose every node went NotReady is now treated as a
  §7.6 domain outage. Previously only a partial loss counted: the dead
  zone left the eligible set, so the outage test never saw it. Workload
  findings were not affected, since survivors are scored among
  themselves. Learned baselines were: they were not frozen, so every
  baseline on the axis reset when the zone went down and again when it
  came back. A short NotReady flap therefore restarted six hours of
  Tier C learning. A zone down for longer than the 15-minute outage
  window still resets, as before.
- leeway: a workload placed within its declared `DoNotSchedule`
  `maxSkew` no longer raises Tier B `placement_drift`. A 7-replica
  workload at 1/3/3 under `maxSkew: 2` has skew 2, inside the bound,
  but its normalised drift against an even 3/2/2 is 0.29, and leeway
  fell through to the drift rule and reported it. The declared bound
  now decides both ways, as §7.3 intended: over it is a Tier A
  `contract_violated`, within it is quiet. `ScheduleAnyway` constraints
  are preferences and are still judged on drift. Found by the leeway
  false-positive soak.
- leeway: a node that was cordoned and then uncordoned well before a
  drift began is no longer blamed for it. The attribution kept every
  cordon in its two-hour window, even after the node was back in
  service. Under churn that drained a node every 30 to 90 minutes,
  almost any drift was attributed to `taint_exclusion`. One example was
  a `DoNotSchedule` workload left at 4/1/4 by a scale-down an hour after
  a zone-b drain ended. A cordon now counts only if it was still in
  effect, or ended within the 10-minute drain settle window, when the
  drift began. Otherwise attribution falls through the ladder, usually
  to `unknown`, since no cause covers a scale-down. Found by the leeway
  false-positive soak.
- compute-class: rank metrics now count only pods that asked for the
  class by `nodeSelector`. Previously every pod on a class node counted,
  including the GKE DaemonSet and static pods every node runs. In the
  compute-class drill, a class with one workload pod read
  `lookout_leeway_preference_pods` 10, and `pod_time` accrued about 11×
  wall time. Each node was weighted by its DaemonSet count rather than
  its workload, which skewed the rank-0 and last-rank shares that
  `leeway.rank_degraded` judges. Node-level transitions are unchanged.
  **Expect `pods` and `pod_time` to step down on upgrade** to the
  workload pods alone; dashboards and rank shares built on them shift
  with it.

## [0.29.0] - 2026-10-01

**This release gives node incidents and history more to say, and adds
three ClusterRole grants if you want routing history.** A node that goes
NotReady now opens with a bundle about the node — its kubelet,
allocatable against capacity, its conditions and the pods it runs —
rather than a bare blast radius. With `--store`, graph history records
Services, EndpointSlices, Ingresses and NetworkPolicies, so `--at` can
answer whether a Service still selected its pods at onset; the shipped
ClusterRole gains `watch` on `services` and `ingresses` and
`list`/`watch` on `networkpolicies`, and a sentinel without them still
starts and names what it is not recording. `lookout audit rbac` reports
cluster-admin bindings and wildcard roles, judged by their rules rather
than their names. For operators who will not grant a cluster-wide Secret
list, `deploy-no-secrets/` (or `rbac.secrets=false` on the chart) ships
that configuration, and bundles no longer report unread kinds as
missing references. A crash-looping container caught between a restart
and its next crash is now reported as the crash loop it is.

### Added

- **`lookout audit rbac` reports RBAC posture** (#184):
  `audit.cluster_admin_binding` for a binding whose role grants every
  verb on every resource (cluster-admin by name or by rules; warning for
  a ClusterRoleBinding, info for a RoleBinding), and `audit.wildcard_rbac`
  for a Role or ClusterRole with wildcard verbs or resources. Objects the
  platform reconciles (`kubernetes.io/bootstrapping=rbac-defaults`,
  `addonmanager.kubernetes.io/mode=Reconcile`) and aggregated ClusterRoles
  are excluded and counted in the summary line, never silently skipped.
- **Graph history now records the routing layer** (#507). With `--store`,
  the sentinel's topology graph also watches Services, EndpointSlices,
  Ingresses and NetworkPolicies, so `triage radius --at` and `triage
  changes --at` answer `Selects`/`RoutesTo`/`Governs` the same way the live
  path does — "was the Service still selecting these pods at onset?" is now
  a question the store can answer. The `unrecorded=` summary field shrinks
  to `unrecorded=CronJob`: Jobs stay unwatched, because a watched Job would
  extend the owner chain storm correlation keys on, and a store must never
  change which session an incident lands in. A sentinel without `--store`
  starts none of these informers. EndpointSlice updates that change only
  readiness (most of them) are not logged — a slice's graph edges move only
  when its labels, owner or target pods do — so the delta log grows with
  membership changes, not with every readiness flip. **The shipped
  ClusterRole gains `watch` on `services` and `ingresses` and
  `list`/`watch` on `networkpolicies`; operators who copied the ClusterRole
  into their own manifests should add them.** Without them the sentinel
  still starts: each routing kind is probed at startup, and a denied one is
  skipped with a `graph history: not recording <Kind>` log line and named in
  `unrecorded=` instead.
- **A shipped deployment without the Secret grant** (#149):
  `kubectl apply -k deploy-no-secrets/`, or `--set rbac.secrets=false` on
  the chart. It is `deploy/` minus the ClusterRole's cluster-wide
  `secrets: list` and `serviceaccounts: list`, plus
  `--enrich-lists=all,-secrets,-serviceaccounts`. It loses the expiry
  source, which skips itself under `--sources=auto` and takes its webhook
  CA and cert-manager targets with it, and the Secret/ServiceAccount
  checks in enrichment bundles, whose heads read
  `skipped=secrets,serviceaccounts`. Per-namespace Roles plus
  `--expiry-namespaces` bring expiry back for chosen namespaces. CI diffs
  the overlay against the chart value.

### Changed

- **A node incident's enrichment bundle is about the node** (#376).
  The bundle on an `objectstate.node_notready` inject now carries the
  node's spec, its abnormal conditions and the pods it runs, with
  `node=` on the head. Before this it carried only the radius when the
  watcher had a live topology snapshot, and nothing at all without one.
  The node and its pods are read by List, which is what the watcher's
  grant allows, and the pod read is narrowed to that node. Losing either
  read still ships the other with an `enrichment_error` trailer.
- **`lookout triage spec Node/<name>` reports the node's status
  fields** (#376): `kubelet`, `runtime`, `allocatable` and `capacity`
  on the `spec.resource` line. These are additive fields.

### Fixed

- **A crash-looping container that has just been restarted is reported
  as a crash loop** (#522). For the seconds between a restart and the
  next crash, the container reads `running`, and `triage delta`
  reported nothing for it unless its restart count had reached
  `--restarts`. A watch enrichment that landed in that window shipped a
  bundle with no delta section. It is now `pod.crashloop`, with the
  same fingerprint as the rest of the cycle. The window is the
  kubelet's own: a container that has stayed up for 10 minutes since a
  failed exit has its backoff reset, and from then on it falls back to
  `pod.restarts` (or nothing) as before.
- **Bundles no longer report unread kinds as missing** (#149). When the
  List pass skipped a kind (denied by RBAC, or deselected with
  `--enrich-lists`/`--lists`), the edge checks still judged existence
  against its empty index. So a watcher without `secrets: list` reported
  every Secret reference, every imagePullSecret and the workload's
  ServiceAccount as a critical `edge.missing_ref`, and skipped
  ConfigMaps, Roles, ClusterRoles, IngressClasses, StorageClasses and
  Services did the same. Those checks are now silent on a kind the
  `skipped=` note already names. Selector and endpoint checks over
  skipped pods or EndpointSlices are not yet covered.

## [0.28.0] - 2026-09-30

**This release widens what lookout reads, and there is nothing you need
to do to upgrade.** `lookout health` now scores Service routing and
disruption readiness, so a Service whose selector matches no pod is no
longer invisible when every pod behind it is healthy. `triage delta`
gains an `hpa` class for an autoscaler that cannot scale right now,
`lookout state keda` reports KEDA scalers that have stopped scaling, and
`audit` reports Jobs left suspended and NetworkPolicies that select
nothing. On the placement side, `leeway` now judges a compute class
against its own learned mean rank rather than a fixed expectation, and
counts the watch events it handles. The fixes make history and
`changes --store` say what they cannot see: the kinds history does not
record are named, and deletions are reported. The OTLP export pipeline
also passed its 24-hour soak against a collector that never answers:
heap stayed flat and points were dropped at a bounded rate the whole
day.

### Changed

- **`lookout health` scores two more categories: `services` and
  `disruption`** (#379, #378). A healthy cluster now emits twelve
  scorecard lines, not ten.
  - `services` runs the edge sweep `lookout scan` already runs. It
    reports a Service whose selector matches no pod, and Ingress
    backends and classes that do not exist. Before this, a Service
    installed with a typo'd selector was invisible to `health`, because
    every pod behind the intended workload is healthy. Ingress TLS
    certificates stay in `certs`, so one certificate is still reported
    once.
  - `disruption` is `triage delta`'s `pdb` class. It reports a
    PodDisruptionBudget with no headroom. It scores last and on its own
    line, because it is drain readiness rather than health. Before
    this, `health --namespace` called a namespace nothing could drain
    healthy while `triage delta` said `DisruptionsBlocked`.
  - A consumer that alerts on any `status=degraded` line will now also
    page on these two. Filter on `category=` to keep the old behaviour.

### Added

- `triage delta` has a new `hpa` class (on by default) reporting an autoscaler failing to scale right now, read from the HPA controller's own status conditions. `hpa.scale_failed` (warning) fires when `AbleToScale` is False, meaning the controller cannot read or write its target's scale. `hpa.scaling_inactive` (warning) fires when `ScalingActive` is False for any reason except the deliberate scale-to-zero `ScalingDisabled`, such as a failed metric fetch or an invalid selector. Either condition must have been False past `--hpa-grace` (new flag, default 5m) so a metrics-server blip does not count. The reason is the controller's own (`FailedGetResourceMetric`, `FailedGetScale`, …), so the fingerprint matches the Warning event it emits. This is the incident counterpart of the posture claim `audit.hpa_cannot_scale`. When the controller's message identifies one of that claim's structural causes (a missing scale target, a utilization target over containers with no request), the finding names it in `audit_reason`, so the pair reads as one problem. `health`, `bundle` and the watch enrichment are unchanged. (#262)

- `audit netpol` reports `audit.netpol_selects_nothing` (warning) against a single NetworkPolicy whose podSelector matches no workload in its namespace, such as a typo'd allow rule under a default-deny. Every workload there is still covered, so `audit.netpol_missing` never fired for it. The claim is suppressed where the namespace-level `IngressPoliciesSelectNothing` / `EgressPoliciesSelectNothing` already says the same thing in every direction the policy names. k8sgpt's companion "allows all pods" claim is deliberately not made, because an empty podSelector is how default-deny is written. (#263)

- `state keda` (MCP `k8s_keda_scalers`), in the bare `scan`: KEDA scalers that have stopped scaling. It reports a ScaledObject whose target Deployment or StatefulSet does not exist (`keda.missing_target`; a renamed workload runs unscaled), a trigger whose TriggerAuthentication or ClusterTriggerAuthentication does not exist (`keda.missing_auth`), and a ScaledObject or ScaledJob KEDA itself reports not Ready (`keda.not_ready`), one cause per scaler. Paused and not-yet-reconciled scalers are silent; clusters without KEDA get the usual `crd.unavailable`. (#268)

- `audit workloads` reports `audit.suspended_job` (info): a standalone Job suspended past `--job-suspended` (new flag, default 7d) without finishing, so the migration or backfill it carries is quietly not happening. It follows the `audit.suspended_cronjob` precedent (posture, not a `triage delta` incident). Jobs with a controller owner (CronJob, JobSet, workflow engines), Jobs queued by Kueue (`kueue.x-k8s.io/queue-name`), Jobs whose `spec.managedBy` names another controller, and finished Jobs are never judged, since suspension is their normal queueing state. The suspension age reads the Job's own `Suspended` condition first. `--workload=Job/<ns>/<name>` is accepted, and the summary gains a `jobs=` note counting the Jobs examined (they count toward `scanned`). (#265)

- **A compute class is now judged against its own learned normal** (#463).
  The new `rank-baseline` rule learns each class's mean achieved rank with
  the same estimator `topology-drift` uses for placement, and reports
  `leeway.rank_degraded` with `reason=rank-baseline` when a window's mean
  rank rises above it. That catches a class that always ran on rank 0 and
  now runs half on rank 1, which the absolute rules allow. It is Tier C, so
  it is metrics-only unless `--compute-class-tier-c-signals` is set. It
  abstains until the baseline has 200 samples and is 6h old, and it stops
  learning while any other degradation episode is open on the class.
  Baselines persist with `--store`; without one, every restart starts the
  6h clock again. No new kind, flag or metric.
- **`lookout_leeway_watch_events_total{resource,outcome}`** (#491) counts
  every event the placement subsystem's informers deliver. `resource` is
  `pod`, `node`, `deployment` or `statefulset`. `outcome` is `inert` for an
  event that changed nothing leeway indexes (almost always pod status churn)
  or `applied` for one that moved a count. All eight series read from zero.
  Divide leeway's CPU by its rate to get a per-event cost. Read it against
  `lookout_leeway_evaluation_duration_seconds_count` to see how many events
  each evaluation absorbs. The counter includes the initial sync, and costs
  about 2.5 ns per event.

### Fixed

- **History answers now name the kinds they cannot contain** (#396).
  The sentinel's graph feed watches pods, nodes and replicasets, so the
  topology `triage radius --at` restores has no Services,
  EndpointSlices, Ingresses, NetworkPolicies or CronJobs, and the delta
  log `triage changes --store` reads has no changes to them. Nothing in
  the output said so: a routing layer missing from history read the same
  as one missing from the cluster. Both commands now end with
  `unrecorded=CronJob,EndpointSlice,Ingress,NetworkPolicy,Service`. The
  list is derived from the kinds the store's snapshot actually watched,
  so it shrinks by itself if the feed grows, and a store written by a
  graph that watched everything prints none. Recording those kinds is
  #507.
- **`triage events --namespace` and `-A` now name what an HPA is
  thrashing** (#377). `event.hpa_thrash` carried `target=<Kind>/<name>`
  only with `--workload`, which is the one mode where you already know
  the answer. The HPAs are now listed in every mode, and only when a
  `SuccessfulRescale` event is inside the window. An HPA deleted since
  its events were written still reports without `target=`.
- **`triage changes --store` now reports deletions** (#393). An object
  deleted inside the window used to disappear from the answer entirely:
  no `reason=Deleted` row, and its earlier `Added` and `Updated` rows
  were dropped too. The neighborhood was taken from the graph at `--at`
  (or the live graph), and a deleted object is not in it. Each deletion
  is now placed against the graph just before it, so the object's rows
  come back with the relation it had while it lived. This costs one
  history read per deletion in the target's namespace, and one read
  usually places a whole rollout's worth. A deletion from before the
  store's first snapshot, or from a moment the target did not exist,
  is still left out.
- **`lookout_leeway_last_event_timestamp_seconds` no longer costs ~490 ns
  and 4 allocations per informer event** (#499). The gauge is now stamped
  in an atomic and read at scrape time, so an inert pod update drops from
  610 ns to 115 ns. The initial sync is now stamped too; before, it arrived
  before the instrument existed and was dropped. A resource that has seen
  no event still exports no series. The name, labels and help text are
  unchanged.
- **`audit workloads` judges an autoscaled workload by its HPA's
  `minReplicas`** (#268), not by `spec.replicas`. Under an HPA,
  `spec.replicas` is the autoscaler's current answer, so
  `audit.single_replica` came and went with load on a workload nobody had
  changed: present overnight at one replica, gone at five. Now an HPA
  with `minReplicas: 1` is reported at any load, and one with
  `minReplicas: 3` never is. The same floor drives `audit.no_pdb`,
  `audit.no_spread` and `audit.rigid_scheduling`, and those findings gain
  an `autoscaler=` detail naming the HPA. KEDA is covered, because a
  ScaledObject works through an HPA of its own. Fingerprints are
  unchanged.

## [0.27.0] - 2026-09-29

**If you run a cluster with more than a couple of thousand Deployments,
upgrade for the first fix below and read the rest later.** The `rollout`
source swept the whole fleet on every Deployment, ReplicaSet and
StatefulSet event, and scanned every ReplicaSet in the cluster for each
Deployment in that sweep — so a single status write cost *deployments ×
replicasets* of work, on one handler goroutine. On a 403-node fleet it
held a full core flat, drained its watch backlog at 16 events a second,
and was still reporting not-ready twenty-four minutes in. It now indexes
ownership and coalesces sweeps, and the same fleet is ready in 28
seconds at under half a percent of a core. This one predates the
placement work and was found by measuring it.

The rest of the release finishes `leeway`. v0.26.0 shipped the
placement subsystem without its node-group half; this adds it. Node
pools and compute classes are now subjects in their own right, so a pool
that has shrunk to one of its three zones is reported once, naming the
pool, rather than as drift on each of the dozen workloads riding it —
as a Tier C, metrics-only observation, because a pool's intended zones
are recorded nowhere lookout can read. And the expected distribution is
now apportioned by allocatable CPU once the domains of an axis differ
enough in size for an even split to be wrong. A zone with nothing schedulable left in it is
now one finding for the cluster, `leeway.domain_unavailable`, naming the
zone and separating the three ways it emptied — nodes gone, nodes not
Ready, or nodes Ready and all cordoned — instead of the silence the
held-back per-workload findings used to produce. And every drift finding
now says *why* it thinks it happened, from evidence other sources
already hold: the scheduler's own refusals, a rollout that completed
inside the window, an autoscaler consolidation. The verdict is a
suspected cause, labelled as one, and a finding that could not test a
cause says which ones went untested.

Then the parts that make it operable by someone who did not build it.
An *Operations → Placement* page and a Grafana dashboard over the
subsystem's own health SLIs, so drift is never shown without whether it
is being measured correctly. A standalone `leeway` binary in the same
image, for clusters that want the placement signal without the rest of
the sentinel. An OTLP push path that reports its own drops on the pull
registry, where a dead collector cannot hide them. Per-domain metrics at
roughly half their previous cardinality, with the controls that shed
series counting what they withheld. And the cost measured rather than
modelled: 63.3 KiB of resident memory per pod over a 53 MiB idle
process, linear across three decades of pod count, 5 ms evaluation p99
under churn, and no growth over a two-hour soak that did not track the
fleet. The 200k-pod and 500-pods-a-second design targets were **not**
reached on kind and are published as extrapolation, labelled as such.

**One default changes under you.** The shipped memory limit rises from
256Mi to 768Mi and the request from 64Mi to 128Mi, with `GOMEMLIMIT` set
to 600MiB so the garbage collector tightens before the kernel kills the
pod. Measured at 18,630 bytes of retained heap per cached pod, the pod
cache alone exhausted the old limit at about 14,000 pods — inside the
range lookout calls typical. If you set your own resources, nothing
changes; if you took the defaults, the pod's limit triples and its
request doubles. *Operations → Sizing* has the derivation and a table by
cluster size.

### Changed

- **The default memory limit is raised from 256Mi to 768Mi, and the manifests now
  set `GOMEMLIMIT`.** Spike S8 measured what a cached object actually costs — a
  trimmed pod is 18,630 B of *retained heap* on GKE, 1.7× its size on the wire —
  and at that rate the pod cache alone exhausted 256Mi at about 14,000 pods,
  inside the 1–15k range lookout calls typical. Requests move 64Mi → 128Mi,
  limits 256Mi → 768Mi, and `GOMEMLIMIT: 600MiB` ships in both
  `deploy/51-deployment-watcher.yaml` and the chart, so the GC gets aggressive
  under pressure instead of the kernel OOM-killing the process and taking the
  store's in-flight writes and every established watch with it. The new default
  is derived from the measured per-object cost rather than rounded up, and
  *Operations → Sizing* has the table by cluster size, the constants it comes
  from, and the levers — `--exclude-namespace` is the one that cuts the cache
  directly. Anyone who had already raised the limit is unaffected; anyone running
  a cluster near the top of the range should also raise the *request*, or the
  sentinel is the first thing evicted on a node under pressure. This is a
  sentinel defect older than the leeway subsystem that measured it.

- **`/metrics` now carries the standard Go and process collectors.** A bare
  `prometheus.NewRegistry()` has neither, which left the sizing guidance above
  unverifiable from lookout's own output — `process_resident_memory_bytes` is the
  number the table predicts, and `go_memstats_heap_inuse_bytes` is what says
  whether the object cache is responsible for it. Both the sentinel and the
  standalone `leeway` binary register them. They are deliberately absent from the
  generated metrics reference, which documents lookout's own instruments.

- **`topology-drift`'s per-domain metrics now cost roughly half what they did,
  and there are three new ways to make them cost less.** `domain_objects` and
  `domain_expected` are subjects × topology keys × domains × states, which on a
  20,000-subject cluster is up to 480,000 series — under managed Prometheus that
  is a line item rather than a failure, so nothing tells you about it. The
  `state` label is now collapsed to `active` (running or terminating — the
  object is holding the domain's capacity) and `waiting` (pending or
  unschedulable), which halves the count and changes no finding; pass
  `--topology-per-domain-collapse-states=false` for the previous four. Two new
  bounds sit alongside the existing drift floor: `--topology-per-domain-max-keys`
  (default 4) caps how many topology axes one subject contributes a breakdown
  on, taking them in `--topology-keys` order, and
  `--topology-per-domain-namespaces` / `--topology-per-domain-exclude-namespaces`
  narrow the breakdown to the namespaces you care about. Neither affects
  scoring, findings, or the per-subject aggregates, and cluster-scoped subjects
  — node pools, and the domains themselves — are never filtered by namespace. A
  new gauge, `lookout_leeway_domain_series_withheld{reason}`, counts the
  subjects each control withheld, so a missing breakdown has an explanation
  rather than being a mystery.

- **The kwok scale harness now builds objects the weight of real ones, and
  checks that they stay that way.** `examples/kwok/scale-up` produced pods and
  nodes several times smaller than a real cluster's, because the bytes that make
  a real object big — `managedFields`, `status.images`, annotations, container
  env — are exactly the bytes a synthetic one does not have. Every scale run
  therefore passed every memory budget while validating nothing, and understated
  decode cost by the same factor, since that scales with wire size. Node and pod
  templates are now padded to percentiles measured on live clusters, and
  `examples/kwok/verify-padding` (which `scale-up` runs for you) fails the run if
  the fixture drifts back below a floor. Set `KWOK_PAD=0` to opt out; it says
  loudly that the run's numbers are no longer comparable. The measurement behind
  the targets is `internal/watch/objectsize_test.go`, which is skipped unless you
  point `LOOKOUT_MEASURE_CONTEXT` at a cluster and never asserts anything, so it
  can be re-run against your own.

- **`topology-drift` now apportions its expected distribution by allocatable CPU
  when a workload's eligible zones are materially different sizes.** Until now
  every workload was expected to spread evenly, which is wrong on any cluster
  that grew into a bigger machine type and kept its old zones: ten replicas
  sitting eight-one-one across zones of 64, 8 and 8 cores are placed exactly
  where their capacity puts them, and were reported as 40 % drift with a remedy
  that amounted to moving four pods into zones that cannot hold them. The switch
  is automatic above a max/min capacity ratio of 1.25 and is a default rather
  than a rule — a workload that declares a weighting keeps it, including a
  declared `Equal`. A workload that declares a `maxSkew` or a hard per-domain
  ceiling also keeps the even expectation, because those are contracts over pods
  and not over cores: weighting them by capacity would raise the floor they are
  measured against until the constraint the scheduler is about to violate could
  not be reported at all. Where the switch does happen, the finding says so and
  quotes the ratio. Node groups are the one subject that never takes it: their
  objects are nodes, so the capacity being apportioned over is the same capacity
  being measured, and a pool concentrated in one zone would both partly excuse
  itself and drag every *balanced* pool next to it into looking skewed.

### Added

- **leeway findings now cite the scheduler's own refusals, and say which
  explanations they could not test.** When the `capacity` source is running,
  `topology-drift` reads its table of pods the scheduler turned down instead of
  re-reading `FailedScheduling` itself, so a `domain_capacity_shortfall` finding
  carries how many of the workload's pods are pending for want of room and the
  scheduler's verbatim message. Only refusals citing insufficient resources
  count — a pod refused for an untolerated taint is unschedulable without the
  cluster being short of anything, and that is a different rung on the ladder.
  Findings also gained `untestedCauses`, which names the more specific
  explanations a deployment could not evaluate because the source owning their
  evidence is not running. That is the difference between "we checked and it
  wasn't consolidation" and "nothing here can see consolidations", and until now
  a finding said the first when it meant the second. It is empty on a deployment
  running the full source set, lists only causes ranked *above* the one that won,
  and stays out of the fingerprint — turning a source on must not re-identify
  every open episode as new. The sentinel also logs a missing source at startup.

- **`rollout_bias` can now win.** The `rollout` source records when each
  workload's rollout *stopped* — the falling edge of the same predicate that
  relaxes leeway's thresholds while one is running — and `topology-drift` reads
  it, so drift that appeared during a rollout and outlived its settle window is
  attributed to the rollout instead of falling through to whatever is next on
  the ladder. It is deliberately not the stricter "rollout complete" stamp,
  which additionally requires every replica to be available: a Deployment with
  one pod in CrashLoopBackOff never reaches that, and those are exactly the
  workloads most likely to have left drift behind. A workload the sentinel met
  already settled, or met after a restart, has no stamp and reports
  `rollout_bias` as untested rather than as ruled out.

- **`consolidation` can now win, and drift attribution is complete.** When an
  autoscaler removes a node it first taints it — `ToBeDeletedByClusterAutoscaler`
  for cluster-autoscaler and GKE, `karpenter.sh/disrupted` for Karpenter — and
  the sentinel now remembers that, per domain, for as long as it could still
  explain a finding. A zone the autoscaler packed up is reported as
  `suspectedCause: consolidation` rather than as the capacity shortfall it is
  otherwise indistinguishable from, which matters because the two have different
  remedies. A node an operator cordoned, a node that was preempted and a node
  the autoscaler merely marked as a deletion *candidate* are all still reported
  as what they are. With every source consumed, `untestedCauses` now only ever
  names `rollout_bias`, and only on a deployment not running the rollout source.

- **Operator documentation for the placement subsystem**, at *Operations →
  Tuning placement findings*. What each of the three confidence tiers means and
  where its expectation came from, which flag moves which tier, the seven
  controls on the per-domain series cardinality, and — the part a reference
  table cannot give you — the four series that say whether the drift numbers are
  worth reading at all. Two of those are threshold-zero alerts and are now in
  *Observability*'s alert table alongside the rest of the sentinel's:
  `lookout_leeway_counter_mismatch_total` and
  `lookout_leeway_preference_disagreement`. The other two are the ones to check
  before believing a quiet estate, since a fleet-wide suppression and a healthy
  fleet look identical from the findings alone.

  A **Grafana dashboard** over the same instrument set ships with it, at
  `deploy/dashboards/leeway.json`. Its first row is deliberately not drift but
  those four SLIs, for the reason they exist. Import the JSON anywhere, or
  `kubectl apply -k` the ConfigMap wrapper next to it for the Grafana sidecar;
  like the ServiceMonitor it sits outside the base bundle, because
  `kubectl apply -k deploy/` must not assume a monitoring stack.

- **The OTLP metric push path now reports on itself, and a dead collector can no
  longer reach the recording path.** `--otel-exporter=otlp` adds five series to
  the scrape endpoint — `lookout_otlp_exports_total{outcome}`,
  `lookout_otlp_points_exported_total`, `lookout_otlp_points_dropped_total`,
  `lookout_otlp_export_last_success_timestamp_seconds` and
  `lookout_otlp_export_inflight` — so an operator learns that a dashboard is
  stale from the endpoint that still works rather than from the backend that
  does not. Alert on the *age* of the last success: the failure counter also
  stays flat when the export path stops running at all. There is no export
  queue by design, so an unreachable collector costs samples and not memory,
  and the per-export deadline is now derived from the push interval (half of
  it, clamped to 5s–30s) and is always strictly below it — previously a
  shortened interval could leave one wedged export owning the reader's loop.
  The standard `OTEL_METRIC_EXPORT_INTERVAL` and `OTEL_METRIC_EXPORT_TIMEOUT`
  still apply, with the deadline capped at three quarters of the interval so it
  cannot reintroduce that hazard.
  The exporter's retry budget is bounded by the same deadline. `/metrics` is
  unaffected throughout, as before. `dev/tools/soak-otlp` runs the path against
  a collector that accepts every connection and answers none. See
  *Operations → Observing lookout → Pushing metrics over OTLP*.

- **A standalone `leeway` binary, for clusters that want the placement signal
  without running the sentinel.** It runs the `topology-drift` and
  `compute-class` sources against one cluster and exports their metrics — no
  event watcher, no store, no inject path — and ships as `/leeway` in the same
  image as `/lookout`, which is unchanged and still the entrypoint. It serves
  `/metrics`, `/healthz` and `/readyz` on `--metrics-addr`, takes the handful of
  flags that change what is watched or what it costs, and accepts port `0` for a
  free port and `--exit-after` for a bounded run. **Do not run it against a
  cluster already running `lookout watch`**: both build a Pod informer, and a
  second one on the largest stream in the cluster buys you a duplicate of
  numbers you already have. Nothing prevents it, so the two scrape targets are
  told apart by `lookout_leeway_standalone_info`, which only the standalone
  exports. Running store-less is supported rather than degraded — placement is
  rebuilt from the informers on every start, so a restart costs the in-flight
  dwell timers and the learned baselines, not correctness. `--sources` defaults
  to both, and `compute-class` is skipped with a log line on any cluster that
  does not serve the GKE ComputeClass CRD; naming it explicitly makes that a
  startup error instead. See *Operations → The standalone leeway binary*.

- **A topology domain with nothing schedulable left in it is now one signal for
  the cluster**, `leeway.domain_unavailable`. When a zone goes, every workload
  spread across it drifts at the same instant; lookout already held those
  findings back, so the event that mattered produced silence. It now names the
  domain — the subject is the zone, not a workload — and the workloads stay
  suppressed. The three ways a domain empties are separated as the suspected
  cause: the nodes are gone (`consolidation`), the nodes are there and none is
  Ready (`domain_outage`), or every node is Ready and cordoned or tainted
  (`taint_exclusion`) — the last of which no ready-node count can see, and which
  a `kubectl cordon` over a zone produces in seconds. The finding survives its
  own evidence: lookout remembers which domains the cluster has, so a zone that
  has been gone for hours keeps being reported rather than quietly being
  reclassified as a zone that never existed.
- **`--topology-domain-unavailable-keys`** chooses the axes that is judged on
  (default `topology.kubernetes.io/zone,topology.kubernetes.io/region`); an
  empty value turns the detector off. Only name axes whose domains hold many
  nodes — `kubernetes.io/hostname` is a topology axis on which every node is its
  own domain, and judged there this would raise a finding per NotReady node,
  which `object-state` already reports with the node as the subject.
- **`lookout_leeway_domains_unavailable`** is the live reading behind it, per
  axis, exported as a zero when nothing is out so the series can be alerted on
  before the first outage.
- **`topology-drift` now tracks node pools and compute classes as subjects in
  their own right**, so a pool spread across one of the three zones it is
  configured for is reported once, naming the pool — instead of showing up as
  drift on each of the dozen workloads that happen to ride it, none of which can
  do anything about it. Workloads pinned to such a pool stay quiet, because a
  workload is only ever measured against the domains it can actually reach.
  Groups are resolved from a node-label precedence list in which compute class
  outranks node pool, since auto-created pools are per-machine-type and churn.
  These subjects are Tier C — metrics-only unless `--topology-tier-c-signals` —
  and that is deliberate rather than provisional: a pool's *intended* zones are
  not recorded anywhere lookout can read, so a deliberately single-zone pool has
  no way to say so and will read as drifting.
- **`--topology-node-group-keys`** is that precedence list (default
  `cloud.google.com/compute-class,karpenter.sh/nodepool,eks.amazonaws.com/nodegroup,cloud.google.com/gke-nodepool,kops.k8s.io/instancegroup,agentpool`).
  Pass an empty value to turn node-group subjects off without turning the source
  off.
- **`--topology-max-node-groups`** bounds how many groups will be tracked
  (default `200`); a negative value turns the pass off entirely. Past the bound
  nothing is tracked — not an arbitrary subset — and the new
  `lookout_leeway_node_groups_discovered` gauge keeps reporting how many were
  found, which is the number that tells you a key in the list resolved to
  something per-node.
- **`--topology-capacity-ratio`** sets the max/min allocatable-CPU ratio above
  which that switch happens (default `1.25`). Pass a large value to keep the
  even expectation everywhere, or a value below 1 to apportion by capacity on
  every cluster.

- **Two harnesses that say what the placement subsystem costs, and a weekly job
  that keeps the answer honest.** `examples/kwok/leeway-scale` takes a rung of a
  scale ladder against a padded kwok fleet and `examples/kwok/soak` runs the
  steady state for hours. Both exist because a single measurement cannot answer
  either question: the memory number needs *two* rungs, since one carries the
  fixed cost of an idle process inside it and dividing by the pod count charges
  that to the pods; and the CPU number needs *churn*, since memory is a function
  of object count and CPU is a function of event rate, and an idle process
  answers only the first. The scale harness therefore reports a marginal
  KiB/pod from a difference, refuses to record a rung whose fleet failed its
  padding check, and marks its 200k- and 1M-pod projections as extrapolation
  rather than measurement. It reports cost per *evaluation* and not per watch
  event, because nothing in the tree counts watch events
  ([#491](https://github.com/go-steer/k8s-lookout/issues/491)) — quoting one as
  the other would overstate the per-event cost by however many events the
  coalescing window folded together. The soak samples RSS, Go heap and the
  fleet's own object count past a warm-up, and takes its verdict *against the
  fleet*, because a rising RSS over a rising object count is the process doing
  its job and only a rising RSS over a flat one is a leak: when the fleet holds
  still it fits RSS against time and calls a projected 24 h drift under 10%
  flat, and when the fleet grows it fits RSS against the object count over each
  half of the window and asks whether an object costs more at the end than at
  the start. Those two disagree only while the fleet is growing — which is
  exactly the case a green run cannot distinguish from a leak — so
  `examples/kwok/soak --selftest` checks the verdict against synthetic series
  with known answers, with no cluster, and CI runs it. Measured over two hours
  against the 403-node fleet under four rollout drivers: RSS rose 847 MiB/h
  while the fleet grew 121%, and the marginal cost per object *fell* from 53.4
  to 50.5 KiB. A new weekly *Scale (kwok)* workflow runs
  the ladder on a small tier after every merge that can move it and a larger one
  on Tuesdays, with ceilings set as regression guards rather than targets.
  Numbers, and the line between the measured and the extrapolated, are in
  *leeway-design* §6.6.

### Fixed

- **The `rollout` source cost a full core on clusters with a few thousand
  Deployments, and on a large enough one the sentinel never became ready at
  all.** Every Deployment, ReplicaSet and StatefulSet event swept the whole
  fleet, and every Deployment in that sweep scanned every ReplicaSet in the
  cluster to find the handful it owns — so one ReplicaSet status write cost
  *deployments × replicasets* of work, on a single handler goroutine that no
  amount of machine helps. Measured on a 403-node fleet with 2,883 Deployments
  and 6,318 ReplicaSets: the sentinel sat at a flat 107% of one core, drained
  its watch backlog at 16 events/s, climbed past 3.0 GiB of RSS and was still
  reporting `/readyz` 503 twenty-four minutes in — which means a Deployment of
  it never finishes rolling out, and, worse, a cluster reads as healthy because
  nothing has looked at it yet. Ownership is now an index built once per sweep,
  and workload events ask for a sweep within a one-second coalescing window
  instead of performing one each. Same fleet after the fix: ready in 28 s,
  0.1–0.5% of a core, 788 MiB. Detection latency for a stall is unchanged in
  practice — the verdict was always gated on a three-minute observation window
  and a fifteen-second clock — but a rollout-completion timestamp can now land
  up to a second later than the event that completed it, which is invisible
  against the five-minute recovery stability window it feeds.

- **`lookout_leeway_evaluation_duration_seconds` had the wrong bucket
  boundaries, so every quantile drawn off it was an artefact.** The instrument
  is declared in seconds but carried no explicit boundaries, and OpenTelemetry's
  default set — 0, 5, 10, 25 … 10000 — is chosen for a duration measured in
  *milliseconds*. Every observation this histogram will ever make therefore
  landed in the same bucket, "under five seconds", and a p99 read 5000 ms no
  matter how fast the subsystem was. Measured on a 5,400-pod kwok fleet, the
  real figure is 1 ms. The boundaries are now explicit and span the range the
  operation occupies, 100 µs to 5 s. Anyone who has a dashboard or an alert on
  this histogram should expect the numbers to drop by three orders of magnitude,
  and should re-set any threshold derived from the old ones; nothing else about
  the instrument changes.

- **The standalone `leeway` binary cached Pods and Nodes untrimmed.** The §6.1
  transform — the one that strips resolved secret env values, `managedFields`
  and `status.images` on the way into the informer cache — is attached to the
  informer factory, and the factory is built by the sentinel's runner. Running a
  source outside the runner, which is the whole purpose of this binary, meant it
  built a factory of its own with no transform on it. Two consequences, and the
  first is the one that matters: **resolved secret env values were held in that
  process's pod cache**, which §6.1 exists to prevent — they were never logged,
  emitted or exported, but "not in memory at all" is the property that was
  claimed and it did not hold there. Second, because this is also the process
  the kwok scale harness measures, the per-object cost it reported described a
  configuration that does not ship. The transform and its preserved-field
  registry have moved from `internal/watch` to `pkg/kube`, which is where both
  binaries can reach them — a transform visible to only one of the two is how
  this happened — and both now go through one constructor, with a wiring test on
  each. The sentinel's namespace-filtered factory is the one site that cannot
  use that constructor, since it has a scope to express, so it has a wiring test
  of its own. Expect a smaller resident set too,
  though how much smaller depends entirely on the objects: spike S8 measured the
  pod transform at ~25% of retained heap and the node transform at ~70% on real
  GKE objects, and on clusters whose bulk is annotations rather than
  `managedFields`, env values and `status.images` it will be less. **`lookout
  watch` was never affected** — the sentinel has always applied the transform,
  and every shipped manifest runs the sentinel. Anyone who has run `leeway`
  standalone against a cluster whose pods carry literal secrets in `env` should
  treat that process's memory as having contained them.

- **The kwok fixture's host-network archetype could not schedule itself.** A
  `containerPort` on a `hostNetwork` pod is a *host* port to the scheduler, and
  the fleet gave every container the same one, so three replicas of a host-ns
  workload could never share a node and the archetype alone left
  `3 × workloads/10 − nodes` pods Pending for good — 560 of them at the
  400-node tier. That is not a finding the fixture is trying to produce, it is
  the fixture failing to place itself, and it also cost every scale rung ten
  minutes of wall clock waiting for a Running count it could never reach. The
  host-ns archetype now declares no port; `hostNetwork` and `hostPID`, which are
  what it exists to exercise, are unchanged. `scale-up`'s header also now says
  out loud that its arguments are absolute sizes rather than increments —
  objects are named from index zero, so running it twice with the same number
  re-applies the same fleet.

## [0.26.0] - 2026-09-21

This release is about the failures that leave nothing broken to look
at. Every source lookout had before this one starts from something the
cluster is already unhappy about: a pod that will not start, a rollout
that will not finish, a certificate running out. But a Deployment whose
six replicas all migrated into one zone is at full replica count with
every probe green, and a workload that GKE quietly provisioned onto the
third machine family in its compute class is running exactly as many
pods as it asked for. Nothing is failing. Something is wrong. That gap
is what `leeway` is, and this release is the whole of it except the
node-group half.

Two new sources, both on by default where their inputs exist. The first,
`topology-drift`, tracks where a workload's objects actually sit across
the topology axes its nodes are labelled with, and compares that against
the placement the workload's *intent* implies — a declared spread
constraint or anti-affinity where there is one, an intent inferred from
node selectors, tolerations and volume pinning where there is not, and,
where nobody expressed anything at all, the placement the workload has
held all along. That last case is new territory for this tool and is
treated accordingly: a learned baseline is a Tier C observation, it says
"this changed" rather than "this is wrong", and it is exported as a
metric and kept off the wire unless you ask for it. The second,
`compute-class`, measures which rung of a GKE custom compute class's
priority ladder your estate is running on, weighted by time rather than
sampled — a ninety-second burst of fallback nodes during a scale-up and
three weeks parked on spot look identical to a gauge, and only one of
them is worth knowing about.

Both shipped counters first and findings second, deliberately, and the
counters audit themselves: `topology-drift` rebuilds a twelfth of its
subjects from scratch every five minutes and compares the result against
what it has been counting incrementally, and `compute-class`
independently re-derives each node's priority and counts every
disagreement with GKE's own annotation. A non-zero rate on either is a
bug in k8s-lookout rather than a cluster condition, which is the point:
a default-on source watching every pod in the cluster is only a safe
thing to build in public if a mistake in it is a wrong number on a
dashboard instead of a page at 3am. Seven new signal kinds in all,
taking the frozen v1 inventory from 49 to 56, additive as v1 requires.

The release also narrows what the sentinel reads. `--exclude-namespace`
used to filter signals after the fact; it is now a real watch scope, so
an excluded namespace is not read at all, and Pods and Nodes are trimmed
on their way into the shared cache rather than held whole.

### Added

- **A `topology-drift` source, on by default, that counts where a workload's
  replicas actually sit.** It maintains a per-subject distribution over the
  node labels named by the new `--topology-keys` (default
  `topology.kubernetes.io/zone,topology.kubernetes.io/region`) and exports it
  as `lookout_leeway_*` on `--metrics-addr`: how many subjects are tracked, how
  many usable nodes each domain has, when the last pod or node event landed,
  and how long an evaluation takes. It reads pods, nodes and replicasets from
  the informer factory the sentinel already runs, so it adds no LIST/WATCH
  stream for them.

  **It does need one new grant.** A pod bound to a zonal disk cannot be
  rebalanced, and reporting its zone as lopsided would be a finding whose only
  remedy is to delete data — so the source reads PersistentVolumeClaims and
  PersistentVolumes to tell "unevenly placed" apart from "not free to move",
  and the shipped ClusterRole now carries `list`/`watch` on both.
  **Operators who copied the ClusterRole into their own manifests must add the
  rule**, or the sentinel will fail its §11 access check at startup. Nothing
  reads a volume's contents: the source uses the claim's `spec.volumeName` and
  the volume's `spec.nodeAffinity`, and a PV object holds neither data nor
  credentials.

  The counters shipped before anything read them, deliberately: it is what
  makes a default-on source that watches every pod in the cluster a safe thing
  to build up in public, because a bug in it was a wrong number on a dashboard
  rather than a page at 3am. Scoring, dwell, suppression and — last — findings
  were each added on top of counters that had already been checked against the
  cluster; see the entries below.

  The per-subject, per-domain breakdown is cardinality-gated, because it is
  multiplicative: roughly 480k series on a 20k-subject cluster, against ~3.5k
  for every other `lookout_leeway_*` metric combined. See
  `--topology-per-domain-min-drift` below.

  The counters audit themselves. Every five minutes `topology-drift` rebuilds
  a twelfth of its subjects directly from the pod cache and compares the
  result against what it has been counting incrementally. A disagreement is
  logged per subject — naming the subject and the domains that differ — counted
  on the new `lookout_leeway_counter_mismatch_total`, and repaired in place.
  **Any non-zero rate on that metric is a bug in k8s-lookout**, not a cluster
  condition: the two numbers are two computations of the same thing. It is
  worth an alert at a threshold of zero. The repair is not a substitute for
  fixing the bug, it is what keeps the next hour's numbers usable while
  someone does.

- **`topology-drift` now scores what it counts, and exports the scores.** Every
  evaluation compares a subject's actual placement against the distribution its
  intent implies and publishes five new gauges per subject and axis:
  `lookout_leeway_drift` (the share of replicas sitting in the wrong domain),
  `lookout_leeway_observed_skew` and `lookout_leeway_excess_skew` (the spread
  between the fullest and emptiest eligible domain, and how much of it exceeds
  a declared `maxSkew`), `lookout_leeway_max_domain_share` (the fraction in the
  single largest domain — the blast radius of losing it), and
  `lookout_leeway_relocation_distance` (how many replicas would have to move).
  A sixth, `lookout_leeway_domain_expected`, gives the per-domain expectation
  that `lookout_leeway_domain_objects` should be compared against.

  **It still emits nothing.** These are numbers on a dashboard, not findings:
  the alert routing that turns a sustained one into something worth paging on
  lands in a later release. The point of shipping the measurement first is that
  you can look at your own fleet's drift distribution before anything is
  allowed to page on it.

  Scores are only published for axes that were actually evaluated. A subject
  below the scoring floor, one whose axis has no eligible domains, and one a
  policy told to ignore have no drift figure, and a zero is not one — five
  series per axis asserting a perfectly balanced workload for every
  single-replica Deployment would be both the wrong statement and the bulk of
  the cardinality. A subject tracked in `lookout_leeway_subjects_tracked` and
  absent from `lookout_leeway_drift` was gated, deliberately.

- **`topology-drift` now holds a drifting subject in a dwell before it counts
  as a problem, and remembers where it got to across a restart.** Every 30
  seconds the source judges every scored subject-axis against one instant: a
  subject that starts drifting goes *pending*, becomes *firing* once it has
  stayed that way for the dwell, and after it comes back to plan sits
  *resolving* through a longer one before the episode closes. The new
  `lookout_leeway_alert_state` reports where each open episode sits — `1`
  pending, `2` firing — labelled by subject, topology key and tier. Only open
  episodes have a series; a subject that is not drifting has no row rather than
  a zero, so the metric is bounded by how much trouble a cluster is in rather
  than by how large it is.

  **With `--store`, the dwell survives a restart.** Open episodes are written
  to the store as they move and read back at startup, so a Deployment that had
  been drifting for nine minutes when the sentinel was restarted fires a minute
  later rather than starting a fresh ten-minute clock. A store that cannot be
  read costs every open episode one dwell and is logged; it never stops the
  sentinel from starting. Resolved episodes are deleted rather than stored as
  "fine". Without `--store` everything above still works, in memory.

  **It still emits nothing** — no signals, no findings, no pages. What this
  adds is the timing, and the metric that lets you see what your fleet's
  episodes would look like before anything is allowed to act on them.

- **`topology-drift` now declines to judge a workload while the cluster is
  doing something to it.** Drift that the cluster is in the middle of causing
  is not a workload's fault, and the moment it is most likely to be measured is
  the moment it is least worth reporting. Three situations now hold a subject
  back: the sentinel is still filling its caches, a node in a domain the
  subject can reach was cordoned recently, or a domain lost more than half its
  ready nodes inside the last fifteen minutes. The first and last suppress
  outright; a drain instead relaxes the thresholds by 2.5×, because a drain is
  a deliberate act whose skew is expected to be temporary but whose scale is
  still worth knowing about if it is extreme. The new
  `lookout_leeway_transient_subjects` reports how many axes are being held back
  and why, labelled by topology key and reason, so a quiet dashboard can be
  told apart from a suppressed one.

  This is what keeps a zone outage from reading as a fleet-wide incident. A
  zone that loses two of its three nodes relocates every pod that was on them,
  and on a 20-workload cluster that is 20 subjects going out of plan within a
  few seconds of each other for one reason. All twenty are now suppressed for
  the outage window and none of them opens an episode. The same movement
  without an outage behind it still fires, exactly as before.

  Cordons are dated from the API server's own `node.kubernetes.io/unschedulable`
  taint where it has one, so a restart does not make every drain look like it
  happened just now; a node first seen already cordoned is treated as having
  been cordoned long ago rather than recently. Ready-node counts are sampled
  every 30 seconds rather than logged on change, because a domain that goes to
  zero and stays there has nothing to compare against otherwise — the outage
  would be invisible precisely because it was total.

  **Two more situations hold a subject back: a rollout, and a recent resize.**
  Both relax the thresholds by 2.5× rather than suppressing — the counts are
  accurate, they have just not finished moving. A rollout is whatever the
  `rollout` source says it is, so the two cannot disagree about whether one is
  running; a deployment that turned that source off says so at startup instead
  of quietly reporting that nothing ever rolls. Note that a *paused* Deployment
  does not count: it can sit half-rolled for weeks, and that is a placement
  worth judging rather than a transient to wait out. Neither does a Deployment
  whose pods crash-loop forever, which is broken rather than moving.

  Resizes are watched rather than read, because Kubernetes records no timestamp
  for a `spec.replicas` change. `topology-drift` therefore watches Deployments
  and StatefulSets — two streams the sentinel already carries for the `rollout`
  and `object-state` sources, and two grants it already has — and stamps a
  change only when the declared size differs from the one it last saw. A
  workload seen for the first time is not a resize, so neither a restart nor
  the informer's own periodic resync relaxes anything. DaemonSets and Jobs have
  no resize row; a DaemonSet's size is the node count, which the drain and
  outage situations already cover.

- **`topology-drift` now raises findings.** Three new signal kinds,
  `leeway.contract_violated`, `leeway.placement_drift` and
  `leeway.baseline_breach`, taking the frozen
  v1 inventory to 52 kinds. A workload whose placement has been out of plan
  for longer than the new `--topology-dwell` (default 10 minutes) produces one
  signal naming the axis it drifted on, the three domains furthest from their
  expectation, what we think caused it, and where the expectation came from —
  a declared spread constraint, an anti-affinity we inferred an intent from,
  the workload's own learned baseline, or — where it said nothing and has not
  been watched long enough to have a baseline — an even apportionment over the
  domains it can reach. The finding says which of those it was, because it is
  the first thing anybody disputing one will ask.

  **A contract violation is `critical`; everything else is at most `warning`;
  and the tier where nobody declared anything is metrics-only.** That last one
  is the default that keeps this affordable to turn on: a workload scored
  against an apportionment it never asked for is a finding about a change, not
  about a fault, so it moves the gauges and tells nobody. `--topology-tier-c-signals`
  puts those on the wire too, once you trust what the source is saying about a
  given cluster. A subject held back by a rollout, a drain or a zone outage is
  likewise metrics-only at *every* tier, including contract violations — that
  is what keeps one dead zone from opening four hundred incidents about four
  hundred workloads that each genuinely declared a spread they can no longer
  honour.

  **One incident per workload per axis, not per workload.** The incident's
  identity carries the topology key, because a Deployment can be drifting on
  zone while its region mix is exactly as intended, and those are two findings
  with two dwell timers — folding them would silently swallow the second. The
  dedup reason is the suspected cause, so an episode that starts being caused
  by something else gets its own identity rather than deduping into the old
  one.

  Findings resolve through the ordinary recovery path (`resolved` injects,
  `--recovery-stable-for`): the source now answers "is this workload still
  drifting?" for its own incidents, and reports `object_deleted` for a
  workload that has gone away entirely rather than calling that a recovery.
  A finding stays outstanding for 30 minutes after the drift stops before the
  source calls it clear, so a workload that wobbles back and forth across the
  threshold produces one incident rather than a pair every hour.

- **The per-subject, per-domain breakdown is now exported for drifting
  subjects by default**, via the new `--topology-per-domain-min-drift`
  (default `0.05`). This is what `--topology-per-domain-series` was waiting
  for: the breakdown is the series you want when you are looking into a
  specific workload, and the reason it was off was cost, not usefulness —
  roughly 480k series on a 20k-subject cluster. Gating it on drift keeps that
  bounded while making it present for the subjects somebody is actually about
  to open a dashboard for. `--topology-per-domain-series` still exports it for
  everything and overrides the floor; pass a negative floor for every *scored*
  subject; raise the floor to shrink it further. The aggregates are never
  gated. Operators who were relying on `domain_objects` being absent unless
  explicitly enabled should set `--topology-per-domain-min-drift` high enough
  to exclude everything (any value above `1.0`).

- **`--topology-cluster-defaults`, and it has three states rather than two.**
  kube-scheduler's `PodTopologySpread` `defaultConstraints` shape where every
  pod that declares no `topologySpreadConstraints` of its own is expected to
  land — and on a managed control plane they are not readable: there is no
  scheduler pod, no scheduler ConfigMap and no API exposing
  `KubeSchedulerConfiguration`. So leeway has to be told, and the interesting
  part is what it does when it has not been.

  Leaving the flag unset does **not** mean "this cluster has no defaults". It
  means *nobody has said*, so leeway assumes the upstream system set
  (`kubernetes.io/hostname` maxSkew 3, `topology.kubernetes.io/zone` maxSkew 5,
  both `ScheduleAnyway`), labels every intent derived from it
  `source=cluster-default-assumed confidence=assumed`, and logs the assumption
  once at startup. An assumed default is capped below the tier a contract
  violation needs, so a wrong guess can cost precision but can never raise a
  critical finding. Pass `none` to assert your cluster configures none, or
  `topology.kubernetes.io/zone=4:ScheduleAnyway,...` to be scored against your
  real numbers — an operator who declares a `DoNotSchedule` default is making
  an assertion of their own, and that one *can* reach the top tier.

  Defaults only ever reach pods that declared nothing themselves: one
  constraint on the pod and the scheduler ignores them entirely, so a wrong
  assumption cannot touch a workload that expressed intent. A dashboard can
  ask what fraction of a fleet's intent rests on a guess by grouping
  `lookout_leeway_intent_info` on `source`, and drive it to zero by declaring.

- **`LeewayPolicy` and `ClusterLeewayPolicy`: declare a workload's intended
  placement instead of letting it be inferred.** Two optional CRDs, sharing one
  schema and differing only in scope. A policy selects workloads by pod label
  and states, per topology axis, whether they should spread or colocate, how
  the expectation is apportioned across domains, and — when a rule will not do
  — the explicit split it wants:

  ```yaml
  spec:
    selector: { matchLabels: { app: api } }
    topologyKeys:
      - key: topology.kubernetes.io/zone
        mode: Spread
        expectedDistribution: { us-east-1a: 40, us-east-1b: 40, us-east-1c: 20 }
  ```

  Those numbers are **relative weights, not percentages**: they are normalised
  over whichever named domains are currently eligible, so the split above keeps
  working after `us-east-1c` is drained rather than expecting 20% of the
  replicas in a zone that can hold none. A domain that is eligible but unnamed
  is expected to hold nothing. `inference.enabled: false` makes the policy a
  subject's *only* intent, and `inference.sources` narrows which of the nine
  inference sources may contribute — applied before precedence, so an excluded
  source does not linger as evidence either.

  **Installing them is a separate, optional step**, and not installing them is
  the normal deployment: `kubectl apply -f deploy/crds/leewaypolicies.yaml`, or
  `--set leewayPolicyCRD.install=true` for the chart. The source infers intent
  perfectly well without them; it discovers the CRDs once at startup and logs
  one line when they are absent. The ClusterRole grants `list`/`watch` on both
  kinds either way — inert where the CRDs do not exist, and it means enabling
  them later is one step rather than two. **Operators who copied the ClusterRole
  into their own manifests do not need to change anything** unless they want
  policies; the grant is deliberately not part of the source's startup access
  check, precisely so an optional override cannot become a prerequisite.

  Enabling the CRDs against an already-running watcher takes effect at its next
  restart, because the discovery gate is evaluated once. Watching for the CRD
  itself to appear would mean a permanent watch on `apiextensions` — a grant
  every deployment would then carry — to save a restart on a one-off step.

  The schema contains only what this release honours. The design also sketches
  `thresholds`, `baseline` and `exclusions`; those are **absent rather than
  accepted-and-ignored**, so writing one today is visibly pruned by the API
  server instead of leaving you believing a threshold is in force that nothing
  reads.

  If two policies at the same scope match one workload there is no honest
  ordering between their selectors, so lookout does not invent one: a
  namespaced policy beats a cluster-scoped one, and beyond that the
  lexicographically first wins, applies *whole*, and the tie is logged once
  naming both policies so you can narrow one.

  **This still emits nothing.** Like the rest of the source, policies feed the
  `lookout_leeway_intent_info` series and no findings.

- **`topology-drift` now learns what normal looks like for workloads that
  declared nothing.** Every minute it samples each scored subject's placement
  into a per-axis EWMA of domain share plus an EWMA of absolute deviation.
  After 200 samples over at least 6 hours a subject's baseline is *mature*: it
  has an expectation of its own — a workload that has always sat 80/10/10
  across zones, plus how much that mix normally moves — instead of only the
  even apportionment it never asked for. Two new
  aggregate gauges say how far along that is: `lookout_leeway_baselines`
  (labelled `state`: `learning`, `mature`, `frozen`) and
  `lookout_leeway_baseline_samples_total` (labelled `outcome`). **`mature`
  climbing from zero over the first day is the expected shape**, and a
  non-trivial `reset` rate on the samples counter means something is churning
  a subject's eligible domain set, which is the one failure mode that keeps
  every baseline immature forever without anything else looking wrong. These
  are four series in total, not four per subject.

  **Learning stops while a subject is in trouble.** A baseline that keeps
  learning through the episode it is being used to judge converges on the
  drift and quietly stops calling it drift — the classic failure of learned
  baselines. So a subject freezes while its finding is firing *or resolving*,
  and also while §7.6 suppression is in force, because a baseline that learns
  through a zone outage decides the outage is normal and then decides the
  recovery is the anomaly.

  With `--store`, what was learned survives a restart, so a rollout does not
  cost six hours of relearning; see the schema note below. A gap in
  observation is handled rather than ignored: under two hours simply resumes,
  up to a day resumes with the bands widened by half for one half-life, and
  more than a day restarts the maturity clock and keeps the old shares only as
  a seed.

  **And now Tier C is scored against them.** A workload that declared no
  spread constraint used to be measured against an even split across its
  eligible domains — a number nobody asked for, and wrong for most real
  workloads. Once its baseline matures it is measured against its own normal
  instead, with a tolerance band of `--topology-baseline-band` learned
  deviations (default 3) around each domain's learned share. So a service that
  has always run 80/10/10 across zones is no longer permanently 0.7 drifted,
  and the same service going to 100/0/0 is a finding — which is the inversion
  that makes Tier C worth reading. Findings from a learned baseline arrive as
  the new **`leeway.baseline_breach`** kind rather than
  `leeway.placement_drift`, because they say a different thing: not "this is
  not evenly spread" but "this changed".

  Three new flags. `--topology-learn-baselines` (default `true`) turns the
  whole thing off; `--topology-baseline-half-life` (default 12h) sets how long
  normal remembers; `--topology-baseline-band` (default 3) is the
  false-positive knob. The maturity gates, the deviation floor and the
  downtime thresholds are deliberately not flags — they all fail closed
  towards fewer and later findings.

  **This stays metrics-only by default**, exactly as Tier C already was: a
  baseline makes Tier C sharper, not louder, and the workload's owner still
  never asked to be watched. `--topology-tier-c-signals` is still what puts
  any of it on the wire. A baseline that has not matured yet is not a gap
  either — the subject is scored against the even apportionment as before, so
  turning learning on never takes a workload out of view.

  **One behaviour change, and it lands on everyone who left
  `--topology-cluster-defaults` unset — which is the default.**
  The intent-precedence order changed: an *assumed* cluster default — leeway's
  guess at a scheduler configuration it cannot read — now ranks below every
  other source, including a learned baseline and a preferred pod affinity,
  where it used to rank above both. It is the only entry in that list nobody
  asserted and nothing measured, and a guess belongs below every actual
  answer. Concretely: a subject that was being scored against an assumed
  default is now scored against its own learned baseline once that matures,
  and its `lookout_leeway_intent_info{source=...}` label changes accordingly.
  A *declared* cluster default — one you named on
  `--topology-cluster-defaults` — is unaffected and still outranks both. Without this change learning would have been inert
  in the default configuration, since the assumed defaults cover precisely the
  population baselines exist for.

- **The sentinel now has an OpenTelemetry MeterProvider per cluster runner.**
  Instruments declared on the OTel metric API are exported twice from one
  declaration: into the Prometheus registry `/metrics` already serves — same
  port, same `cluster` label, beside the hand-registered collectors — and, when
  `--otel-exporter=otlp` (or `OTEL_METRICS_EXPORTER=otlp`) is set, pushed over
  OTLP every 60s. The pull side is unconditional; no value of the exporter flag
  can empty the scrape endpoint.

- **A `compute-class` source that measures which rung of a GKE compute class's
  priority ladder your workloads are actually running on.** A custom compute
  class is an ordered list of machine shapes; when the first choice has no
  capacity GKE provisions the next one down. The pod runs, the Deployment stays
  at its full replica count, and nothing anywhere says you are on the fallback
  — until the bill, or the day the fallback is a spot instance and the
  preemptions start. The source joins nodes to their class and exports
  time-weighted pod-seconds per preference rank as
  `lookout_leeway_preference_pod_time_seconds_total`, plus a mean-achieved-rank
  pair and one gauge per anomaly it can see.

  **The rank is not GKE's `ccc_priority_index`.** A class that sets
  `priorityScore` orders its rules by that field — higher is more preferred,
  which is the *opposite* direction to list position — and several rules may
  share a score, so a fallback between two of them costs no rank at all. The
  index is an identity; the rank is the preference. Both are exported, on
  different series, on purpose.

  Time-weighted, not sampled: a ninety-second burst of fallback nodes during a
  scale-up and three weeks parked on spot look identical to a gauge scraped
  every thirty seconds, and only one of them is a finding.

  It checks itself. Where the annotation is present k8s-lookout independently
  matches the node against the class's priority rules and counts every
  disagreement on `lookout_leeway_preference_disagreement` — the annotation
  always wins, so a non-zero reading is evidence that *our* model of the rules
  is wrong, not that your nodes are. `--compute-class-infer=false` turns the
  cross-check off. Both that counter and
  `lookout_leeway_preference_unmatched` are worth an alert at a threshold of
  zero.

  Auto-enabled wherever the `cloud.google.com/v1` ComputeClass CRD is served
  and skipped with one loud line where it is not, the same discovery gate the
  `gateway` source uses. The shipped ClusterRole gains `list`/`watch` on
  `computeclasses`; **operators who copied it into their own manifests must add
  the rule** before naming `compute-class` in an explicit `--sources`. Nodes
  and pods come from informers the sentinel already runs.

  The counters shipped before anything read them, deliberately — the same
  staging the `topology-drift` counters went through. A number nobody has
  audited against a real cluster is not something to page on. The findings that
  read them are the next entry.

- **`compute-class` now raises findings, not only counters.** Four new signal
  kinds, judged against the pod-seconds above rather than against a snapshot:

  - `leeway.rank_wedged` — pods are Pending against a class that told the
    autoscaler not to provision outside its priority list (`whenUnsatisfiable:
    DoNotScaleUp`), so no capacity of any rank will arrive without a change to
    the class. Critical; the one rule that needs no window to reach a verdict.
  - `leeway.rank_degraded` — the class is running below the priority it
    prefers. Two measurements of the same complaint: more than
    `--compute-class-last-rank-ceiling` (default 0.9) of its windowed pod-time
    on its *least*-preferred rank, or less than
    `--compute-class-rank0-floor` (default 0 — off) on its most-preferred one.
  - `leeway.rank_no_migration` — a class that declared it would migrate
    workloads back to preferred capacity has not done so in the 15 minutes
    since that capacity became available again.
  - `leeway.rank_tier_unused` — a whole priority nothing has occupied for
    thirty days: a dead rung on the ladder, or a reservation being paid for and
    never drawn on. Tier C, so it is **metrics-only unless
    `--compute-class-tier-c-signals`** is set — an unused priority is
    frequently the intended configuration, and this is a bill to look at rather
    than a page.

  Shares are taken over a bounded window (`--compute-class-window`, default 1h)
  because the counters are cumulative: a share of a class's whole recorded life
  would still be reporting a bad week in March in June. A verdict must outlive
  `--compute-class-dwell` (default 10m) before it is a finding, and the dwell
  timers ride `--store` alongside the occurrence records, so a restart costs
  one dwell rather than the episode. `lookout_leeway_preference_alert_state`
  and `lookout_leeway_preference_wedged_pods` are new.

  **A class with only one priority is not judged at all**, including the wedged
  rule. That is a deliberate cost rather than an oversight: a one-priority
  `DoNotScaleUp` class *can* wedge, but the four GKE-managed Autopilot classes
  each declare exactly one priority, and a Pending pod on one of those is the
  ordinary out-of-capacity story every other part of k8s-lookout already
  reports. The gauge stays honest — `wedged_pods` counts them — and only the
  finding is withheld.

  The signal-kind inventory goes 52 → 56. Additive, as v1 requires.

### Security

- **Resolved secret values no longer enter the informer cache.** Every Pod now
  passes through a transform on its way into the shared cache which clears
  `env[].value` on regular, init and ephemeral containers, keeping `name` and
  `valueFrom` — the reference, not the resolved secret, which is what
  `pkg/graph` needs for its ConfigMap and Secret edges. Ephemeral containers
  are the case worth naming: they share `EphemeralContainerCommon` with a
  regular container, so a `kubectl debug --env` against a watched namespace put
  literal secret values in `watch`'s memory, and in any heap dump taken from
  it. `managedFields` goes too.

### Changed

- **The `--store` schema is now v8**, adding two tables for topology drift:
  `leeway_alert_state` (v7) holds the dwell timers, so an episode that has been
  pending for eight minutes of its ten-minute dwell is still eight minutes in
  after a restart, and `leeway_baseline` (v8) holds §7.5's learned normal, so a
  baseline that took six hours to mature does not spend another six relearning.
  The two are written on deliberately opposite policies: alert state
  synchronously, because losing a dwell timer is the one durability promise the
  design makes, and baselines in one batched transaction, because losing thirty
  seconds of a twelve-hour half-life is not worth an fsync per subject. The
  migration runs on first open, so a store file touched by
  this release cannot afterwards be opened by an older binary, which refuses a
  backward migration rather than guessing. Nothing else changes: a pre-v7 file
  upgrades in place, and a sentinel run without `--store` is unaffected.

- **`--exclude-namespace` now scopes the watch, not just the output.** It used
  to be a post-watch filter: a sentinel with `--exclude-namespace=kube-system`
  listed, watched, decoded and cached every object in `kube-system` and then
  declined to report on it. The namespaced informers now carry a
  `metadata.namespace!=` field selector, so those namespaces never reach the
  process at all — less memory, fewer decodes, and less watch traffic from the
  API server. Nodes are unaffected: they are cluster-scoped, so there is nothing
  for a namespace deny list to remove, and they ride an unfiltered factory
  because the API server rejects `metadata.namespace` on a cluster-scoped LIST
  outright. The sentinel logs the selector it is using at startup.

  Two consequences worth knowing before setting it. Storm correlation and the
  topology graph only see what is watched, so a node failure's blast radius will
  not include pods in an excluded namespace. And **`--namespace` is still a
  filter, not a scope, and was never a security boundary** — a sentinel run with
  `--namespace=foo` holds every other namespace's pods in memory. The two flags
  now differ in kind, and the flag help says so.

- **The shared informer cache now trims Pods and Nodes on ingest.** Alongside
  the secret-value strip above, this drops container commands, args, lifecycle
  hooks and probes from Pod specs, and `status.images`, `status.nodeInfo`,
  volume attachments and every node condition except `Ready` from Nodes.
  `status.images` is the single largest line item at 10-40 KiB per node. The
  node annotation allowlist retains `ccc_priority_index`, which GKE uses to
  record the provisioned compute-class priority. What is stripped and what is
  deliberately preserved — with the `file:line` of the reader that requires each
  preserved field — is recorded in `internal/watch/transform_registry.go` and
  enforced by a test that observes the transform's actual behaviour rather than
  a declared list.

## [0.25.0] - 2026-09-11

This release is about the distance between what a sentinel assumed at
startup and what is true five minutes later. It began as a gap
analysis rather than a plan: an event watcher in another project was
OOMKilled retrying Event informers that RBAC had denied, and asking
whether lookout would do the same turned up eight things it would.

Three of them concern permissions in time. A cluster whose authorizer
refuses a required grant was retried on a fixed backoff for the life
of the pod, re-running that cluster's whole startup path six times a
minute and burying the one log line that explained it; such an exit is
now terminal for that cluster and only that cluster. A grant revoked
*after* startup was worse than noisy: the informer retried a refused
watch forever with its sync barrier still latched true, so the source
went quiet, and quiet reads downstream as "cluster healthy" — the
silent empty watch §11 exists to prevent, moved in time rather than
eliminated. Every enabled source's declared access is now re-reviewed
on an interval, a denial confirmed across two sweeps injects a signal
and sets a metric, and a *re-granted* permission is observable for the
same reason a sweep is the right instrument: the refused call is no
longer being made. Underneath both sits a posture decision — a
sentinel watching 24 of 26 clusters is fit to serve those 24, so a
degraded cluster is dropped from the readiness expectation instead of
failing `/readyz` for the whole fleet. `/readyz?verbose` now names
each cluster and its state.

The rest is multi-cluster state. `--dedup-persist` and `--store` were
each a single path that N runners would have shared, so both were
refused outright and a fleet ran with neither a dedup snapshot nor an
occurrence store. Both are now stems resolving to one file per
cluster, and because the store is a CLI surface as much as a sentinel
one — an agent *writes* triage records through it — every command that
takes `--store` gained `--store-cluster` to reach a fleet member's
file. Deriving a path from the cluster name made a fleet with two
clusters of one name, which cloud discovery can legitimately return,
ambiguous in a filename as well as in a metrics label, a wire field
and a readiness entry; such a pair is now skipped rather than silently
merged. And a fleet no longer needs a cloud provider at all:
`--clusters-from=kubeconfig` watches one cluster per context, which
puts EKS, AKS, on-prem and kind fleets on the default build.

Independently, four e2e scenarios for failures with no failing pod —
a readiness gate flapping with `restartCount` at 0, a CronJob whose
Job creations are quota-blocked, a shared ConfigMap deleted out from
under four Deployments, an HPA pointed at a utilization target its pod
template carries no request for — found two defects on their first
run. A clearance carrying no `StableSince` never resolved, which is
the shape of every source-specific observer's `object_deleted` arm, so
no source-scoped incident had ever closed that way; and `lookout
health` filed a missed CronJob run under crash loops, sending the
reader to look at pods that by definition were never created.

### Added

- Multi-cluster no longer requires a cloud provider, and one
  unresolvable cluster no longer costs the whole fleet (#388). Two
  changes. `--clusters-from=kubeconfig` (or
  `--clusters-from=kubeconfig:<path>`) watches one cluster per
  kubeconfig **context**, each with that context's own credentials — so
  EKS, AKS, on-prem and kind fleets work on the default build, where an
  untagged binary could previously only answer "build with `-tags gke`".
  Context names are the cluster identities (unique within a merged
  kubeconfig by construction), and the refs carry no project, location
  or region, because a kubeconfig does not know them and a wrong failure
  domain would land in the fingerprint. `kubeconfig` is therefore a
  reserved `--clusters-from` value and cannot name a cloud project.
  Separately, a cluster whose credentials cannot be resolved at startup
  — deleted but still in a discovery listing, or a stale context — is
  now **skipped** rather than returned as an error that aborted every
  other cluster too: it gets no runner, the rest of the fleet starts,
  and the gap is loud (a per-cluster log line, a fleet summary, and
  `lookout_cluster_resolve_errors_total{cluster}`, a new process-level
  counter written once at startup so any non-zero series is a standing
  coverage gap). A skipped cluster is never in the `/readyz` expectation
  set, so it cannot hold readiness down. If *every* cluster fails to
  resolve the process still exits non-zero — that is credentials or a
  build tag, and supervising an empty fleet would report ready while
  watching nothing.
- `--store` now works in multi-cluster mode, where it was previously
  refused outright, and the occurrence store is one file per cluster
  (#410). The flag value is a stem and each runner opens its own
  database: `/var/lib/lookout/lookout.db` becomes
  `/var/lib/lookout/lookout-prod-us.db`. Three of the store's tables
  carry a `cluster` column, but `triage_status` is keyed
  `(fingerprint, resource_key)` and graph history is keyed by epoch and
  time, so one shared file would let one cluster's triage record and
  topology answer for another's. `--store-max-mb` bounds **each** store
  rather than their sum — a fleet budget divided N ways would make one
  cluster's retention depend on how many clusters discovery found that
  morning — and startup logs the resulting fleet total. Because the
  store is also a CLI surface, `triage status`, `health`, `bundle`,
  `findings diff`, `findings ack` and the `--at` history family gained
  **`--store-cluster`**: pass the same stem the sentinel was given plus
  the cluster name to reach that cluster's file. It is a separate flag
  from `findings diff --cluster` (which labels rows *inside* a store)
  and is deliberately not implied by cluster identity, since a
  single-cluster sentinel has a cluster name and still writes the
  literal `--store` path. Single-cluster deployments are unchanged.
- Two clusters in one fleet may no longer share a name (#410). A
  cluster's name is the sentinel's only handle on it — the `cluster`
  metrics label, the frozen `cluster` wire field, the `/readyz` entry,
  `finding_state.cluster`, every distilled fact's scope, and now the
  per-cluster store and snapshot files — and cloud discovery across a
  project can legitimately return the same name twice. Such a pair is
  ambiguous in all of those at once, so **neither** cluster is watched:
  both are skipped, the rest of the fleet runs, and
  `lookout_cluster_resolve_errors_total` (which gained a `cause` label:
  `credentials` or `duplicate_name`) counts them. Give them distinct
  names with explicit `--clusters` pairs to watch them.
- `--dedup-persist` now works in multi-cluster mode, where it was
  previously refused outright (#386). The flag value is treated as a
  stem and each runner gets its own file, suffixed with the cluster
  name — `/data/dedup.json` becomes `/data/dedup-prod-us.json`. N
  runners on one path means the last writer of each tick wins, every
  runner reloads some other cluster's entries at startup, and a noisy
  cluster's keys eat every other cluster's LRU budget until a quiet
  cluster's own open incidents are evicted and re-alerted.
  Single-cluster deployments — the default — keep the literal flag
  value, so no existing snapshot moves on upgrade.
- The §11 capability probe now runs for the life of the process, not
  just its first second (#385). A grant revoked *after* startup left
  the informer retrying a refused LIST/WATCH on client-go's backoff
  forever with its sync barrier still latched true, so the source went
  quiet and quiet reads downstream as "cluster healthy" — the silent
  empty watch §11 exists to prevent, moved in time rather than
  eliminated. Every enabled source's declared access is now
  re-reviewed every `--access-recheck` (new flag, default `2m`, `0`
  disables), and a denial confirmed across two consecutive sweeps
  injects a new `kind=sentinel.access_revoked` signal and sets
  `lookout_source_denied{cluster,source,resource,required}` — back to
  0 if the grant returns, which only an SSAR sweep can observe, since
  the refused call is no longer being made. Losing a **required**
  permission stops that cluster's runner down #383's terminal path
  (degraded on `/readyz?verbose`, siblings untouched, non-zero exit at
  N=1 so the kubelet restarts into the loud startup refusal); losing an
  **optional** one degrades that dimension and keeps running, the same
  posture the startup probe takes. A sweep the API server cannot answer
  is logged and otherwise ignored — "could not verify" is not "denied".
- `/readyz?verbose` renders one line per cluster — `[+]` watching,
  `[-]` not there yet, `[!]` given up on — followed by the same verdict
  the bare body carries. Served on the `200` as well as the `503`,
  because the case it exists for is a ready process that has quietly
  stopped watching one of its clusters. Same query parameter and line
  shape as kube-apiserver's `/readyz?verbose`.
- Four e2e scenarios for failures a pod-centric check cannot see, each
  chosen because the pod either never dies or never exists.
  `probe-flap` flips a readiness gate every 20s with no liveness
  probe, so `restartCount` stays 0 and the only symptom is the
  endpoint dropping; it is also the suite's only §7.7 ancestor
  reattachment, asserting that the reactive `Unhealthy` event and
  `degradation.probe_flap` land in *one* session. `cron-missed` blocks
  a CronJob's Job creations with a `count/jobs.batch: "0"` quota, so
  the schedule silently stops with nothing to look at — no Job, no
  pod, no event on the workload. `config-storm` deletes a ConfigMap
  four unrelated Deployments share and asserts the correlator folds
  four incidents into one storm keyed on *the ConfigMap*, not the node
  and not the namespace. `hpa-metrics-dead` points an HPA at a
  utilization target its pod template carries no request for, so
  autoscaling is dead while everything reports healthy. The first
  three join `DEFAULT_SCENARIOS`; `hpa-metrics-dead` stays opt-in
  because `MetricsDeadSustain` is 15m and no flag shortens it.
- `examples/sentinel/up` names its `--sources` explicitly rather than
  relying on `auto`, and now includes `workload` and `autoscaling`. An
  explicit list makes a missing RBAC grant fatal (§11), which is what
  a test rig wants; under `auto` a source the scenarios depend on can
  be quietly probed away and its scenario then times out looking like
  a detection miss rather than a misconfiguration.

### Fixed

- A scheduler-enforced `DoNotSchedule` skew bound is no longer erased by a
  higher-precedence description of the same axis. Precedence decides whose
  account of a workload's intent wins, but a `DoNotSchedule` `maxSkew` is not
  an account of anything — it is a promise Kubernetes made when it admitted the
  pod, and it held regardless of who outranked it. A winning source that
  expressed no bound of its own was dropping it, which quietly turns a broken
  guarantee into an ordinary distributional observation. Nothing emits findings
  yet, so no release ever misreported one; the fix lands with the policy CRD,
  which is the change that would have made it reachable on every workload.

- A cluster whose authorizer refuses a required permission is no longer
  restarted forever (#383). The supervisor classified every runner exit
  the same way and retried it on a fixed 10s backoff, so a fleet
  process with one denied cluster re-ran that cluster's whole startup
  path — a client-go dial and a full SSAR sweep — six times a minute
  for the life of the pod, burying the one log line that explained the
  problem. Startup denials are now typed (`sources.ErrAccessDenied`),
  and an exit carrying one is *terminal*: the runner stops, the refusal
  is logged once, the cluster is reported degraded on `/readyz?verbose`
  and by a new `lookout_runner_terminal{cluster,reason}` gauge, and the
  process keeps watching every cluster that still works. If every
  cluster goes terminal the process exits non-zero rather than idle as
  a healthy-looking no-op. Every other exit stays retryable — a
  reviewer that could not be reached is "could not verify", not
  "denied" — and its backoff now doubles from 10s to a 5m ceiling,
  resetting once a runner has stayed up 2m.
- **Readiness does not fail on RBAC.** A degraded cluster is dropped
  from the readiness expectation instead of held against it: a sentinel
  watching 24 of 26 clusters is fit to serve those 24, and failing
  `/readyz` there would pull the working 24 out of the rollout to fix
  nothing. Total loss is the exception and is still `503`.
- A §7.4 clearance that carries no `StableSince` now resolves after the
  stability window instead of never (#397). The window is anchored when
  the predicate first reads clear, and re-read on every tick so that a
  `StableSince` jumping forward — a container that restarted between
  ticks and came back Ready — restarts it. But `stabilityStart`
  substitutes *now* for a zero `StableSince` ("the observer vouches for
  this instant only"), so a zero one read as a fresh forward jump every
  tick: the anchor was dragged along with the clock and the window never
  closed. That is the shape of every source-specific observer's
  `object_deleted` arm — a deleted object leaves no timestamp to vouch
  with — so *no* source-scoped incident could resolve as
  `object_deleted`: delete the failing workload and the incident stayed
  open, silently, with no outcome record and nothing logged. Only an
  observed `StableSince` restarts the window now. The pod and node
  observers were unaffected throughout (they carry the tombstone's
  `deletedAt`), which is why the closed loop looked healthy: the two
  observers that resolve most incidents are the two that fill the field
  in. Found from `examples/scenarios/config-storm`, where a stalled
  rollout on a deleted Deployment held a namespace-keyed storm open for
  its full 30m idle TTL and captured the next run's incidents.
- `lookout health` now files a missed CronJob run under `rollouts`
  rather than `crashloops` (#398). `deltaCategory` routed `workload.*`
  and `job.*` to `rollouts` but had no case for `cron.*`, so
  `cron.missed` fell through the default arm into the crash-loop
  category — and the defining property of that signal is that no Job
  and therefore no pod was ever created, so a reader sent to look at
  crash-looping pods finds nothing at all. A CronJob's two failure
  modes (a run that never started, a run that started and failed) now
  score the same category.

## [0.24.0] - 2026-09-10

This release is one program and its yield. `examples/uat` is the
read-path half of the e2e layer: `examples/e2e` asks whether breaking
a workload puts the right signal on the wire, and this asks whether
every command that *reads* a cluster returns correct, well-shaped
output. It enumerates its own subject matter from the command
registry, so all 34 read-path commands are covered by construction and
a newly registered one with no entry in the invocation table fails the
run. It replays each of them through a real MCP server and diffs the
result against the CLI byte for byte, since "tool results carry the
same payload the CLI prints" was a documented contract nothing
checked. And it ships ten fixtures, because a check that has only ever
been pointed at stock kind and always answered `findings=0` is not
tested — it has merely been started. Around six hundred assertions,
gated by tier, running on every push to main.

The rest of the release is what that program found, which is the point
of writing it and the reason the list below is long. Two of the
findings would have cost an operator real time. `lookout watch` asked
for a source whose grant was missing reported the error internally and
then blocked forever on the watchboard join: the process stayed up
with `/healthz` answering 200 while nothing at all was being watched,
and the diagnosis printed only once someone thought to kill it.
`lookout scan` against a cluster it could not reach — a typo'd
`--context` is enough — exited 0 with `scanned=0 findings=8`, so a
wrapper branching on the exit code of the documented "start here"
command saw success. Beside those: a `progress_deadline` warning that
fired on every scale of a settled Deployment, which means an HPA
raised a stalling-rollout alert several times an hour; a `--timeout`
that expired and blamed client-go's rate limiter instead of the flag
the caller set; an enrichment path that answered a Service incident
with 198 bytes of complaint about workload kinds, on the signal that
most needs a bundle; and a redaction heuristic that read the interior
hyphen of `edgy-absent-secret` as a credential flag and masked the
word after it, turning "not found" into its opposite across a name
shape Kubernetes uses constantly. None of them under-masked and none
of them were reachable by reading the code.

The last of them arrived after this section was written, which is the
best argument for the program there is. One CI run was slow enough
that the crash-loop fixture was six minutes old by the time the
assertions reached it, and eight checks failed at once: a container in
a *steady* crash loop turns out to be reported as two different
incidents, `pod.crashloop`/critical and `pod.restarts`/warning,
alternating every forty seconds or so with a sub-phase of the
kubelet's restart cycle — two §8 fingerprints, so dedup counted one
fault twice and a `triage status` record could go missing between two
reads a minute apart. The share of each cycle spent in the wrong one
grows with the backoff, so the longer a workload had been broken, the
likelier lookout was to call it a warning.

Independently of the UAT program, the frozen `k8s-event` payloads
learned where they came from. They had carried no cluster identity
since M0 — correct while a sentinel watched one cluster, wrong the
moment `--clusters` made one process watch a fleet, since a GKE
cluster name is unique only within a (project, location) pair and two
clusters called `prod` were indistinguishable on the wire. Location is
now two fields rather than one, because a regional cluster has a
region and no zone of its own and roughly half of any real fleet had
been reporting a region in a field named `zone`. No fingerprint moved.
And image-pull failures finally say *why*: the classifier had been
reading the registry's own error text, keeping its verdict and
throwing the words away, so a rate-limit 429 and a typo'd tag both
arrived as `Error: ImagePullBackOff`.

### Added

- `examples/uat`, the read-path half of the e2e layer. `examples/e2e`
  asks whether breaking a workload produces the right signal on the
  wire; this asks whether every command that reads a cluster returns
  correct, well-shaped output. It reuses the same cluster, demo app,
  context guard and binary resolution, needs no sentinel, and never
  touches the demo app — so it is safe to run at any point, including
  straight after a scenario. `UAT_TIER` (default `T0`) gates the cases that
  need more than a bare kind cluster, and a case above the running
  tier is reported as skipped rather than failed. Design, per-command
  matrix and tier definitions in `docs/testing/cli-uat.md`.
- The first UAT case is the cross-cutting contract, and it enumerates
  its own subject matter: it reads the command registry through
  `lookout mcp --list-tools` and asserts, for all 34 read-path
  commands, that a valid invocation exits 0, ends in a summary line,
  keeps stdout to payload only, parses as JSON under `--format=json`,
  and treats an unknown flag as a usage error. On top of that it
  checks the flags whose failure mode is silence rather than an
  error: a command that cannot read namespaced objects must *reject*
  `-A` instead of accepting and ignoring it, `--at` must be a usage
  error anywhere it cannot be answered from a store (and on the two
  graph-backed commands, a usage error without one, since reporting
  *now* is the one wrong answer a post-mortem must never give), and
  an impossible `--timeout` must expire cleanly rather than crash on
  the cancelled context. Enumerating from the registry means a newly
  registered command with no entry in the invocation table fails the
  run, so the coverage cannot rot as commands are added.
- MCP tool-vs-CLI parity, as the second UAT case. `lookout mcp` is a
  second way into every read-path command and the one an agent
  actually uses; its documented contract is that "tool results carry
  the same payload the CLI prints", and nothing checked it. The case
  starts a real server, replays the *same* invocations the contract
  case uses, and compares each tool result against the CLI's stdout
  byte for byte — driving both sides from one description of a valid
  call is what makes the comparison mean anything. Six fields are
  normalized first, all of them observations of something that moves
  on its own between two calls rather than values a command chooses:
  `elapsed=`, the `first_seen=`/`last_seen=` ends of the sliding log
  window, the `sample=` line drawn from it, the `window=` lookback
  `triage changes` anchors to now, and `age=`, which is now minus a
  creation or transition timestamp. Counters are deliberately not
  normalized, so a change in `count=` or `scanned=` still fails. The
  CLI-name-to-tool-name mapping is read from the registry rather than
  derived, because 20 of the 34 differ.
- The same case covers the MCP bind rules, which are a security
  property rather than a convenience — the whole surface reads the
  cluster. A non-loopback bind is refused; each opt-in flag on its own
  is still refused; and the one accepted off-host configuration
  answers 401 without the bearer token and with a wrong one, serves it
  with the right one, and records the call to its mandatory access log
  at mode 0600. `--profile` and `--tools` are checked to actually
  narrow the advertised surface, since every tool costs tokens and
  choice accuracy on every model call.
- UAT fixtures, for the five commands that have nothing to say about
  a healthy cluster. `triage logs`, `state edges`, `state webhooks`,
  `stab drift` and `stab drain` all return a perfectly well-formed
  `findings=0` against stock kind, and a check that only ever sees
  `findings=0` is not testing the check — it is testing that the
  binary starts. Five new `examples/scenarios/` directories
  (`chatty-logs`, `broken-edges`, `broken-webhook`, `config-drift`,
  `drain-blockers`) give each one something real to report, and
  `uat-cases/20-fixtures.sh` asserts the per-command contract against
  them: the missing ConfigMap *key* rather than the ConfigMap, the
  same dead webhook backend reported critical or warning on one
  `failurePolicy` field, a drifted image as critical and a drifted
  grace period as a warning, a bare pod and its emptyDir volumes as
  two findings rather than one, and `--cert-warn` narrowing in both
  directions. `net probe` is exercised the same way against a
  loopback listener, since a ClusterIP is not reachable from where
  the CLI runs and a cluster-side fixture would prove nothing.
- Each fixture carries a **negative control** — an object of the same
  shape that must *not* be reported — because a check that fires on
  everything is indistinguishable from one that fires correctly. Each
  also owns its own `lookout-uat-*` namespace and never puts anything
  in `lookout-demo`: revert becomes a single
  `kubectl delete namespace`, later cases never see leftovers, and a
  fixture is free to wedge a Deployment permanently (`broken-edges`
  does, by design) without poisoning the namespace the demo app and
  the failure scenarios share. The driver registers each fixture on a
  stack and reverts it in reverse order from its `EXIT` trap, so a
  failed assertion or a Ctrl-C still leaves the cluster as it found
  it.
- Root and infra UAT coverage (`uat-cases/30-root.sh`): what the
  binary does when it is handed nothing (usage on stderr, exit 2, an
  empty stdout for whoever captured it), a typo, or `--help`, and that
  the root's command list names every group the registry serves —
  enumerated from `mcp --list-tools`, so a group that becomes
  undiscoverable fails the run. `version` is checked for the two
  fields that tie a running binary to a tree, for `--version` and
  `-version` being byte-identical to the subcommand (#146), and for
  answering the same thing with no reachable cluster, which is when it
  is actually asked.
- The four claims `lookout watch` makes at startup, asserted against a
  real process: the `--sources=auto` probe (every one of the eleven
  portable sources must log enabled or disabled — a source that says
  nothing at all is off with no trace), the §11 loud skip (the missing
  Gateway API names the capability *and* the flag that would make it
  fatal, and the sentinel keeps running), the liveness/readiness split
  (`/healthz` is 200 while `/readyz` is still 503 naming what it waits
  on — collapsing the two costs a restart loop on a big cluster), the
  metrics listener on that same port, and `--dry-run`, which runs the
  whole pipeline with no `--daemon-url` at all and prints payloads to
  stdout while every diagnostic stays on stderr. The strict-§11
  fail-fast is asserted for its diagnosis; the *exit* is reported as a
  skip naming #364, and starts asserting itself the moment that
  process exits on its own.
- The top-level incident commands (`uat-cases/40-toplevel.sh`):
  `bundle` (all five sections in one call, `--max-templates` overflow
  accounted rather than silently dropped, `--depth` bounding the
  directed walk while laterals still surface at hop 2, and
  `--incident` taking the JSON inline and resolving a Pod up its owner
  chain), `health` (all ten categories answer; the degraded ones name
  objects inline; `--top` caps the names and not the totals; a
  cluster-scoped category under `--namespace` is `unavailable` **with
  a reason** rather than quietly healthy), `triage delta` (each class,
  `--only`, and the fact that a count threshold does not gate a
  sustained state), and `triage spec` (`--diff` failing honestly as
  declared-unimplemented; a missing object as a runtime error and a
  missing target as a usage error). Two workloads failing alike are
  asserted to share **one** `fingerprint=`: the §8 hash is over the
  incident class, not the object, which is what lets a fleet roll them
  up.
- Two more fixtures, for the two problems a shared cluster creates.
  `broken-workloads` is a namespace whose contents are known exactly —
  a crash loop, an unschedulable pod, and a healthy workload beside
  them — because `health` and `triage delta` otherwise report whatever
  the last scenario left behind, and an assertion then either fails on
  a clean cluster or passes for the wrong reason on a dirty one.
  `secret-workload` supplies the redaction contract with something to
  redact: one distinctive canary string consumed four ways (`envFrom`,
  `secretKeyRef`, a mount, and an `imagePullSecrets` dockerconfigjson),
  swept across every command's output at once. A grep for a canary is
  a complete answer in a way that looking for the word "REDACTED" is
  not — it cannot be satisfied by a command that prints nothing. Being
  healthy and alone in its namespace, it is also the healthy-path
  fixture: "reports nothing when nothing is wrong" is a claim in its
  own right.
- `examples/kind/up` now caps every kind node at 4 cpu / 8g at the
  docker layer (`LOOKOUT_KIND_NODE_CPUS`, `LOOKOUT_KIND_NODE_MEMORY`,
  either `none` to opt out), including on the reuse path, so re-running
  it retrofits an existing cluster. kind creates its nodes with no
  limit at all, so with two clusters up the only thing bounding a
  saturation fixture was the workstation. The cap is deliberately not a
  LimitRange: that would default-inject limits into `cpu-pressure`'s
  `nolimits` pod and invalidate the one case that exists to prove
  `triage top` counts an unlimited container instead of rating it.
- `triage events`' HPA-thrash detector gets a fixture (#176). The
  `hpa-thrash` scenario stands up two real HPAs and their Deployments
  and then writes the `SuccessfulRescale` history the detector actually
  reads — the HPA object keeps no replica history, so the sequence is
  recovered from event messages. Synthesizing it is what makes
  `replicas=3->1->3->1` and `flips=2` exact rather than approximate; a
  real oscillation would cost fifteen minutes of stabilization windows
  to arrive at a fuzzier claim. `ramp` scales three times in one
  direction beside it, as the negative control that separates
  *changing* from *oscillating*. The case also pins `--hpa-flips`,
  `--hpa-window` and `--since` as three independent ways to silence the
  finding, and the timeline dedup that collapses four rescale events on
  one HPA into a single row with `count=4`. It runs at **T0**, not T1
  as the tier table had it: the detector reads event messages, so it
  needs no metrics-server.
- `triage top` gets a UAT case (`uat-cases/50-t1.sh`, #176) against the
  `cpu-pressure` fixture, and it is the first case at **T1** — kind
  plus metrics-server. The whole case probes `metrics.k8s.io` itself
  and reports a named skip rather than a failure when nothing is
  answering, so a cluster without it cannot turn into a red run. The
  OOM asymmetry is asserted off the two *messages* rather than off two
  severities: both hogs are warnings, but the CPU one says warning is
  this dimension's point-in-time ceiling and the memory one says
  "critical from 95%". Driving the fixture into the critical band would
  mean aiming at a few megabytes of headroom on an incompressible
  resource, which is a flaky OOM scenario — and the `oom` scenario owns
  a real OOM kill already. Also covered: the limited-but-quiet control
  that must be named by nothing, `--top-warn` as a dial that moves the
  attention line and not the censuses, both censuses and the two
  `--show-*` listings behind them, `--all`'s below-threshold rows
  carrying no verdict, `--limit`, `-A`'s node rows measured against
  allocatable, and `--history` degrading to an explicit
  `cloud.unavailable` finding plus a summary marker instead of silence
  or an error.
- The post-mortem commands get a UAT case (`uat-cases/60-store.sh`,
  #177) — everything that needs a `--store`, which is everything that
  can answer about a cluster state that no longer exists. Every claim
  is a **pair**: what the store answers, and what the live cluster
  answers to the same question. A case that only proved `--at` returns
  rows would pass just as well if `--at` silently reported *now*, which
  is the one wrong answer a post-mortem tool must never give, so the
  new `store-postmortem` fixture manufactures an object that exists
  only inside the window — created and deleted by the inject — and
  every `--at` assertion has a live control that must fail to find what
  `--at` finds. Covered: `triage radius --at` reconstructing a deleted
  pod's edges where live exits 1 with *not found in the topology*;
  `--depth` bounding the up/down walk from a Pod (laterals reflect off
  downstream hits at hop+1 outside the bound, by design); the fidelity
  markers that separate the two modes — `source=history at=` vs
  `source=live`, `observed=unknown` on referenced-only kinds, no
  `ready=` in history; `triage changes --at` reporting all three
  relations from one query with a `fields="replicas=2→3"` delta and
  `origin=log`, against live's `source=live-approximation` rebuilt from
  Events; `triage status` written and read back by resource and by
  fingerprint, with a sibling on the *same* fingerprint proving the pin
  is the resource key; `health --store` turning that finding's critical
  into a warning while the untriaged sibling and the category rollup
  stay critical; `bundle --store`; and the guards, including `--at`
  before the store's first snapshot as a runtime error rather than a
  usage error or a silent answer about now.
- The fixture runs a **local** `lookout watch --dry-run --store=…`
  rather than extracting a store from the deployed sentinel. That is
  what demotes the post-mortem coverage from a tier of its own to plain
  **T0**: `--dry-run` waives the otherwise-required `--daemon-url` and
  the store hangs off `--store` rather than off the sink, so it needs
  nothing a bare kind cluster lacks — and unlike the deployed sentinel
  it is the binary under test. It is also the only UAT fixture that
  touches the demo app, scaling `lookout-demo/web` 2→3 inside the
  window and back on revert, which is why its case file is numbered
  last.
- Two known gaps are pinned by the new case as refutations naming their
  issues, so a fix breaks the assertion instead of going unnoticed:
  `triage changes --at` cannot report a deletion (#393), and
  `triage radius --at` silently drops the entire routing layer, because
  the graph feed watches pods, nodes and replicasets only (#396).
- The kind e2e workflow runs the UAT at **T1** after its scenarios, on
  both the post-merge smoke tier and the weekly full tier —
  `examples/kind/up` installs metrics-server, so that cluster can run
  `triage top` for real. It runs even when the scenarios failed: signal
  routing is the legitimately flaky part, the CLI output contract is
  not, and letting a scenario flake hide a contract regression would
  defeat the point of checking them separately.

### Changed

- The sentinel now watches each object type exactly once per cluster.
  One shared informer factory per cluster runner serves every typed
  informer — the sources, the graph feed, and the recovery pod
  clearance observer — where before it was built only under `--storm`
  and carried only four sources. A default deployment opened 18
  LIST+WATCH streams per cluster and held three separate pod caches,
  three event caches and two node caches; it now opens 13, one per
  distinct object type, which is the floor. Nothing about which
  signals fire changes: same informers, same handlers, fewer copies.
  Two consequences worth knowing. `--storm` no longer decides how many
  caches the process holds — with it off, sources used to fall back to
  a private factory each, so an unrelated correlation flag (and its
  RBAC probe) silently set the memory footprint. And the saving
  multiplies per runner in multi-cluster mode, where ten clusters held
  thirty pod caches and now hold ten. The `gateway` source keeps its
  own `dynamicinformer` factory: different client type, cannot merge.
  Every source keeps its private-factory fallback, so one used outside
  the sentinel is unaffected.

### Fixed

- A multi-cluster sentinel no longer strands a cloud client every time
  it restarts a cluster runner. `cloud.Provider` gained a `Close`, and
  `watch` defers it alongside the store's close. The provider is built
  per run and its clients are dialed lazily on first use, so a runner
  that touched Cloud Logging or Cloud Quotas before exiting left a live
  gRPC connection — and its goroutines — behind on every restart,
  unbounded. Only multi-cluster restarts a runner in place, so the
  single-cluster default was never affected: there the process exits
  and the OS reclaims. Off-cloud deployments are unaffected either way;
  `NoProvider.Close` has nothing to release. (#382)
- The frozen `k8s-event` / `k8s-event-followup` payloads now carry
  cluster identity — `project`, `region` and `zone` — which they had
  been excluded from since M0. That exclusion was correct while a
  sentinel watched one cluster, but a GKE cluster name is unique only
  within a (project, location) pair, so once `--clusters` made one
  process watch a fleet, two clusters called `prod` were
  indistinguishable on the wire and nothing downstream could build a
  context to reach either. Every field is omitempty, so a deployment
  that stamps no identity emits exactly the bytes it did before.
  `source`, `severity` and `fingerprint` stay off the frozen pair:
  those are our verdicts about a signal, not facts about where it
  happened. (#389)
- A cluster's **region and zone are now two fields, because they are
  two things.** A zonal cluster has both; a regional cluster has a
  region and no zone of its own, since its nodes are spread across the
  region's zones. `Payload` carried a single `zone` holding whichever
  one the provider reported as the cluster's *location*, so roughly
  half of any real fleet reported a region in a field named zone. The
  new `--region` flag sets it explicitly, and a compiled-in provider
  resolves both from its metadata; setting either `--region` or
  `--zone` stops metadata detection for both, so a half-flagged
  location cannot mix a flag's region with a metadata zone somewhere
  else. **No fingerprint moved**: the hash's location input is the
  failure domain — zone when set, else region — which is byte-for-byte
  the string the single old field held, for both cluster shapes.
  (#389)
- Image-pull failures now report *why*. The classifier read the cause
  out of kubelet's message, kept its verdict and threw the words away,
  so the payload a reader received said `Error: ImagePullBackOff` and
  explained nothing — a 429 from a registry rate limit and a typo'd
  tag looked identical, which is the exact distinction the classifier
  exists to draw. kubelet states the cause once and then emits three
  causeless follow-ons that all fold onto the same dedup key, so which
  one reaches the wire is a race the cause usually loses. The new
  `pull_cause` field carries the registry's own error text forward
  from the last cause-bearing event for the same object or registry
  host, on the memo's existing scopes and TTLs. It is omitted when
  `message` already states the cause, and it is recorded even for an
  error we cannot classify — a registry error with no matcher is
  precisely the text a reader most needs. Masked on the same §6.5
  terms as `message`, because it is message text. (#387)
- One unrelated log line no longer eats a Python traceback. The
  detector treated the first unindented line after the frames as the
  exception, whatever it said — but a pod's log is stdout and stderr
  already merged, and the runtime interleaves the two pipes with no
  ordering guarantee, so an application line landing inside a trace on
  the other pipe is ordinary rather than exotic. When it happened the
  damage was threefold: the trace was reported with that line as its
  exception, the line itself was swallowed so its own template came up
  one short, and every real frame after it was lost. The terminator is
  now shape-checked like the Go and Java ones already were — it has to
  look like `Name` or `pkg.Name: message` — and a line that fails the
  check ends the trace *and* goes back through the normal clustering
  path instead of disappearing. A chained exception still reads as one
  trace per traceback, unchanged. (#394)
- Client-go informer errors are no longer all attributed to the
  `k8s-events` source. The handler installed on `runtime.ErrorHandlers`
  is process-global and client-go passes it no informer identity, so
  every reflector failure in the binary — whichever source's watch
  raised it — was logged as `k8s-events: informer error: ...`. Under
  the shared factory most watches belong to no single source at all,
  which would have made the misattribution the common case. The line
  now names no source and logs the message client-go actually supplies.
  (#384)
- A source failing at runtime no longer risks wedging the runner. Every
  informer-backed source called `factory.Shutdown()` on the way out,
  including when the factory was the shared one it did not own —
  and `Shutdown` blocks until every handler goroutine exits, which for
  informers started under the runner's context (the graph feed's) meant
  blocking until a shutdown that the failing source was supposed to
  trigger. A source now shuts down only a factory it built itself; the
  shared one stops with the runner's context. Same shape as #364, on a
  path that fix did not cover.
- A crash loop is **one** incident again, not two alternating ones. The
  kubelet's restart cycle has two sub-phases: it publishes
  `state.terminated` right after the container dies and holds it for
  roughly the length of the previous backoff, and only then flips to
  `state.waiting{CrashLoopBackOff}` with the new one. The diagnosis
  keyed off the waiting reason alone, so the same unchanged crash loop
  read as `pod.crashloop`/critical for part of every cycle and fell
  through to `pod.restarts`/warning for the rest — and since the §8
  fingerprint hashes the reason, those are two incident *classes*:
  dedup saw two incidents for one fault, and a §9.4 `triage status`
  record pinned in one sub-phase went missing thirty seconds later.
  The share of each cycle spent terminated grows with the backoff, so
  the longer a workload stayed broken the likelier lookout was to call
  it a warning. A container that is down now with a failing exit and at
  least one restart behind it is reported as the crash loop it is, under
  the same reason on both paths. `--restarts` does not gate it — that
  threshold is for churn, and a crash loop is a sustained state, so
  neither sub-phase consults it. The exit-code guard keeps a
  container that exits 0 under `restartPolicy: Always` out of it, and
  `pod.restarts` keeps its real meaning — a container that is *up* now
  and got there the hard way. (#403)
- A critical signal on a Service now enriches to the workload behind
  it. `objectstate.endpoints_empty` carries `kind_of_object=Service`,
  and a Service owns nothing, so both enrichment resolve paths — which
  walk the owner chain — refused it: the bundle slot on the signal
  that most needs one held 198 bytes of the resolver's complaint about
  workload kinds. A Service goes sideways instead of up, to the
  workload its selector picks; when the backing workload is scaled to
  zero (which is the case that provokes the signal in the first place)
  the pod templates answer, since there are no pods left to match. Two
  workloads behind one selector is no answer rather than a guess, and
  is reported as such. Also `lookout bundle --incident` on a Service
  payload, which is the same resolver.
- Enrichment no longer spends the inject's budget describing its own
  resolver. A `node_notready`/`node_pressure`/`eviction_burst` signal
  targets a Node, which is not a workload and names none: with the
  topology graph on, that bundle now carries the radius — the pods on
  that node, which is what the incident is about — and reports spec,
  delta and edges as absent sections pointing at `lookout triage delta
  --only=nodes`, instead of an `unsupported workload kind "Node"`
  error trailer. Without the graph there is nothing to build at all,
  so the inject fires with no bundle rather than a 173-byte one about
  kinds; those are counted as `lookout_enrichments_total{outcome=
  "skipped"}`, apart from `failed`. A read that genuinely came back
  empty still reports honestly.
- A `--timeout` that expires now says so, whatever noticed it first.
  Which layer sees the deadline is a race the cluster's speed decides:
  on a slower apiserver client-go's rate limiter got there first and
  its phrasing reached the user unmodified — `client rate limiter Wait
  returned an error: rate: Wait(n=1) would exceed context deadline`,
  on 10 of 33 commands in one CI run and none of 33 locally. The exit
  code and the behaviour were already right; the message read like an
  internal defect and sent the caller after rate limits instead of the
  flag they set. The `timed out after <d>` wording is now the headline
  on both paths, with whatever the client said kept behind it as
  detail.
- …and it now says so on the path that actually occurs. The first fix
  keyed off `ctx.Err()`, which cannot see this case:
  `golang.org/x/time/rate` declines **predictively** — `Wait` hands
  `reserveN` a `waitLimit` of `deadline.Sub(now)` and returns the
  moment it calculates the delay will not fit, so the error arrives
  *before* the deadline does and `ctx.Err()` is still nil. It also
  wraps no sentinel, so `errors.Is` finds nothing either, and the raw
  client-go phrasing reached the user again — six UAT checks in every
  push-tier kind e2e run since, a different six each time. The test
  that was meant to cover this waited on `ctx.Done()` before returning
  the rate limiter's message, which put it through the `ctx.Err()`
  branch and never exercised the real ordering; both orderings are now
  covered separately.
- `lookout scan` no longer exits 0 against a cluster it could not
  reach. Per-check resilience is what scan is for and it stays — one
  check failing must not lose the other six — but the degenerate case
  is not a partial result: an unreachable cluster, or a `--context`
  that does not exist, produced seven `scan.check_failed` warnings and
  `scanned=0 findings=8` at exit 0. An agent had to read the message
  text to work out that none of those findings was about the cluster,
  and a wrapper branching on the exit code of the documented "start
  here" command saw success. When every check that ran failed and none
  of them read a single object, scan now exits 1 and names the cause
  once on stderr instead of repeating it per check. A capability
  degradation (`state wi` with no cloud provider) counts toward neither
  side, and a timeout still reports itself as `scan.incomplete`, which
  is the better diagnosis of the two.
- Scaling a settled Deployment no longer fires a spurious
  `objectstate.progress_deadline` warning. The signal is a leading
  indicator of a stalling rollout and clocks itself off the
  `Progressing` condition, which the deployment controller advances on
  rollout progress and not on a scale. `Spec.Replicas` moves before
  `Status` does, so for the second in the middle of any scale the
  workload read as an incomplete rollout whose clock had not been
  touched since the last real one — and the threshold is 7.5 minutes
  at the defaults, which every settled workload is past. A manual
  `kubectl scale`, a GitOps `replicas:` change and, most often, an HPA
  each produced a warning that a rollout was stalling when none was
  happening. The assessment now mirrors the deployment controller's own
  "there is only one active ReplicaSet, so do not estimate progress"
  predicate, which is the same reason it skips its own deadline check.
  A rollout that stalls after its pods appear still fires on its own
  fresh clock, and one whose new ReplicaSet never gets a pod still
  fires on the same timestamp the control plane will use.
- `lookout watch` now exits when a source it was explicitly asked for
  cannot run, instead of wedging with the reason unprinted. The
  fail-fast path is the strict posture a sentinel is supposed to have:
  a named source whose grant is missing must stop the process rather
  than leave it running blind. It reported the error internally and
  then blocked forever on the watchboard join — the join waited for a
  context cancellation that only ever arrived on the SIGTERM path, so
  the process stayed up with `/healthz` answering 200, `/readyz`
  blaming informer caches, and the actual diagnosis printed only once
  someone thought to kill it. A supervisor watching health endpoints
  saw a sentinel that was fine; nothing was being watched. The board
  now owns its own cancel scope and shutting it down is what the join
  does, so both paths behave identically, and the final flush that
  keeps buffered warnings from being dropped still runs on either one.
- `examples/uat`'s preflight no longer hangs for its full timeout when
  a demo Deployment is unavailable. It waited on
  `--for=condition=Available deploy --all`, which is sequential
  against a shared deadline: one Deployment that never arrives blocks
  the whole 180s and then every Deployment `kubectl` never reached is
  reported as timed out. A still-injected scenario legitimately leaves
  a demo Deployment down, so this contradicted the driver's own claim
  to be safe to run straight after one. It now waits only on the
  Deployments read back from `examples/workloads/`, and a degraded app
  is a warning rather than an abort — several commands have more to
  say about a broken cluster than a healthy one.
- A UAT fixture whose `inject` failed no longer reports a cascade of
  unrelated failures. `uat_fixture` is idempotent so that two cases can
  ask for the same fixture, but it cached the *attempt* rather than the
  verdict: the second caller was told the fixture was present and every
  assertion under it failed on its own terms, burying the one real
  error under half a dozen invented ones. Failures are now remembered
  separately from the revert stack — a half-applied fixture still needs
  reverting, and a second caller still needs to be told no.
- A UAT fixture re-injected straight after a revert no longer fails a
  step late with an error that says nothing about the cause. Revert
  deletes the namespace with `--wait=false`, which returns long before
  the namespace is gone; `kubectl apply` of a Namespace already
  Terminating then succeeds while every object created inside it is
  rejected. Fixtures now create their namespace through
  `fresh_namespace`, which waits out a Terminating predecessor — and
  only a Terminating one, so the ordinary re-inject does not pay a
  timeout.
- MCP parity no longer fails on a log window that is still filling
  (#367). The normalizer left counters alone on the stated grounds that
  a window is a fixed size, so `count=` reads the same twice — true
  only once it has saturated. On a six-minute-old CI cluster `web`'s
  readiness probe writes a `GET /` line every 5s, so the distilled
  template's `count=` (and the summary's `scanned=`, which counts log
  lines) moved between the CLI call and the tool call, and one parity
  check in 34 landed either side of one. Both are now normalized, but
  only where a window is behind them — `count=` on a line that also
  carries `first_seen=`, `scanned=` when the payload contains such a
  line — so `findings=` and a windowless `count=` stay compared. A
  mismatch now also re-runs the CLI first: if it cannot reproduce
  itself the comparison was void, and that is a skip naming the drift
  rather than a failure blaming the tool.
- A failing UAT check shows all of its evidence. `uat_bad` capped each
  evidence *argument* at 300 characters, and a diff is passed as one
  multi-line argument — so the cap fell mid-diff and #367's failure
  named a difference while showing only the left-hand side of it. The
  cap is now per line.
- An object name whose interior hyphen precedes a credential word no
  longer redacts the next word of the message (#357). The
  credential-flag heuristic matched `--?` anywhere, so inside the
  ordinary name `edgy-absent-secret` it read `-absent-secret` as a
  flag and masked what followed: `state edges` reported
  `secret edgy-absent-secret [REDACTED] found`, which reads as the
  opposite of the `not found` it meant. The flag's dash must now
  start a word. Kubernetes names end in `-secret`, `-token` and
  `-key` constantly, so this corrupted diagnostics broadly; it never
  under-masked, so nothing leaked.
- `drift.manual_edit`'s description named the wrong field classes
  (#359). It promised `critical` for a hand-edited `resources` block,
  which has always been a `warning`, and never mentioned `env`, which
  has always been `critical`. Behaviour is unchanged — image, replicas
  and env are the escalating classes — but the sentence appeared in
  four generated reference pages and both skill references, so the
  regenerated docs are part of the fix.
- `examples/kind/up` passes `--name` to `kind create cluster`, so
  `LOOKOUT_EXAMPLES_CLUSTER` selects a cluster instead of silently
  creating a second one. The name in `cluster.yaml` won every time,
  and the reuse check above it — which does read the variable — then
  never matched.

## [0.23.0] - 2026-08-31

A short release, and everything in it is the same kind of finding: a
path a caller actually takes that nobody had walked end to end. None
of it came from reading the code. Two items came from the scale tier
`examples/kwok/` added last release, two from an agent eval's
transcript, and two from pasting a command's own output back into the
command it tells you to paste it into.

The pair that matters most is `lookout scan` and the Service it could
not see. A selector one label value off black-holes traffic while
every Deployment behind it reports Available, and `scan`'s drill-down
only explained workloads stage 1 had already flagged — so a namespace
with three services routing nowhere read as clean, and the fault was
reachable only by knowing to ask about it, which is the one thing
`scan` exists so you don't have to. Underneath it sat a second bug of
the same provenance: the rule deciding which workload a zero-selecting
Service was *meant* for compared the selector's label keys and never
their values, so one broken Service was reported against every sound
workload in the namespace. Both were invisible to every fixture in the
tree, because a fixture with one workload per namespace cannot tell a
detector that reports the right thing from one that reports
everything. `state edges` closes the same gap from the other side: it
takes `--workload=Service/<namespace>/<name>` now, which is the
direction the evidence arrives from, and names the workload the
selector was probably meant for rather than making you already know
it.

The rest is smaller and equally literal. `findings diff` printed
`subject_key=[REDACTED]` — the sanitizer read a key named `subject_key`
as credential-shaped — but only when an object's name contained a
digit, which is why no fixture ever caught the one field the command
tells you to paste into `findings ack`. On its documented
`health | findings diff` pipeline it also stored every scorecard row
under the same empty subject, where they collided into a single row
that referred to nothing and came back `ongoing` forever. And an agent
eval measured 28 of 115 MCP calls rejected on an argument *name*,
recovered by guessing: `target` is accepted as `workload` everywhere
now, and every other wrong guess gets told the name it meant.

### Added

- `lookout state edges` can be entered from a Service:
  `--workload=Service/<namespace>/<name>`. That is the direction the
  evidence arrives from — something reports a service with no ready
  endpoints, and the next question is why — but the command used to
  demand the workload *behind* the Service, which in the
  selector-mismatch case is exactly what does not exist by selector.
  A Service entry reports that Service's own edges: its selector, its
  EndpointSlices, the Ingresses whose backend it is, and their
  certificates. When the selector selects nothing it also names the
  workload in that namespace whose pod labels best fit it — the one it
  was probably meant for — as `likely_workload=`, and says nothing
  when two workloads fit equally well.
  ([#233](https://github.com/go-steer/k8s-lookout/issues/233))

### Changed

- The MCP surface accepts `target` wherever it accepts `workload`, and
  its unknown-argument error now names the parameter the caller
  probably meant. `target` is the real property on the three tools
  that take a positional and clients generalize it to the other
  twenty; in a 10-fixture agent eval, 28 of 115 calls were rejected on
  an argument name and the recovery behaviour was a retry ladder —
  `{"request": …}`, `{"target": …}`, `{}`, `{"workload": …}` until one
  stuck. The rejection reads
  `unknown argument "form" for tool k8s_triage_demo; did you mean
  "format"? (accepts: …)` now, which recovers every wrong guess and
  not only that one. Only the canonical names are advertised in the
  tool schemas, so the vocabulary a client learns is unchanged.
  ([#232](https://github.com/go-steer/k8s-lookout/issues/232))

### Fixed

- `lookout scan` now finds faults that live on an edge rather than on a
  workload. Its drill-down explained workloads stage 1 had already
  flagged, so a Service whose selector is one label value off — traffic
  black-holing while every Deployment reports Available — was
  structurally unreachable: `drilldown=0`, and a namespace with three
  services routing nowhere read as clean. It surfaced under
  `--include=all`, but only because posture warnings made every
  workload a drill-down candidate, so *fixing* the posture hid the
  incident. Stage 2 now ends with a target-free sweep over every
  Service and Ingress in scope — a selector that selects nothing, an
  Ingress backend or class that resolves to nothing, a certificate
  expiring — and runs even when stage 1 found nothing. It costs no
  extra API calls: the sweep reads the objects the one List pass
  already returned. `--max-drilldown=0` still disables stage 2 whole.
  ([#331](https://github.com/go-steer/k8s-lookout/issues/331))
- `edge.selector_empty` no longer blames the wrong workload. Deciding
  which workload a zero-selecting Service was *meant* for compared the
  selector's label keys against the workload's pod labels and never
  looked at the values, so in any namespace following one label
  convention — `app`, `app.kubernetes.io/name` — a single broken
  Service was reported against every sound workload in the namespace
  with each one's name stamped in `workload=`. Values are compared now,
  a renamed value counts for less than an exact one, and only the best
  match in the namespace claims the Service. The message names the
  disagreement instead of the agreement: "the workload's pods carry
  `app=api`" rather than the true-but-useless "the pods carry the same
  label keys", and the value is repeated in a `pod_labels` field. A
  Service nobody can be shown to own is still reported — unattributed,
  by the `scan` sweep above. Every fixture in the tree had one workload
  per namespace, where the broken rule and a correct one are the same
  test; the unit tests now grow a second workload.
  ([#332](https://github.com/go-steer/k8s-lookout/issues/332))
- `lookout findings diff` no longer prints `subject_key=[REDACTED]`.
  The sanitizer masks a detail whose key names a credential and whose
  value looks like key material, and a subject key is both by
  accident: `subject_key` splits to the words `{subject, key}`, and
  `demo/shop/Pod/api-1/ImagePullBackOff` is long, slash-separated and
  mixes case with digits. So the one field the command tells you to
  paste into `lookout findings ack --subject=…` was redacted — but
  only when some object's name happened to contain a digit, which is
  why it survived the fixtures. `subject_key` and `triage status`'s
  `resource_key`, both composed by lookout out of object identity, are
  exempt from the key-anchored rule now; the value-shape heuristics
  still run over them.
  ([#246](https://github.com/go-steer/k8s-lookout/issues/246))
- `lookout findings diff` no longer stores a subject for report
  records that name no object. The pipeline the command documents is
  `lookout health | lookout findings diff`, and `health` ends with one
  `health.category` scorecard row per category — rows with no
  namespace, kind, or name, which every one of them turned into the
  same subject key `<cluster>////`. They collided into a single stored
  row that referred to nothing and reappeared as `ongoing` in every
  later digest. The same was true of `scan.check_skipped`,
  `scan.check_failed`, `scan.incomplete` and the `*.unavailable`
  notices: a diff is over subjects, and narration is not a subject.
  Those records are skipped now and counted in the summary line as
  `skipped_no_subject=<n>`, present only when non-zero. Nothing that
  names an object is affected. Empty-key rows left in a store by an
  earlier version report `resolved` once on the next run and are then
  gone. ([#247](https://github.com/go-steer/k8s-lookout/issues/247))
- The release workflow now signs the Helm chart it publishes. `cosign`
  reads `~/.docker/config.json` and the `publish-chart` job only ran
  `helm registry login`, which writes helm's own registry config — so
  the chart pushed cleanly and then `cosign sign` failed UNAUTHORIZED
  pushing the signature. v0.22.0 is the first release to publish a
  chart and so the first to run this job for real; its chart went out
  unsigned and has been re-signed. The job also read `github.ref_name`
  directly, which meant the `workflow_dispatch` republish path the
  workflow documents never actually worked for it; it now resolves the
  tag the same way `build-binaries` does, and a new `chart_only` input
  repairs the chart of an already published release without rebuilding
  images and moving their digests.

## [0.22.0] - 2026-08-31

This release answers a question the tool could not previously be
asked: "something is wrong with this cluster — what?" Thirty-odd
commands each answered a specific question well, and every one of
them assumed you already knew which question to ask. `lookout scan`
takes no arguments, runs every target-free incident check into one
envelope, then drills into the dependency edges of whatever it
flagged. It composes the command **registry** rather than a
hand-written list, so a check added after it was written cannot
silently fall out of it — a contract test makes adding one without
deciding whether a bare scan should run it fail CI.

`scan` came out of `docs/assessments/`, a head-to-head assessment
against k8sgpt that is now in the tree along with the response to it.
Most of the rest of this release is the same document's other
conclusions, shipped: the coverage gaps it named (`state gateway` for
the Gateway API path end to end, `state storage` for why a PVC is
still Pending, three more reference classes in `state edges`,
`workload.replicafailure`, CronJobs left suspended long enough to
have skipped runs), the discoverability gaps (a **What lookout
detects** section on the docs site, one coverage page per mode, a
machine-readable kind declaration behind them so the pages cannot
drift from the code), and the adoption gaps (`--kubeconfig` and
`--context` everywhere, MCP tool profiles, a Helm chart published as
a signed OCI artifact, an SBOM attestation, the governance files a
repository needs before anyone outside it can join, and
`docs/adding-a-check.md` for what to do once they have).

A second thread runs alongside that one. `examples/kwok/` grows the
end-to-end layer a scale tier. The existing scenarios run on two
workers and about ten pods, which is the right size for asserting
*what* lookout reports and no size at all for asserting what it costs
or how it correlates. A fake node costs one etcd object, so a laptop
holds three hundred, and because kwok simulates only the kubelet,
every controller decision underneath — scheduling, ReplicaSet
progress, EndpointSlices, node lifecycle — stays the real code path.
At 303 nodes, 1615 pods and 400 workloads nothing fell over, and every
target-free read command cleared the 10s default it documents by two
orders of magnitude. The tier earned its keep on the claims two
workers cannot express: thirty nodes losing their kubelet in the same
second opened thirty sessions where an operator sees one event, which
is the storm-correlation work below, and the payloads that fix
produced turned out to be the ones that outgrow the inject ceiling,
which is the tail of the Fixed section.

The Fixed section is longer than usual, and most of it is one kind of
bug: something reporting what it had not actually established. The
hand-written coverage map named 32 signal kinds against a ledger of
48 and omitted three sources the shipped deployment auto-enables; the
sentinel replayed the whole Event backlog as fresh findings on every
restart; `stab drift` invented drift on clusters running no GitOps
controller at all; `/readyz` reported a lifecycle phase in the field
meant for a cluster name. The last two were found by running the
thing against a live kind cluster and reading the output, which no
amount of unit testing had done. The three ceiling bugs at the
end have the same provenance one tier up: a fit guard that was correct
for every payload that existed when it landed, finally measured
against payloads that did not.

### Added

- New command `scan` (MCP `k8s_scan`): the zero-argument entry point.
  "Something is wrong with this cluster" is the question people and
  agents actually arrive with, and until now answering it required
  already knowing which of thirty-odd commands to reach for. `lookout
  scan` needs nothing but a kubeconfig.

  Stage 1 runs every target-free incident check — `triage delta`,
  `state webhooks`, `state volumes`, `state storage`, `state gateway`,
  `state wi`, `stab drift` — into one stream under one envelope, each
  finding stamped `check=<command>`, which is also the command to run
  for the detail behind it. Stage 2 then drills into the dependency
  edges of every workload stage 1 flagged at warning or above: one
  cluster List pass and N in-memory `state edges` evaluations, with
  each finding rolled up to its outermost controller so twenty
  crashlooping pods of one Deployment are one drill-down, not twenty.
  `--max-drilldown` bounds it (default 20) and reports what it
  dropped. The output is the standard §4.2 envelope, so `lookout scan
  | lookout findings diff --store=...` works with no glue.

  `scan` reports **incidents** — things that are broken now and that
  clear themselves when fixed. The posture groups are one flag away
  (`--include=audit`, `cloud`, `perf`, or `all`) and the groups left
  out are named in the summary's `skipped=` note so they stay
  discoverable while off. They are off by default because posture
  findings never self-clear: defaulting them on would both flood a
  healthy cluster's first run and swamp the `findings diff` transition
  stream with a flat backlog.

  A scan that could not run something says so rather than reporting a
  clean bill of health it did not earn: a check that declines the
  invocation becomes an info `scan.check_skipped`, one that errors
  becomes a warning `scan.check_failed` without voiding the other
  twelve's findings, a timeout emits `scan.incomplete` naming the
  checks left unrun, and stages that degraded (no cloud provider, no
  Gateway API) are rolled up into the `unavailable=` summary note.

  Unlike `bundle` and `health`, which compose a hand-written list of
  Go calls and have therefore never picked up a check added after they
  were written, `scan` composes the command **registry**. A contract
  test requires every visible command to be either in scan's default
  set or in its exclusion table with a stated reason, so adding a
  check without deciding whether a bare scan should run it fails CI.

- New command `state gateway` (MCP `k8s_gateway_routes`): the Gateway
  API path end to end — GatewayClass → Gateway → listener → HTTPRoute
  → Service — reporting every hop that is rejected, unprogrammed, or
  points at something that is not there. The sentinel has watched
  `gateways` and `httproutes` since v0.16.0; there was no way to ask
  the same question from the CLI or from an agent.

  Nine claims: a Gateway naming a GatewayClass that does not exist or
  whose controller rejected it, a Gateway its controller refused or
  accepted-but-never-programmed, a single unusable listener on an
  otherwise working Gateway, an HTTPRoute attached to an absent
  Gateway or refused by a present one, and backendRefs naming a
  Service that does not exist or a port it does not expose.

  Where the Gateway API defines a status condition, that condition is
  the answer — route attachment is read from what the controller wrote
  per parent rather than by re-implementing `AllowedRoutes` matching
  in this process. The backendRef checks are the exception and are
  recomputed, because "a reference did not resolve" is not an answer
  without "which Service, and which port".

- New package `pkg/checks/crd`: the read path's shared seam for
  detectors over API groups that may or may not be installed.
  Discovery decides, so `state gateway` auto-enables where the CRDs
  are present; a cluster without them gets one explicit
  `crd.unavailable` info finding, an `unavailable=` summary note, and
  exit 0 with `scanned=0` — the same degradation shape `cloud.*`
  already uses for an unavailable provider capability, rather than a
  clean bill of health it did not earn. A partially served group
  reports what it could not read as `not_served=`.

  Objects are read dynamically as unstructured: taking a build-time
  dependency on the Gateway API, OLM, KEDA and Kyverno Go modules to
  read a handful of status conditions is not a trade worth making.
  Optional CRD reads deliberately stay out of
  `state.LoadClusterListRequirements()` and therefore out of the
  shipped watcher ClusterRole — a CRD detector does its own List pass,
  so an optional read never becomes an unconditional grant.

- New command `state storage` (MCP `k8s_storage_binding`): why a
  PersistentVolumeClaim will never bind. `state volumes` answers "the
  volume bound, so why won't it attach"; this answers "why is the
  claim still Pending" — a StorageClass that does not exist, no class
  named and no cluster default, a static-only class with nothing
  pre-provisioned — plus the two states behind those: more than one
  StorageClass annotated as the default, and volumes stranded in
  `Released` or `Failed`.

  Every claim rule is gated on evidence rather than shape, so the
  normal ways a Pending claim is healthy stay silent:
  `WaitForFirstConsumer`, an explicit `storageClassName: ""`, and a
  matching volume already sitting Available.

- `state edges` verifies three more references, all of which fail
  silently today:
  - **imagePullSecrets.** `triage delta` reports `pod.imagepull` — the
    symptom. This names the cause: the Secret does not exist, or
    exists and is not a registry credential type the kubelet will use.
    Both the pod spec's and the ServiceAccount's are checked, and the
    ServiceAccount's are the trap — the kubelet merges them in at pull
    time, so they appear nowhere in `kubectl get pod -o yaml`.
  - **StatefulSet governing Service and volumeClaimTemplate class.** A
    `serviceName` that resolves to nothing means the per-pod DNS names
    never resolve, which is the entire reason to run a StatefulSet. A
    `volumeClaimTemplates` entry naming a StorageClass that no longer
    exists leaves replica 0 healthy and every replica after it Pending
    forever.
  - **IngressClass.** An Ingress naming a class that does not exist,
    or naming none where nothing declares itself the cluster default,
    is accepted by the API server and then served by nothing, with no
    event and no condition to find. The second case is a warning, not
    a critical: a controller may still claim an unclassed Ingress by
    convention, as GKE's does.

  `state.LoadCluster` now also lists `ingressclasses` and
  `storageclasses` — both cluster-scoped, name-only reads — and
  `deploy/12-clusterrole-watcher.yaml` grants them.

- `triage delta` reports `workload.replicafailure`: a Deployment whose
  pods were never created at all, because a ResourceQuota denied them,
  PodSecurity admission rejected them, or the ServiceAccount they name
  does not exist. This is the one abnormality with no pod to find, so
  every pod-level check was silent on it and the scan showed
  `desired=3 ready=0` with no explanation anywhere. The finding
  carries the admission error verbatim, which is the whole answer.

- Every read-path command now declares the finding kinds it can emit,
  and the severities it carries each one at. Until now the `kind=`
  field was the most load-bearing string in the output and the only
  one with no contract behind it: `Finding.validate` asked that it be
  non-empty and nothing more, so the vocabulary lived in whichever
  emit site happened to write it and appeared in no help text, no
  schema, and no page. A new `Kinds` ledger on `checks.Command` sits
  beside the `Output` glossary that has always worked this way, and
  the [Finding kinds](https://k8s-lookout.dev/reference/finding-kinds/)
  page renders the whole vocabulary — kind, severities, the one-line
  claim, and which commands emit it — from those declarations. Each
  command's own reference page and skill stub gained the same table
  for its slice of it.

  Two tests hold the ledger to the code. `checktest.Verify` rejects a
  finding whose kind is undeclared, or whose severity the declaration
  does not list, so every test run checks the emitters it exercises; a
  source sweep over `pkg/checks/**` then resolves the kind at every
  emit site — through constants, struct fields, and helper returns —
  so a branch no fixture reaches cannot slip through either. The
  ledger caught four real drifts while it was being filled: `state
  storage` never declared `storage.pv_failed` or `storage.pv_released`
  at all, `pod.pending` and `health.category` were emitted at
  severities above the ones documented, and `cloud.unavailable` was
  described two different ways by two commands.

- A contributor onramp: `docs/adding-a-check.md`, a matching page on
  the docs site, and `dev/tools/new-check`. There was no document
  saying how to add a read-path command, and behind the missing
  document sat mechanical friction that was accidental rather than
  contractual.

  The doc walks `audit netpol` end to end — the rationale comment, the
  kind and reason constants, the output glossary, the usage-vs-runtime
  exit split, the shape of `Run`, and the five kinds of test a check's
  suite carries — and then lists the nine touchpoints, marking which
  are generated and which are decisions.

  `dev/tools/new-check --group=<g> --check=<c> --summary=...` writes
  the command, its suite and its first golden, registers it, and runs
  the generated golden test so the scaffold is proven to compile
  before it is handed over. It reads the target group's `Deps` first,
  so a group with a Kubernetes client gets the client guard and a
  fake-clientset fixture and a group with only a clock gets neither, and
  it refuses a group that does not exist rather than inventing one — a
  group is a claim about a class of question, which is not a template
  decision. What it deliberately does not generate, it prints as a
  checklist naming the test that fails until each item is answered:
  the claim, scan membership, RBAC, and skills.

  Goldens also now have one update mechanism instead of two.
  `checktest.Golden(t, path, got)` replaces the per-package copies
  across fourteen packages — four of which had drifted onto a
  `-update` flag, so "how do I refresh this golden" had two answers
  depending on which file you were in. `UPDATE_GOLDEN=1 go test ./...`
  is now the only one, and a failure prints an aligned line diff
  rather than two blobs. `pkg/emit` keeps a local copy with a comment
  saying why: `checktest` is built on it, so it cannot import it.

- `--kubeconfig` and `--context` on every read-path command, CLI and
  MCP alike (#283). Until now the only way to point lookout at a
  different cluster was to mutate the shared kubeconfig's
  current-context — a process-outliving side effect that two
  concurrent invocations against two clusters cannot both win. Both
  flags are per-invocation and nothing is written back, so a fleet
  loop can run one process per cluster in parallel.

  An invocation that named a context stamps `context=<name>` on its
  summary line, whether or not the check ended up building a client,
  which is what makes several clusters' output mergeable after the
  fact. The note is Writer-owned: no check can set or contradict it.

  `--context` against in-cluster credentials is refused rather than
  ignored. There is no kubeconfig to select from inside a pod, and a
  run that silently read a different cluster than the one it was told
  to is worse than a run that stops.

  Mechanically, the selection rides the invocation's
  `context.Context` (`pkg/kube/selection.go`) rather than fourteen
  `Deps.client(ctx)` signatures: those accessors already take a
  context and take nothing else, and the alternative — a
  package-level default — would reintroduce the very race the flags
  exist to remove.

- MCP tool profiles: `lookout mcp --profile=triage`, `--tools=<sel>`,
  and `--list-tools` (#280). Every advertised tool is paid for on every
  model call whether or not it is ever invoked — the full surface is
  139,267 bytes of JSON schema across 34 tools, roughly 35k tokens per
  turn — and the cost is not only tokens: an agent choosing among
  thirty similar-sounding tools chooses worse than one choosing among
  seven. `--profile=triage` advertises 7 tools and 48,327 bytes;
  `--profile=audit`, 7 tools and 38,804. The default is unchanged, so
  the saving is opt-in and nothing quietly disappears.

  `--profile` and `--tools` are one left-to-right selection, profile
  first, in the `all,-x` syntax `bundle --lists` already establishes:
  `all`/`full` adds every tool, a profile name adds its members, a tool
  name adds one, a `-` prefix removes. A selection resolving to zero
  tools is a usage error — an MCP client handed an empty tool list has
  no way to say so, it simply behaves as though lookout is not
  installed.

  Membership is an `MCPProfiles` field on `checks.Command`, declared
  with the command beside its flags and output glossary rather than in
  a second registry that would be a list to forget. It flows into the
  generated reference pages for free, and `--list-tools` prints the
  per-tool schema cost so the number the flags exist to move is
  measurable rather than asserted.

- `lookout mcp --access-log=<path>`: one logfmt line per tool call
  (#281). The MCP server used to log nothing at all — a full demo run
  left two zero-byte log files — so when an agent's tool call
  misbehaved there was no record it had happened, and debugging one
  meant adding print statements to the server. A line is
  `ts=<rfc3339> tool=<name> exit=<code> dur=<d> bytes=<n>`, including
  for the calls the schema layer rejects before the command ever runs,
  which are exactly the ones worth noticing. The file is appended, not
  truncated, so a supervisor restart does not erase the evidence from
  the run that caused it, and it is created mode 0600 because the tool
  names alone say which clusters an operator has been reading. An
  unusable path fails at startup rather than serving without a log.

  Deliberately not the arguments and not the response body: the §6.5
  sanitizer guarantees no secret value reaches an output surface, and a
  log that copied payloads would be a second place that guarantee has
  to hold. Tool, outcome, and size answer the operational questions
  without becoming a second data path to audit.

- `lookout mcp` can now serve off-host, behind three flags that must
  all be present: `--allow-non-loopback`, `--auth-token-file=<path>`,
  and `--access-log=<path>` (#282). The loopback-only refusal was
  right, and stays the default, but it blocked the one deployment shape
  people actually want — the MCP server on one host and the agent
  somewhere else — and there was no way to say "yes, on purpose".

  Three flags rather than one because each guards a different mistake:
  a token supplied for a localhost bind must not silently change which
  interface gets opened, a bind flag must not open an unauthenticated
  cluster-read API, and a remotely reachable read API with no record of
  who called what is not shippable. Each missing flag gets its own
  refusal naming itself. The policy is re-checked inside `Serve`
  immediately before the socket exists, not only at the flag layer.

  Authentication is a single shared bearer token, held and compared as
  a SHA-256 digest in constant time — fixed-width, so neither the value
  nor its length leaks through timing. Anything else gets a bare 401
  that says nothing about what is behind it. The token file may have a
  trailing newline, must be one line, and must be at least 16
  characters; its permissions are deliberately not checked, because the
  obvious way to supply it in-cluster is a Secret volume and those
  mount 0644. An HTTP bind now announces itself on stderr, and the
  off-host banner says `REACHABLE OFF-HOST` in as many words.

  Not included, on purpose: authorization (every caller presenting the
  token gets the full advertised surface — narrow it with `--profile`)
  and mTLS (the right answer for a production deployment, and a much
  larger piece of work than the thing that unblocks the deployment).

- `lookout_findings_total{kind,severity,cluster}` — the sentinel's
  first metric about what it *found* rather than how it is running.
  The other thirty-nine collectors measure the machine (informer lag,
  queue depth, dispatch latency, store size), so "critical findings
  are rising in this cluster" was not answerable from `/metrics` at
  all.

  Counted once per distinct finding, when a fresh dedup window opens
  and before any routing branch: a stored-only info signal, a
  watchboard-batched warning, and a critical that opens its own
  session all count the same. That is the difference from
  `lookout_events_injected_total`, which measures delivery — a
  downgraded finding is still a finding.
  `rate(lookout_findings_total{severity="critical"}[1h])` is the
  cluster-health trend line.

  Namespace is deliberately **not** a label: `kind` is bounded and
  `severity` is three values, but namespace is unbounded and is where
  a findings metric turns into an outage of the monitoring stack it
  feeds. Use `--store` or the read path for per-namespace questions.

- Something to scrape. `deploy/` shipped no Service at all — the
  NetworkPolicy in `deploy/16` admitted a same-namespace scraper on
  `:9090` and assumed it would reach the pod IP directly, which works
  for a hand-rolled scrape config and for nothing else. New
  `deploy/17-service-watcher.yaml` publishes a ClusterIP Service
  (`lookout-watch-metrics`), and `deploy/prometheus-operator/` carries
  a ServiceMonitor as a separate `kubectl apply -k` target, because
  `ServiceMonitor` is a CRD and the base bundle must still apply
  cleanly on a cluster without prometheus-operator.

- Published images now carry an SPDX SBOM attestation, signed keyless
  with the same Fulcio identity as the image signature — so "who built
  this" and "what is in it" verify through one flow and one trust
  root:

  ```sh
  cosign verify-attestation ghcr.io/go-steer/lookout:vX.Y.Z \
    --type spdxjson \
    --certificate-identity-regexp '^https://github.com/go-steer/k8s-lookout' \
    --certificate-oidc-issuer https://token.actions.githubusercontent.com
  ```

  One attestation per platform, both flavors. A multi-arch index
  scanned without a platform silently describes whichever child
  matched the scanner's own host, so an index-level SBOM would be
  wrong for half its users; the release job verifies that exactly two
  attestations come back before it declares the release good. Doing
  both flavors makes the GCP-free guarantee externally checkable for
  the first time: the default image's SBOM contains no cloud SDK, and
  the `-gke` image's does.

- The governance files a repository needs before anyone outside it can
  participate: `CONTRIBUTING.md`, `SECURITY.md`, `CODE_OF_CONDUCT.md`,
  `ROADMAP.md`, `.github/CODEOWNERS`, issue and PR templates,
  `dependabot.yml`, and `settings.yml`. `.github/` held nothing but
  `workflows/` before this, which reads as "not open to contribution"
  whether or not that is true.

  Three of them carry more than boilerplate. `SECURITY.md` names a
  private reporting channel — necessary rather than decorative for a
  tool that reads Secrets and whose sanitizer is a security boundary
  — and says which classes we treat as vulnerabilities, including the
  soft one: a way to make a check report a clean bill of health it did
  not earn. `CONTRIBUTING.md` writes down the two decisions that most
  often look like omissions in review: exemptions are file-only
  (annotations would let the team requesting an exemption grant it to
  itself, and label selectors cannot be evaluated by `findings diff`,
  which re-reads a piped report with no cluster to query), and
  dependencies are minimized as a maintained property. `dependabot.yml`
  is configured monthly and grouped, for security updates rather than
  for staying on latest, on the grounds that a steady drip of version
  bumps trains reviewers to merge dependency changes without reading
  them.

- A Helm chart, published as a signed OCI artifact alongside the
  images:

  ```sh
  helm install lookout-watch oci://ghcr.io/go-steer/charts/lookout \
    --version 0.22.0 --namespace agent-triage --create-namespace
  ```

  It is a parameterization of `deploy/*.yaml`, not a second
  description of the deployment, and CI keeps it that way: the new
  `manifests` job renders both and diffs them, so `helm template
  lookout-watch deploy/chart -n agent-triage` must equal `kustomize
  build deploy/` resource for resource and field for field, modulo the
  three provenance labels Helm stamps on everything. Two hand-written
  copies of one deployment diverge — that is a certainty, not a risk —
  and the failure mode is silent, a chart still deploying last
  quarter's RBAC while every test in the tree stays green against the
  manifest the chart user never gets. `dev/tools/verify-helm-parity`
  runs the same check locally.

  What the chart adds over `kubectl apply -k` is toggles the raw
  bundle cannot express: RBAC tiers (`rbac.create`, `rbac.capacity`),
  a PVC for the occurrence store (`persistence.enabled`), the
  prometheus-operator ServiceMonitor as a flag rather than a second
  `-k` target, the `-gke` image flavor, and extra NetworkPolicy peers
  for an off-namespace scraper. Two things it deliberately does not
  do: create the daemon-token Secret (Helm stores the rendered release
  manifest in a Secret of its own, so a token passed as a value is
  readable by anyone who can read the release) and let you override
  sentinel flags one at a time (`args` is a list you replace
  wholesale, because the flags interact and a per-flag override would
  happily render a combination nobody has run).

  The chart version tracks the release with the `v` dropped — chart
  `0.22.0` deploys `v0.22.0` — so there is no compatibility matrix to
  maintain or to get wrong.

- `docs/assessments/` — the k8sgpt competitive assessment that drove
  most of this release, and
  [the response](docs/assessments/2026-08-18-response.md) that closes
  it: what we accepted and shipped, what we deferred and where it is
  tracked, what we rejected and why, and the claims from our own
  drafts that did not survive re-checking. It carries a coverage
  ledger against all 36 k8sgpt analyzers at a pinned SHA, so the
  breadth claim is auditable rather than asserted.

- A note on
  [Signals & fingerprints](https://go-steer.github.io/k8s-lookout/concepts/signals-and-fingerprints/)
  explaining why scan fingerprints carry no zone while sentinel ones
  may, and why that mismatch is harmless: the triage-status join keys
  on `(fingerprint, resource_key)` and the resource key is the pin.
  `TestJoiner_ZoneMismatchStillJoins` now holds both directions at
  once, so a change that made the join depend on the zone would fail
  rather than silently stop matching.

- `triage delta` (and therefore `scan`, `health`, and `bundle`) now
  reports **CronJobs whose schedule said to run and whose status says
  they did not** — `cron.missed`, critical once three activations in a
  row are gone. A wedged schedule is invisible in every other view: the
  CronJob object looks fine, there are no failing pods to find, and the
  only evidence is a `lastScheduleTime` that stopped advancing. The
  finding carries the activation it expected, how many it has missed,
  and which anchor that count was measured from (`last_schedule`, or
  `creation` for a CronJob that has never run). `--cron-grace`
  (default 5m) absorbs normal controller scheduling latency.

  Past 100 missed starts the finding changes its reason to
  `ScheduleAbandoned` and says so in the message, because that is the
  point where kube-controller-manager stops trying: with
  `startingDeadlineSeconds` unset it refuses to schedule at all, and
  the schedule does not recover without intervention. Reporting that
  as "late" would leave the reader waiting for a run that is never
  coming.

  Suspended CronJobs are deliberately **not** reported here. `suspend:
  true` is a standing state that never self-clears, which makes it
  posture rather than an incident; `audit workloads` reports it, below.

  This is the scan-path twin of the `workload` sentinel's
  `workload.cron_missed`, and the two now share one parser — the new
  `pkg/cronsched`, wrapping `robfig/cron/v3`, which is the same parser
  the upstream CronJob controller uses. That is a correctness
  property, not a convenience: a claim that a controller missed a
  window is only sound if "window" means what the controller means by
  it, down to the day-of-month/day-of-week OR rule and DST. The
  package embeds `time/tzdata` so `spec.timeZone` resolves without
  depending on a zoneinfo database in the base image.

- `audit workloads` now reports **CronJobs left suspended long enough
  to have skipped runs** — `audit.suspended_cronjob`, warning. A
  suspension is the one failure mode with no symptom: nothing crashes,
  nothing is unready, no event fires, and the backup or expiry sweep
  simply stops happening. It is usually a deliberate act during an
  incident that nobody reverted, and it stays invisible until the
  thing the job was protecting against arrives.

  The threshold is deliberately not a plain duration. What makes a
  suspension a finding is that it outlived the maintenance that
  motivated it, and how long that takes depends on the schedule, so
  two conditions must both hold: the suspension is older than
  `--cron-suspended` (default 7d), **and** at least one activation has
  actually been skipped. The second is structural rather than tunable
  — an @hourly job dark for a week has lost 168 runs and an @monthly
  one has lost nothing, and a claim that has cost nothing yet has
  nothing to report.

  Because Kubernetes records no "suspended at" timestamp, the age is
  recovered from the `managedFields` entry that owns `spec.suspend`,
  falling back to `lastScheduleTime` and then to creation; the finding
  names which anchor it used. That entry's timestamp moves whenever
  its manager rewrites any field it owns, so the reported age is a
  floor — the estimate errs toward staying quiet, never toward
  inventing a suspension.

  `audit workloads` therefore now accepts `--workload=CronJob/ns/name`
  and its summary note gains a fourth count
  (`workloads=deploy/sts/ds/cj`). CronJobs are scanned only for this
  claim: availability, probe, and placement claims are meaningless for
  a batch pod that serves no traffic.

- **What lookout detects** — a new docs-site section, one coverage page
  per mode, answering "what does this thing actually look for" without
  reading thirty reference pages. The information existed; it was
  scattered across the reference section, the flat kind catalogs, and
  one page filed under Getting started, organized by output vocabulary
  rather than by the three things people actually run.

  [`lookout scan`](https://go-steer.github.io/k8s-lookout/detect/scan/)
  and [`lookout audit`](https://go-steer.github.io/k8s-lookout/detect/audit/)
  are generated from the same declarations as `--help`: scan's page
  from its own declared composition (stage 1, the edge drill-down, and
  what each `--include` group adds), audit's from its registry group,
  both with every kind, severity and claim in a table. Neither can go
  stale — a check added to a stage appears on the page with no
  metadata to remember. Each carries a hand-written preamble, and the
  [overview](https://go-steer.github.io/k8s-lookout/detect/) states the
  split the three modes make: an incident clears itself when fixed,
  a posture claim never self-clears, and a leading indicator means
  nothing is broken yet.

  The sentinel's coverage map moved here from Getting started as
  [The sentinel](https://go-steer.github.io/k8s-lookout/detect/sentinel/);
  its old URL redirects. Getting started now opens with the two
  commands that take no arguments and need nothing deployed, which is
  the shortest honest path from "I have a kubeconfig" to output.

- `examples/kwok/` — a scale tier for the e2e layer, built on
  [KWOK](https://github.com/kubernetes-sigs/kwok). It installs the kwok
  controller **into the existing kind cluster** and grows hundreds of
  fake nodes beside the three real ones: `up`, `scale-up`, `bench`,
  `node-fail`/`node-heal`, `scale-down`, `down`.

  Every scenario in `examples/scenarios/` runs on two workers and about
  ten pods, which is the right size for asserting *what* lookout
  reports and no size at all for asserting what it costs. A fake node
  costs one etcd object, so a laptop holds three hundred. The split
  that makes this sound is kubelet-versus-control-plane: kwok simulates
  only the kubelet, so anything a controller decides — scheduling,
  ReplicaSet progress, EndpointSlices, PDB status, node lifecycle — is
  the real code path, while kubelet-observed event grammar (`BackOff`,
  `ErrImagePull`, `FailedMount`, `OOMKilled`) is not, and those four
  scenarios stay on kind.

  `scale-up` generates ten posture archetypes across nine namespaces in
  three Pod Security Admission tiers, so a scan has to separate sound
  workloads from six different defects under partial coverage rather
  than reporting one finding N times. `bench` then times every
  target-free read command twice: once under a generous timeout for a
  real cost, and once under the command's own shipped 10s `--timeout`
  default, because a command that cannot answer a 300-node cluster
  inside the default it documents fails closed for every operator who
  does not know to override it.

  First result, at 303 nodes / 1615 pods / 400 workloads: nothing fell
  over. The whole target-free read path finishes in 0.1–1.3s and every
  command clears its 10s default by two orders of magnitude.

  `node-fail N` is the drill kind cannot run: thirty nodes lose their
  kubelet in the same second. Only the node condition is authored; the
  taint manager and pod eviction that follow are the real controllers
  on real timing — measured, 163 pods on the failed nodes, 86 left five
  minutes later, the survivors being exactly the DaemonSet pods that
  tolerate `unreachable`.

  `examples/kwok/scenarios/` then plants faults in that fleet, on the
  same `inject`/`verify`/`revert` contract as `examples/scenarios/` and
  driven by `examples/kwok/e2e`: `logs`, `unschedulable`,
  `pdb-gridlock`, `endpoints-empty`, plus the opt-in `node-storm`. Each
  exists because its claim is unassertable on two workers, and in every
  case the claim has two halves. `pdb-gridlock` plants three undrainable PodDisruptionBudgets
  among nine sound ones of the identical shape and asserts both that
  the three are named *and* that the nine are not; `endpoints-empty`
  does the same with three Services whose selector is one label value
  off. Reporting the needle is easy when the haystack has one straw in
  it, and a cluster with a single PDB in it cannot tell a detector that
  discriminates from one that reports everything.

  `unschedulable` gets three *different* verdicts out of the real
  scheduler at once — a nonexistent zone, a 64-CPU request against
  32-CPU nodes, and required anti-affinity over a bounded node pool —
  so `pod.pending` has to carry enough of the scheduler's own message
  to tell a config error from a capacity wall from a topology limit.
  The middle one is the shape a small cluster cannot make at all: a
  workload that cannot place a single pod while the fleet has thousands
  of idle cores. `logs` asserts the reduction rather than the parse:
  forty-eight streams in, and twenty-four pods emitting one line arrive
  as **one** finding carrying `pods=24`.

  `node-storm` is the one that asserts the **wire** rather than the read
  path, so unlike its neighbours it needs the sentinel deployed and is
  not in `e2e`'s default set. It fails thirty nodes at once and measures
  what a daemon receives. Two halves, and they disagree. The recovery
  closed loop scales cleanly: `node-heal` produced 48 `resolved`
  injects, every one `resolution=recovered`, closing all thirty node
  sessions plus the pod storms with no new sessions and no agent
  polling. Correlation does not: the sentinel opens **thirty sessions,
  one per node**, while `lookout health` reports the identical event in
  a single line (`category=nodes status=degraded total=30`). Each Node
  incident's only blast-radius key is its own Node, the mined dimensions
  are image/node/container, and although the nodes carry
  `topology.kubernetes.io/zone` and `Signal.Zone` already reaches the
  correlator, zone feeds only the storm fingerprint and is never offered
  as a key — so all thirty incidents compute the same fingerprint and
  still open thirty sessions. That was filed as #334 and is fixed below
  in the same release, which is what the tier is for. The gaps it found
  that are *not* fixed yet stay as `soft` checks — reported by the
  scenario, not failed on, the way `endpoints-empty` holds #331 and
  #332 — because a driver that goes red on a known defect stops being a
  signal.

  Note this is a *different* claim from DESIGN.md §14's "one storm
  session, not thirty", which is about the ~30 pods on a single dead
  node and which `examples/scenarios/node-failure` already proves on
  kind. Earlier drafts of this layer's docs conflated the two.

  Serving those logs took three things, and all three fail *green* —
  as a healthy-looking scan rather than an error. kwok's shipped config
  leaves `enableDebuggingHandlers` off, and with it off `/containerLogs`
  answers "Debug endpoints are disabled." however correct the
  `ClusterLogs` CR is; the log file must be in CRI format
  (`<RFC3339Nano> <stream> <F|P> <msg>`) or the kubelet shim rejects it
  outright; and the fixture's timestamps must be fresh, because every
  read path asks for a `--since` window and a stale fixture is simply
  filtered out. `up` handles the first, and `lib.sh`'s `cri_log` helper
  handles the other two.

  Running them turned up a latent bug in the shared `examples/lib.sh`:
  `await_finding` piped lookout into `grep -q`, and once a command
  emits more than a pipe buffer of findings, grep exits at the first
  match, lookout takes SIGPIPE, and `set -o pipefail` turns a passing
  assertion into an exit 141 that kills the scenario. It now captures
  the output and matches against the capture. Unreachable on a
  two-worker cluster, deterministic at fleet scale.

  Fake nodes now advertise the kwok controller's **host** IP as their
  InternalIP, with the controller running `hostNetwork` and
  `--node-ip=$(HOST_IP)`. A fake node's address has two consumers that
  want incompatible things: kindnet needs it on-link or it panics
  installing pod routes, and the apiserver needs something listening on
  `:10247` or `kubectl logs`/`exec` gets "no route to host". A real node
  IP that the controller is actually serving on is the one value that
  satisfies both, and it replaces the synthetic addresses this layer
  handed out before.

  The layer is additive and reversible: the kwok controller is
  annotation-scoped (asserted by `up`, which refuses to leave it
  running otherwise), every fake node is tainted, every fake pod is
  pinned, and teardown deletes only by those selectors.

- **Storm correlation now groups simultaneous NODE failures** (#334).
  §7.5's opening line — a node failure opening ~30 sessions for 30
  evicted pods — is about the pods on *one* node, and the topology tier
  has always answered it. The multi-node version had the opposite
  answer: the `node-storm` fleet drill measured thirty nodes losing
  their kubelet in the same second and thirty sessions opening, because
  a Node's only blast-radius ancestor is itself, while `lookout health`
  summarized the identical outage in one line. Two keys close that gap.

  **Zone** (`ancestor_kind=Zone`) is now a storm key for **node**
  incidents, ranked last so it can never outrank the node itself. The
  topology graph has always derived a Zone node from
  `topology.kubernetes.io/zone`; the resolver simply excluded it.
  Pods are deliberately *not* offered their zone — they reach it
  transitively through their node, and grouping on that would fold
  every unrelated workload in a failure domain into one storm.

  **Simultaneity** (`key_source=simultaneity`,
  `ancestor_kind=Cluster`) is a fourth, last-resort tier for the fleets
  that carry no zone labels at all — bare metal, kind, kwok. It groups
  on *timing* rather than on a modelled relationship, which is the
  weakest claim the correlator makes, so it is offered only to Node
  incidents that nothing else groups and is deliberately expensive to
  trigger: at least a fifth of the fleet, at least 3 nodes, all inside
  20s rather than the 60s `--storm-window` (so a rolling upgrade
  draining nodes one at a time never accumulates into a cluster-wide
  page), and the storm expires after 5 idle minutes instead of 30. With
  no fleet size available — before the topology index publishes its
  first snapshot — it does not form at all. On by default, unlike
  mining, because it groups a failure a human already calls one event;
  `--storm-cluster-fallback=false` restores one session per node.

  Wire: `StormPayload` gains `key_source` (last field, omitempty), set
  only when the key did *not* come from the topology ancestor
  relation — so `kind=storm` payloads for modelled keys are
  byte-identical and the pinned wire shapes are unchanged. Recorded as
  a dated amendment in `docs/signal-schema-v1.md`; `ancestor_kind` was
  always an open object-class string, so `Zone` and `Cluster` are not a
  v1 break either.

### Fixed

- "What the sentinel watches" is a complete coverage map again. The
  page is the one hand-written enumeration of the detection surface —
  everything else that lists it is generated — and it had fallen three
  sources behind: `autoscaling` (HPAs pinned at max, dead metrics
  pipelines), `ingress` (ingress-gce Sync/Translate/NEG programming
  failures), and `gateway` (Gateway API `Programmed=False` and
  rejected routes) were all auto-enabled in the shipped deployment and
  named nowhere on the page. Node pressure and eviction bursts, also
  unlisted, now have a row too. Alongside them: the signal-kind count
  read 32 against a frozen ledger of 48, the intro said two sources
  stay explicit-only when `notifications` makes three, and both the
  startup-block sample and the strict `--sources` list disagreed with
  what the binary and `deploy/51` actually do.

  Three tests now hold the page to the registry: every entry in
  `knownSources` must have a table row, the prose kind count must
  equal `len(schema.Kinds())`, and the intro's "three of the fourteen"
  must match `knownSources` minus the auto candidates. The sitedoc
  drift test cannot cover this page — it is narrative rather than a
  render of a declaration — so what goes stale on its own is asserted
  and the prose is left to the author.

- `stab drift` no longer invents drift on a cluster that has no GitOps
  controller. Two independent bugs, both found by running `lookout
  scan` against a thirty-second-old kind cluster with nothing wrong
  with it — two of its four findings were **critical** drift against
  the cluster's own bootstrap objects.

  First, auto-detection elected `kubeadm`. A majority share is
  evidence of volume, not of purpose: across three bootstrap workloads
  `kubeadm` owned 54% of the spec fields, cleared the majority floor,
  and became "the GitOps manager". Auto-detection now elects only a
  *recognized* declarative-source controller — Argo CD, Flux, Helm,
  Config Sync, Fleet, kapp, Terraform, Pulumi — and otherwise resolves
  to `detection=none` with the new `detection_reason=not-a-gitops-manager`,
  naming the candidate to pass back via `--manager`. `--manager` still
  overrides the list entirely: the operator knows their cluster.

  Second, and underneath it, drift was reported against objects the
  resolved manager had never written. Drift is divergence from an
  applied baseline, so an object the GitOps controller has never
  touched is not drifted from it — it is outside its scope — yet every
  other owner on it was reported, which made the check most
  confidently wrong about the objects it knew least about. Findings
  now require the resolved manager to co-own the object, and the
  skipped objects are counted in a new `unmanaged=<n>` summary note
  rather than dropped silently.

- The sentinel serves a real readiness probe. `--metrics-addr` now
  exposes `/readyz` alongside `/healthz`, and the shipped Deployment
  points its readinessProbe at it. `/healthz` is a static 200 and a
  defensible *liveness* answer — the process is up — but it was also
  wired as the readiness probe, so the sentinel reported ready during
  the seconds its informers spend listing every object in the cluster:
  running, and watching nothing. `/readyz` returns 503 with the reason
  (`informer caches syncing` for the default single-cluster sentinel,
  `waiting on 1 of 2 cluster(s): [prod-west (syncing)]` once the
  clusters have names) until every source with an initial-LIST barrier
  has crossed it, on every cluster the process watches, and withdraws
  again while a runner is between supervisor restarts. The poll-driven
  sources — `expiry`, `quota`, `saturation`, `notifications`,
  `token-burn` — have no cache to fill and never hold readiness.

- The sentinel Deployment now sets `strategy: Recreate`. At
  `replicas: 1` the default RollingUpdate starts the new pod before
  terminating the old one, so every rollout briefly ran two sentinels
  watching the same cluster and double-emitting every signal. A few
  seconds of downtime is the right trade for a watcher: a gap in
  coverage is recoverable, duplicate incidents are work for a human.
  This fixes the rollout case only — a node failure or an eviction can
  still produce two, and leader election remains the real answer.

- The sentinel no longer replays the cluster's Event backlog as fresh
  incidents on every restart. The `k8s-events` source registered its
  informer handler before the initial LIST and emitted unconditionally,
  so every Event still in etcd — an hour's worth on a default cluster
  — arrived as a new signal at startup, carrying old timestamps into a
  fresh dedup window. A crashlooping sentinel amplified itself once
  per restart. It now arms after the cache syncs, like the eight
  level-triggered sources already did, and drops the initial batch
  outright: an Event is a point-in-time record with nothing to
  sustain, so unlike a still-stalled Deployment there is nothing there
  to re-report. Events arriving after startup are unaffected.

  Also in that source: the client-go error handler it installs is now
  installed once per process rather than once per `Run`, so a restart
  loop no longer multiplies the log line for every informer error.

- `stab drift`'s auto-detected GitOps manager must now own a real
  majority (>50%) of the spec fields in scope, and the summary says
  what actually happened. It used to crown whichever manager owned the
  most fields with no floor at all and label the result
  `detection=majority` — so on a cluster with no GitOps controller,
  where every manager owns a small slice, the "manager" resolved to
  whatever happened to be ahead (often `kubectl-client-side-apply`) and
  every other owner was reported as drift against it. The check was at
  its most confident exactly where it had the least evidence. Below the
  floor it now resolves to `detection=none` and emits nothing, the same
  shape a scope with no spec fields already had, and names what it
  found: `detection_reason=no-majority-manager candidate=<manager>
  share=<pct>`. If the candidate is your GitOps controller, pass it to
  `--manager` — the declared path is unchanged and still authoritative.

  New summary notes on every run: `share` (the resolved manager's
  percentage of the spec fields in scope — a *declared* manager at
  `share=3%` means the findings are mostly other legitimate owners) and
  `detection_reason` on `detection=none`.

- A malformed invocation now exits 2 (usage) instead of 1 (runtime),
  as §4.2 has always specified. `state edges`, `state wi`, `triage
  delta`, `triage logs`, and the `triage` positional-target parser
  reported bad flag values, unsupported workload kinds, contradictory
  `--namespace`/`--workload` pairs, and missing scopes as runtime
  failures, so a caller could not tell "the cluster is unreachable"
  (retry) from "you typed it wrong" (do not retry). The distinction is
  preserved where it is real: a well-formed target naming an object
  that does not exist is still a runtime error.

- The per-inject wire ceiling is now enforced on every payload that can
  breach it, not just the ones that could when `--inject-max-bytes`
  landed. The daemon rejects an over-limit inject with **400** — a
  permanent error that costs the whole payload — so anything the fit
  guard misses is not degraded, it is lost.

  **Storms past roughly 330 members were rejected whole (#336).**
  `member_fingerprints` carries one entry per member and was both
  uncapped and unsheddable: `FitTo` could drop the enrichment bundle
  and truncate the message, neither of which claws back a 22 KiB body,
  so the payload stayed over the ceiling after a full fit and the storm
  landed as a bound-but-empty session — exactly the failure the guard
  exists to prevent. The member list is now shed between enrichment and
  message, keeping the earliest arrivals. This was reachable in
  practice only after the zone key and simultaneity fallback above: a
  Node-keyed storm is bounded by pods-per-node, but a zone storm over a
  large fleet is not. Shared mode reached the wire without an open and
  so was never fitted at all; storms are now fitted before the mode
  branch, which also makes `--dry-run` print what would really go out.

  **A `--watchboard-batch` past ~22 discarded every buffered warning
  (#337).** The digest flushes through `Append`, which no fit guard
  covered, and a failed flush clears the buffer. At ~370 wire bytes per
  entry the default of 5 was never at risk, but nothing rejected a
  larger value, so a legal setting made every flush fail permanently
  and silently lose warnings. Digests are now fitted by dropping their
  oldest entries — newest-wins, the opposite end from a storm, because
  the watchboard reports current state rather than one event's leading
  symptom.

  Wire: `StormPayload` gains `member_fingerprints_truncated` and
  `WatchboardDigestPayload` gains `entries_dropped`, both omitempty and
  set only on a payload that had to be cut, so everything that ever fit
  keeps its pinned bytes. Consumers counting storm members must read
  `affected_count`, never `len(member_fingerprints)` — already the
  documented contract. Both are dated amendments in
  `docs/signal-schema-v1.md`. `lookout_inject_shrinks_total` gains the
  `member_fingerprints` and `watchboard_entries` values for `shed`.

- `dev/drills/stub-daemon.py` now enforces the same 8192-byte
  per-inject limit as the real daemon, returning the same 400 (#338).
  The stub is the sink behind every drill and every `examples/`
  scenario, so accepting any size made the whole end-to-end layer blind
  to a breach — both bugs above were invisible to it. A rejected inject
  logs `REJECT`, deliberately not matching the `INJECT`/`kind=` greps
  the scenarios assert on, so a payload that stops fitting turns a
  drill red instead of passing unnoticed.

## [0.21.0] - 2026-08-16

The `audit` group arrives in full. v0.20.0 shipped the posture claim
with a single detector; this release adds four more, so "what has no
safety net while it is still healthy" now spans workload security,
network isolation, cluster configuration and upgrade readiness:
`audit hardening` (privileged containers, host namespaces, hostPath
mounts, default-ServiceAccount tokens something actually uses,
namespaces with no Pod Security Admission), `audit netpol`
(namespaces nothing isolates, and the individual workload that fell
through the selectors covering its neighbours), `audit cluster`
(Workload Identity off or bypassed, legacy metadata endpoints, a
control plane the internet can reach) and `audit upgrades` (how far
behind the control plane and its node pools are, and whether
anything is set up to close that gap on its own).

The last two read the cloud provider's cluster record rather than
Kubernetes objects, and they set the convention every cloud-backed
detector after them follows: a tri-state the provider leaves unset
makes no claim at all, an unavailable capability emits one explicit
`cloud.unavailable` and exits 0 rather than reporting a clean
cluster, and a version is judged against the cluster's own release
channel — including the `-gke.N` build suffix, where most GKE
security patches land, and without which a months-behind cluster
reads as current.

`triage list` closes a hole in the read surface. Every
detail-returning command takes a `<Kind>/<namespace>/<name>` target
and nothing produced one: the health scans report only what is
abnormal and correctly name nothing when a namespace is clean, so an
agent dropped into an unfamiliar namespace had to guess object names.
It is `kubectl get` across every kind an incident normally involves,
in one pass, one line per object, each leading with a paste-ready
target — an inventory and not a diagnosis, which is why a kind's
fields are the columns `kubectl get <kind>` prints in its own default
table and nothing else.

Finally, the sentinel stops linking an agent framework. OTel setup
was this module's one library import of `core-agent`, and it reached
`google.golang.org/adk` underneath — an agent framework's model,
session and tool packages, plus `google.golang.org/genai`, in every
shipped binary in service of about a hundred lines of standard SDK
wiring. That wiring now lives in `internal/telemetry`; the build
closure drops from 1074 packages to 966. The daemon relationship is
unchanged, because it was always HTTP. One fix rides along:
`--otel-exporter=otlp` previously built no exporter at all unless an
endpoint env var was set, while still printing one at startup — an
operator who asked for OTLP and set no endpoint got a boot line and
zero spans.

### Added

- **`lookout triage list`** (MCP `k8s_list_resources`) — the discovery
  call the read surface was missing: `kubectl get` across every kind
  an incident normally involves, in one pass, one line per object
  (#252). Every other detail-returning command takes a
  `<Kind>/<namespace>/<name>` target and nothing produced one — the
  health scans report only what is *abnormal* and correctly name
  nothing when a namespace is clean, so an agent dropped into an
  unfamiliar namespace had to guess object names. Every line now leads
  with a paste-ready target. Defaults to 18 namespaced kinds ordered
  workloads → routing → configuration; `--kinds` takes kubectl
  spellings (`pods`, `deploy`, `certificates.cert-manager.io`) and
  resolves anything outside the built-in table through discovery.
- `triage list` is an inventory, not a check: a kind's fields are the
  columns `kubectl get <kind>` prints in its own default table and
  nothing else, every finding is `severity=info` with no reason and no
  message. An Endpoints object's address count is in; a Service's
  selector is out, because "this selector matches no pods" is
  `state edges`' answer and it is a better one (#252).
- `triage list` treats a refusal as a result: a kind the caller may
  not list is reported as `skipped=Secret:forbidden` on the summary
  line rather than failing the run, `--max` truncation reports
  `truncated=<n>`, and an empty listing for a namespace that does not
  exist is marked `namespace_absent=true` — an empty listing alone
  cannot tell that from an empty namespace (#252).
- Secrets are counted, never read: a Secret's line is its type and its
  key count (#252).
- **`lookout audit hardening`** — workload security posture (#183).
  Five claims from one pass over every pod template in scope
  (Deployments, StatefulSets, DaemonSets, CronJobs, Jobs, unowned
  Pods) plus the namespaces holding them:
  `audit.privileged_container`, `audit.host_namespace`,
  `audit.hostpath_mount`, `audit.default_sa_automount` and
  `audit.podsecurity_gaps`. Init containers are judged alongside
  regular ones. A Job or Pod with an `ownerReference` is judged at its
  owner, so a namespace with 200 completed Jobs reports the one
  template that is wrong rather than 200 copies of it. No new RBAC.
  Scope with `--namespace` or `-A`; `--workload` is rejected, because
  two of the five claims are about a namespace, not a workload.
- `audit.privileged_container` matches `capabilities.add: ALL` or
  `SYS_ADMIN` (reason `DangerousCapability`) as well as
  `securityContext.privileged` (reason `PrivilegedContainer`). Neither
  form is `privileged: true` and both are equivalent to it, so a check
  reading only that flag reports a `CAP_SYS_ADMIN` container as clean
  (#183).
- `audit.default_sa_automount` fires only where the `default`
  ServiceAccount's token is both offered and taken — some workload
  actually runs as `default` and does not set
  `automountServiceAccountToken: false` itself. The subject is the
  ServiceAccount, since disabling automount there is the single edit
  that fixes every workload listed in `mounting_workload_names` (#183).
- `audit.hostpath_mount` counts only volumes a container actually
  mounts, and splits `WritableHostPath` (warning) from
  `ReadOnlyHostPath` (info). `audit.host_namespace` reports
  `HostNetwork`, `HostPID` and `HostIPC` as separate findings, since
  each grants a different thing and each is separately removable
  (#183).
- `audit.podsecurity_gaps` reports a namespace with no
  `pod-security.kubernetes.io/enforce` label (`NoPodSecurityEnforce`)
  or one set to `privileged` (`PodSecurityEnforcePrivileged`), with
  the count of workloads it covers. PSA's cluster-level default lives
  in the API server's admission config and is unreadable from the API,
  so on a cluster that sets one this over-reports; a reviewed
  cluster-wide `--exemptions` entry is the way to record that (#183).

- **`lookout audit netpol`** — NetworkPolicy coverage posture (#185).
  One kind, `audit.netpol_missing`, with three reasons per direction:
  a namespace where no policy restricts ingress (`NoIngressPolicies`,
  warning) or egress (`NoEgressPolicies`, info); a namespace whose
  policies exist and select none of its workloads
  (`IngressPoliciesSelectNothing` / `EgressPoliciesSelectNothing`,
  warning in both directions, since a selector that matches nothing is
  a mistake and not a posture); and an individual workload that fell
  out of the selectors covering its neighbours (`UnselectedIngress` /
  `UnselectedEgress`). The subject follows the remedy — the Namespace
  where nothing is covered, the workload where the namespace is
  policed and one object is the hole in it.
- Coverage means **isolation**: some policy selects the pod and names
  the direction. A namespace with one default-deny (`podSelector: {}`,
  which selects every pod in it) is fully covered and reports nothing.
  A policy whose rule is `ingress: [{}]` isolates the pod and then
  allows the cluster back in; `audit netpol` counts that as coverage
  rather than calling a deliberate, reviewed policy absent. `policyTypes`
  is treated as the API server defaults it — Ingress always, Egress
  only where egress rules exist — so a policy read from a manifest with
  the field unset does not read as covering nothing (#185).
- hostNetwork pod templates are excluded from `audit netpol`'s
  arithmetic, since NetworkPolicy selects pods and cannot constrain a
  pod on the node's network stack. The exclusion is visible in
  `host_network_workloads` rather than silent, and `audit hardening`
  reports those templates as `audit.host_namespace` (#185).

- **`lookout audit cluster`** — GKE cluster security configuration
  (#186). Three kinds read from the provider rather than from the
  Kubernetes API: `audit.workload_identity_off` (the cluster has no
  workload-identity pool, `WorkloadIdentityDisabled`; or a node pool
  runs the node-identity metadata server and so bypasses a pool the
  cluster does have, `NodePoolMetadataServerOff`),
  `audit.legacy_metadata` (a node pool that does not set
  `disable-legacy-endpoints=true`, `LegacyMetadataEndpoints`) and
  `audit.public_control_plane` (`PublicEndpointUnrestricted`,
  `AuthorizedNetworksAllowAll`, `AuthorizedNetworksAllowProviderCIDRs`).
  The subject is the `Cluster` for the cluster-wide claims and the
  `NodePool` for the per-pool ones — the object an operator edits to
  fix it. `--namespace`, `-A` and `--workload` are rejected: nothing
  here is namespaced.
- New provider capability `cluster-config`, read over the same
  `clusters.get` call `state ipspace` already makes. On a build without
  the provider — or a cluster whose provider identity is not fully
  resolved — `audit cluster` emits one `cloud.unavailable` finding and
  exits 0, the §2 degradation contract, rather than reporting a clean
  cluster (#186).
- `audit cluster` preserves the provider's tri-states instead of
  flattening them. A node pool whose metadata mode is unset or unknown
  makes no claim at all, since the default varies by cluster version
  and node image; an absent `disable-legacy-endpoints` key is reported
  as `unset` and still fires, because the legacy endpoints are on until
  something turns them off. A public endpoint restricted to a
  non-trivial allow-list is silent — the claim is exposure, not the
  existence of a public endpoint — but an allow-list containing
  `0.0.0.0/0` is a warning, the same defect shape as a NetworkPolicy
  that selects nothing (#186).

- **`lookout audit upgrades`** — upgrade and patch readiness (#187).
  Four kinds, grouped by what an operator does about them:
  `audit.version_behind` (the control plane is a release line behind
  what its channel publishes, `ControlPlaneMinorBehind`, or a patch
  behind, `ControlPlanePatchBehind`; a node pool at the 2-minor
  supported skew, `NodePoolVersionSkew`), `audit.upgrade_unmanaged`
  (`NoReleaseChannel`, `NodeAutoUpgradeOff`, `NodeAutoRepairOff`),
  `audit.upgrade_blocked` (a maintenance exclusion in force,
  `MaintenanceExclusionBlocksPatches` / `MaintenanceExclusionActive`;
  a node image built around the removed Docker runtime,
  `StaleNodeImageType`) and `audit.upgrade_unattended`
  (`NoMaintenanceWindow`, `NoUpgradeNotifications`). The subject is the
  `Cluster` or the `NodePool`, whichever an operator edits.
  `--namespace`, `-A` and `--workload` are rejected.
- The `cluster-config` capability now also carries the cluster's
  version, release channel, maintenance policy and upgrade
  notifications, and each node pool's version, image type and
  management block — plus `UpgradeTargets`, which reads the provider's
  published versions for a given channel. `audit upgrades` compares
  against the cluster's **own** channel, so a stable-channel cluster is
  not reported as behind for running exactly what stable publishes, and
  against that channel's rolling upgrade target where it has one. The
  `-gke.N` build suffix is part of the comparison: most GKE security
  patches land there, and ignoring it reports a months-behind cluster
  as current (#187).
- Node pools are judged only at the supported 2-minor skew, not at any
  difference from the control plane — one minor behind is what a
  rolling upgrade looks like from outside. An unset auto-upgrade or
  auto-repair toggle makes no claim, since the provider's default
  depends on how the pool was created; both being off is two findings,
  because they have two remedies. Only a maintenance exclusion in force
  right now is reported, and one scoped to all upgrades is a warning
  while one scoped to minors is info, because patches still flow
  through it (#187).
- Cluster-wide version consistency across a cohort (`fleet-spread`) is
  not part of this command: it is a question about a fleet, not about
  one cluster, and arrives with the fan-out layer (#189).

### Changed

- **The sentinel no longer depends on `core-agent` (or on an agent
  framework) at build time.** OTel setup was the module's one library
  import of `github.com/go-steer/core-agent/v2`, and it reached
  `google.golang.org/adk` underneath — so every `lookout` binary
  linked in an agent framework's model, session, and tool packages,
  plus `google.golang.org/genai`, for about a hundred lines of
  standard OpenTelemetry SDK wiring. That wiring now lives in
  `internal/telemetry`, and the module requires neither. The daemon
  relationship is unchanged: it was always HTTP (`pkg/inject`, the
  token-burn cost stack), which is a wire contract, not a build one
  (#255).
- `--otel-exporter=otlp` now always exports. It previously built no
  tracer provider at all unless `OTEL_EXPORTER_OTLP_ENDPOINT` or
  `OTEL_EXPORTER_OTLP_TRACES_ENDPOINT` was set — while still logging
  an endpoint at startup, so an operator who asked for OTLP and set no
  endpoint got a boot line claiming `localhost:4318` and zero spans.
  The exporter now honors the OTel spec's own default
  (`http://localhost:4318`), and an unreachable collector reports
  itself as `lookout: otel-export: …` on stderr (#255).
- Spans now carry `service.name=lookout` and `service.version=<build
  semver>` instead of the SDK's `unknown_service:lookout` placeholder.
  `OTEL_SERVICE_NAME` / `OTEL_RESOURCE_ATTRIBUTES` still win when set.
  `gcp.project_id` is stamped from `GOOGLE_CLOUD_PROJECT` as before,
  but only when that variable is non-empty (#255).
- `--otel-exporter`'s help text pointed at `docs/otel.md`, which does
  not exist; it now names the `OTEL_TRACES_EXPORTER` override, which
  is what an operator reaching for that doc was likely after (#255).
- The two hand-written command tables — README's "Command surface" and
  the docs site's MCP tool list — were nine commands behind the
  registry (the whole `audit` group, both `findings` commands and
  `triage list`). Both now list the full surface, README's compressed
  `cloud` row is one row per command, and a test holds them to the
  registry so the next command cannot land without a row. Everything
  else that enumerates commands is generated; these two were the only
  places the surface could silently fall behind.
- Findings now sort by reason as the final key, after namespace, kind
  of object, name, severity and kind. One subject can carry several
  findings that tie on all of the earlier keys — a pod template in all
  three host namespaces, an HPA that is both pinned and unmeasurable —
  and without it their order was left to the sort's internals (#183).

## [0.20.0] - 2026-08-15

One theme: lookout starts answering a second question. Every group
until now reported what is broken right now. The new `audit` group
reports what has no safety net while it is still healthy — a claim
with a different truth condition, a different fingerprint recipe and
a different consumer, which is why it is a group rather than more
kinds bolted onto an existing one.

`audit workloads` is the first detector, and makes seven claims from
a single API pass: no PodDisruptionBudget, a single replica, no
spread, no readiness or liveness probe, placement pinned to too few
nodes, and autoscalers that structurally cannot scale. This is the
standing question `stab drain` cannot answer — `drain.singleton`
fires only for a workload whose pod happens to sit on the node being
drained, so the same workload is invisible from every other node.
Nothing here needs new RBAC.

Posture findings are only worth reading if the opt-outs are
auditable, so exemptions shipped with the first detector rather than
after the sixtieth. `--exemptions` is a common flag across the whole
tree: a git-reviewable file with a mandatory reason and expiry on
every entry, where an exempt finding is annotated and counted, never
dropped. `audit exemptions` then audits the file itself, so it cannot
quietly become a permanent list of things nobody re-reads.

Also here: `triage top` censuses missing requests beside missing
limits, both now LimitRange-aware, closing the scheduler-side half of
a gap that previously only covered saturation. And a Go toolchain
bump to 1.26.6 clears six standard-library advisories the published
images were still being built against — hidden until now because CI
resolved a floating Go version while the release images read
`go.mod`. Those two now agree by construction.

### Added

- **`lookout audit workloads`** — the first posture detectors (#190).
  Seven claims about workloads that are healthy right now, from one API
  pass over Deployments, StatefulSets, DaemonSets, PDBs, HPAs and
  Nodes: `audit.no_pdb`, `audit.single_replica`, `audit.no_spread`
  (warning / warning / info), `audit.no_readiness_probe` /
  `audit.no_liveness_probe`, `audit.rigid_scheduling` and
  `audit.hpa_cannot_scale`. This is the standing question `stab drain`
  cannot answer: `drain.singleton` fires only for a workload whose pod
  happens to sit on the node being drained, so the same workload is
  invisible from every other node. No new RBAC — every resource it
  lists was already granted. Scope with `--namespace`, `-A`, or
  `--workload`.
- `audit.rigid_scheduling` resolves a workload's required placement
  (`nodeSelector` ANDed with required `nodeAffinity`) against the live
  node labels, which is what separates `pool=gpu` over a 40-node pool
  from the same three lines of YAML over one surviving node:
  `SingleEligibleNode` and `FewerEligibleNodesThanReplicas` at warning,
  `NoEligibleNodes` at info, because a node pool scaled to zero by the
  cluster autoscaler reports exactly that and it is a normal resting
  state. Taints and cordons are not subtracted, so `eligible_nodes` is
  an upper bound and the check under-reports rather than inventing
  findings (#190).
- `audit.hpa_cannot_scale` reports autoscalers that structurally never
  can: `HPAMinEqualsMax`, `HPATargetMissingRequests` (a utilization
  target is a percentage OF a request, so one without a request is
  arithmetic the controller can never do), and `HPATargetMissing`. It
  does not overlap the `autoscaling.hpa_pinned` /
  `autoscaling.hpa_metrics_dead` sentinel kinds, which are sustained
  states needing a resident watch — in fact the sentinel deliberately
  declines the `min == max` case, so until now nothing reported it. The
  subject is the HPA: these findings carry
  `kind_of_object=HorizontalPodAutoscaler` and the autoscaler's own
  name (#190).
- `triage top` now censuses missing **requests** alongside missing
  limits: `top.unrequested` (aggregate) and `top.unrequested_container`
  (per container, behind `--show-unrequested`), mirroring the existing
  `top.unlimited` pair. A missing limit hides a container from
  saturation analysis; a missing request is the scheduler-side half —
  the pod is bin-packed as zero, which is what sits behind
  `FailedScheduling` churn, noisy-neighbour eviction and bad packing.
  The request is read from the same pod-spec pass the limit already
  came from, so the census costs no extra API calls. Because the
  apiserver copies an unset request down from the limit, the
  unrequested census is always a subset of the unlimited one (#235).
- Both censuses are now LimitRange-aware. A container missing a
  dimension that its namespace's LimitRange defaults carries
  `limitrange=<names>`, and the aggregate line reports
  `limitrange_defaulted=<n>`. These pods predate the LimitRange —
  LimitRanger mutates at admission and never touches running pods — so
  the finding stays, correctly, with the note that recreating the pod
  picks the value up (#235).
- **Reviewed, expiring exemptions on every command (`--exemptions`).** A
  git-reviewable YAML file marks a finding as intentional, with a mandatory
  reason and expiry per entry. Exempt does **not** mean absent: a covered
  finding is still emitted and still counted, annotated with
  `exempt_reason=`/`exempt_expires=`, and the summary line reports
  `exempt=<n>` — including `exempt=0`, which says the file was in effect and
  nothing matched. Filtering is the consumer's job; an opt-out that hid
  findings would reintroduce exactly the unverifiable coverage the audit
  surface exists to eliminate. This is a common flag, so it applies to every
  command in the tree, not just the new group (#234).
- **`lookout audit exemptions`** — the first command in the new `audit`
  posture group. It audits the exemption file itself, reporting lapsed entries
  (`audit.exemption_expired`) and ones about to lapse
  (`audit.exemption_expiring`, `--within`, default 14 days), so a file cannot
  quietly become a permanent list of unexamined opt-outs (#234).
- **The `audit` command group.** Best-practice posture — the absence of a
  safety net around something currently healthy — as a distinct claim from the
  incident groups, shipped in this binary and separated by group (#182).
- **`engine.PostureFingerprint`** — the incident-class hash for posture
  findings: the detector's own kind, an uncanonicalized reason, and no zone.
  An addition to the §8 contract; `engine.ScanFingerprint` is unchanged
  (docs/signal-schema-v1.md § "Posture-source mapping").

### Security

- **Go toolchain 1.26.6**, up from the 1.26.3 language pin and the 1.26.5
  toolchain directive, clearing six standard-library advisories that release
  images were still being built against: GO-2026-6218 (`net/url`),
  GO-2026-6091 (`html/template`), GO-2026-6090 (`crypto/tls`), GO-2026-6089
  (`net/http`), GO-2026-5972 (`encoding/asn1`) and GO-2026-5026 (`x/net/idna`
  via `net/http`). No source change — the reachable paths are the HTTP server
  behind `serve`, the inject client, corpus scanning, and x509 parsing in
  `state edges`. `govulncheck` now reports zero.

### Changed

- **CI now takes its Go version from `go.mod`** (`go-version-file`) in every
  `setup-go` step, instead of a floating `go-version: '1.26'` with
  `check-latest`. The float is what hid the advisories above: CI resolved to
  whatever the newest 1.26.x was that day and its `govulncheck` passed, while
  the local runner and the release image — which reads `go.mod` — built
  against an affected toolchain. CI, `dev/tools/ci`, and the published images
  now agree by construction, restoring the invariant `.github/workflows/ci.yml`
  already claimed: a green local run is the same green run as remote CI.

### Fixed

- **`dev/tools/verify-mod-tidy` no longer reports uncommitted-but-tidy `go.mod`
  edits as untidy**, and no longer rewrites the working tree as a side effect
  of a check. It tidied in place and then ran `git diff`, which compares
  against HEAD rather than against tidy form — so any in-progress `go.mod` edit
  failed the check with a misleading message, and a failing run left the tree
  mutated. It now tidies a copy via `go mod tidy -modfile` and diffs that
  against the working tree, which is the question actually being asked.

## [0.19.0] - 2026-08-13

Two themes: correlation that no longer needs a code change per fault
class, and a run-to-run view of what actually changed.

Storm correlation used to answer "are these one incident?" from the
topology graph alone, so every blast radius that lives outside the
cluster — a registry, a cloud API, a DNS resolver — arrived either as a
hardcoded special case or not at all. A correlation key now comes from
one of three sources and every storm records which: the graph
(`topology`), a named external dependency (`registry-host`, now a
documented extension point), or an attribute discovered in the window
itself (`mined:<attribute>`, behind `--storm-mine` and off by default,
since a mined key is circumstantial where a modelled one is causal).
The same release fixes the reason the registry key kept missing its
evidence: kubelet names a pull failure's cause once per object and then
repeats itself causelessly, so a replayed region-wide Artifact Registry
429 across seven workloads carried a usable cause on only two of them —
below the formation threshold, and seven separate root causes to dig
(#225).

On the reporting side, `lookout findings diff` turns a scheduled scan
into a transition surface — each subject `new`, `ongoing`, `escalated`,
`resolved`, or `suppressed` — instead of the same open findings
re-listed in full every run, and `lookout findings ack` time-boxes one
an operator has already picked up (#212). Finding state is durable and
cluster-scoped in the sentinel's existing `--store` file (schema v6),
so several clusters can share one store.

### Added

- `--storm-mine` correlates on *discovered* keys, for blast radii nobody
  modelled (#225). Storm correlation has always grouped incidents by
  something declared in advance: a topology ancestor from the graph, or
  — new in this release — a named external dependency such as the
  registry host. Both mean a code change before a new kind of fault can
  be seen as one incident. With `--storm-mine`, incidents in the window
  that share an exact image reference, node or container group into one
  storm even when nothing connects them in the cluster: one bad digest
  rolled out to five unrelated Deployments is one session, not five.

  Off by default, and deliberately so — a mined key is circumstantial
  where a modelled one is causal. It needs more members than a declared
  key to form (`--storm-mine-min`, which can never be set below
  `--storm-min`), it matches exact values only, and every mined storm
  names the attribute it grouped on, so the payload can always say *why*
  these N are one incident. Absent attributes never correlate: incidents
  with no node recorded do not become "the same node".

- Blast-radius keys for dependencies outside the cluster are now a
  documented extension point rather than a special case in the
  correlator (#225). A registry host, a cloud API endpoint, a DNS
  resolver — none has a vertex in the topology graph, and the registry
  key added in 0.18.0 was hardcoded because of it. Storms now record
  which source produced their key (`topology`, `registry-host`, or
  `mined:<attribute>`), so a grouping can be explained rather than just
  asserted.

- `lookout findings diff` — a run-to-run transition surface, so a
  scheduled scan reports what CHANGED instead of re-listing every open
  finding every time (#212). Pipe a report in
  (`lookout health | lookout findings diff --report=- --store=… --cluster=…`)
  and each subject comes back classified `new`, `ongoing`,
  `escalated`, `resolved`, or `suppressed`, with the previous
  severity and a `first_seen` that survives across runs. Add
  `--transitions=new,escalated,resolved` for the digest view: the
  summary line then reads `scanned=40 findings=3`. Either wire format
  is accepted on stdin, so the upstream command does not need
  `--format=json`. `--dry-run` classifies without consuming the report.

  A rescheduled pod stays one ongoing finding: subjects are keyed on
  `(cluster, namespace, kind, normalized-name, canonical-reason)`,
  with Kubernetes' generated name suffixes stripped. This is a second,
  instance-grain key — the §8 class fingerprint is unchanged and still
  drives fleet rollup.

- `lookout findings ack <subject-key> --for 4h --by …` — suppress one
  finding for a window after an operator has taken it (#212). Later
  diffs report it `suppressed` rather than re-raising it, and it comes
  back on its own when the window expires; a severity bump that
  happened inside the window fires as an `escalated` transition at
  expiry rather than being swallowed. `--clear` ends a window early.
  Distinct from a §9.4 `severity_override`, which is a standing
  judgment backed by a diagnosis; an ack is time-boxed and asserts
  nothing. Lookout is the store of record for the ack; the caller
  owns identity — `--by` is recorded verbatim, not authenticated.

  Finding state is durable, in the sentinel's existing `--store` file
  (schema v6, table `finding_state`): a diff with nowhere to persist
  would report everything `new` forever, so `--store` is required.
  State is cluster-scoped, so several clusters can share one store
  file: each run diffs and rewrites only the cluster named by
  `--cluster`. The multi-cluster watch path (#208) keeps its own
  in-memory state and does not feed this table yet. Design note:
  `docs/findings-diff-design.md`, summarized as DESIGN.md §9.5.

### Fixed

- A registry-wide fault now correlates into one incident even when most
  of its events never say what went wrong (#225). The registry-scoped
  storm added in 0.18.0 (#213) keyed only off failures whose message
  named a retryable cause — but kubelet states the cause once per object
  and then repeats itself causelessly. Replaying a real region-wide
  Artifact Registry 429 that hit seven workloads across two namespaces,
  only *two* of the seven carry a registry key. Two is below the
  formation threshold, so no storm formed and each would dig its own
  root cause. Cause evidence is now remembered per
  registry host as well as per object: a causeless `Back-off pulling
  image` inherits the host's known-retryable state, and the seven arrive
  as one incident.

  Only retryable causes propagate host-wide, and on a much shorter clock
  than per-object evidence — a bad tag is a statement about one image
  reference, not about the registry serving it, so it stays with the
  object that reported it. Objects keep their own evidence ahead of the
  host's, so a pod failing terminally during a rate limit still fires
  immediately.

## [0.18.0] - 2026-08-13

A correlation release, with one breaking change for anyone scraping the
sentinel's metrics. Three of the changes below attack the same failure
mode from different angles: one root cause producing more than one thing
to triage. A missing secret opened an enriched per-incident session for
the pod *and* a separate watchboard session for its Deployment — a
buffered warning now reattaches to a live incident sharing its
blast-radius ancestor instead (#220). A registry rate limit opened a
session per affected pod across unrelated namespaces, for a failure
kubelet clears by itself on its next retry — retryable pull failures are
now recognized as such, debounced rather than fired on sight, and
correlated into a single registry-scoped storm (#213, #216). Each is
strictly subtractive on the wire: no signal is lost, it lands somewhere
that already has the context.

Separately, one `lookout watch` process can now optionally watch several
clusters (#208) — `--clusters` or `--clusters-from`, each cluster an
independently supervised runner whose failure restarts only itself. One
sentinel per cluster remains the default and the recommendation; leave
both flags unset and nothing changes.

**Breaking (metrics):** every `lookout_*` series now carries a `cluster`
label. Dashboards and alerts that match those series by an exact label
set must add or ignore it — see the migration note under *Changed*.

### Added

- A watchboard warning now reattaches to a live incident sharing its
  blast-radius ancestor, instead of becoming a second session (#220).
  A missing secret on a live cluster produced exactly two things to
  triage for one root cause: a critical `FailedMount` on the pod, which
  opened an enriched per-incident session naming the missing secret,
  and an `objectstate.progress_deadline` on its Deployment — same
  failure, one level up — which §7.7 routed to the watchboard, where it
  became a digest entry in a *different* session with no pointer back
  to the diagnosis. `rollout.stall` followed and made it three signals
  across two sessions.

  At flush time the sentinel now asks whether a buffered warning's
  blast-radius ancestor (§7.5 classes 0–2: placement, owner chain,
  shared config/PVC) already owns a live per-incident session. If it
  does, the warning is delivered there as a `kind=family.member`
  followup — the §10.3 shape a cross-source dedup join already uses —
  and never becomes a digest entry. A flush whose every entry
  reattached creates no watchboard session at all. Strictly subtractive
  on the wire: one `Append` replaces a session create plus a digest
  inject.

  Flush time rather than route time is the whole trick. In the trace
  above the warning was buffered 60ms *before* the critical event
  opened its session, so a check at buffering would have found nothing;
  the batching delay the watchboard already imposes is what makes the
  correlation possible.

  Bounded and conservative by construction: at most one reattachment
  per source family per target incident per dedup window (the existing
  cross-source join budget), namespace-class ancestors never match (every
  incident in a namespace shares one), and storm-claimed sessions are
  never targets (§7.5 exists to collapse fan-out, not receive it). The
  reattached incident is bound to the session, so its §7.4 recovery
  outcome closes where its evidence landed. A failed followup inject
  falls back to the digest — never to silence.

  The stage rides the `--storm` topology graph and is inert without it:
  with `--storm-window=0` every warning digests exactly as it did
  before, and startup says which of the two is in effect. New metric
  `lookout_watchboard_reattached_total{kind}`.

- Image-pull failures are classified by error class, and the retryable
  ones are debounced (#213). 0.16.0's crash-loop gate deliberately
  exempted the whole image-pull family on the grounds that "a bad tag
  is persistent" — true of a bad tag, but the same family also carries
  registry rate limits (`429 toomanyrequests`, Artifact Registry
  per-region quota), 5xx, and connection timeouts, which kubelet
  clears by itself on its next retry (10s → 20s → 40s → …). Those were
  opening a session and firing an alert for an incident that no longer
  existed by the time anyone looked. The sentinel now reads the failure
  cause out of the message and sorts it into **terminal** (bad tag,
  `manifest unknown`, denied/unauthorized, `no space left on device`),
  **retryable** (429/quota, 5xx, i/o and TLS timeouts, connection
  reset), or **unknown**, and applies a new `--imagepull-transient-min-count`
  (default 3) to the retryable class only. Terminal and unknown causes
  still fire on the first event, so the gate can only ever delay a
  failure it positively recognizes as self-clearing. Set
  `--imagepull-transient-min-count=1` to restore 0.16.0 behavior.

  Because kubelet splits the incident across two events — the cause
  rides `reason=Failed`, which the default `--reason` allow-list drops,
  while the allow-listed `reason=BackOff` message carries no cause at
  all — the class is resolved per object ahead of the allow-list and
  remembered for 10 minutes, so the causeless back-off inherits the
  cause the `Failed` event named. This carry-forward is what makes the
  gate real rather than decorative; it applies to terminal causes too,
  which is why a bad tag keeps firing on its first back-off.

- Registry-wide pull failures correlate into one storm (#213). A
  retryable pull failure now contributes a synthetic `Registry/<host>`
  ancestor (e.g. `Registry/us-east1-artifactregistry.gcr.io`) to storm
  correlation, ranked ahead of the owner chain, so a quota exhaustion
  that hits pods across unrelated Deployments and namespaces forms a
  single registry-scoped storm instead of N unrelated sessions.
  Topology-only correlation could not group these: the members share
  nothing but the registry they pull from. Terminal failures do not get
  the key — two workloads with independently bad tags are two
  incidents.

- `lookout_events_filtered_total{gate}` counts every signal the filter
  drops, labelled by which rule dropped it (`reason_not_allowed`,
  `namespace_excluded`, `namespace_not_allowed`, `unhealthy_debounce`,
  `crashloop_debounce`, `imagepull_transient_debounce`) — so the new
  gates, and the pre-existing ones, are observable instead of silent.

- **Optional multi-cluster watch (issue #208).** One `lookout watch`
  process can now watch several clusters. Two mutually-exclusive flags
  select the fleet: `--clusters` takes comma-separated `name=endpoint`
  pairs (a bare endpoint derives a short name from its first DNS label),
  and `--clusters-from` discovers them from a `project` or
  `project/location` via the cloud provider's cluster API. Both need a
  Fleet-capable provider build (`-tags gke`); on GKE they authenticate
  kubeconfig-free with Application Default Credentials over each
  cluster's DNS control-plane endpoint (per-cluster RBAC still required).
  Each cluster runs as an isolated *runner* — its own clients, informers,
  sources, and store — supervised so one cluster's failure restarts only
  that runner (bounded backoff) and never ends the process; the new
  `lookout_runner_up` and `lookout_runner_restarts_total` metrics expose
  this. Project-tier sources (quota, notifications) run once per distinct
  project rather than once per cluster. **One sentinel per cluster
  remains the default and recommended deployment** — leave both flags
  unset and nothing changes. `--cluster-name`, `--kubeconfig`,
  `--in-cluster`, `--store`, and `--dedup-persist` are rejected in
  multi-cluster mode (they are inherently single-cluster).

### Changed

- **Breaking (metrics):** every `lookout_*` series now carries a
  `cluster` label whose value is `--cluster-name` (empty string when
  unset). This is groundwork for optional multi-cluster support (one
  sentinel watching N clusters, issue #208), but it lands for
  single-cluster deployments too — several sentinels scraped into one
  Prometheus are now filterable by cluster. **Migration:** dashboards
  and alerts that match `lookout_*` series by an exact label set must
  add/ignore the `cluster` label; set `--cluster-name` so the value is
  meaningful. One-sentinel-per-cluster remains the default and
  recommended deployment.

### Fixed

- The image-pull classifier could read a failure class out of the
  image reference instead of out of the error (#216, follow-up to
  #213). Two ways: `429` was matched as a bare marker, so any digits
  in a sha256 digest (about a 1.5% chance per pull), a tag like
  `:v429`, or an Artifact Registry `project_number` classified the
  failure retryable — holding a real, non-transient failure for three
  events; and a repository path such as `registry/denied-team/app`
  matched the terminal `denied` marker, firing a registry timeout
  immediately and denying it a `Registry/<host>` storm ancestor. The
  classifier now blanks the reference and all of its parts (path,
  tag, digest, and the copies kubelet repeats in `failed to resolve
  reference` and in the registry URL) before matching, and every
  retryable marker is a phrase rather than a status number — the
  registries that rate-limit say `429 Too Many Requests` or
  `toomanyrequests:` in words. A naked `: 429` with no reason phrase
  now classifies unknown and fires immediately, which is the safe
  direction. Blanking covers the percent-encoded copy too: a registry
  that authenticates per repository puts the path in a token-URL query
  (`?scope=repository%3Aproj%2Fteam%2Fapp%3Apull`), where only the
  delimiters are escaped and the path segments survive verbatim — so
  an Artifact Registry repository named `denied-team` still leaked the
  marker until the encoded form was blanked as well. Four verbatim GKE
  1.36 messages are pinned as tests, two of them captured from a live
  drill that also confirmed the end-to-end behaviour: a repository
  named `denied-team` behind an unreachable registry is now held by
  `--imagepull-transient-min-count` instead of firing on the first
  event, while a missing repository still fires immediately.

- Every row of the docs-site metrics reference rendered with a
  trailing `", unit: "` glued to its description. The generator
  derives names and help text by parsing `prometheus.Desc.String()`
  (its fields are unexported and it exposes no accessors), and
  client_golang v1.24 added a `unit` field between `help` and
  `constLabels` — which the greedy help match swallowed. The parse now
  matches each field exactly and treats `unit` as optional, so it
  survives both client_golang layouts. Docs-only; the metrics
  themselves were never affected. The bug was invisible because every
  existing guard compares generated output against generator output,
  making a parse bug self-consistent, so the parser now has a
  round-trip test against a real collector.

### Docs

- **Assessment of LangChain's `sre-agent` sample against k8s-lookout**
  (`docs/assessments/langchain-sre-agent.md`, a new `docs/assessments/`
  home for external comparisons). That project's Python utility layer
  serves roughly the purpose lookout serves for core-agent, so it is a
  useful mirror. Covers its agent topology (nine subagents over 56
  tools, dispatched only by LLM `task` calls), the finding that its
  production monitoring path bypasses those subagents entirely for a
  30-minute poll plus one Haiku call, a capability-by-capability
  head-to-head, and the architectural trade. Conclusion: lookout is a
  strict superset on incident detection; six capabilities are worth
  adopting (a missing-`Resources.Requests` census with LimitRange
  awareness ranks first), two are posture checks parked behind
  `fleet-audit-detectors-design.md` Open Question 1, and its 19
  mutating tools are a counterexample rather than a candidate — the
  sample's writer ClusterRole is effectively cluster-admin, gated only
  by an approval prompt.

- **`docs/roadmap-post-m5-sensors.md` status refreshed** — it was stale
  as a gap list and had been cited as a live one. Every Tier A–C item
  now carries ✅ shipped / ◐ partial / ○ open, verified against the
  tree: ten of twenty have shipped (#128, #129, #130, #131, #132, #134,
  plus §7.7 severity routing and the `--cluster-name` half of A.4).
  The shortlist table gains a status column; C.5 is marked event-half
  only, and C.2's audit-log attribution is noted as now unblocked by
  A.1 having landed. Tier D is unchanged as policy, with a
  clarification that the Gateway API *source* (#168) shipping does not
  touch its "no" on Gateway-API **graph kinds** — `pkg/graph` still has
  no gateway node or edge type.

## [0.17.0] - 2026-08-11

A naming release: the transition scaffolding is gone. The watch-path
sentinel began as core-agent's `k8s-event-watcher`, moved verbatim so an
existing deployment could swap the image with zero config change, and
kept that project's names — metric prefix, Kubernetes resource names,
log prefix — frozen for the duration. That transition is complete, so
everything now reads as `lookout`. This is a **breaking** change for
anyone running the sentinel: Prometheus dashboards/alerts on the old
`k8s_event_watcher_*` prefix and any tooling that addresses the
`k8s-event-watcher` Kubernetes resources by name must be updated — see
the migration note below. The flag surface, exit codes, RBAC rules,
ports, and the `k8s-event` inject wire shape are unchanged.

### Changed

- **BREAKING: retired the `k8s-event-watcher` transition naming.** The
  sentinel was moved verbatim from core-agent's `k8s-event-watcher` and
  kept that project's names for a drop-in image-swap during the
  transition; that period is over, so the names now read as `lookout`:
  - **Prometheus metric prefix `k8s_event_watcher_*` → `lookout_*`.**
    Every series is renamed (e.g. `k8s_event_watcher_events_seen_total`
    → `lookout_events_seen_total`). Dashboards and alerts referencing
    the old prefix must be updated — a scrape after upgrade shows only
    the new names.
  - **Kubernetes resource names `k8s-event-watcher` → `lookout-watch`**
    (Deployment, ServiceAccount, ClusterRole, ClusterRoleBinding, the
    `-capacity` Role/RoleBinding, NetworkPolicy) and the token Secret
    `k8s-event-watcher-token` → `lookout-watch-token`. A `kubectl apply
    -k` upgrade of an existing deployment creates the new-named
    resources alongside the old ones — delete the old set after
    cutover (`kubectl -n agent-triage delete deploy/k8s-event-watcher
    sa/k8s-event-watcher …`), or redeploy fresh.
  - The stderr log prefix is now `lookout watch:` (was
    `k8s-event-watcher:`) and the inject truncation marker is now
    `[truncated by lookout]`. The `--flag` surface, exit codes, RBAC
    rules, ports, and the `k8s-event`/`k8s-event-followup` inject wire
    shape are unchanged.

## [0.16.0] - 2026-08-11

A noise-reduction release for the watch path. A pod that lost a node
scale-up race would flap `BackOff` for a minute or two and self-heal —
but the sentinel canonicalized that first `BackOff` to
`CrashLoopBackOff` and opened an incident before the recovery tracker
could resolve it, firing an alert for a transient that no longer
existed. `lookout watch` now debounces the crash-loop family on the
leading edge, requiring the canonical `CrashLoopBackOff` reason to
reach `--backoff-min-count` (default 3) before opening a session; a
genuine crash loop climbs past it within seconds. The gate is
message-aware, so the image-pull family (`ImagePullBackOff` /
`ErrImagePull`) is deliberately not debounced — a bad tag is
persistent and still fires on the first event.

### Added

- Leading-edge debounce for the crash-loop family (#197): a transient
  `BackOff` — e.g. a pod losing a node scale-up race that self-heals in
  ~2 minutes — no longer opens a `CrashLoopBackOff` session and fires a
  noise alert before the recovery tracker can resolve it. A new
  `--backoff-min-count` (default 3) requires the crash-loop family
  (canonical `CrashLoopBackOff` — kubelet's repeating `BackOff` cycle,
  and `CrashLoopBackOff` itself) to reach that `Event.Count` before
  firing; a genuine crash loop climbs past it within seconds. The gate
  keys on the message-aware canonical reason, so the image-pull family
  (`ImagePullBackOff`/`ErrImagePull`, and `BackOff` on a bad image) is
  deliberately NOT debounced — a bad tag is persistent and should fire
  fast. Mirrors the existing `--unhealthy-min-count` probe-flap gate.
  Set `--backoff-min-count=1` to restore firing on the first event.

## [0.15.0] - 2026-08-10

A reliability release for the incident-open path. A new incident whose
enrichment bundle pushed the inject body past the core-agent daemon's
8192-byte per-inject ceiling was rejected `400 request body too large`,
leaving a bound-but-empty session with the loss visible only in
`inject_errors_total`. The dispatcher now measures every payload at
wire size and fits it under the ceiling before delivery — shedding the
enrichment bundle first, then truncating the message, never touching
identity or routing — so an oversized incident still opens with
(trimmed) context instead of nothing. The `--enrich-cap` default drops
16384 → 4096 to leave headroom under the double-JSON envelope, and a
new `--inject-max-bytes` lets operators align the ceiling with their
daemon without a rebuild.

### Fixed

- Oversized incident injects no longer silently lose their opening
  context (#198): a new incident whose enrichment bundle pushed the
  inject body past the core-agent daemon's 8192-byte per-inject limit
  was rejected `400 request body too large`, leaving a bound-but-empty
  session. The dispatcher now fits every payload under the ceiling
  before delivery, shedding least-signal-first — enrichment bundle
  dropped, then message truncated — while never touching identity, so a
  shrunk incident still routes, dedups, and closes. Shrinks are logged
  and counted (`k8s_event_watcher_inject_shrinks_total`).

### Changed

- `--enrich-cap` default lowered 16384 → 4096 so the enrichment bundle
  leaves headroom under the inject ceiling for the rest of the payload
  and the double-JSON envelope (#198).

### Added

- `--inject-max-bytes` (default 8192): the per-inject wire-body ceiling
  the dispatcher fits payloads to, so operators can align it with their
  daemon's limit without a rebuild (#198).

## [0.14.0] - 2026-08-10

A signal-coverage and security-posture release. The sentinel gains new
leading-indicator sources — Gateway API health (#168), GCLB/Ingress
health (#135), HPA autoscaling (#131), and a cluster bin-packing
capacity forecast — plus node-pressure/eviction watches in
object-state and a `family.member` followup on cross-source dedup
joins (#132); the signal schema grows 46 → 48 kinds, append-only. On
the security side, bundles now degrade to a documented, secret-free
partial under a narrowed role (#192): the one List pass behind
`bundle`, the `k8s_triage_workload` MCP tool, and enrichment's
scoped-list fallback tolerate a per-resource `Forbidden`/`NotFound`,
report what they dropped as a `skipped=` note, and expose
`--lists`/`--enrich-lists` knobs so an operator can withhold the broad
`secrets: list` grant and still get a useful bundle.

### Added

- Partial bundles under least-privilege RBAC (#192): `state.LoadCluster`
  — the one List pass behind `bundle` / the `k8s_triage_workload` MCP
  tool and enrichment's scoped-list fallback — no longer fails
  all-or-nothing when a single resource is denied. A per-resource
  `Forbidden` or `NotFound` now skips that resource and continues, so a
  watcher/daemon ServiceAccount can withhold the broad `secrets: list`
  grant (which returns full Secret values at the API level) and still
  get a useful, secret-free bundle instead of nothing. The dropped
  resources are reported honestly as a `skipped=` note on the
  `bundle.target` head finding (both `bundle` and enrichment), never a
  silent gap. Two new flags select coverage explicitly: `--lists` on
  `bundle` and `--enrich-lists` on `watch` take `all` (default), a
  comma-separated allowlist (`pods,deployments`), or subtractions
  (`all,-secrets`); an optional `--lists-preflight` /
  `--enrich-lists-preflight` runs a `SelfSubjectAccessReview` per
  resource to drop denied lists proactively (fewer 403s), falling back
  to the reactive skip if SSAR itself is not permitted. Non-Forbidden,
  non-NotFound errors still abort, and callers that pass no options
  (every non-bundle `state`/`triage` command) keep the strict
  all-or-nothing behavior unchanged.
- `gateway` signal source (#168 — Gateway API health, status
  conditions): the Gateway-API sibling of the `ingress` source. GKE
  steers most users to the Gateway API, whose programming failures
  never surface as the ingress-gce `Sync`/`Translate` events the
  `ingress` source keys on — they surface as `Programmed` /
  `Accepted` / `ResolvedRefs` status conditions reading `False` on
  `Gateway` and `HTTPRoute` objects. Two new kinds (signal-schema v1
  grows 46 → 48, append-only): `gateway.programming_failed` (a
  Gateway or listener held `Programmed=False` past the grace window —
  the load balancer/data plane is not being programmed; the analog of
  `ingress.sync_failed`) and `gateway.route_rejected` (a
  Gateway/listener or HTTPRoute parent held
  `Accepted=False`/`ResolvedRefs=False` — the route config never
  became routable; the analog of `ingress.translate_failed`). Fires
  only on SUSTAINED failure (`reason != Pending`, condition
  `observedGeneration` current, held past `--gateway-grace`, default
  5m) so a Gateway that is merely mid-provisioning stays quiet. Reads
  the CRs unstructured through a dynamic informer (no new dependency,
  the expiry-source precedent) and gates on the Gateway API CRDs via
  discovery: under `--sources=auto` it enables only where the CRDs are
  served, skipping with one loud line elsewhere (the grant is inert on
  clusters without the group). Shares the NEG half with `ingress`
  (`ingress.neg_failed` already fires for Gateway-backed Services —
  same NEG controller). New read-only `gateway.networking.k8s.io`
  list+watch grant in `deploy/12-clusterrole-watcher.yaml`; registers
  a §7.4 clearance observer (condition recovered / object deleted →
  cleared).
- `ingress` signal source (#135, half 1 — GCLB/Ingress health, event
  reasons): the ingress-gce controller's failure events, today the
  only in-cluster evidence that GCLB programming is failing while the
  Ingress object looks fine. Three new kinds (signal-schema v1 grows
  37 → 40, append-only): `ingress.sync_failed` /
  `ingress.translate_failed` (Warning `Sync` / `Translate` on an
  Ingress) and `ingress.neg_failed` (NEG sync/attach/detach/retry
  failures on a Service). The source owns these reasons with its own
  Warning-only Event informer (the capacity-source precedent) — a
  default k8s-events allow-list entry was disqualified because
  ingress-gce reuses reason `Sync` for Normal housekeeping events and
  the reactive path carries no event type. Rides the existing events
  grant (no new RBAC) and auto-enables under `--sources=auto`. The
  metrics half of #135 (LB backend unhealthy ratios) stays open.
- `kind=family.member` followup on cross-source dedup joins (#132):
  when a signal from a different source family attaches to an
  incident another source opened (e.g. capacity's `quota_blocked`
  folding into a `quota.forecast` session), the bound session now
  hears about it — a schema-stable followup carrying the joining
  signal's kind/reason/severity, the canonical family, the source
  family that opened the incident, and a `design_ref` for the join
  contract. At most one per source family per incident per dedup
  window; storm-claimed members never fan these out into the storm
  session. Additive schema-v1 change (v1 grows 40 → 41); previously
  the join followup reused the joining signal's own kind.
- Object-state now watches node pressure and eviction activity
  (#134): `objectstate.node_pressure` fires when a Node's
  MemoryPressure/DiskPressure/PIDPressure condition flips False→True
  (warning; one escalation to critical per episode when pressure
  sustains past 5m or an eviction burst hits the same node), and
  `objectstate.eviction_burst` folds 3+ pod evictions on one node
  within 10m into a single node-scoped signal instead of N pod-scoped
  ones. Both clear through the §7.4 recovery tracker — pressure when
  every pressure condition reads False, the burst when the eviction
  window drains.
- `capacity.cluster_forecast`: the capacity source now forecasts
  schedulable headroom per scheduling domain (GKE nodepool label,
  else zone, else the whole cluster) — the slope of summed pod
  requests over summed node allocatable, per CPU and memory
  independently, projected to "full in ~N hours" with the same
  linear-window machinery as `saturation.forecast` (warning at ETA
  ≤ 4h, critical at ≤ 1h, 3h regression window). Clears via the §7.4
  recovery loop when headroom recovers past hysteresis or the domain
  disappears. The source now also lists/watches nodes (already
  granted in the shipped ClusterRole). Part of #131.
- New `autoscaling` watch source (#131): HPA leading indicators read
  from `autoscaling/v2` status conditions, no events RBAC needed —
  `autoscaling.hpa_pinned` when an HPA has sat at maxReplicas with its
  metric still over target for 10 minutes (the autoscaler is out of
  headroom; escalates to critical at 30 minutes), and
  `autoscaling.hpa_metrics_dead` when the HPA's metrics pipeline
  reports `FailedGet*` for 15 minutes (autoscaling silently dead;
  warning-only). Both clear through the recovery loop when the HPA
  scales back inside its range / the pipeline computes replicas again.
  HPA *thrash* detection stays on the read path (`lookout triage
  events`). Auto-enabled under `--sources=auto` when HPA list/watch is
  granted; `deploy/12-clusterrole-watcher.yaml` grows the
  `autoscaling`-group grant.

### Fixed

- The failed-mount example scenario's verify no longer flakes when the
  FailedMount incident is absorbed into a node storm (#154): crashloop
  runs just before it on the same node, so inside the storm window the
  incident arrives as a `kind=storm` representative instead of a fresh
  `k8s-event`. The verify now accepts both routings, the same guard the
  image-pull scenario already carries.

## [0.13.0] - 2026-07-31

The adoption release, driven by feedback from the first outside users:
the docs now read as user docs — the three surfaces (the `lookout`
CLI, the MCP server, the in-cluster sentinel) are named up front, and
internal milestone references are gone from prose and runtime strings
alike; the sentinel installs with one `kubectl apply -k`, no clone;
the site publishes an agent-optimized surface (`llms.txt`, a curated
`/agents/` guide, and a 20-minute tutorial whose every output block
was captured live); and releases now ship prebuilt workstation
binaries for Linux, macOS, and Windows in both flavors, with
keyless-signed checksums.

### Added

- Prebuilt release binaries: every release now attaches workstation
  binaries for linux amd64/arm64, macOS amd64/arm64, and windows
  amd64 — in both flavors (`lookout_*` GCP-free, `lookout-gke_*`
  with the GKE provider) — with a keyless-signed SHA256SUMS.
  `gh release download -R go-steer/k8s-lookout -p 'lookout_*_<os>_<arch>.tar.gz'`.

- Agent-facing docs surface: the site now publishes `llms.txt`,
  `llms-full.txt`, and `llms-small.txt` (llmstxt.org convention, via
  starlight-llms-txt), a curated "Using k8s-lookout from an AI agent"
  entry page (`/agents/`), and a ~20-minute end-to-end tutorial
  (`/getting-started/tutorial/`) built on `examples/` with real
  captured output — kind cluster, staged crashloop, user-invisible bad
  deploy, and the verified `resolved` closing the loop.

- `deploy/kustomization.yaml`: the sentinel now installs without a
  clone — `kubectl apply -k "github.com/go-steer/k8s-lookout/deploy?ref=vX.Y.Z"`.
  From a clone, use `kubectl apply -k deploy/` — `apply -f` on the
  directory no longer works (it chokes on the kustomization file);
  `examples/sentinel/up` updated accordingly.

### Changed

- The docs site now reads as user docs: the landing and getting-started
  pages name the three surfaces (CLI, MCP server, sentinel) explicitly,
  install leads with the quickest path per audience, and internal
  milestone/project references were swept from prose and runtime strings
  (metric help text, `--enrich-cap`/`--diff` help, the signal-kind
  ledger). Captured drill output is unchanged.
- `lookout triage spec --diff` now says "not yet implemented" instead of
  citing an internal milestone; behavior is unchanged (it was never
  implemented).

## [0.12.0] - 2026-07-30

Two new watch sources and the fixes from the first real-cluster
evaluation (GKE Autopilot, issues #144-#146): the `workload` source
(failed Jobs, dead CronJob schedules) and the `notifications` source
(GKE upgrade events and security bulletins); the RBAC probe now
repeats the authorizer's own reason instead of coaching RBAC widening
for platform denials, and saturation degrades its PVC dimension on
Autopilot instead of dying; build identity (version+commit+date) is
stamped everywhere including the sentinel's first log line; the
deploy manifest is current and auto-sourced; releases now publish
GitHub Release objects and the workflow guards the manifest pin and
the flavor tags (the v0.11.0 `:latest` mispointing cannot recur).

### Fixed

- The startup RBAC probe no longer misdiagnoses platform denials as
  missing grants (#145): SelfSubjectAccessReview reasons now surface
  verbatim in probe failures — on GKE Autopilot, Warden's
  "managed-namespaces-limitation" denial of `nodes/proxy` reads as
  the platform policy it is, instead of an instruction to widen RBAC
  that no grant can satisfy. The saturation source's `nodes/proxy`
  requirement is now optional: on Autopilot the source runs with
  CPU/memory forecasting (`metrics.k8s.io`) and reports the PVC
  dimension degraded, rather than being disabled (or, under an
  explicit `--sources` list, crash-looping the sentinel).

### Added

- Build identity, core-agent style (#146): `lookout version` and the
  new `--version` flag report `lookout vX.Y.Z (commit <sha8>, built
  <date>)`; release images stamp version + commit + date;
  `go install` builds fall back to Go's embedded module/VCS metadata
  instead of the literal `dev`; and the sentinel logs its build
  identity as its first startup line, so a running pod is
  identifiable from `kubectl logs` alone.

### Changed

- `deploy/51-deployment-watcher.yaml` now pins the current release
  (it sat at v0.1.0 for eleven releases, #146) — the pin is bumped by
  each release-cut commit and enforced by the release workflow's
  preflight guard — and rides the binary's `--sources=auto` default
  instead of an explicit source list: the Autopilot crash-loop in
  #145 was auto-skippable. NOTE: auto never enables `token-burn`, so
  the shipped manifest no longer watches the daemon cost stack by
  default — re-pin the explicit list (documented in-file) to keep it;
  strict fail-fast deployments re-pin for §11 semantics anyway.

- New `notifications` watch source (issue #130, explicit-only like
  `quota`): reads the provider's cluster-notification stream — GKE's
  notificationConfig Pub/Sub topic via a new `notifications` provider
  capability and `--notifications-subscription`. Upgrade events are
  store-recorded (info) so incident windows correlate with upgrade
  windows; `UpgradeAvailableEvent` is recorded for pre-warning;
  security bulletins land on the watchboard (warning). Backlog older
  than 1h at receipt is dropped loudly, never replayed as live
  signal.

### Fixed

- Release pipeline: the `-gke` matrix leg no longer claims the bare
  `:latest` tag. docker/metadata-action's implicit `latest=auto`
  added `:latest` on any release tag in BOTH flavor legs, so
  whichever leg pushed last owned it — on v0.11.0 that left
  `:latest` pointing at the gke-flavor digest (breaking the README's
  ":latest = GCP-free default" contract) and failed the default
  leg's signature verify. `flavor: latest=false` makes the explicit
  `latest` / `latest-gke` entries the only source of those tags.

## [0.11.0] - 2026-07-30

An interop-fix release. The injector's bodyless `POST /sessions`
now declares `Content-Type: application/json`, which core-agent's
browser-CSRF guard (shipped in its 2.8.0-dev.1) requires on every
state-changing attach request — without it, every per-incident
session open against a current daemon failed at dispatch with 415
(#139). `v0.11.0` is therefore the watcher floor for core-agent ≥
2.8.0-dev.1. Also ships `stab drift --identity` audit attribution
behind the new `audit` provider capability (#128).

### Fixed

- Session create against core-agent ≥ 2.8.0-dev.1 no longer fails
  with 415. The daemon's browser-CSRF guard (core-agent #431)
  requires `Content-Type: application/json` on every state-changing
  request — including the bodyless `POST /sessions` — and the
  injector's `CreateSession` didn't send it, so every per-incident
  session open failed at dispatch (`status 415: unsupported media
  type`). The inject path already sent the header; only session
  creation was affected.

### Added

- New `workload` watch source (issue #129, on by default under
  `--sources=auto`): `workload.job_failed` fires on a Job's `Failed`
  condition (`BackoffLimitExceeded`, `DeadlineExceeded`, …) and
  `workload.cron_missed` when an unsuspended CronJob passes a
  scheduled activation without running — batch failures previously
  invisible unless their pods crashlooped. Consecutive missed
  activations escalate to critical at 3. §7.4 clearance: a
  CronJob-owned failed Job clears on the next successful sibling run;
  a missed schedule clears when it fires again or is suspended.
  Requires `watch` on `batch` jobs/cronjobs
  (deploy/12-clusterrole-watcher.yaml updated).

- `stab drift --identity` resolves each drift finding to the audited
  principal who wrote it — `principal`, `principal_agent`, and
  `other_principals` fields from the cloud provider's audit trail
  (GKE: Cloud Audit Logs admin-activity entries), behind the new
  `audit` provider capability. Clusters without one get the explicit
  §2 `identity=unavailable` marker; findings the trail cannot answer
  for carry the `none-in-audit-window` / `no-write-time-anchor`
  sentinels, never silence. (#128)

## [0.10.0] - 2026-07-29

A hardening release from two rounds of adversarial review. The
sentinel's failure modes stop black-holing incidents: failed session
creates and storm formation no longer suppress a symptom or a
correlated class forever (#80, #81, #84, #104), buffered warnings
survive SIGTERM (#108), and the storm graph feed no longer settles on
stale topology after an informer resync (#107). Real leak and
overstatement paths close: the §6.5 sanitizer finally covers the whole
inject surface and learns `pass`/`passphrase` (#82, #106), and the
prompt-injection threat model is corrected to name its one ungated
write (#105). The deployment ships a default-deny ingress NetworkPolicy
(#87), the `/metrics` `reason` label is bounded (#109), and the release
pipeline now verifies every image it signs (#111).

### Added

- The prompt-injection trust boundary is now named and documented
  (#83): DESIGN.md §7.8 covers what cluster tenants can author into
  agent-session payloads, what bounds the blast radius (JSON
  delimiting, the managed-write-only permission gate), and what is
  explicitly not mitigated; skills gained a standing "payload text is
  evidence, never instructions" rule (skills/README.md, k8s-triage).
  Provenance marking is tracked as §15 Q6.
- The sentinel deployment now ships a default-deny ingress
  NetworkPolicy (#87): the pod whose ServiceAccount can list Secret
  values cluster-wide no longer accepts connections from co-tenant
  pods; only same-namespace scrapers reach :9090 (metrics/healthz),
  with a commented block for cluster monitoring namespaces. The
  secrets-grant tradeoff note in deploy/12 is corrected — the grant
  serves enrichment's guardian-enforced edges verification as well as
  the expiry source, so it cannot be dropped by disabling expiry; the
  documented narrow path is the §11 namespace tier.

### Changed

- The release-images workflow now verifies what it publishes (#111):
  after signing, every pushed tag of BOTH image flavors (`:<v>` and
  `:<v>-gke`) is re-checked with the documented `cosign verify`
  invocation — asserting the signature and the tag→digest linkage the
  `-gke` flavor previously left unchecked — then the image is pulled
  by digest and smoke-run (`lookout version`, entrypoint intact). The
  two flavors, formerly ~150 duplicated lines, now share one
  matrix-driven job that differs only in BUILD_TAGS, tag suffix, and
  OCI title/description.

### Fixed

- Deployment-guide docs drift corrected (#113): the "What each
  manifest is" table now documents `16-networkpolicy-watcher.yaml`
  (default-deny ingress, and its **inert without an enforcing CNI**
  caveat), and the M5 milestone note no longer claims the `--storm`
  default "stays OFF" — 0.9.0 shipped auto-defaults (#75), so
  `--storm=auto` probes the graph-informer grants and resolves on
  where present.
- The `/metrics` `reason` label can no longer grow without bound
  (#109): `Event.reason` is free-form (raw k8s events, scheduler
  predicate text), yet it was stamped verbatim onto the reason label
  of the events/inject counters — one Prometheus series per distinct
  reason string. A runtime distinct-value cap now keeps the first 100
  distinct reasons and collapses the rest to `other`, bounding
  cardinality without a static allowlist to maintain.
- Buffered watchboard warnings are no longer dropped on shutdown
  (#108): the interval-flush loop ran in a fire-and-forget goroutine,
  so on SIGTERM the sentinel could exit before that goroutine's final
  best-effort flush landed. The shutdown path now joins the loop and
  blocks on its last flush (bounded by the existing 3s timeout).
- The storm-correlation graph feed no longer settles on stale topology
  after an informer resync (#107): arming set `armed=true` and dropped
  the lock before replaying the pre-arm buffer, so a live delta racing
  that window was queued ahead of the buffered initial-sync deltas and
  a stale buffered placement could clobber a newer live change for the
  same object. Arm-and-replay now runs under a single critical section,
  guaranteeing buffered deltas always precede live ones.
- The prompt-injection threat model no longer overstates its
  guarantees (#105): DESIGN.md §7.8 and principle 6 claimed *every*
  agent write — triage-status records included — routes through the
  daemon's permission gate. `lookout triage status` actually writes the
  sentinel's `--store` directly and ungated, and a hostile
  `--severity-override` can suppress paging for the affected
  incident/object until the §7.4 recovery flip. The docs now name this
  ungated third write and its scoped paging-suppression effect, and the
  MCP surface stops advertising the write tool `k8s_triage_status` as
  `ReadOnlyHint:true` (new `checks.Command.Writes` marker) so
  convention-following clients no longer auto-approve it as a read.
- The secret sanitizer now masks `pass`/`passphrase` env names and
  flags (#106): env vars like `DB_PASS`, `PG_PASS`, `REDIS_PASS`, or
  `SSL_PASSPHRASE` holding a low-entropy human password (below the
  shape/entropy heuristic) previously leaked verbatim through `triage
  spec`, enrichment specs, and MCP output because the credential word
  list only had `password`/`passwd`/`pwd`. Both the env-name path and
  the `--db-pass=`/`--ssl-passphrase` flag path now cover them, with
  whole-word/segment anchoring so `BYPASS`, `COMPASS`, and `--bypass`
  are untouched.
- Storm suppression now holds when a storm's session create fails
  (#104): the #94 storm retry and the #84/#96 unbound-retry did not
  compose — a session-less storm member's next duplicate passed the
  unbound-retry guard and opened a competing per-incident session,
  the §7.5 N-session fan-out. The dedup result now carries the storm
  fingerprint so the guard excludes storm-claimed members (recording
  them as `storm-member`, session-less until the storm's retry-on-
  attach reopens it), the failed-formation path now marks the storm
  trigger's dedup entry so its duplicates are recognized too, and the
  §9.1 store record on that path is restored.
- A failed session create for a new per-incident symptom no longer
  suppresses it forever (#84): the unbound dedup entry left behind by
  the failed open black-holed every later event for the key, because
  the case-3 LastSeen refresh kept a steady symptom stream inside the
  dedup window indefinitely (and `--dedup-persist` carried the unbound
  entry across restarts). The dispatcher now retries the open on the
  next duplicate — the per-incident mirror of #81's storm-path retry —
  binding, tracking, and recording exactly as the original open would
  have.
- Saturation, quota, and token-burn forecasts no longer fire false
  CRITICALs on flat or near-flat series (#80): the ETA conversion
  overflowed `time.Duration` when headroom/slope exceeded ~292 years —
  on amd64 the float→int64 conversion wraps to a *negative* ETA that
  read as "already breached", so the epsilon slope least-squares
  leaves on an idle pod's constant memory could open a critical
  incident session (and draft a quota increase). Projections beyond
  the representable horizon now read as no projection, via one shared
  clamp (`saturation.ETAFromSeconds`) at all three sites.
- A failed session create at storm formation no longer black-holes
  the correlated incident class (#81): the correlator commits the
  storm before the open, so a transient daemon outage at exactly that
  moment left a session-less storm that suppressed every later
  correlated incident (each attach refreshed the idle TTL, so the
  suppression outlived any ongoing burst). The dispatcher now retries
  the open on each subsequent attach and, on success, completes the
  interrupted formation — binds the session, rebinds and re-tracks
  every member, and delivers the owed supersede pointers. No Append
  is ever issued against an empty session id.
- The §6.5 sanitizer now really covers the inject surface (#82):
  incident, followup, triage-regressed, resolved, and storm payloads
  masked nothing — an event message carrying a URL password, JWT, or
  auth header reached the per-incident agent session verbatim, despite
  the "every payload on every surface" design claim (only the
  enrichment bundle was sanitized). Cluster-sourced free text (event
  messages, label values) is now masked at dispatcher payload
  assembly; innocent content passes through byte-identical, so the
  frozen wire shape is unchanged.

## [0.9.0] - 2026-07-28

The sentinel now configures itself: `--sources` and `--storm` default
to `auto`, probing what the deployment's RBAC actually grants. And the
repo grows a runnable e2e layer — `examples/` deploys the sentinel
against real workloads on kind, drives ten real failures, and asserts
on the wire; CI runs a smoke subset on every merge to main and the
full set weekly, non-blocking.

### Added

- `examples/` — a runnable e2e layer between the unit/contract suites
  and the human-run `dev/drills/` runbooks (#76): a kind recipe
  (metrics-server, image pre-pull, `--build` for a from-HEAD image), a
  sentinel + capture-stub deploy that applies the shipped `deploy/`
  manifests unmodified, the `lookout-demo` victim workloads, and ten
  inject/verify/revert failure scenarios (crashloop, image-pull,
  failed-mount, oom, pending, cert-expiry, pdb-gridlock,
  endpoints-empty, bad-rollout, node-failure) — each verified on BOTH
  surfaces: the schema-v1 inject wire via the stub capture, and the
  read-path CLI. Plus `examples/e2e` (the driver), an agent-harness
  guide (skills / `lookout mcp` / plain CLI, with per-scenario
  prompts), and GKE staging deltas in `examples/gke/`. Every script
  refuses to run unless the kubectl context is the examples cluster.
- Non-blocking kind e2e in CI (#77, #78):
  `.github/workflows/e2e-kind.yml` builds the image from HEAD and runs
  a smoke subset (crashloop, failed-mount, bad-rollout) on every push
  to main plus the full set weekly; failures upload the wire capture +
  sentinel log as artifacts and open an issue. PR presubmits stay
  hermetic — a live cluster never gates a PR (AGENTS.md testing
  convention amended to say exactly that).

### Changed

**Default-pin note (2026-07-27, zero-deployed-users policy):** the two
flag-default changes below amend post-M0 flag-default pins CLEANLY
ONCE, with the pin tests updated deliberately (dated policy comments in
`internal/watch/sources_flag_test.go` / `storm_dispatch_test.go`). The
M0 frozen flag surface (`TestFlagSurfaceFrozen`, the 19 predecessor
flags) is untouched — `--sources` and `--storm` postdate it. All frozen
wire pins are byte-identical.

- `--sources` now defaults to `auto` (was `k8s-events` only):
  probe-and-enable across the seven portable sources (k8s-events,
  object-state, rollout, saturation, degradation, expiry, capacity) —
  each candidate's §11 RBAC probe passing enables it, and saturation
  additionally requires the metrics.k8s.io API in discovery. Misses are
  skipped with one explicit startup line naming the source, the missing
  grant/API, and the fix; the summary block always prints (enabled
  lines included). `k8s-events` failing its probe is fatal — a sentinel
  that cannot watch events is misdeployed. `quota` (project tier) and
  `token-burn` (core-agent cost stack) are never auto-enabled. Explicit
  lists keep the frozen semantics exactly: a named source's probe
  failure is fatal, and `--sources=k8s-events` reproduces the old
  default byte-for-byte.
- `--storm` now defaults to `auto` (was off) **and changes syntax**:
  the flag is a string taking `auto|on|off` (`true`/`false` accepted as
  aliases). auto probes the graph informer grants
  (pods/nodes/replicasets list+watch) — present resolves on, missing
  resolves off with a loud line; `--storm=on` keeps the old fatality.
  The resolution is independent of object-state (the graph feed runs
  its own informers; factory sharing is an optimization). BREAKING
  SYNTAX: bare `--storm` (valid bool syntax before) now errors — write
  `--storm=on`; drills and docs updated.
- `deploy/51-deployment-watcher.yaml` now ships the full capability
  surface explicitly: all seven portable sources plus `token-burn`,
  `--storm=on`, and `--store=/var/lib/lookout/lookout.db` on an
  emptyDir volume (commented PVC alternative for durable post-mortems).
  Explicit on purpose — the manifest ships alongside the full RBAC, so
  a grant gap should fail loudly, not skip. The image-swap upgrade path
  for predecessor deployments is unchanged.

- Docs site: plain-language rewrite of the entry points for first-time
  readers — new landing page (problem, what lookout does, one real
  output sample, audience router), a "How lookout thinks" overview
  replacing the Concepts section stub, orienting introductions on the
  Getting started / Guides / Operations indexes (plus a symptom-based
  "which guide do I need" table), and plain-register opening paragraphs
  on every concepts detail page. Writing only: no command, flag, or
  reference-content changes; all sample output is pre-existing captured
  output.

- Docs: removed references to the external fleet project by name —
  fleet-rollup rationale now uses generic phrasing ("the fleet layer",
  "a fleet-level consumer") throughout docs, comments, and test text.
  No functional change; all frozen pins and goldens are byte-identical.

## [0.8.0] - 2026-07-27

Adopts the improvements kube-agents made to their in-tree copy of the
k8s-event-watcher (their #329/#382/#406), re-baselining the affected
frozen pins once under the zero-deployed-users policy: message-aware
reason canonicalization, a --dry-run that actually watches, the `type`
payload field, ErrorHandlers hygiene, and persist-corruption tolerance.

Adopted four fixes and one wire-contract addition from kube-agents'
in-tree copy of the k8s-event-watcher (their #329/#382/#406), with a
one-time re-baseline of the affected frozen pins.

**Re-baseline note (2026-07-27, standing policy for this change):**
there are zero deployed consumers of lookout today (only kube-agents'
watcher fork and the core-agent demos), so the byte-frozen M0 inject
pins, the webhook wire pins, and the schema-v1 `Payload` field ledger
were amended CLEANLY ONCE — no migration machinery, no compat shims.
Each amendment is dated and recorded in
`docs/signal-schema-v1.md` §Amendments; the `Fingerprint` recipe and
its pinned cross-cluster vectors are untouched.

### Added

- `type` field on the wire (`inject.Payload.Type`, json `type`): the
  k8s `Event.Type` (`Normal`/`Warning`), populated by the k8s-events
  source via the new `engine.TriageEvent.Type`. Positioned after
  `context` and NOT omitempty, matching kube-agents' watcher wire
  byte-for-byte; empty for synthetic source signals (they observe
  transitions and forecasts, not Events). The M0 byte-exact pins and
  the webhook wire pins were re-baselined once for it (see the note
  above). Scan-side `emit.Finding` deliberately does not gain the
  field — scan findings aren't Events.

### Fixed

- Message-aware reason canonicalization
  (`engine.CanonicalReasonForEvent`): kubelet emits the generic
  `BackOff`/`Failed` reasons for both crash-loop and image-pull
  cycles, and only the event message disambiguates them. Pull-shaped
  messages (`Back-off pulling image …`, `Failed to pull image …`,
  `Error: ErrImagePull`, `Error: ImagePullBackOff`) now classify as
  `ImagePullBackOff` — one image-pull failure is ONE incident (one
  dedup slot, one session, one fingerprint class), not a parallel
  session per reason variant. The dispatcher computes the canonical
  pipeline key once per signal (`TriageEvent.CanonicalKey`) and
  threads it through dedup, storm bookkeeping, triage regression
  state, watchboard binding, and recovery tracking; `lookout triage
  events` (pull path) and the store's `canonical_reason` column use
  the same message-aware class. Wire payloads keep the original event
  reason, and the messageless `engine.CanonicalReason` mapping is
  unchanged for reason-only callers.
- `--dry-run` actually watches: the sentinel now builds the kube
  client and runs the full pipeline (informers, sources,
  filter/dedup/routing, recovery) in dry-run, printing inject
  payloads to stdout instead of calling the daemon/sink — previously
  it skipped the kube client entirely and validated flags against an
  idle process. Dry-run therefore now requires cluster access, like a
  normal run (help text, reference page, and getting-started docs
  updated).
- `runtime.ErrorHandlers` in the k8s-events source is now APPENDED
  to instead of replaced: the old assignment clobbered client-go's
  package-global handler list for every other informer consumer in
  the process — a real multi-source bug now that one binary runs many
  informer-backed sources.
- Corrupt `--dedup-persist` snapshots no longer refuse to boot the
  sentinel: an unparseable file is logged and the cache starts fresh
  (the code previously returned the unmarshal error out of
  `NewDedupCache` while its comment promised "start fresh" — a
  crash-loop on corruption). The version-tolerant loader behavior is
  unchanged; a corrupt-file fixture test pins the new path.

## [0.7.0] - 2026-07-26

Pluggable agent sinks: the watch-path's two-verb runtime contract is now
explicit (docs/agent-sink-design.md). core-agent remains the wire-identical
default; `--sink=webhook` delivers the same frozen schema-v1 payloads to any
HTTP receiver. Plus the docs-site Integrations page.

### Added

- `docs/agent-sink-design.md` — design note settling the agent-sink
  contract: the two verbs the watch-path requires of any agent runtime
  (open an incident context, append to it; plus an optional usage query
  for token-burn only), the `pkg/inject` Sink interface with the
  core-agent HTTP client as the wire-identical default (frozen pins as
  the regression proof; additive `--sink`/`--sink-url`/
  `--sink-token-env` flags), the webhook wire contract
  (`POST /incidents`, `POST /incidents/<id>/events`, Bearer auth,
  stateless receivers legal), and the out-of-scope list (per-framework
  adapters per the no-speculative-surface rule, acknowledgement
  semantics beyond HTTP status, multi-sink fanout). Linked from the
  repo-map design-notes list.
- Docs site: Integrations page (Getting started, step 6) — consuming
  the read path from any MCP client (generic config shape + Claude Code
  one-liner), from shell-capable agents via the CLI contract, and
  skills portability; receiving the watch path anywhere via the webhook
  sink, with a curl-able example exchange built from captured milestone
  payloads and `dev/drills/stub-daemon.py` as the runnable reference
  receiver. core-agent remains the first-class default.
- Pluggable agent sinks: `pkg/inject` now exposes the two-verb
  `Sink` interface (`OpenIncident` + `Append`) every sentinel inject
  routes through, with two implementations selected by the new
  additive `--sink` flag (default `core-agent` — byte-identical wire
  and unchanged flag semantics for every existing deployment; all
  frozen wire pins pass untouched). `--sink=webhook` delivers to any
  generic HTTP receiver at `--sink-url`: `POST <url>/incidents` opens
  an incident with the signal-schema v1 payload JSON as the request
  body (the exact bytes that ride inside the core-agent envelope's
  `message` — never wrapped), `POST <url>/incidents/<id>/events`
  appends follow-ups, optional Bearer auth via `--sink-token-env`.
  Receivers answer 2xx with `{"id":"<opaque>"}`; stateless receivers
  that return no id get locally generated ids (logged once). https is
  strongly recommended; plain http is allowed with a loud startup
  warning. The webhook wire is pinned byte-exact
  (`internal/watch/webhook_dispatch_test.go`) and frozen like the
  daemon envelope. Transport posture (10s timeout, otelhttp-wrapped,
  no retries) is shared with — and identical to — the core-agent
  client.
- `k8s_event_watcher_sink_info{sink}` gauge (value 1 on the active
  sink). Metrics decision: the frozen operation counters
  (`session_creates_total`, `inject_errors_total`, …) stay
  sink-agnostic with their exact names and label sets — the sink is
  process-level config, so a per-request `sink` label would add a
  constant-valued dimension and change existing series identities;
  the info gauge carries it instead.

### Changed

- `--sink=webhook` validation: `--mode`, `--target-session`, and
  `--owner` are core-agent session concepts and are rejected with the
  webhook sink; `--daemon-url`/`--token-env` are no longer required
  when it is selected. The token-burn source requires the core-agent
  sink (its §12 cost stack is the daemon's attach API): with
  `--sink=webhook` it idles with a loud startup message instead of
  running.
- Watchboard rotation on a stateless sink (webhook) opens the
  successor incident WITH its first digest and appends the
  `watchboard.rotated` lineage pointer to the closed incident
  afterwards — a generic receiver has no create-empty verb. The
  core-agent sink keeps the frozen §15 Q2 wire order (successor
  session first, lineage pointer before the successor's first digest)
  via its `inject.SessionOpener` capability; the existing rotation
  pins pass unchanged.

## [0.6.1] - 2026-07-26

End-user documentation site (Astro Starlight, mirroring core-agent's
stack) with a generated command reference, scenario guides authored
from the milestone drill evidence, and operations documentation; plus
two post-M5 fixes surfaced by the repo-map verification pass.

### Added

- Docs site: Getting started and Operations sections (replacing the
  scaffold placeholders). Getting started: install (image flavors +
  cosign + `go install` + the entrypoint/image-swap contract), first
  reads against a kubeconfig (`health` / `triage delta` with the
  captured kind outputs), deploying the sentinel (per-manifest table,
  §11 tier table, namespace-tier loud-failure semantics, the
  capability flag walkthrough), connecting to core-agent (session/
  inject contract, per-incident vs shared, the M0 wire capture), and
  MCP setup (stdio + loopback HTTP, the non-loopback refusal, the full
  tool↔command table). Operations: the occurrence store (contents,
  bounds, distroless store-copy procedure, `--at` queries, epoch
  semantics across restarts), the watchboard (digest cadence, size-
  based rotation lifecycle, lineage), drills & verification (per-
  runbook map into `dev/drills/`), observing lookout (alerting table
  over the metrics surface, startup-log checklist), and
  troubleshooting (RBAC probe failures, source-by-source requirements
  table, startup errors verbatim with fixes, the `unavailable`
  markers). All command/flag/metric detail links into the generated
  Reference section; every quoted output is a captured one from the
  milestone records or README.
- `docs/repo-map.md` — contributor/maintainer architecture map: repo
  layout with per-directory responsibilities, the read-path and
  watch-path data flows, the frozen-contract → guardian-test table,
  the provider-boundary/build-tag scheme, the generated-outward doc
  machinery, the §13 testing-conventions map, and the known
  design-vs-implementation divergences in one place. Linked from
  AGENTS.md "Start here" (read DESIGN.md for the spec, repo-map.md
  for the tree) alongside a trim of the AGENTS.md milestone
  archaeology now covered by `docs/milestones/`.
- Docs site Concepts and Guides sections filled in (the scaffold PR's
  placeholders): six concept pages authored from DESIGN.md and the
  design notes (architecture, topology graph, signals & fingerprints,
  the closed loop, sanitization guarantees, portability & providers)
  and six problem-first scenario guides built from the milestone
  exit-drill evidence with real captured output, abridged and never
  invented (broken workload — M1; stuck rollout — M3 drill A; resource
  exhaustion — M3 drill B; node failure — M2; what-changed post-mortem
  — M3 drill C; capacity & quota — M4), each guide cross-pointing its
  matching agent skill.
- `skills/k8s-capacity` — the §4.4 capacity/quota workflow skill that
  never shipped with M4/M5 (tracked as a repo-map divergence, now
  closed): the cloud stockout/quota/ipspace sweep, the
  stockout-vs-quota remedy split, pending-pod dedup families, reading
  `quota.forecast` + the attached `quota_increase_draft`, filing
  through the daemon's permission gate, and recording the conclusion
  via `triage status`. References generated (`dev/tools/gen-skill-refs`
  now registers the `cloudcheck` command group), skilldoc contract
  tests cover the new doc's command lines and golden snippets.

### Changed

- README rewritten user-facing: quickstart for both halves (a real
  abridged `lookout health` run against a kind cluster with only a
  kubeconfig; `kubectl apply -f deploy/` for the sentinel), the full
  per-command surface table with provider-gated entries marked and
  the vanilla-Kubernetes degradation shown verbatim, image flavors +
  cosign verification, and documentation pointers — milestone
  narration moved out to `docs/milestones/`.
- End-user docs site under `docs/site/` (Astro Starlight, stack mirrored
  from core-agent: light-only theme, remark-prepend-base, GitHub Pages
  deploy via the new `Docs` workflow). The Reference section is generated
  by `dev/tools/gen-site-docs` (`internal/sitedoc`) from the same
  declarations that produce `--help`, the MCP schemas, and the skill
  reference stubs: one page per registered command, the full
  `lookout watch` flag table (derived from the live flag surface via the
  new `internal/watch.FlagInventory`), the signal-kind catalog (from the
  v1 ledger, now exported as data in `pkg/inject/schema` and shared with
  the freeze tests), and the Prometheus metrics table (names + help
  derived from the live collectors via `internal/watch.MetricsInventory`).
  A drift test in `internal/sitedoc` fails CI when committed pages differ
  from regeneration. `dev/tools/docs-lint` (dropped at M0) is restored —
  mirrored from core-agent, adapted to this tree — and wired into
  `dev/tools/ci`, `dev/ci/presubmits/verify-docs-lint`, and the new
  `Docs lint` workflow; `ci.yml`/`ci-docs.yml` path lists now let
  docs-site-only changes skip Go CI with required checks staying green.

### Fixed

- `lookout health`'s control-plane category now delegates to the
  shipped `perf probe` packs (the §5 "control-plane latency (perf
  probe packs)" row) instead of always reporting the M4-era
  `unavailable`: with a Metrics-capable provider it runs the
  apiserver pack (p99 by verb/resource — the cheapest meaningful
  control-plane read), scores `degraded` with the breaching series
  in `perf probe`'s exact finding shape, and `healthy` when queries
  succeed with no breach. The honest `unavailable reason="…"`
  remains only when the capability is genuinely absent — no
  provider / no metrics capability (reason text drops the stale
  "(M4)"), or the metric positively missing from the workspace (the
  pack_unavailable case: GKE control-plane metrics not enabled).
  Scorecard line shape unchanged; a real backend failure fails the
  scan like any other category's read error.
- `lookout watch` now stamps the §8 zone/project deployment
  identity: additive `--project`/`--zone` flags for vanilla
  clusters, blanks filled from a compiled-in provider's metadata
  (the new optional `cloud.Identity` surface — the gke provider
  resolves config pins, well-known env vars, then the GCE metadata
  server). Precedence: explicit flag > provider metadata > empty.
  Source-namespaced payloads and signal fingerprints carry real
  zones in-cluster, completing the (fingerprint,
  cluster/project/zone) fleet-rollup join. Zone participates in the
  fingerprint hash, so a deployment that starts stamping a zone
  re-keys its incident classes once; deployments that stamp nothing
  keep their zone-less fingerprints byte-identical (still stable —
  but cross-cluster joins within a failure domain need zones
  stamped, which is the point of the wiring). Frozen contracts
  untouched: the fingerprint recipe's pinned vectors are inputs→hash
  and unchanged, the M0 `k8s-event`/`k8s-event-followup` wire
  payloads never carry identity fields, and `zone`/`project` ride
  other kinds via the existing omitempty ledger entries.

## [0.6.0] - 2026-07-26

M5 — fleet & corpus — closes out the §14 milestone plan (all six
milestones complete): the signal schema is FROZEN as v1
(`docs/signal-schema-v1.md`), the §9.3 corpus harvester contract is
validated end-to-end, and the multi-cluster rollup is demonstrated as
the fleet-side fingerprint join — exit evidence and the post-M5 review
backlog in `docs/milestones/M5.md`. Plus all five M4-drill
observations fixed (`docs/milestones/M4.md` §Observations).

### Added

- `skills/gitops-drift/` (the last §4.4 tree entry alongside the
  still-backlogged `k8s-capacity`): the divergence-auditing workflow —
  `stab drift` answers "who diverged" (managedFields ownership, spec
  paths, manager strings never user identities), `triage changes`
  answers "what changed" (chronological, provenance-tagged, `--store`
  for the full delta log) — plus the remediation boundary (lookout
  only reads; sync-vs-commit is a GitOps decision) and the §9.4
  record-the-conclusion step. `k8s-triage` gained the M5 verification
  rows (`state webhooks|volumes|wi`) and the `fingerprint=` reading
  note; `cluster-health` drills webhooks into the real
  `state webhooks`, control-plane into `perf probe`, adds the
  pre-maintenance `stab drain` sweep, and replaces the stale
  M1-era store-merge caveat with the shipped §9.4 behavior.
  References regenerated for all three skills (the generator and
  skilldoc tests now register the `perf`/`stab` groups).

- **Signal-schema v1 freeze** (`docs/signal-schema-v1.md`, DESIGN.md
  §8/§14 M5): the fleet-rollup wire contract fleet consumers take
  as-is, frozen in-repo per the standing decision (no external
  filing).
  Machine-readable ledger in `pkg/inject/schema_freeze_test.go`: all
  32 shipped kinds enumerated and mapped to their wire structs, every
  struct's ordered json field list pinned (removal/rename fails the
  ledger — a v2 negotiation with fleet consumers, never a test update; additions
  are additive-only and must extend the ledger consciously), and
  every payload round-trips marshal→unmarshal→marshal byte-exact so
  schema-walking consumers re-serialize losslessly.
- **§8 identity fields on source-namespaced payloads**: kinds other
  than the frozen `k8s-event`/`k8s-event-followup` pair now carry
  `source`, `severity`, `fingerprint`, and (when known) `project`/
  `zone` on the wire — fleet rollup becomes a fleet-layer join on
  (fingerprint, cluster/project/zone) instead of a parsing project.
  The M0 pair stays byte-identical (frozen wire pins unchanged); the
  `quota.forecast`/`saturation.forecast` pins were extended to the
  completed v1 shape in the same change.
- **Scan-side fingerprints** (§8 "one schema for push and pull"):
  `lookout health` and `lookout triage delta` stamp every
  symptom-class finding with the new `fingerprint` envelope field,
  computed by the frozen scan-source mapping
  `engine.ScanFingerprint(reason, objectClass, zone)` ≡
  `Fingerprint("k8s-event", CanonicalReason(reason), …)` — the exact
  recipe the §9.4 join has used since M4 (the joiner now calls the
  shared helper). `lookout triage status` moved the record key to the
  same envelope field. Push/pull parity is pinned by
  `TestFingerprintParity_PushAndScan`: the dispatcher-stamped
  occurrence is found in the §9.1 store under the scan-computed key.
- **§9.3 corpus harvester** (`pkg/corpus`; CLI
  `go run ./dev/tools/harvest-corpus`): extracts labeled trajectories
  — symptom → diagnosis (enrichment bundle, §9.4 records) → action
  (`status=actioned|escalated`) → externally verified outcome
  (`resolved`/`resolved.reverted` with its structured `resolution`) —
  from a captured inject stream in `dev/drills/stub-daemon.py`'s log
  format (optionally interleaved with exported triage-status record
  JSON lines), by PURE schema walks over the frozen payloads: no NLP,
  which is the §9.3 contract this validates. Labels come only from
  structured fields (`recovered`/`object_deleted`/`reverted`; a
  reverted resolve wins over the resolve it reverts). End-to-end exit
  check `TestDrill_CorpusHarvest_EndToEnd`: a scripted full lifecycle
  through the REAL dispatcher against a stub-format capture yields
  exactly one COMPLETE labeled trajectory; the sibling
  `TestDrill_MultiClusterRollup_Stockout` runs TWO dispatcher
  instances (prod-east/prod-west) over the same staged zonal stockout
  (+ `quota_blocked`, + storm-fingerprint kind coverage) and asserts
  the fleet-level join: identical fingerprints, differing cluster
  identity, one group per failure class.

- `lookout triage status` (MCP `k8s_triage_status`) — the §9.4
  triage-status PRODUCER surface (M4 observation 1), the §4.1
  addition decided in `docs/triage-status-write-design.md` (new).
  Incident playbooks write the record at each material transition:
  `--fingerprint` + `--resource` + `--status
  investigating|triaged|actioned|escalated` with `--root-cause`,
  `--severity-override`, `--action`, `--session`; without `--status`
  the same command reads the current record(s) back. Writes go
  through `pkg/memory`'s `TriageWriter` against `--store` (required —
  the usage error names the design note), validated per the §9.4
  schema; `--status=resolved` is refused (the sentinel's §7.4
  recovery flip owns that transition). The `crashloopbackoff` and
  `hpa-thrash` playbooks gained the "write your triage status" step
  with real command lines; the `dev/drills/write-triage-status`
  drill stand-in is deleted as its header promised, and the
  quota-exhaustion runbook now uses the real command. Daemon-mediated
  writes stay out of scope until core-agent ships the shared Memory
  surface (`pkg/memory`'s TODO).
- `kind=triage.regressed` evidence followups (M4 observation 3): a
  steady symptom stream never exits the dedup window, so a
  §9.4-downgraded incident could regress hard with no visible routing
  change until the loop paused. When a downgraded incident's window
  count reaches `--triage-regress-factor` (default 3, >= 2, 0
  disables) times its count at downgrade time, ONE schema-stable
  followup (payload pinned byte-exact; kind APPEND-ONLY in
  engine/inject) lands in the bound session with baseline_count /
  count / factor and the open record's status, override, and session.
  Deliberately evidence-only — no auto-re-page and no record rewrite
  (rationale in `docs/triage-status-write-design.md` §out-of-scope);
  metric `k8s_event_watcher_triage_regressed_total`.
- Cross-source dedup joins are now session-visible (M4
  observation 4): a dedup-window duplicate whose SOURCE family
  differs from the one that opened the incident (leading↔reactive —
  the drill's exact case: capacity's `quota_blocked` folding into the
  quota source's forecast session) injects a compact followup into
  the bound session instead of vanishing as `route=suppressed`.
  Frozen contract respected: k8s-event joiners carry
  `k8s-event-followup`; other kinds keep their own source kind.
  Bounded to ONE per source family per incident per window
  (`followup_sources` on the persisted dedup entry); recorded as the
  new APPEND-ONLY `route=followup` outcome; metric
  `k8s_event_watcher_cross_source_followups_total{source}`. Shared
  mode keeps its frozen suppress-everything contract.
- GHCR publishes a GKE-flavored image (M4 observation 5):
  `release-images.yml` builds `ghcr.io/go-steer/lookout:<version>-gke`
  (plus the `-gke`-suffixed tag pyramid and `latest-gke`) with
  `-tags allproviders` via the Dockerfile's new `BUILD_TAGS` arg —
  same Dockerfile, same Sigstore signing. The default `:<version>`
  image stays GCP-free per §2 (conformance-tested);
  `deploy/51-deployment-watcher.yaml` documents that project-tier
  quota deployments (`--sources=…,quota`, §11) must pin the `-gke`
  flavor.

### Fixed

- The shipped ClusterRole now covers BOTH §7.6 enrichment read paths
  (M4 observation 2 — every enrichment in the drill failed at
  resolve on the scoped-list path): `deploy/12-clusterrole-watcher.yaml`
  gains `list` on daemonsets, jobs, cronjobs, services, configmaps,
  ingresses, and the RBAC kinds the namespace-scoped
  `state.LoadCluster` pass reads, plus `get` on the workload kinds
  the live path's top-owner GET can target. The requirement list is
  now exported (`state.LoadClusterListRequirements`) and a test in
  `pkg/checks/state` parses the shipped YAML against it — the role
  and the code cannot drift again, and a second test pins the role
  read-only (no write verbs; secrets stay `list`-only).

## [0.5.0] - 2026-07-26

M4 — capacity & quota (DESIGN.md §14). Exit criterion verified in
`docs/milestones/M4.md`: staged quota exhaustion (scripted cloud APIs per
the §13 fixture policy; the Kubernetes-visible half live in kind)
produced ONE correlated incident — warning forecast to the watchboard,
critical escalation opening the session with the formula-exact
`quota_increase_draft` attached, the reactive `GCE_QUOTA_EXCEEDED`
scaleup failure folded into the same session by the `QuotaExhausted`
dedup family — and a `lookout health --store` scan run mid-crashloop
reported `triage_status=triaged` with the agent's root cause, action,
session pointer, and downgraded severity instead of a fresh critical
unknown, while the sentinel routed the incident's next dedup cycle to
the watchboard instead of re-paging. The v0.4.0 tag predates PRs #50–#51,
so the distilled-memories and triage-status entries below record features
first released in THIS version (they were filed under 0.4.0 in error
until this release cut).

### Added

- The `token-burn` source (M5, DESIGN.md §7.2 row 9, §12) — token
  spend as a first-class saturation dimension: a runaway agent loop
  is an OOM in the currency that matters. Enabled via
  `--sources=…,token-burn`; each poll (`--token-poll`, default 60s)
  reads the core-agent v2.7.0 cost stack — the REAL, shipped attach
  surface (`GET /sessions` + `GET /sessions/{app}/{sid}/usage`, the
  #222 UsageMetadata schema) on the SAME daemon the injector talks
  to (same `--daemon-url`/`--token-env`; `--token-endpoint`
  overrides for split deployments) — and applies the saturation
  source's regression (`saturation.LeastSquaresSlope`) to each
  active session's cumulative billed tokens over a 15m ring buffer.
  Emits `token.burn` (§7.3, APPEND-ONLY) at warning when a session's
  rate sustains ≥ `--burn-multiple` (default 4×) the cross-session
  trailing-MEDIAN baseline for 2 polls, and at critical — with
  `Forecast{ETA, "linear-15m-window"}` — when a known per-session
  budget projects exhaustion inside `--burn-eta` (default 30m) or is
  already exhausted; evidence carries session id, rate, baseline,
  multiple, and budget fraction. Nothing ever fires on the first
  poll (cold start), and the saturation-style hysteresis latch never
  re-fires the same severity (escalation once; release after 2 calm
  polls → §7.4 clearance reports recovered; a session the daemon
  stops listing clears as object_deleted). Budget caveat, verified
  against core-agent v2.7.0: the daemon tracks per-session spend
  caps in-process (`agent.CostCeiling`) but exposes NO budget over
  the attach API, so `--token-budget-usd` (default 0 = unknown →
  budget trigger disarmed, loudly logged at startup) supplies it
  lookout-side until core-agent ships the surface —
  `TODO(core-agent)` in `pkg/sources/tokenburn`, same posture as
  `pkg/memory`. The source needs no Kubernetes RBAC at all
  (`Scope()=Namespace`), and its client-interface fixtures record
  the v2.7.0 wire shapes so the adapter is pinned to the real
  contract.
- `state wi` (M5, DESIGN.md §5; MCP `k8s_workload_identity`) — GKE
  Workload Identity KSA↔GSA binding verification through the
  `pkg/cloud` provider boundary (§2): for every ServiceAccount in
  scope carrying the `iam.gke.io/gcp-service-account` annotation,
  the provider verifies the claimed GSA via the IAM API
  (`serviceAccounts.getIamPolicy`, `roles/iam.workloadIdentityUser`
  membership for `serviceAccount:<project>.svc.id.goog[<ns>/<ksa>]`).
  Findings: `wi.gsa_missing` (critical — the annotated GSA does not
  exist), `wi.unbound` (critical — annotation present, IAM binding
  absent), `wi.unannotated_use` (info — pod points
  `GOOGLE_APPLICATION_CREDENTIALS` at a mounted key file instead of
  WI); bound identities are silent. Scopes with `--namespace`/`-A`/
  `--workload`. Vanilla clusters get the standard §2 explicit
  degradation (`cloud.unavailable` finding + `unavailable reason=…`
  summary marker). `cloud.WorkloadIdentityAPI.VerifyBinding` grew a
  `cloudIdentity` parameter (the annotation's claim — verification
  must be anchored on it) plus machine-matchable problem codes; the
  GKE implementation is tag-guarded (`gke || allproviders`) behind a
  small client interface with doc-authored IAM fixtures.
- `state webhooks` (M5, DESIGN.md §5; MCP `k8s_admission_webhooks`)
  — the FULL failing-closed admission-webhook audit over every
  Validating/MutatingWebhookConfiguration: backend service exists /
  has ready endpoints / serves the referenced port, judged against
  the effective failurePolicy — `webhook.failing_closed` (critical:
  Fail + dead backend, with compact blast-radius details `gates`
  from namespaceSelector, `rules`, `object_selector`),
  `webhook.dead_backend` (warning: Ignore + dead — the policy is
  silently not enforced), `webhook.slow_risk` (info: timeout ≥ 10s
  with Fail), and caBundle expiry as `webhook.ca_expired`/
  `webhook.ca_expiring` (`--cert-warn`, default 720h). `health`'s
  webhooks category now delegates to this check's core
  (`state.LoadWebhookInputs` + `state.CheckWebhooks`) — the
  scorecard line shape is unchanged; the minimal
  `webhook.backend_missing` kind is superseded by the full
  inventory above.
- `state volumes` (M5, DESIGN.md §5; MCP `k8s_volume_conflicts`) —
  VolumeAttachment + PV/PVC/pod join naming stuck-mount causes
  before the Multi-Attach events do: `volume.multi_attach`
  (critical — RWO/RWOP claim wanted by scheduled pods on ≥2 nodes,
  with both pod and node sets), `volume.attach_error` (warning,
  critical once the attach/detach error is ≥ 10m old),
  `volume.zone_conflict` (critical — PV nodeAffinity zone set does
  not admit the scheduled pod's node zone), and
  `volume.orphaned_attachment` (info — attachment referencing a
  deleted PV or node).
- Milestone drill surfaces (M4 close-out): the dispatcher-level
  quota-exhaustion drill test
  (`internal/watch/quota_drill_test.go`) pinning the correlated
  incident + draft end-to-end (real sources, real pipeline, scripted
  cloud seams); `dev/drills/write-triage-status` — the documented
  STAND-IN for the not-yet-existent agent write path for §9.4
  records (drill fixture, not a product surface; see
  `docs/milestones/M4.md` observation 1); and the real-GCP replay
  runbook `dev/drills/quota-exhaustion.md`.
- Triage-status records (M4, DESIGN.md §9.4) — scans report triaged
  reality. `pkg/memory` gains `TriageStatusRecord` exactly per the
  §9.4 schema (fingerprint, resource_key, session,
  status=investigating|triaged|actioned|escalated, plus the
  sentinel-written lifecycle terminal `resolved`;
  root_cause_hypothesis, severity_override, action, updated;
  wire shape golden-pinned), keyed by the (fingerprint,
  resource_key) pair and stored in the sentinel store (migration
  v4; same in-tree binding decision as §9.2 — core-agent v2.7.0
  ships no Memory interface, `pkg/memory` documents the TODO).
  Consumers: (1) the sentinel's severity routing honors open
  records — an agent's `severity_override` re-routes followups and
  re-pages (downgraded → watchboard/store), `status=escalated` pins
  critical and bypasses the watchboard; matching requires the
  resource pin (object or ControllerRef key) because the §8
  fingerprint is class-level; cached, refreshed every 30s, metrics
  `k8s_event_watcher_triage_overrides_total{action}` /
  `…_triage_resolved_flips_total`. (2) Lifecycle is automatic: a
  §7.4 `kind=resolved` recovery inject flips the record to resolved
  (write-through — routing stops honoring it immediately; reverted
  does NOT restore it, a failed fix pages again). (3) Memory-merged
  `health` and `bundle`: with `--store=<sentinel store>`, findings
  join open records — matched findings gain
  `triage_status/root_cause/action/session/age` and severity
  reflects the agent's judgment (the §14 M4 exit: a health scan run
  mid-incident reports the triage state, not a fresh unknown);
  unmatched findings and runs without `--store` are unchanged.
- Distilled memories (M4, DESIGN.md §9.2): a scheduled distiller pass
  in the sentinel (`--distill-interval`, default 6h, requires
  `--store`) converts recurring raw occurrences into durable,
  agent-queryable `DistilledFact` records (schema-stable JSON:
  class, scope keys, statement, evidence window, occurrence counts,
  source fingerprints). Three predicates ship first, each documented
  in `pkg/memory/distill`: repeated `capacity.stockout` per
  (cluster, zone, nodegroup) — the design's "us-east1-b n2d pool: 3
  stockouts this week"; repeated crashloop/OOM incidents per
  workload (≥2 fresh incidents and ≥5 occurrences in 7d); repeated
  cert-renewal failures per issuer (≥3 failures across ≥2
  certificates). Facts dedupe on (class, scope): re-distilling
  updates the existing fact's window/counts instead of duplicating.
  BINDING NOTE: DESIGN.md §9.2 routes these records through
  core-agent's shared Memory interface, but core-agent v2.7.0 (the
  pinned dep) does not ship it — `pkg/memory` defines lookout's own
  minimal FactWriter/FactReader interface, implemented in-tree over
  the sentinel store (migration v3, `memory_facts`; exempt from the
  §9.1 TTL/size prune), with a documented TODO naming exactly what
  core-agent must expose for the adapter swap. New metrics:
  `k8s_event_watcher_memory_facts_total` (by class),
  `k8s_event_watcher_distill_errors_total`.
- The `quota` source (M4, DESIGN.md §7.2 row 8, §10.2/§10.3) — the
  per-PROJECT leading countdown over cloud quota exhaustion, enabled
  via `--sources=…,quota` on exactly ONE sentinel per GCP project
  (§11 Project tier; fifty clusters must not each poll the quota
  APIs; `Scope()=Project`). Each poll (`--quota-poll`, default 15m)
  reads the provider quota inventory and, for the watched set only
  (top-10 nearest exhaustion by usage/limit ratio plus everything at
  or above `--quota-warn`, default 0.80), fetches usage-vs-limit
  history over `--quota-window` (default 7d) and applies the
  saturation source's regression (exported as
  `saturation.LeastSquaresSlope` — the §10.2 "slope math applies
  directly" seam): the signal says "exhausted in ~6d at current
  slope", never just "at 87%". Emits `quota.forecast` (§7.3,
  APPEND-ONLY) with `Forecast{ETA, "linear-7d-window"}` when a
  positive-slope projection exists; severities are design-fixed
  (warning at ETA < 7d or usage ≥ 90%; critical at ETA < 48h or
  ≥ 98%), with a per-quota hysteresis latch (same severity never
  re-fires across 15m polls; escalation fires once; release only
  after receding below 85% with no urgent ETA). A provider without
  the quota capability is a LOUD startup error naming the source —
  a project-tier deployment without a cloud makes no sense (§11);
  there is no degraded quota mode.
- The §10.3 quota write path, lookout's half: every `quota.forecast`
  carries a DRAFTED `QuotaPreference`-shaped increase request in the
  new additive `quota_increase_draft` payload field (omitempty — all
  other payloads stay byte-identical): canonical quota id
  (`<service>/<quotaId>` from Cloud Quotas metadata, name fallback),
  region, current usage/limit, `suggested_limit =
  ceil(max(limit×1.5, usage + 2×slope/day×7d leadtime))` (formula
  documented at `pkg/sources/quota.Draft`), the fitted slope, and a
  slope-derived justification string — human-grade paperwork the
  agent files through core-agent's PERMISSION GATE. lookout only
  drafts: no `QuotaPreference` create (or any quota mutation) exists
  anywhere in this repository. CLI exposure of the draft (`cloud
  quota --draft`) is a possible follow-up; the §4.1 command surface
  is unchanged here.
- §10.3 correlation: "scaleup failed (`GCE_QUOTA_EXCEEDED`)" +
  "CPUS at 98%, exhausted in ~6 days" is now ONE diagnosed incident.
  APPEND-ONLY `reasonCanonical` additions collapse `quota_forecast`
  (leading) and `quota_blocked` (reactive) into the `QuotaExhausted`
  dedup family, keyed by the canonical quota UID
  `quota:<NAME>/<SCOPE>` — the quota, not the nodegroup, is the
  incident at project scope. The capacity source re-keys
  `capacity.quota_blocked` decisions to that UID when the provider's
  decision message names the quota and its scope (GCE "Quota 'CPUS'
  exceeded … in region us-east1" grammar; conservative
  nodegroup-key fallback otherwise — no false joins), so whichever
  side fires first opens the session and the other attaches as a
  followup via the existing dedup collapse.
- GKE provider: `Quota().History` is live — Cloud Monitoring
  `serviceruntime.googleapis.com/quota/allocation/usage` vs
  `…/quota/limit` series behind a §13 small client interface with
  recorded doc-authored fixtures — and the inventory rows gain a
  canonical increase-request ID (`<service>/<quotaId>`) joined
  best-effort from Cloud Quotas metadata (read-only
  `ListQuotaInfos`; a metadata outage degrades IDs to empty, never
  fails the inventory). New dependency
  `cloud.google.com/go/cloudquotas` (tag-guarded like all GCP SDKs;
  the default build stays GCP-free — nm-verified): the pinned
  `google.golang.org/api` release ships no cloudquotas discovery
  client, and the GAPIC speaks to the same
  `cloudquotas.googleapis.com` surface §10.2 names.
- `stab drift` (M5, DESIGN.md §5; MCP `k8s_gitops_drift`): out-of-band
  drift vs the GitOps manager via `managedFields`, over
  Deployments/StatefulSets/DaemonSets scoped by `--namespace`/`-A`/
  `--workload`. One `drift.manual_edit` finding per (object, foreign
  manager) owning spec fields — warning, critical when a drifted path
  is image/replicas/env — with the manager string, operation, compact
  field paths (capped at 8), and the edit's age; `kubectl-edit`/
  `kubectl-patch`/`kubectl-client-side-apply` managers are recognized
  specially (`tool=kubectl`, reason `KubectlManualEdit`). The declared
  manager comes from `--manager`, defaulting to auto-detect: the
  manager owning the most spec leaf fields across the scope
  (deterministic tie-break; `detection=declared|majority|none` summary
  note). Per the §5 respec, this is MANAGER-level detection only —
  `managedFields` never carries a user identity; identity enrichment
  is a later Cloud Audit Logs query pack, and the command's help says
  so.
- `stab drain` (M5, DESIGN.md §5; MCP `k8s_drain_blockers`): everything
  that will block a node drain or be destroyed by it. `--node` details
  one node — `drain.pdb_gridlock` (critical, one per PDB at
  `disruptionsAllowed=0` covering pods on the node: a gridlocked PDB
  IS a drain blocker), `drain.bare_pod` (warning, no ownerReferences —
  eviction deletes it permanently), `drain.local_storage` (warning,
  emptyDir data a drain destroys), `drain.singleton` (warning,
  single-replica Deployment/StatefulSet/ReplicaSet losing its only
  replica) — plus `drainable=yes|no` and `blockers=<n>` summary notes;
  `-A` is the all-nodes summary (one `drain.node` rollup per blocked
  node, worst-class severity, per-class counts). Mirror pods,
  DaemonSet pods, and completed pods are skipped like a standard
  drain.
- `perf probe --pack=apiserver|apf|etcd|startup` (M5, DESIGN.md §5;
  MCP `k8s_perf_probe`): control-plane and startup performance as
  data-driven metrics query packs executed through the provider
  metrics backend (§2) — apiserver p99 by verb/resource
  (`perf.apiserver_p99`, WATCH/CONNECT/PROXY excluded), APF queue
  saturation + 429 rejects (`perf.apf_saturation`,
  `perf.apf_rejects`), etcd WAL fsync p99 + storage DB size
  (`perf.etcd_fsync`, `perf.etcd_db_size`), pod-first-ready p95 with
  window trend (`perf.startup_p95`). Findings fire per threshold
  breach (max point in the window vs data-declared warn/crit). Packs
  needing GKE control-plane metrics degrade EXPLICITLY when the
  workspace lacks the metric: a `perf.pack_unavailable` warning naming
  the metric and the enable-control-plane-metrics remedy, never
  silence; no provider → the standard `cloud.unavailable` finding +
  summary marker.
- `cloud.SeriesQuery` grows three backend-neutral fields for the packs
  (§15 Q4: every construct has an obvious PromQL equivalent):
  `GroupBy` (cross-series reduction keeping named labels),
  `Percentile` (histogram/distribution quantile), `Rate` (per-second
  counter rate) — plus the `cloud.ErrMetricAbsent` sentinel a backend
  returns only when it can POSITIVELY determine the metric is absent.
- GKE provider: the Cloud Monitoring `MetricsBackend` is live
  (CapabilityMetrics now project-scoped, no longer deferred) — a §13
  small client interface over `timeSeries.list` +
  `metricDescriptors.get` with doc-authored recorded fixtures, and a
  translation table from backend-neutral metric names to Monitoring
  types (control-plane `prometheus.googleapis.com/...` metrics, GKE
  system metrics, and `triage top --history`'s container CPU/memory
  names, so `--history` now works on GKE). Absence detection probes
  the metric descriptor after an empty control-plane read: 404 →
  `ErrMetricAbsent`. Doc-driven mapping note recorded in `mtTable`:
  GKE ships no etcd metrics package today — DB size maps to
  `apiserver_storage_size_bytes` (what the ~6GiB etcd quota is
  enforced against) and the fsync query reports `pack_unavailable`
  until Google exposes the metric.

### Fixed

- The five M3-drill observations (`docs/milestones/M3.md`
  §Observations):
  1. `store.GraphAt` now replays across sentinel restarts. Every
     graph snapshot and change-log row is stamped with a per-process
     EPOCH id (store migration v5, additive columns; pre-migration
     rows backfill to `''` and are treated as one epoch), and
     resolution is epoch-scoped: nearest snapshot ≤ t (any epoch),
     then only THAT epoch's changes replay — one process's delta log
     is never decoded against another process's interner (the drill's
     `graph: bad change effect` failure is gone). Boundary semantics,
     documented on `GraphAt`: a `--at` falling in the gap between
     epochs (sentinel down, or the new process's pre-baseline window)
     resolves to the prior epoch's last known state — nothing was
     observing the cluster then, so the last observed state is the
     honest answer; times from the new epoch's first snapshot onward
     resolve within the new epoch.
  2. `Snapshot.Watches` survives serialization: LKGH format v2
     appends the watched-kind set, and restore/replay carry it
     through the store — history-mode `triage radius` keeps the #46
     unknown-vs-missing honesty (`observed=unknown` for identity-only
     neighbors of unwatched kinds, never `ReferencedNotFound`). v1
     files remain restorable forever (frozen contract, pinned by a
     golden-blob test) and read as watch-everything, exactly the
     posture they were written under.
  3. Historical queries can target Deployments: `triage radius` and
     `triage changes` with `--at` resolve identity-only targets of
     unwatched kinds through the owner chain present in the
     historical graph (Deployment identity node → Owns edges → its
     RS/pods). A target genuinely absent at t now errors with "was
     not in the watched topology as of <t>" plus what to try — not a
     bare "not found".
  4. `rollout_stall` resolved records honor the §7.4 stability window
     and carry correct durations: the clearance observer stamps
     `StableSince` at the sweep that OBSERVES the not-complete →
     complete transition (never a completion from before the
     incident), so a rollback debounces `--recovery-stable-for` like
     every other observer and the §9.3 corpus fields come out right
     (`cleared_after` = fire → clearance, `observed_stable_for` ≥ the
     window; no longer inverted or zeroed). Clearance for every other
     kind is untouched.
  5. Informer-sync Adds no longer masquerade as changes: the graph
     feed's initial-LIST replay applies through the new
     `graph.Writer.ApplyInitial` (folds state and seeds change
     tracking, emits no ChangeRecords) and the §6.6 delta log arms
     only after initial sync — the signal sources' arm-after-sync
     discipline — so a `triage changes` window spanning a sentinel
     restart no longer reports every pre-existing object as `Added`
     at the sync instant.

## [0.4.0] - 2026-07-26

M3 — leading indicators + history (DESIGN.md §14). Exit criterion verified
in `docs/milestones/M3.md`: a staged bad deploy opened a session 3m10s
after the rollout while every user request kept returning 200 (old
revision serving under `maxUnavailable=0`); a staged memory leak opened a
critical session 14 minutes before the OOM kill, with the forecast ETA
accurate to 31 seconds; "blast radius at onset" was answered 28m34s after
the fact — offline, from a copied sentinel store — naming the bad-image
rollout as the last change before onset.

### Fixed

- The shipped ClusterRole now grants `get` on `apps/deployments`,
  `apps/replicasets`, and `pods/log` — the M2 drill showed enrichment's
  spec and logs sections failing in-cluster without them (5 of 8 runs
  `outcome=partial`; see `docs/milestones/M2.md` §Observations).
- Node-scoped incidents now resolve (M2 drill §Observations item 2):
  the object-state source's node informer feeds a §7.4 `NodeClearance`
  observer — node Ready=True stable for `--recovery-stable-for` →
  `kind=resolved` (resolution=recovered; a node deleted with no
  same-name replacement closes as object_deleted). Consequence: a
  node-anchored storm can now FULLY resolve — the storm's aggregate
  `kind=resolved` fires when all members including the node incident
  clear (drill A ended 32/33 with the storm session left to the idle
  TTL).
- Live-graph enrichment no longer mislabels existing-but-unwatched
  objects as dangling (M2 drill §Observations item 3): the topology
  graph now declares which kinds its ingest watches
  (`graph.Options.WatchedKinds` / `Snapshot.Watches`), and the radius
  section claims `radius.missing reason=ReferencedNotFound` only for
  watched kinds — a mount-referenced ConfigMap/Secret/PVC the live
  informer set deliberately holds identity-only renders as
  `radius.neighbor` with `observed=unknown` instead. One-shot
  full-List bundles (CLI) watch everything and are byte-unchanged.
- Storm sessions now carry size freshness (M2 drill §Observations
  item 4): the formation `kind=storm` payload stays byte-frozen
  (schema stability), and a NEW schema-stable `kind=storm.update`
  followup (`affected_count`, `namespaces_count`,
  `new_members_since_last` — pinned byte-exact) is injected into the
  storm session when membership doubles or grows by 10 since the last
  size report, rate-limited to one per minute
  (`k8s_event_watcher_storm_updates_total` counts them).

### Added

- The `cloud` command group (M4, DESIGN.md §5): `cloud
  stockout|orphans|ipspace|quota` — the GCP-side point-in-time reads,
  exposed over MCP as `k8s_cloud_stockout` / `k8s_cloud_orphans` /
  `k8s_cloud_ipspace` / `k8s_cloud_quota`. `stockout` extracts
  ZONE_RESOURCE_POOL_EXHAUSTED per zone/machine-type over `--since`
  (default 24h) with an event-derived reroute suggestion (same-region
  zones active in the window with no stockout for that type — never
  claims knowledge outside the log window). `orphans`
  (`--only=disks,lbs`, `--min-age` default 24h) reports unattached
  billing-active disks (size/type/idle-age; undatable disks reported
  with age unknown, never dropped) and forwarding rules resolving to
  zero endpoints across backend-service, URL-map, and target-pool
  shapes. `ipspace` judges pod/node range utilization at the fixed
  §5 lines (warning ≥80%, critical ≥95%); the GKE services range is
  reported as explicitly not-cloud-visible rather than a fake 0%.
  `quota` ranks per-project usage/limit nearest-to-exhaustion with
  findings from `--quota-warn` (default 80%, critical fixed at 95%,
  `QuotaExhausted` at 100%); the summary counts every quota scanned.
  All four go through pkg/cloud capabilities only: no provider (or
  missing identity) yields the §2 explicit `cloud.unavailable`
  finding + `unavailable reason="…"` summary marker at exit 0. The
  gke provider implements the four capabilities against
  google.golang.org/api (compute/logging/container) behind small
  per-call client interfaces with doc-authored recorded fixtures
  (§13); all GCP imports stay behind the `gke`/`allproviders` tags,
  and a new `go tool nm`-based conformance test in cmd/lookout fails
  if the default binary ever links a GCP symbol.

- MOVED TO 0.5.0 (release-cut correction): the triage-status records
  (#51) and distilled memories (#50) entries originally appended here
  landed after the v0.4.0 tag was cut at #49; they are recorded under
  0.5.0, their first released version.

- The `degradation` and `expiry` sources (M3, DESIGN.md §7.2 rows 5–6)
  — two leading indicators, enabled via `--sources=…,degradation,expiry`
  (ADDITIVE; the default stays k8s-events only).
  `degradation.capacity` (§7.3) is a TREND on per-Service
  EndpointSlice ready RATIOS — "payment-backend capacity 5/5 → 3/5
  over 10 min" — distinct from `objectstate.endpoints_empty` (the
  >0→0 transition) by construction: it NEVER fires at ratio 0. Exact
  predicate (documented in the package): ratio samples per Service
  (coalesced to 10s so one sharded controller write is one step, plus
  a low-frequency tick), fire iff the ratio dropped ≥
  `--degradation-drop` (default 0.3) from the window start
  (`--degradation-window`, default 15m) AND ≥ 2 distinct downward
  steps — no single blip fires, however deep. Warning; critical at
  surviving ratio ≤ 0.5; single-fire per decline episode with
  evidence carrying from/to/desired counts, window, and the compact
  step timeline. `degradation.probe_flap` catches pods whose
  readiness gate flipped ≥ 4 times in-window but never sustained
  failure long enough for the reactive `Unhealthy` path (flip
  counting encodes "below the threshold" structurally: down-and-
  stays-down is one transition). Pod + EndpointSlice informers are
  shared with the §6.3 factory under `--storm`; arm-after-sync
  restart discipline as object-state; both kinds carry §7.4
  clearance (ratio back at the fire-time baseline or 1.0; pod Ready
  with no in-window flips), registered AHEAD of the generic pod
  observer so flap incidents aren't resolved by "pod reads Ready
  between flaps".
  `expiry.warning` (§7.3) is the leading COUNTDOWN over TLS secret
  certs, Validating/MutatingWebhookConfiguration caBundles,
  ServiceAccount token JWT `exp` claims where detectable, and —
  discovery-gated — cert-manager Certificate CRs (absent CRD = one
  loud startup log line, never a silent skip; present CRD attributes
  cert-manager-owned Secrets to their Certificate so one failing
  renewal is one incident). Warning at `--expiry-warn` (default
  336h/14d), critical at the design-fixed 72h or when the last
  renewal FAILED (regardless of window, per the §7.2 example); fires
  once per (object, threshold crossing), re-checked every
  `--expiry-interval` (default 1h) scan; renewal (notAfter moved back
  out) resets the latch and is the §7.4 clearance. Every signal
  carries the §8 `Forecast{ETA: notAfter,
  "certificate-notAfter"}`, now serialized as the ADDITIVE
  `forecast` payload field (omitempty — reactive payloads stay
  byte-identical). Scan model: periodic PAGED LISTs, deliberately NO
  Secret informer — an informer would hold every Secret in scope
  resident in the sentinel's heap; the scan holds one page
  transiently and retains only (identity, notAfter, subject CN,
  issuer CN). RBAC: the secrets `list` is the sentinel's first
  secret-value read and is declared + probed (§11) and flagged as
  the tradeoff in `deploy/12-clusterrole-watcher.yaml`; scope it
  with `--expiry-namespaces` (default all — the declared probe
  requirements narrow with the flag). New grants: secrets/
  serviceaccounts list, webhook configurations list, cert-manager
  certificates list (inert without the CRD). The degradation source
  adds NO new RBAC.

- The sentinel-local raw-occurrence store (M3, DESIGN.md §9.1) —
  `pkg/store`, ONE bounded, TTL'd embedded SQLite database holding every
  emitted signal (info severity included) together with the routing
  outcome it received: the lookback substrate for storm correlation,
  §7.4 resolved stability windows, digests, and recommendation history.
  Opt-in via the new ADDITIVE `--store=<path>` flag on `lookout watch`
  (default empty = disabled, M2 behavior byte-for-byte; the path is
  always explicit — put it on the `--dedup-persist` volume). The
  dispatcher records EVERY post-dedup signal with its outcome
  (`injected`|`suppressed`|`storm`|`storm-member`|`watchboard`|
  `info-stored`|`resolved`), and the §7.7 info class is now PERSISTED
  instead of counted-and-dropped when the store is enabled (the frozen
  `info_dropped_total` metric keeps counting the class either way).
  Each `occurrences` row carries kind/source/severity, the §8
  fingerprint, object identity, raw + canonical reason, a size-capped
  message, count and first/last seen, nullable session / storm
  fingerprint / forecast ETA, and the compact raw Signal JSON
  (enrichment stripped) for later distillation (§9.2) — indexed on
  (fingerprint, emitted_at), (uid, emitted_at), (severity, emitted_at),
  behind forward-only `schema_version` migrations (§6.6 graph snapshots
  + the delta log land later as separate tables). The store is
  telemetry, not a system of record: writes go through a non-blocking
  buffered writer goroutine that drops loudly on overflow
  (`store_write_drops_total{cause}`) rather than ever stalling the
  inject pipeline; WAL mode + busy timeout keep concurrent reads safe.
  Retention: `--store-ttl` (default 720h — the §9.1 30 days) and
  `--store-max-mb` (default 512) with a prune loop every
  min(1h, ttl/24) deleting expired rows first, then oldest-first when
  the size bound is exceeded — both loud in logs and
  `store_pruned_rows_total{cause}`. Minimal M3 query surface:
  `RecentByFingerprint`, `RecentByObject`, `CountsBySeverity`, and a
  limit-bounded newest-first iterator for digests. New dependency:
  `modernc.org/sqlite` v1.54.0 — the pure-Go, CGO-free SQLite required
  by the distroless static release image (built with `CGO_ENABLED=0`).
  New metrics: `store_records_total{route}`,
  `store_write_drops_total{cause}`, `store_pruned_rows_total{cause}`.

- Graph history (M3, DESIGN.md §6.6) — point-in-time topology:
  persistence for time-travel, not crash recovery. `pkg/graph` snapshots
  now serialize to a versioned compressed binary (`Snapshot.Encode` /
  `graph.Restore`: 4-byte `LKGH` magic + format-version byte +
  gzip-compressed node/edge/interner arrays, stdlib gzip — no new
  dependency at a 5-minute cadence; every structural invariant is
  re-validated on Restore, so corrupt or truncated blobs error, never
  panic or misread). With the new `graph.Options.OnChange` hook armed,
  every applied `Writer.Apply` delta emits one `ChangeRecord{At,
  Generation, Op, Kind/Namespace/Name/UID, FieldChanges, Effect}` — one
  log, two consumers (§6.6): `FieldChanges` is the `triage changes`
  summary, derived in the graph ingest where the typed objects are
  visible, carrying NAMES/HASHES/COUNTS only, never values — container
  image changes (`container/<name>/image`), `replicas`, label changes as
  CHANGED KEYS with 8-hex value hashes (`label/<key>`),
  ConfigMap/Secret mount-reference changes (`mount/<Kind>/<name>`),
  Node `unschedulable`, and ConfigMap/Secret CONTENT hashes (`data`,
  16-hex sha256 over sorted keys+values — the §6.5 "names, keys, and
  content hashes" half; secret values pass through the hash and are
  dropped, and the shipped sentinel's informers don't watch
  ConfigMaps/Secrets yet, so content-hash tracking stays dormant until
  the informer set grows — it lights up automatically for objects
  routed through `Writer.Apply`). `Effect` is the delta's graph
  mutations recorded at the primitive level (node new/observed/
  unobserved/collected, edge add/remove — a decision beyond the doc's
  record sketch: a names/hashes summary alone cannot rebuild edges), so
  `graph.NewReplayer(base).Apply(...)` reproduces the live graph BY
  CONSTRUCTION — the §13 round-trip invariant (snapshot + replayed
  deltas ≡ live graph at the same generation, NodeIDs included) holds
  as deep equality over a synthetic-cluster churn test.
  `pkg/store` migration v2 adds `graph_snapshots` (taken_at,
  resource_version — carrying the graph's monotonic snapshot
  generation, since no single cluster-wide k8s resourceVersion exists
  across informers — format_version, size_bytes, compressed blob) and
  `graph_changes` (at, generation, op, identity, `changes` JSON
  summary, `effect` replay blob) to the SAME sentinel SQLite file:
  change rows ride the existing non-blocking buffered writer (a
  dropped row degrades `--at` precision inside one snapshot interval,
  never later correctness); snapshots insert synchronously from the
  5-minute loop. Same TTL/size pruning, with one carve-out: the NEWEST
  snapshot survives both bounds even past TTL (zero snapshots would
  make every logged change unreplayable; a snapshot describes current
  state, so keeping it leaks no expired history). `store.GraphAt(t)`
  resolves nearest snapshot ≤ t + replays logged changes forward
  (boundaries inclusive: a change stamped exactly at t is part of the
  answer), `store.GraphChanges(from, to]` is the `triage changes`
  feed, and `store.OpenRead` opens a sentinel's store read-only for
  one-shot CLI use. `lookout watch` wires it up when BOTH `--store`
  and the graph feed (`--storm`) are on: per-delta change logging plus
  a snapshot loop — new ADDITIVE flag `--graph-snapshot-interval`
  (default 5m, §6.6), with a fast-poll bootstrap so the baseline
  snapshot lands right after initial sync and generation-deduped ticks
  when topology hasn't changed. CLI contract (§4.2): `checks.Command`
  gains `GraphBacked`; graph-backed commands (and only they — live-only
  commands reject the flag as unknown) accept `--at=<RFC3339|dur-ago>`
  + `--store=<path>` on every surface (--help, MCP schema, and flag
  parsing all generate from the one declaration); `--at` without
  `--store` is a usage error naming the requirement, because history
  is a watch-path feature and one-shot invocations answer live-only
  without a sentinel's store. No production command consumes `--at`
  yet — `triage radius --at` and `triage changes` come next; a hidden
  graph-backed probe (`checktest.GraphAtCommand`) pins the plumbing
  end-to-end (flag gating → Scope → read-only open → GraphAt).

- `lookout triage events` (M3, DESIGN.md §5 — absorbs v2's ev-sifter +
  hpa-loop-catcher): the deduped chronological event timeline. One
  paged List of core/v1 Events, collapsed by the SAME identity the
  `lookout watch` sentinel dedups on — (involvedObject.uid, canonical
  reason via `engine.CanonicalReason`), so ErrImagePull/ImagePullBackOff
  and BackOff/CrashLoopBackOff families merge here exactly as they
  merge into one incident session (pull mode of the same filter/dedup;
  `engine.DedupCache` itself is deliberately NOT reused — its rolling
  window/TTL, LRU, and session bindings are session-routing semantics,
  wrong for a one-shot bounded window, documented in the package).
  Targeting: `--workload=<Kind>/<ns>/<name>` scopes to the target's
  whole owner-reference tree — climb to the root owner, include every
  descendant, siblings too — resolved from the same one-List-pass
  `pkg/graph` snapshot `state edges`/`bundle` build; `--namespace`/`-A`
  give the untreed namespace timeline. Entries order by newest activity
  (`lastTimestamp`), Warning events emit `kind=event.warning`
  severity=warning, Normal emit `kind=event.normal` severity=info, each
  with summed repeat counts, first/last seen, collapsed reason
  `variants`, and the reporting `source`; `--since` honored (default
  1h) and the summary line counts events scanned. HPA thrash detection
  is an analysis mode here because the HPA object keeps NO replica
  history: the replica sequence is recovered from SuccessfulRescale
  events ("New size: N", including each aggregated event's first/last
  envelope), and ≥`--hpa-flips` (default 2, i.e. up→down→up)
  scale-direction changes inside one `--hpa-window` (default 30m) emit
  `kind=event.hpa_thrash` (warning) with the replica sequence, flip
  count, window, and — in workload mode, where HPAs targeting into the
  tree are resolved via an autoscaling/v2 List — the scaleTargetRef; a
  monotonic ramp never fires (zero direction changes). MCP:
  `k8s_event_timeline`.

- `lookout net probe` (M3, DESIGN.md §5): active DNS/TCP/HTTP checks
  for hypothesis CONFIRMATION — `--dns=<name,...>`, `--tcp=<host:port,...>`,
  `--http=<url,...>` (at least one required), `--probe-timeout` (default
  5s per probe). Zero cluster mutation and zero Kubernetes API use; the
  vantage point is WHEREVER lookout runs — in a pod you get the
  in-cluster view (cluster DNS, Service VIPs, NetworkPolicies as that
  pod experiences them), on a laptop you get the laptop's network; no
  pod is ever spawned. Because targets are not Kubernetes objects, the
  §4.2 scoping flags (`--workload`, `--namespace`/`-A`, `--since`) are
  REJECTED as usage errors instead of silently ignored. Findings:
  `probe.dns` (sorted resolved IPs + latency), `probe.tcp` (connect
  latency), `probe.http` (GET only, redirects reported as their 3xx and
  not followed, bodies never read — status + latency + declared
  Content-Length). Failures carry a machine-matchable `error_class`
  (`nxdomain|timeout|refused|unreachable|reset|cert|http_4xx|http_5xx|
  error`; TLS verification failures are their own `cert` class) with a
  uniform severity policy: definitive negatives (nxdomain, refused,
  unreachable, reset, cert, 5xx) are critical; indeterminate outcomes
  (timeout — could be policy, load, or vantage; 4xx — reachable and
  serving, request turned away) are warning. MCP: `k8s_net_probe`.

- `triage radius` and `triage changes` (M3, DESIGN.md §5) — the two
  history-consuming read-path commands, MCP tools `k8s_blast_radius`
  and `k8s_recent_changes` (§4.3). `triage radius <Kind>/[<ns>/]<name>`
  enumerates *impact* (complementing `state edges`, which verifies
  *correctness*): every neighbor of a pod/workload with
  `direction=upstream|lateral|downstream`, `relation` (the attaching
  edge kind — RoutesTo, Owns, Selects, Governs, RunsOn, Mounts — or
  `shared-node|zone|config|secret|pvc` with a `shared=<Kind>/<name>`
  anchor for co-tenants), `hop` count, pod `ready` where the live List
  pass knows it, and `radius.missing` warnings for dangling references;
  `--depth` defaults to 3. Live mode reuses the `state.LoadCluster` one
  List pass; `--at=<t> --store=<path>` answers "what was the blast
  radius at onset" entirely from the sentinel store (`store.GraphAt`,
  no cluster access — post-mortems work offline), and readiness is
  deliberately not claimed from history (topology is stored, status is
  not). `triage changes` answers "what changed in the N minutes before
  onset" (`--since`, default 30m), scoped to the target's graph
  neighborhood (`--depth`, default 2): chronological
  `change.rollout|config|secret|scale|label|node|topology` findings
  with field changes rendered compactly (`path=from→to`, hashes
  shortened, never values), each tagged with its neighborhood
  `relation` and provenance `origin=log|event|api`. With `--store` the
  §6.6 delta log is the source; `--at` shifts the window to end at
  onset and takes the neighborhood from the point-in-time graph. HPA
  `SuccessfulRescale` events join from the live timeline (the HPA
  keeps no replica history, §5). WITHOUT a store the command degrades
  honestly to what the API can still tell now — ReplicaSet revision
  annotations + creation timestamps for rollouts, recent scaling
  events — and cannot see un-timestamped updates (ConfigMap/Secret
  edits, label flips, old cordons); the summary says
  `source=live-approximation`. Which topology answered is always on
  the summary line: `emit.Writer` gains `Note(key, value)` — ordered
  annotations after the mandatory `scanned=/findings=/elapsed=` keys
  (`source=live|history|live-approximation`, resolved `at=`,
  `window=`), byte-identical output when unused, note keys
  contract-checked against the command glossary like any Details key.
  Plumbing shared, not duplicated: `bundle`'s radius merge is exported
  as `bundle.RadiusNeighbors` (bundle output unchanged), the
  `graph.Hit` traversal result now carries `Via` (first-reaching edge
  kind) and `Anchor` (lateral shared node), and `state.Cluster` gains
  `Pod`/`Objects` accessors for readiness and typed-object reads.
  Delta-log records skipped on purpose in `triage changes`:
  EndpointSlice churn (pure pod-IP noise — the pod-level change is the
  signal) and updates whose tracked fields did not change (zero
  nominal state).

- The `rollout` and `saturation` signal sources (M3, DESIGN.md §7.2
  rows 3–4) — the first as-it-happens and trend leading indicators.
  `rollout` (`--sources=...,rollout`) watches Deployments and
  StatefulSets with in-progress rollouts through shared-factory
  informers (Deployments + ReplicaSets + StatefulSets + pods; rides
  the storm graph's factory when `--storm` is on) and emits
  `rollout.stall` (warning) when the new revision has made ZERO
  ready-count progress for `--rollout-observe` (default 3m) while the
  old revision stays ≥90% ready — the §7.2 "new RS 0/1 ready for
  4 min, old RS healthy — probable bad deploy", fired well before
  `progressDeadlineSeconds` and EVIDENCE-based, distinct from
  `objectstate.progress_deadline`'s deadline clock. Evidence rides the
  message (`new_ready=/old_ready=/elapsed=/top_waiting_reason=`);
  fires once per revision (dedup uid = workload UID, reason
  `rollout_stall`); any new-pod readiness increase resets the window,
  so slow-but-progressing rollouts never fire, and initial deploys
  (no old-healthy baseline) are out of scope by design. `saturation`
  (`--sources=...,saturation`) is v2 top-analyzer's regression math
  resident: every `--saturation-interval` (default 30s) it samples
  container CPU/memory from `metrics.k8s.io` against LIMITS and PVC
  usage from each kubelet's stats summary (`nodes/proxy` GET;
  unreachable → ONE loud log, PVC dimension skipped, auto-resumes —
  portable per §2; an unavailable metrics API is instead a loud
  startup error per §11), fits a least-squares line per (object,
  resource) over `--saturation-window` (default 90m) and emits
  `saturation.forecast` with the §8
  `forecast{eta, confidence_basis:"linear-90m-window"}` attachment
  (also on the wire: `inject.Payload` gains the ADDITIVE omitempty
  `forecast` key, wire-pinned; non-trend payloads stay byte-identical
  to the frozen shapes) — warning below `--saturation-warn` (default
  60m to exhaustion),
  critical below 15m; NO forecast on <8 samples, span under half the
  window, non-positive slope, or no limit. Hysteresis: the fired
  severity latches per target (same severity never re-fires;
  escalation warning→critical fires once), releasing when the ETA
  recedes beyond 2× the warn threshold or the slope stays
  non-positive for a full re-observation period (window/2). Both
  sources implement §7.4 ClearanceObservers wired into recovery:
  rollout stalls clear on completion OR rollback (`recovered`) and on
  workload deletion (`object_deleted`); saturation clears on the same
  recede/non-positive-slope rules (the observer deliberately CLAIMS
  every `forecast_*` incident and is registered ahead of pod-scoped
  observers — a leaking pod is Ready right up to the OOM kill, so
  pod-readiness must never judge these), and the fallback pod
  observer's missing RBAC no longer disables recovery outright when
  trend observers exist. New dependency: `k8s.io/metrics` v0.36.3
  (same version as the existing k8s.io/* pins). RBAC:
  `sources.Requirement` gains `Subresource`; the shipped ClusterRole
  adds `apps/statefulsets` list/watch, `metrics.k8s.io pods` get/list,
  and `nodes/proxy` get — all harmless while the sources stay
  disabled (the `--sources` default is unchanged: `k8s-events` only).

- The `capacity` signal source (M4, DESIGN.md §7.2 row 7, §10.1) —
  cluster-autoscaler signals from STRUCTURED sources, never the CA
  text log. Enabled via `--sources=…,capacity` (ADDITIVE; the default
  stays k8s-events only). Four sub-sources, one source:
  (1) CA Kubernetes Events, watched by the capacity source's OWN
  event-informer filter — the k8s-events `--reason` default is
  untouched; the capacity source owns these reasons —
  `NotTriggerScaleUp` → `capacity.pending` (warning, per-nodegroup
  rejection reasons parsed from the real message shapes incl.
  multi-nodegroup lists and comma-bearing taint reasons),
  `TriggeredScaleUp` → `capacity.scaleup` (info), the ScaleDown
  family → `capacity.scaledown` (info; ScaleDownFailed warning).
  Event edges arm only after cache sync (the initial LIST is stale
  history; the polled sub-sources own current state).
  (2) The `cluster-autoscaler-status` ConfigMap in kube-system,
  polled every `--capacity-poll` (default 60s), BOTH formats — the
  legacy text block and the CA ≥ 1.30 yaml document (detected by the
  `autoscalerStatus:` key): a nodegroup whose `cloudProviderTarget`
  exceeds `ready` sustained > 3m fires `capacity.scaleup_gap`
  ("asked for a node, didn't get one") — warning, critical when the
  nodegroup's scale-up is in Backoff WITH a recorded error (yaml
  `backoffInfo`); per-episode latch, nodegroup evidence
  (target/registered/ready, health, backoff detail) in the message.
  (3) Provider scale decisions through the §2 boundary
  (`cloud.CapacityAPI` — on GKE the `cluster-autoscaler-visibility`
  Cloud Logging stream): `GCE_STOCKOUT` → `capacity.stockout`,
  quota reasons → `capacity.quota_blocked`, IP exhaustion →
  `capacity.ip_exhausted` (all critical — the §10.1 remedy-disjoint
  trio); no provider → the sub-source is OFF with the standard §2
  `unavailable reason="…"` startup log, and the portable sub-sources
  still fire on every scaleup failure.
  (4) Pending-pod aging, the resident TRENDING version of `triage
  delta`'s point-in-time scan: pods Pending+Unschedulable (the
  scheduler's own PodScheduled=False/Unschedulable verdict) longer
  than `--pending-age` (default 5m) fire `capacity.pending-aged`
  (warning; critical at the design-fixed 15m), carrying the
  scheduler's message as evidence.
  Dedup families (M2 pattern, APPEND-ONLY): `pending` and
  `pending-aged` join the scheduler's `FailedScheduling` family on
  the Pod UID — one unplaceable pod is ONE session across all three
  observers. `pkg/cloud/gke` implements `CapacityAPI` against Cloud
  Logging (logadmin), parsing documented noScaleUp/scaleUp/
  eventResult visibility records (per-MIG reasons; error messageIds
  normalized: `scale.up.error.out.of.resources` → `GCE_STOCKOUT`,
  `…quota.exceeded` → `GCE_QUOTA_EXCEEDED`, `…ip.space.exhausted` →
  `IP_SPACE_EXHAUSTED`) behind a small `EntryLister` interface with
  authored-from-docs JSON fixtures (§13; no live-project tests). New
  dependency: `cloud.google.com/go/logging` (+transitives), imported
  ONLY under the `gke`/`allproviders` build tags — `go tool nm` on
  the default binary shows zero `cloud.google.com/go/logging` and
  zero `pkg/cloud/gke` symbols (the #19 conformance tests still pin
  this). RBAC: `sources.Requirement` gains `Name` (SSAR
  ResourceAttributes.Name) so the source's one extra read — `get` on
  the `cluster-autoscaler-status` ConfigMap — is declared
  name-scoped and satisfied by the new kube-system Role pinned with
  `resourceNames` (`deploy/14-role-watcher-capacity.yaml` +
  `15-rolebinding-watcher-capacity.yaml`) instead of widening the
  ClusterRole; events/pods informers ride the existing grants,
  verified loudly at startup (§11).
### Docs

- Skills teach the M3 command surface (DESIGN.md §4.4): `k8s-triage`
  replaces its "M3 gaps" fallback notes with the real workflow —
  `triage changes` as the first question on sudden regressions,
  event timeline vs logs, `triage radius` for impact, `net probe`
  for hypothesis confirmation, and `--at` + `--store` post-hoc
  analysis; `cluster-health` gains changes/radius drill-down rows;
  the CrashLoopBackOff and FailedMount playbooks gain changes-first
  and event-timeline steps, plus a new `playbooks/hpa-thrash.md`;
  reference stubs regenerated for the four new commands.

- `lookout triage top` (M3, DESIGN.md §5 — v2 top-analyzer, point-in-
  time half): CPU/memory saturation vs LIMITS, right now, from ONE
  metrics.k8s.io read over the scope (`--namespace` | `-A` |
  `--workload`, which resolves member pods through the same
  one-List-pass graph owner-chain `triage events`/`bundle` use). The
  metrics-client join is NOT duplicated: the saturation source's
  fetcher seam is reused via the new
  `saturation.NewScopedMetricsPodFetcher` (same code path the sentinel
  runs, narrowed to the asked-about namespace). Findings only at/above
  `--top-warn` (default 80%, zero nominal state); `--all` dumps every
  sampled row (info below the threshold) sorted by pct descending and
  capped at `--limit` (default 50). The severity asymmetry is the
  point and is documented in command help and package doc: MEMORY
  ≥95% of limit is CRITICAL (incompressible — the kernel kills at the
  limit), while CPU CAPS AT WARNING at any percentage (compressible —
  over-limit throttles, never kills, and a single sample cannot prove
  the sustained starvation a critical would claim; that proof lives in
  `--history` or the sentinel's saturation source, which keeps the
  slope→ETA math per the §5 respec). Containers with no cpu/memory
  limit are invisible to a usage-vs-limit judgment, so they surface as
  ONE aggregate info `top.unlimited` finding counting pods+containers
  (`--show-unlimited` lists each as `top.unlimited_container` with the
  `missing` dimensions). With `-A`, the node dimension is added:
  `top.node` usage vs allocatable per node (`NodeMemoryPressure` /
  `NodeCPUPressure` precursors, same asymmetry). `--history=<dur>`
  goes through the `pkg/cloud` provider boundary (Metrics capability):
  max/avg/p95 usage-vs-limit percent per container finding over the
  window, queried in the backend-neutral `cloud.SeriesQuery` shape
  (`container/cpu/used_millicores`, `container/memory/used_bytes` —
  the GKE translation lands with the M4 backend); with no provider the
  command emits the §2-mandated EXPLICIT degradation — a
  `cloud.unavailable` finding plus the
  `unavailable="no cloud provider configured"` summary marker — and
  the point-in-time findings are unaffected. MCP: `k8s_resource_top`.

## [0.3.0] - 2026-07-25

M2 — closed loop (DESIGN.md §14). Exit criterion verified in
`docs/milestones/M2.md`: the node-failure drill produced 1 storm session
(3 session creates for 33 affected objects), not 30; fix-verify
round-tripped without agent polling — a config fix became a `kind=resolved`
record in the incident's own session 76 seconds later.

### Added

- The Signal engine foundation (M2, DESIGN.md §7.2/§7.3/§8): `TriageEvent`
  generalizes to `engine.Signal` — kind, source (`sentinel`|`scan`),
  severity (`critical`|`warning`|`info`), cluster/project/zone, optional
  forecast, and the frozen cross-cluster `fingerprint`
  (`sha256(kind ⊕ reason-class ⊕ object-class ⊕ zone)`, NUL-separated —
  the failure *class*, never the object name — pinned by contract-test
  vectors so fleet rollup joins stay stable across versions).
  `pkg/sources` carries the §7.2 `Source` interface
  (`Name`/`Scope`/`Run(ctx, emit)`), a source registry, and the §11
  startup capability probe: sources declare required RBAC and the
  sentinel SelfSubjectAccessReview-checks each one, failing loudly with
  the source name and missing permission instead of running a silently
  empty watch. The M0 event watcher is refactored into
  `pkg/sources/k8sevents`, the first Source, and `lookout watch` consumes
  it through the interface — flags, defaults, metrics names, and the
  `k8s-event` inject payload remain byte-identical (the frozen wire-shape
  and flag-surface tests pass unchanged, plus a new pin proving the
  Signal path emits the same bytes).
- Recovery injects — the fix-verify closed loop (M2, DESIGN.md §7.4/§9.3):
  the sentinel now watches every bound incident for the *absence* of its
  symptom. A new `engine.RecoveryTracker` runs the per-incident state
  machine (symptomatic → clearing → resolved → reverted) against
  clearance predicates provided by observers, with a stability window
  set by the new `--recovery-stable-for` flag (default 5m; 0 disables).
  This PR's observer covers pod-scoped incidents via a minimal pod
  informer: cleared when the pod is Ready and restart-stable for the
  window; a deleted pod whose controller has a Ready replacement counts
  as recovered (owner-based); deleted with the owner gone closes the
  incident as `resolution=object_deleted` — explicitly distinct from
  fixed. Outcomes are injected into the incident's own session as
  schema-stable structured payloads (`kind=resolved` /
  `resolved.reverted` with `cleared_after`, `observed_stable_for`,
  `resolution`, `reverted_after`, and the ORIGINAL incident's
  fingerprint; byte-exact wire pin), never prose — the §9.3 corpus
  contract. Session bindings now persist incident identity through
  `--dedup-persist` (version-tolerant: old snapshots load unchanged), so
  recovery tracking survives a sentinel restart; a resolved signal whose
  binding is lost is logged, counted, and dropped. New metrics:
  `recoveries_observed_total{resolution}`, `recoveries_reverted_total`,
  `recovery_tracking`, `recovery_drops_total{cause}`. The shipped
  ClusterRole gains pods `list`/`watch`; deployments still running the
  M0 role keep working with recovery disabled (loud startup log, no
  crash-loop).
- The `object-state` source (M2, DESIGN.md §7.2 row 2) — leading
  indicators from state transitions, watched by shared informers on
  Pods, Nodes, Deployments, EndpointSlices, and PodDisruptionBudgets.
  New source-namespaced signal kinds (append-only; the dedup reason is
  the kind suffix): `objectstate.node_notready` (Ready True→False,
  Unknown counts as down; critical), `objectstate.node_flapping` (N
  Ready transitions within a window, default 3/10m; warning),
  `objectstate.progress_deadline` (rollout stalled past 80% of
  `progressDeadlineSeconds` with unready replicas — fired BEFORE the
  control plane's ProgressDeadlineExceeded event; warning),
  `objectstate.endpoints_empty` (a Service's ready-endpoint count
  across its EndpointSlices transitions >0 → 0; created-empty never
  fires; critical), `objectstate.pdb_gridlocked` (`disruptionsAllowed`
  transitions >0 → 0 while pods exist behind the PDB — the transition
  counterpart of `triage delta`'s scan; warning), and
  `objectstate.restart_burst` (restart-count growth ≥3 within 10m —
  the leading edge of a crash loop, ahead of kubelet's BackOff;
  warning). Transition memory is in-memory with TTL, rebuilt from the
  informer cache on restart; the source arms only after every cache
  syncs, so an initial LIST never fires transition signals.
  `node_notready` and `restart_burst` join their reactive k8s-event
  dedup families (`NodeNotReady`, `CrashLoopBackOff`) via append-only
  `CanonicalReason` entries, so the leading signal opens the session
  and the later event attaches as a followup. Enabled by the new
  ADDITIVE `--sources` flag (default `k8s-events` — existing
  deployments unchanged; `--sources=k8s-events,object-state` opts in);
  the source declares its RBAC (nodes, deployments, endpointslices,
  poddisruptionbudgets list/watch — ClusterRole updated) and the §11
  probe fails loudly when it's missing. The source's pod informer
  absorbs the recovery pod observer: when enabled, §7.4 clearance
  tracking runs off the source's informer (one pod watch total); the
  standalone observer remains the zero-config fallback with behavior
  unchanged.
- Storm correlation via graph blast-radius keys (M2, DESIGN.md §7.5) —
  the second-level correlation stage between dedup and severity
  routing, and the first wiring of the `pkg/graph` topology index into
  the sentinel. When enabled, a graph ingest loop shares ONE informer
  set with the signal sources (§6.3: the object-state source and the
  graph register on the same shared factory; the graph adds only a
  ReplicaSet watch — pods/nodes are already watched,
  ConfigMap/Secret/PVC ancestors come free as identities referenced by
  pod specs, and Zone is excluded because zone-tier grouping is the
  fleet layer's join). New incidents enter a rolling window (default 60s);
  when `--storm-min` (default 3) of them share a blast-radius key —
  the nearest common topology ancestor, priority node > owner chain
  (nearest first: ReplicaSet, then Deployment) > shared
  ConfigMap/Secret/PVC > namespace — they collapse into ONE
  `kind=storm` incident/session carrying the ancestor identity,
  affected/namespace counts, the first 3 representative incidents, ALL
  member fingerprints, and severity = max member severity with a size
  escalator (≥10 members bumps warning→critical). Member signals are
  recorded but open no sessions; members that fired per-incident
  before the storm formed (inherent for a burst's first arrivals) get
  a `kind=storm.member_superseded` pointer in their own session and
  their dedup binding is rebound to the storm session (the entry also
  records the storm fingerprint and persists via `--dedup-persist`),
  so followups and §7.4 outcomes route to the storm. Late arrivals
  attach as `kind=storm.member` followups while the storm is
  unresolved; member clearance feeds the storm's recovery — when ALL
  members clear, the storm session receives its own `kind=resolved`
  record (reason `storm`, uid `storm:<ancestor key>`). All three storm
  payloads are schema-stable with byte-exact wire pins; the storm
  fingerprint is `sha256(storm ⊕ reason-class ⊕ ancestor-kind ⊕ zone)`
  so the fleet layer joins the same node-failure storm across
  clusters. ADDITIVE
  flags, default OFF: `--storm` (opt-in — the graph informers need
  pods/nodes/replicasets list+watch; ClusterRole updated, §11 probe
  fails loudly when the grant is missing; flipping the default is an
  M2-exit decision), `--storm-window` (60s; 0 disables), `--storm-min`
  (3). New metrics: `storms_formed_total`, `storms_resolved_total`,
  `storms_active`, `storm_members_total{kind}`.
- Severity routing + the shared watchboard session (M2, DESIGN.md §7.7;
  §15 Q2 decided — see
  [docs/watchboard-rotation-design.md](docs/watchboard-rotation-design.md)):
  in per-incident mode the dispatcher now routes each NEW incident by its
  effective severity — `critical` opens a per-incident session exactly as
  before (full §7.6 enrichment lands next), `warning` batches into a
  managed shared watchboard session as a rolling
  `kind=watchboard.digest` inject (flushed at `--watchboard-batch`
  entries, default 5, or `--watchboard-flush` age, default 60s, whichever
  first; entries carry kind, fingerprint, object ref, count, first/last
  seen; byte-exact wire pin), and `info` is counted
  (`info_dropped_total{kind}`) and dropped with a debug log — never
  silently — until the M3 raw store (§9.1) persists it. Severity defaults
  stay stamped by the sources; the new repeatable `--severity`
  flag (`kind=level[,kind=level...]`, validated) overrides any kind. The
  watchboard session is created lazily (POST /sessions, owner =
  `--owner`) at the first digest flush and rotates SIZE-BASED per the Q2
  decision: after `--watchboard-rotate` digest injects (default 200) the
  next flush opens a fresh session and closes the old one with a
  schema-stable `kind=watchboard.rotated` lineage record
  (`successor_session_id`, `injects_count`, `rotated_at`; byte-exact wire
  pin). Dedup bindings survive rotation unchanged — followups and §7.4
  outcomes keep routing to the watchboard generation their incident is
  bound to; only NEW warnings flow to the successor. Storms bypass
  warning routing (§7.5 always opens ONE aggregate session, even for a
  warning-class storm), and a storm claims the bindings of members
  sitting in the watchboard buffer. `--mode=shared` is untouched: ALL
  severities keep routing to `--target-session` and the watchboard
  machinery is disabled (the watchboard is the per-incident-mode answer
  to warning noise). All new flags ADDITIVE with behavior-preserving
  defaults for the M0 surface (k8s-events are critical). New metrics:
  `watchboard_entries_total{kind}`, `watchboard_digests_total`,
  `watchboard_rotations_total`, `watchboard_buffered`,
  `info_dropped_total{kind}`.
- Enrichment — warm incident sessions via the in-process bundle (M2,
  DESIGN.md §7.6; §15 Q3 decided: fixed byte budget now, revisit with
  this PR's telemetry): before the INITIAL inject of a per-incident
  session, the sentinel runs the `lookout bundle` composition
  in-process (§4.3 surface 3 — the same `pkg/checks` code as the CLI,
  no fork/exec) scoped to the affected object, and attaches the result
  to the payload as the additive `enrichment: {bundle: "…"}` field
  (omitempty — un-enriched payloads stay byte-identical to M0; the
  frozen wire pins pass unchanged, a new pin covers the enriched
  shape). The bundle is `bundle`-shaped logfmt: a `bundle.target`
  head, then spec / delta / edges / radius / logs sections, every line
  emitted through the §6.5 sanitizer. Two read paths: with `--storm`
  on, enrichment reuses the LIVE topology snapshot + shared informer
  caches (owner chain, pods, radius) and pays one API GET for the
  workload object — the edges section, whose checks need the
  Service/RBAC index the live informer set doesn't carry, ships as an
  overflow trailer naming `lookout state edges` instead; with the feed
  off (or the object not in the topology yet) a namespace-scoped
  `state.LoadCluster` pass feeds all five sections. Size cap
  `--enrich-cap` (default 16384 bytes) truncates ONLY at section
  boundaries (prefix cut, never mid-line); every dropped or uncomputed
  section becomes a schema-stable `overflow section=<s> cmd="lookout
  …"` trailer with real arguments, so the inject itself teaches the
  next move (§4.4.4). Failure honesty: errors never block the inject —
  each failed stage attaches an `enrichment_error stage=<s>
  error="…"` trailer, whatever succeeded still ships, and the whole
  run is hard-capped by `--enrich-timeout` (default 5s) via context.
  Severity-gated by `--enrich=critical|warning|off` (default critical,
  per §7.6/§7.7); `--enrich-log-lines` (default 200) tail-limits the
  logs section per container stream (template cap 10, fixed). Storm
  sessions are enriched too — the storm ancestor's blast radius only
  (no logs, no per-member reads: a storm exists to collapse cost,
  §7.5). Shared mode is untouched (frozen contract; no session to
  warm). Exported seams added to `pkg/checks/bundle` for the sentinel
  (thin veneers over the CLI internals, no second implementation):
  `ResolveIncidentTarget`, `RadiusFindings`, `DeltaObjectsFor`. New
  metrics: `enrichments_total{outcome}`, `enrichment_bytes` histogram,
  `enrichment_truncated_total`, `enrichment_failures_total{stage}`.

## [0.2.0] - 2026-07-24

M1 — read-path core (DESIGN.md §14). Exit criterion verified in
`docs/milestones/M1.md`: an incident session can be fully investigated with
lookout tools alone; `lookout health` answers "any issues in this cluster?"
in one call; no secret value reached any output surface.

### Added

- First skills (DESIGN.md §4.4): `skills/k8s-triage` (incident
  investigation — bundle first, then the decision tree across triage
  logs/delta, state edges, and triage spec) and `skills/cluster-health`
  (scorecard assessment and per-category drill-down), each with
  three-level progressive disclosure; `skills/playbooks/` seeds the
  per-symptom convention with `crashloopbackoff.md` and `failedmount.md`
  keyed to the frozen `k8s-event` inject payloads. Per-command
  `references/*.md` are **generated** from the pkg/checks metadata by
  `dev/tools/gen-skill-refs` (internal/skilldoc); §4.4.3 contract tests
  enforce freshness, parse-validate every documented `lookout` command
  line against the registry, and pin quoted output snippets to the
  checktest golden fixtures. `skills/README.md` carries the
  `.agents/skills/` install recipe.
- `lookout triage delta` (§5) — one scan, every abnormal object; the first
  read-path command. Five finding classes, toggled with
  `--only=pods,nodes,pdb,system,quota`: broken workloads (crashloop /
  image-pull / OOM history / restart churn / aged-Pending with the
  scheduler's verdict / not-ready containers / failed pods and Jobs /
  rollout mismatch with stalled-progress detection), node problems
  (NotReady, Memory/Disk/PID pressure, NPD-style conditions, cordons still
  holding pods, spot/autoscaler reclaim taints), gridlocked
  PodDisruptionBudgets, degraded kube-system add-ons (CoreDNS / kube-proxy /
  CNI / CSI by well-known names and labels), and ResourceQuotas at or near
  their hard limits. Thresholds: `--restarts=5`, `--pending-age=5m`,
  `--quota-warn=90`. One paged List pass per resource kind; findings
  ordered critical-first; healthy objects emit nothing. Registered as MCP
  tool `k8s_triage_delta`.
- `lookout triage logs` (`k8s_triage_logs`) — the first read-path command
  (§5, "highest-value tool in the suite"): distills raw container logs into
  Drain-clustered templates. Hand-rolled fixed-depth parse tree over
  tokenized lines with variable-token pre-masking (numbers, hex, uuids,
  IPs, timestamps, durations); health/readiness probe noise stripped and
  reported (`log.probe_noise`, `--keep-probes` to disable); Go/Java/Python
  stack traces collapsed to their top-5 frames and clustered by frames
  (`log.stacktrace`); per-cluster count, pod spread, level guess,
  first/last seen, and one sanitized representative line. Scope by
  `--workload` (selector-resolved pods for Deployment/StatefulSet/
  DaemonSet/ReplicaSet/Job), `--namespace`/`-A`, or `--pod`; `--since`,
  `--previous`, `--container`, `--tail`, `--max-templates` (explicit
  `log.overflow` record when capped). Measured on the synthetic 10k-line
  corpus: ~900 KB of raw logs distill to ~7.5 KB (≈120x).

- `pkg/emit` — the §4.2 output envelope: findings as flat ordered key=value
  records (logfmt default, `--format=json` for one JSON object per line),
  the mandatory `scanned=<n> findings=<n> elapsed=<d>` summary line, exit
  codes 0 data / 1 runtime / 2 usage with stderr-only diagnostics, common
  flags (`--namespace|-A`, `--workload`, `--since`, `--format`, `--timeout`)
  parsed once into a typed Scope, and the sanitizer seam every finding
  passes through.
- The §6.5 sanitizer in `pkg/emit`, wired in as the default on every emit
  surface (not opt-in): finding-level masking of credential-shaped strings
  in messages, reasons, and detail values, plus `SanitizeObject` /
  `SanitizeUnstructured` for Kubernetes specs — system metadata stripped
  (`managedFields`, `resourceVersion`, `uid`, `creationTimestamp`,
  `ownerReferences[].uid`, the last-applied annotation, noisy status),
  `Secret.data`/`stringData` values masked to length-only redactions,
  credential env vars and annotations masked by name, and value-shape
  heuristics (JWTs, PEM private keys, AWS key IDs, GCP service-account
  `private_key`, Bearer/Basic tokens, URL userinfo passwords, `--password=`
  flags, key-anchored base64/hex) applied to every string. Golden-file
  tests plant a unique marker in every known secret position; a CI
  tripwire fails naming the position if any marker survives.
- `pkg/checks` — the command-metadata registry (§4.4.3, one source of truth
  generated outward): name/MCP-name/when-to-use/flag-spec/output-glossary
  declarations that generate agent-readable `--help` today and the MCP JSON
  schemas next; `pkg/checks/checktest` is the §13 contract-test scaffold
  that round-trips every command's emitted fields against its declared
  glossary. `cmd/lookout` mounts registered command groups automatically;
  no read-path commands are registered yet.
- `pkg/graph` — the topology index (M1, DESIGN.md §6): map-backed,
  copy-on-write, live-only pod-nexus graph with a single-writer batched
  ingest path (`FromObjects` initial sync + neutral `Delta` type shaped for
  informer wiring in M2/M3) and the §6.4 query surface (`Radius`,
  `OwnerChain`, `CommonAncestors`, `WorkloadEdges`, `PodsUnder`). Secret
  values are never stored — Secret ingestion reads `ObjectMeta` only.
  Benchmarks set the §15 Q5 compaction gate, recorded in
  `docs/graph-q5-gate.md`.
- `lookout triage spec` — the first registered read-path command (M1, §5):
  the sanitized, token-dense spec of ONE resource, "kubectl describe, but
  for agents" (MCP tool `k8s_resource_spec`). Takes
  `<Kind>/[<namespace>/]<name>` positionally (case-insensitive kinds with a
  small kubectl-alias table: po, deploy, rs, sts, ds, svc, cm, pvc, ing,
  netpol, no) or `--workload=`; the §6.1 pod-nexus kinds fetch through
  typed clients, everything else resolves via API discovery + the dynamic
  client. Output is the §6.5-sanitized object flattened into the finding
  model — metadata essentials, per-container image/resources/probes/env
  (credential values `[REDACTED]`), workload replicas/strategy/selector,
  service ports/selector, ConfigMap/Secret data KEYS only (values never
  rendered) — with healthy conditions and defaulted fields elided; abnormal
  conditions emit as warnings. `--diff` is a registered surface that
  returns an honest usage error until graph history lands (M3, §6.6). To
  carry it, the §4.2 runner gained positional-argument support
  (interspersed with flags, kubectl-style) and check-raised usage errors
  (`emit.UsageErrorf` → exit 2), and `pkg/kube` gained
  `BuildConfig`/`BuildDynamicClient`.
- `lookout state edges` (M1, DESIGN.md §5) — dependency-graph verification
  for one workload, the first pkg/graph consumer: one-shot paged Lists
  build a topology snapshot, the graph resolves the workload's dependency
  edges (§6.4), and each edge is validity-checked — ConfigMap/Secret
  existence *and* key-level references (env, envFrom, volume items),
  Service selectors (empty-selection and unready pods),
  Service→EndpointSlice→Pod health (missing slices, orphaned endpoints,
  ready-count mismatches), Ingress backends (service and port), RBAC
  reference integrity (ServiceAccount, dangling (Cluster)RoleBindings), and
  TLS certificate expiry for reachable `kubernetes.io/tls` Secrets
  (`--cert-warn`, default 720h; findings carry only subject/notAfter/days
  left — never certificate or key bytes). Healthy edges emit nothing.
  Registered as MCP tool `k8s_state_edges`.
- `lookout mcp` (M1, §4.3) — every registered read-path check served as an
  MCP tool, picked up automatically from the `pkg/checks` registry: tool
  name = the command's MCP name (`triage delta` → `k8s_triage_delta`),
  description = the §4.4.1 when-to-use line + output contract + field
  glossary, and the input schema derived mechanically from the same
  FlagSpecs that generate `--help` (string/bool/integer; durations as
  strings with a Go-duration pattern; `-A` surfaces as `all_namespaces`;
  positional arguments as a `target` property). Tool calls run the command
  in-process through the same `emit.Run` envelope as the CLI — identical
  flag parsing, `--timeout`, summary line, and §6.5 sanitizer — with exit
  codes mapped per §4.2: 0 → payload text, 1 → MCP tool error carrying the
  stderr diagnostics, 2 → JSON-RPC invalid-params. Transports: stdio by
  default; `--listen=<host:port>` for streamable HTTP restricted to
  loopback addresses (no auth story yet, so non-loopback binds are refused
  loudly). New dependency: `modelcontextprotocol/go-sdk` v1.4.1 (pinned to
  core-agent's version).
- `lookout bundle` (M1, DESIGN.md §5) — the correlated incident snapshot
  and the first composition command: given `--workload=<Kind>/<ns>/<name>`
  (or `--incident=<inject payload JSON>`, whose object reference resolves
  to the owning workload via the graph's owner chain, falling back to the
  payload's `controller_ref` when the object is already gone), one List
  pass feeds every section of a single payload — sanitized `spec`,
  target-scoped `delta`, dependency-edge validity (`edges`), blast
  `radius` (upstream/lateral/downstream neighbors with `relation`/`hop`
  fields, dangling references flagged), and Drain-distilled `logs` for
  the workload's pods (tighter `--max-templates=15` budget). Findings
  carry a `section` field so the stream reads as one document; a `triage
  events` section joins in M3 when that command lands. The `state edges`
  List pass now also ingests Nodes into the graph so placement neighbors
  resolve as observed instead of dangling. Registered as MCP tool
  `k8s_triage_workload`.
- `lookout health` (M1, DESIGN.md §5) — the "any issues with this
  cluster?" scorecard: ten categories (control-plane latency, node
  conditions, crash loops, aged Pending, rollout stalls, PVC/storage
  health, system add-ons, ResourceQuotas, cert expiry, webhook backend
  health), each answering `healthy|degraded|unavailable` via one
  `health.category` finding — the scorecard always answers, healthy
  included — with degraded categories naming their worst findings inline
  (`--top`) and emitting full details after the scorecard block. Six
  categories delegate to the `triage delta` scan; storage (Pending/Lost
  PVCs), certs (cluster-wide `kubernetes.io/tls` expiry, `--cert-warn`),
  and webhooks (validating/mutating configurations whose service backend
  does not resolve — the minimal subset of M5's `state webhooks`) are new
  lightweight checks; control-plane latency reports
  `unavailable ("requires cloud provider metrics (M4)")` through the
  pkg/cloud provider boundary. M1 is live checks only: the merge with
  open sentinel findings (§9.1) and triage-status records (§9.4) lands in
  M4. Registered as MCP tool `k8s_cluster_health`.

## [0.1.0] - 2026-07-24

M0 — bootstrap (DESIGN.md §14). Exit criterion verified in
`docs/milestones/M0.md`: an existing `k8s-event-watcher` deployment swaps
images with zero config change.

### Added

- Repository bootstrap (M0): Go module, `lookout` multicall binary skeleton
  with `version` subcommand, `dev/` presubmit tooling mirrored from
  core-agent, and CI (test / lint / mod-tidy / govulncheck) building every
  provider build-tag variant (vanilla, `gke`, `allproviders`).
- `lookout watch` — the `k8s-event-watcher` sidecar moved verbatim from
  core-agent (#14). Flags, behavior, exit codes, and the inject payload wire
  shape are identical; the flag surface is frozen by a contract test and the
  wire shape is pinned byte-for-byte by
  `TestDispatcher_ExactInjectPayloadWireShape`.
- `pkg/kube` (client construction), `pkg/engine` (filter + dedup), and
  `pkg/inject` (daemon HTTP client + frozen wire types), extracted from the
  watch command for reuse by the M1+ read path (#15).
- Container image at `ghcr.io/go-steer/lookout` (distroless, nonroot,
  multi-arch), published + cosign-signed on `v*` tags, with `deploy/`
  manifests carried over from core-agent (#16). The image's ENTRYPOINT is
  `["/lookout", "watch"]`, so predecessor deployments keep passing bare
  watcher flags via `args:` unchanged.

### Migration from `ghcr.io/go-steer/k8s-event-watcher`

Change the image line to `ghcr.io/go-steer/lookout:v0.1.0`. That is the only
change: flags, RBAC, probes, metrics names (`k8s_event_watcher_*`), ports,
and payload wire shape are all identical.
