# Signal Schema v1 — the frozen fleet-rollup contract

Status: **FROZEN** (M5, 2026-07-26). This is the fleet-rollup wire
contract of DESIGN.md §8, closed out per §14 M5 ("fingerprint schema
finalized for fleet rollup") and the standing session decision: frozen
as v1 **here**, with contract tests in this repository as the ledger —
no external filing. The fleet-level consumer takes these payloads
**as-is**; any change that removes or renames a frozen field, or
alters the fingerprint recipe, is a **v2 negotiation with fleet
consumers**, not a patch.
Additions are allowed within v1 (additive-only), but must land in the
same change as their ledger and doc updates.

Machine-readable ledger: `pkg/inject/schema_freeze_test.go`
(`TestSchemaV1_FieldSetsFrozen` pins every struct's ordered json field
list; `TestSchemaV1_KindInventory` pins the kind inventory;
`TestSchemaV1_RoundTrip` proves lossless re-serialization). The
fingerprint definition is pinned by the cross-cluster vectors in
`pkg/engine/fingerprint_test.go` — a failing vector is a breaking
change, never a test to update.

## The fingerprint

The §8 incident-class key, `pkg/engine.Fingerprint`:

```
"sha256:" + hex(sha256(kind ∥ NUL ∥ reason-class ∥ NUL ∥ object-class ∥ NUL ∥ zone))
```

- `kind` — the signal kind (below); `"storm"` for storm aggregates
  (with the blast-radius ancestor's kind as object-class).
- `reason-class` — the **canonicalized** reason: `ErrImagePull` and
  `ImagePullBackOff` hash identically, mirroring the dedup family
  collapse. The push path canonicalizes **message-aware**
  (`engine.CanonicalReasonForEvent`): kubelet's generic
  `BackOff`/`Failed` event reasons are classified by their message —
  pull-shaped messages land in `ImagePullBackOff`, the rest in
  `CrashLoopBackOff` (`BackOff`) or stay `Failed`. Messageless callers
  (`engine.CanonicalReason`) keep the reason-only mapping.
- `object-class` — the KIND of the affected object (`Pod`, `Node`,
  `NodeGroup`), never its name or UID.
- `zone` — the **failure domain**, empty when unknown:
  `engine.FailureDomain(region, zone)`, i.e. the cluster's zone when it
  has one and its region when it does not (a regional cluster has no
  zone of its own). The parameter keeps the name it was frozen under;
  the value is what the schema's single pre-2026-09-10 `zone` field
  held, which is why splitting that field into `region` + `zone`
  (§Amendments) moved no fingerprint. The failure domain is inside the
  hash (cluster is NOT) because domain-scoped causes — stockouts,
  zonal outages — are exactly what fleet rollup must group: the same
  stockout hitting 40 clusters in a zone carries 40 identical
  fingerprints, and `cluster`/`project` ride alongside as join
  dimensions.

**The fleet rollup is a join, not a parse**: group by `fingerprint`,
fan out by `cluster`/`project`/`region`/`zone`. Demonstrated as a test
assertion in `internal/watch/m5_corpus_rollup_test.go`
(`TestDrill_MultiClusterRollup_Stockout`: two sentinel instances, one
staged zonal stockout, one fleet-level group).

### Scan-source mapping (push/pull dedup)

Read-path findings are Signals with `source: "scan"` (§8: one schema
for push and pull). A point-in-time scan observes a **symptom**, so
scan findings always fingerprint under the frozen reactive kind —
`engine.ScanFingerprint(reason, objectClass, zone)` ≡
`Fingerprint("k8s-event", CanonicalReason(reason), objectClass, zone)`
— never under a scan-local or source-namespaced kind. `lookout
health` and `lookout triage delta` stamp this on every symptom-class
finding (`fingerprint=` envelope field, omitted where a finding has
no incident-class identity), and the §9.4 triage-status join has used
this exact recipe since M4. Parity is pinned by
`TestFingerprintParity_PushAndScan`.

A consequence worth stating, because it decides where a new check's
`kind=` gets documented: a scan finding's own `kind` value
(`top.unlimited`, `top.unrequested`, `health.*`, …) is a **check-local
label**, not a v1 signal kind, and is deliberately absent from the
inventory below. The inventory enumerates the wire kinds that carry a
`pkg/inject` payload struct and participate in fingerprinting; it is
pinned at its exact size by `TestSchemaV1_KindInventory`. Scan kinds
are documented where they are produced — the emitting command's
`Output` field glossary, rendered into `--help`, the MCP `k8s_explain_fields` tool,
and the generated reference page — and adding one is additive there,
not here.

The fleet-audit cost kinds (#231) are an example: `volume.unconsumed_pvc`
(`state volumes`), `orphan.address` and the opt-in `orphan.nodepool`
(#557) (`cloud orphans`), and `scaledown.blocked` (`stab scaledown`). None of them carries an
inject payload or a fingerprint, so the inventory below does not change
for them. Their ledger is the emitting command's `Kinds` declaration,
which `pkg/checks/all/kinds_test.go` and `checktest.Verify` enforce.

### Posture-source mapping (the `audit` group, #182)

An `audit` posture finding is not the pull-path view of a symptom the
sentinel could also push — there is no k8s event for "this Deployment
has no PodDisruptionBudget" — so it does not borrow the reactive
recipe. `engine.PostureFingerprint(kind, reason, objectClass)` ≡
`Fingerprint(kind, reason, objectClass, "")`, differing from
`ScanFingerprint` in exactly three ways, each deliberate:

- **`kind` is the detector's own** (`audit.no_pdb`), not
  `"k8s-event"`. For posture the check slug IS the incident class;
  there is nothing on the push path to dedupe against.
- **`reason` is NOT canonicalized.** `CanonicalReason` maps k8s event
  reasons onto their families. A posture reason is not an event
  reason, so running it through that table can only mis-map — a
  posture reason colliding with a table key would be silently
  rewritten into someone else's class — and can never merge two
  classes that should merge.
- **`zone` is empty.** Posture is a property of a spec, identical in
  every zone the workload lands in; stamping a zone would fragment the
  fleet rollup into one class per zone. Instance identity is the
  subject key's job (`docs/audit-ingestion-contract.md` §4), not the
  fingerprint's.

This is an **addition**, not an amendment: `ScanFingerprint` and every
pinned vector above are untouched, because they are the recipe every
open §9.4 triage-status record was joined under. Posture vectors are
pinned alongside them in `pkg/engine/fingerprint_test.go`.

`objectClass` earns its place in the recipe: the same claim about a
Deployment and about a StatefulSet are different classes, because the
remedies differ enough that a fleet rollup merging them would be
reporting a number nobody can act on. The kinds shipped so far, from
`audit workloads` (#190), `audit exemptions` (#234),
`audit hardening` (#183), `audit netpol` (#185), `audit cluster`
(#186), `audit upgrades` (#187) and `audit rbac` (#184):

| Kind | Reason | Object classes |
| --- | --- | --- |
| `audit.no_pdb` | `NoPodDisruptionBudget` | `Deployment`, `StatefulSet` |
| `audit.single_replica` | `SingleReplica` | `Deployment`, `StatefulSet` |
| `audit.no_spread` | `NoTopologySpread` | `Deployment`, `StatefulSet` |
| `audit.no_readiness_probe` | `NoReadinessProbe` | `Deployment`, `StatefulSet`, `DaemonSet` |
| `audit.no_liveness_probe` | `NoLivenessProbe` | `Deployment`, `StatefulSet`, `DaemonSet` |
| `audit.rigid_scheduling` | `NoEligibleNodes`, `SingleEligibleNode`, `FewerEligibleNodesThanReplicas` | `Deployment`, `StatefulSet` |
| `audit.hpa_cannot_scale` | `HPAMinEqualsMax`, `HPATargetMissingRequests`, `HPATargetMissing` | `HorizontalPodAutoscaler` |
| `audit.exemption_expired` | `ExemptionExpired` | — (the subject is a file entry) |
| `audit.exemption_expiring` | `ExemptionExpiring` | — |
| `audit.privileged_container` | `PrivilegedContainer`, `DangerousCapability` | `Deployment`, `StatefulSet`, `DaemonSet`, `CronJob`, `Job`, `Pod` |
| `audit.host_namespace` | `HostNetwork`, `HostPID`, `HostIPC` | as above |
| `audit.hostpath_mount` | `WritableHostPath`, `ReadOnlyHostPath` | as above |
| `audit.default_sa_automount` | `DefaultServiceAccountAutomount` | `ServiceAccount` |
| `audit.podsecurity_gaps` | `NoPodSecurityEnforce`, `PodSecurityEnforcePrivileged` | `Namespace` |
| `audit.netpol_missing` | `NoIngressPolicies`, `NoEgressPolicies`, `IngressPoliciesSelectNothing`, `EgressPoliciesSelectNothing` | `Namespace` |
| `audit.netpol_missing` | `UnselectedIngress`, `UnselectedEgress` | `Deployment`, `StatefulSet`, `DaemonSet`, `CronJob`, `Job`, `Pod` |
| `audit.workload_identity_off` | `WorkloadIdentityDisabled` | `Cluster` |
| `audit.workload_identity_off` | `NodePoolMetadataServerOff` | `NodePool` |
| `audit.legacy_metadata` | `LegacyMetadataEndpoints` | `NodePool` |
| `audit.public_control_plane` | `PublicEndpointUnrestricted`, `AuthorizedNetworksAllowAll`, `AuthorizedNetworksAllowProviderCIDRs` | `Cluster` |
| `audit.version_behind` | `ControlPlaneMinorBehind`, `ControlPlanePatchBehind` | `Cluster` |
| `audit.version_behind` | `NodePoolVersionSkew` | `NodePool` |
| `audit.upgrade_unmanaged` | `NoReleaseChannel` | `Cluster` |
| `audit.upgrade_unmanaged` | `NodeAutoUpgradeOff`, `NodeAutoRepairOff` | `NodePool` |
| `audit.upgrade_blocked` | `MaintenanceExclusionBlocksPatches`, `MaintenanceExclusionActive` | `Cluster` |
| `audit.upgrade_blocked` | `StaleNodeImageType` | `NodePool` |
| `audit.upgrade_unattended` | `NoMaintenanceWindow`, `NoUpgradeNotifications` | `Cluster` |
| `audit.cluster_admin_binding` | `ClusterAdminClusterWide` | `ClusterRoleBinding` |
| `audit.cluster_admin_binding` | `ClusterAdminInNamespace` | `RoleBinding` |
| `audit.wildcard_rbac` | `FullWildcard`, `WildcardVerbs`, `WildcardResources` | `ClusterRole`, `Role` |

Several of these carry more than one reason, which is the recipe
working as intended rather than an exception to it. `audit.rigid_scheduling`,
`audit.hpa_cannot_scale` and `audit.host_namespace` each name one
condition with several distinct causes, and the cause is what an
operator acts on: "no node satisfies the constraint" and "exactly one
does" are the same kind and different classes, so they fingerprint
apart and a rollup counts them apart. Splitting them into one kind per
reason instead would have said the same thing with three times the
entries in the consumer's kind table.

Not every `audit` kind's subject is the workload. `audit.hpa_cannot_scale`
sets `objectClass` to `HorizontalPodAutoscaler` and `name` to the
autoscaler's, `audit.default_sa_automount` addresses the
`ServiceAccount`, and `audit.podsecurity_gaps` addresses the
`Namespace` — in each case because that is the object an operator
edits, even though the finding comes out of the same pass that judges
the workloads behind it.

`audit.netpol_missing` takes that furthest: it has two rows above
because its subject depends on which reason fired. Where nothing in a
namespace is covered there is one decision and one remedy, so the
`Namespace` is the subject; where the namespace is policed and one
workload fell out of the selectors, the workload is, because its
labels are the defect. The kind is shared deliberately — a consumer
counting "how much of the fleet is unpoliced" wants one number, and
the `objectClass` in the fingerprint keeps the two shapes apart in the
rollup without a second kind in the table.

`Cluster` and `NodePool` close the table, and neither is a Kubernetes
kind. The `audit cluster` (#186) and `audit upgrades` (#187) claims are
about settings no object in the API server records — Workload Identity,
the node metadata server, what may reach the control plane, what
version the provider will move this cluster to and when it is allowed
to — so their subject is the provider's object, read through the
pkg/cloud capability boundary. `objectClass` means "the class of thing
an operator edits to fix this", which is the same job whether the thing
is a `StatefulSet` or a node pool, and the split it makes here is the
one that matters: the cluster-wide Workload Identity setting and a
single pool opting out of it are one kind and two classes, because one
is a cluster edit and the other is a pool edit.

Three of the four `audit upgrades` kinds split the same way, for the
same reason. A control plane a release line behind and a node pool at
the supported skew limit are both `audit.version_behind`, because a
consumer asking "how much of the fleet is running unpatched Kubernetes"
wants one number; but the first is fixed by letting the channel
advance the cluster and the second by upgrading a pool, so they
fingerprint apart. `audit.upgrade_blocked` covers both a maintenance
exclusion holding patches off the whole cluster and a node image that
cannot be upgraded past the version that carried the Docker shim: one
condition — "an upgrade that should be happening is not" — with a
cluster-level and a pool-level cause.

The pod-template kinds share one object-class set on purpose: the six
workload kinds that carry a pod template are all judged by reading
that template, so the same claim about a `DaemonSet` and about a bare
`Pod` differ only in what an operator has to edit to fix it — which is
exactly what `objectClass` is for. A `Job` or `Pod` with an
`ownerReference` is not judged in its own right; the finding is
reported once, against the owner that generated it.

Like every other check-local `kind`, these are documented where they
are produced — the emitting command's output glossary — and are
deliberately absent from the wire-kind inventory below. The table here
exists only to pin the fingerprint INPUTS, which are a cross-cluster
contract in a way a glossary entry is not.

## Kind inventory (v1: 60 reserved names — 52 active + 8 retired in #842; 32 at the M5 freeze, +2 `workload.*` #129, +3 `notification.*` #130, +3 `ingress.*` #135, +1 `family.member` #132, +2 `objectstate.*` #134, +1 `capacity.cluster_forecast` #131, +2 `autoscaling.*` #131, +2 `gateway.*` #168, +1 `sentinel.access_revoked` #385, +8 `leeway.*` #416 [retired & reserved #842], +2 `expiry.*` ACME stalls #542, +1 `applogs.error_surge` #950)

The `sentinel.access_revoked` row and the third topology-drift verdict both
landed without bumping this heading; the count above is the corrected one and
now matches the ledger pin in `pkg/inject/schema_freeze_test.go`.

Cross-cutting kinds, each with its own schema-stable struct
(`pkg/inject/payload.go`):

| Kind | Struct | Role |
| --- | --- | --- |
| `k8s-event`, `k8s-event-followup` | `Payload` | frozen M0 reactive pair |
| `resolved`, `resolved.reverted` | `ResolvedPayload` | §7.4 outcome records — the §9.3 ground-truth labels |
| `storm` | `StormPayload` | §7.5 aggregate incident |
| `storm.member`, `storm.member_superseded` | `StormMemberPayload` | membership / supersede pointer |
| `storm.update` | `StormUpdatePayload` | size refresh (latest wins) |
| `watchboard.digest` | `WatchboardDigestPayload` | §7.7 warning batch |
| `watchboard.rotated` | `WatchboardRotatedPayload` | §15 Q2 rotation pointer |
| `triage.regressed` | `TriageRegressedPayload` | §9.4 regression evidence |
| `family.member` | `FamilyMemberPayload` | §10.3 cross-source join notice (added post-M5, #132): a different source family attached to the session's incident — max one per source family per incident per window; never fanned out to storm sessions (§7.5). The same shape also carries two blast-radius joins, with `family` set to the shared ancestor key: a watchboard warning reattached to the incident under its ancestor (§7.7, #220), and a same-class incident from another pod of the same workload — e.g. a rollout's new ReplicaSet — folded into the first one's session (§7.7 amendment 2026-10-08; there `opened_by` equals the member's own family). Carries the joining signal's identity, the canonical `family`, the `opened_by` source family, and `design_ref` |
| `sentinel.access_revoked` | `Payload` | §11 coverage loss (added post-M5, #385 — kinds are append-only): a permission the sentinel held at startup is denied now, confirmed over consecutive SSAR sweeps (`--access-recheck`). Not owned by a source — the subject is the sentinel's own capability, so `kind_of_object` is the synthetic `Grant` and `name` is the source that lost the permission. `critical` when the requirement was required (that cluster's runner stops, terminally — #383), `warning` when optional (one dimension goes dark and the source keeps running) |

Source-namespaced kinds — all ride `Payload`: `objectstate.
node_notready|node_flapping|progress_deadline|endpoints_empty|
pdb_gridlocked|restart_burst|node_pressure|eviction_burst`
(`node_pressure`/`eviction_burst` added post-M5, #134), `rollout.stall`, `workload.
job_failed|cron_missed` (added post-M5, #129 — kinds are
append-only), `autoscaling.hpa_pinned|hpa_metrics_dead` (added
post-M5, #131), `saturation.forecast`,
`degradation.capacity|probe_flap`, `expiry.
warning|challenge_stuck|order_failed` (`challenge_stuck`/`order_failed`
added post-M5, #542 — cert-manager ACME Challenges stuck pending past
`--expiry-acme-grace` or failed, and failed Orders; `controller_ref`
is `Certificate/<name>`, the owner whose incident they reattach to),
`capacity.
pending|scaleup|scaledown|scaleup_gap|stockout|quota_blocked|
ip_exhausted|pending-aged|cluster_forecast` (`cluster_forecast`
added post-M5, #131), `ingress.
sync_failed|translate_failed|neg_failed` (added post-M5, #135 —
kinds are append-only), `gateway.
programming_failed|route_rejected` (added post-M5, #168 — the
Gateway-API sibling of `ingress.*`: sustained `Programmed`/`Accepted`/
`ResolvedRefs`=False status conditions on `Gateway`/`HTTPRoute`),
`quota.forecast`,
`notification.upgrade|upgrade_available|security_bulletin` (added
post-M5, #130), `token.burn`, `applogs.error_surge` (added post-M5,
#950 — the explicit-only `app-logs` source: a workload's error-line
share rose above its own baseline; `uid` is the top controller's,
`reason` is `error_rate_jump`, and the message carries masked error
templates only).

Retired and reserved kinds (`Retired: true` in `pkg/inject/schema`,
retired in `#842` — **retired, name reserved, never reused**):
`leeway.domain_unavailable|contract_violated|placement_drift|baseline_breach`
(originally added post-M5 in #416 for `topology-drift`) and
`leeway.rank_wedged|rank_degraded|rank_no_migration|rank_tier_unused`
(originally added post-M5 in #416 phase 6 for `compute-class`). Both
watch sources were removed in `#842` in favor of standalone
[`github.com/go-steer/leeway`](https://github.com/go-steer/leeway);
their eight wire names remain pinned to `Payload` in
`TestSchemaV1_KindInventory` so historical store/eventlog records remain
decodable and no future watch source can reuse them.

Historical shape of the retired `leeway.*` kinds: they rode `Payload`
like every other source-namespaced kind, with synthetic `uid`
`leeway:<subject>|<topology-key>` (`reason` = suspected cause; for
`leeway.domain_unavailable`, `kind_of_object` = `Domain` and `name` =
domain) and `leeway-rank:<subject>|<axis>` for `leeway.rank_*` (`reason`
= judging rule: `wedged`, `rank0-share`, `last-rank`, `rank-baseline`,
`no-migration`, `tier-unused`).

## Frozen field sets

`Payload` (the §8 superset, M5-final + the 2026-07-27 and 2026-09-10
amendments): `kind`,
`reason`, `namespace`, `kind_of_object`, `name`, `container`\*,
`uid`, `message`, `count`, `first_seen`, `last_seen`, `cluster`,
`project`\*, `region`\*, `zone`\*, `pull_cause`\*, `source`\*,
`severity`\*, `fingerprint`\*,
`context` (`controller_ref`\*, `node`\*, `labels`\*), `type` (the
k8s `Event.Type`, `Normal`/`Warning`; empty for synthetic source
signals — NOT omitempty, positioned after `context` to match
kube-agents' watcher wire), `enrichment`\* (`bundle`), `forecast`\*
(`eta`, `confidence_basis`), `quota_increase_draft`\* (`quota_id`,
`region`, `unit`\*, `current_usage`, `current_limit`,
`suggested_limit`, `slope_per_day`, `justification`), `reason_class`\*
(the reason family lookout keyed the signal on — see below),
`repeat_count`\* (a followup for an incident already open — see
below). Fields marked \* are omitempty.

**`reason` vs `reason_class` (#574).** `reason` is exactly what the
cluster said and is never rewritten. `reason_class` is the family
lookout filed the signal under — the same value that drives dedup,
the fingerprint and the store's `canonical_reason` — so a consumer can
route without redoing lookout's message matching. kubelet emits
`BackOff` for a crash loop AND for an image-pull retry, and `Failed`
for a pull failure; only the message tells them apart:

| `reason` | message shape | `reason_class` |
| --- | --- | --- |
| `BackOff` | `Back-off restarting failed container …` | `CrashLoopBackOff` |
| `BackOff` | `Back-off pulling image "…"` | `ImagePullBackOff` |
| `Failed` | `Failed to pull image "…": …` | `ImagePullBackOff` |
| `FailedScheduling` | any | `FailedScheduling` |

On `k8s-event` / `k8s-event-followup` it is ALWAYS set, even when it
equals `reason`, so a consumer routes on `reason_class` alone. On
source-namespaced kinds it is set only when a canonical mapping
applies (`capacity.pending`'s `pending` → `FailedScheduling`,
`objectstate.restart_burst`'s `restart_burst` → `CrashLoopBackOff`) and
omitted otherwise — those reasons are lookout's own vocabulary and
already name their class. `engine.ReasonClass` owns the rule. The
same field rides `triage.regressed`, each `StormIncidentRef`
(`representative_incidents`, `incident`) and each watchboard digest
entry — every wire struct whose `reason` is the raw reason.
`ResolvedPayload.reason` and `StormPayload.reason` are already the
canonical class, and `family.member` carries it as `family`, so those
three do not gain the field.

**`repeat_count` (#599).** Set only on a followup for an incident
that is already open in the receiving session — the sentinel saw it
again after its dedup window lapsed, and §7.4 had not resolved it:

| `repeat_count` | meaning | what a reader should do |
| --- | --- | --- |
| `N` > 0 | the N-th pure reminder since the open (or since the last material change): still failing, nothing material changed | let the diagnosis stand; no re-investigation needed |
| omitted (0) on a followup | the signal changed materially: a message shape or severity the incident had not shown, or its occurrence rate jumped 4× or more over at least 10 occurrences (a class change goes out no later than the next reminder would, and a stream of them backs off like reminders) | look again — this is new information about the same incident |
| omitted on an open | an ordinary new incident (also an open re-sent into its session because its first delivery failed) | as before |

Reminders follow a fixed doubling schedule from `--dedup-window` (5m,
10m, 20m, 40m at the default) capped at 1h; occurrences between them
are counted (`count` keeps every occurrence since the open) and never
injected. A material change restarts the reminder numbering; only a rate jump also restarts the backoff interval. The kind is the
incident's own: the frozen `k8s-event-followup` for a `k8s-event`
incident, the source's own kind (e.g. `objectstate.restart_burst`) for
a source-namespaced one. A storm-claimed incident's followups go to
the storm session. Never present on any other struct. DESIGN.md §7.4
("Repeats of an open incident") owns the rules.

The read path already agrees: `lookout triage events` reports the
same message-aware class as its `reason` (raw spellings in
`variants`), and `triage delta` / `health` read reasons from container
status, which never says `BackOff`.

**The M0 freeze inside the freeze:** on `kind=k8s-event` /
`k8s-event-followup` the dispatcher never stamps
`source`/`severity`/`fingerprint` — those payloads stay byte-identical
to the original watcher (playbook back-compat; wire pins in
`internal/watch`), re-baselined twice: 2026-07-27 to add `type`, and
2026-09-10 to stamp the IDENTITY block (`project`/`region`/`zone`) and
add `pull_cause` (see §Amendments) — and then extended additively
2026-10-08 with the trailing `reason_class` (§Additive changes), which
the pair always carries, and 2026-10-10 with `repeat_count` after it,
which only a reminder followup carries. Identity was excluded until a
single process could watch a fleet, at which point `cluster` alone
stopped identifying a cluster — a name is unique only within a
(project, location) pair. The three still excluded are the pipeline's
verdicts about a signal rather than facts about where it happened;
every OTHER kind carries them. Consumers needing the k8s-event class
key compute it from the frozen fields (`ScanFingerprint`) or take it
from the incident's outcome record, which always carries
`fingerprint`.

`ResolvedPayload`: `kind`, `reason` (canonical reason-class),
`namespace`, `kind_of_object`, `name`, `container`\*, `uid`,
`fingerprint`, `cluster`, `first_seen`, `resolved_at`,
`cleared_after`, `observed_stable_for`, `resolution`
(`recovered`|`object_deleted` — its own field, never prose),
`reverted_after`\*, `context`. Durations are Go `time.Duration`
strings (`"2m30s"`): fixed grammar, parseable without NLP (§9.3).

Storm / watchboard / triage.regressed / family.member field sets: see
the ledger in `schema_freeze_test.go` — reproduced there
field-for-field with the same ordering the wire emits. In particular,
`WatchboardEntry` (`kind`, `fingerprint`, `reason`, `namespace`\*,
`kind_of_object`, `name`, `uid`, `count`, `first_seen`, `last_seen`,
`reason_class`\*, `message`\*) caps `message` at **`512` UTF-8 bytes**
(`inject.MaxWatchboardMessageBytes = 512`) on a UTF-8 rune boundary,
inclusive of the trailing `"…[truncated]"` marker when shortened, after
passing the raw signal message through `emit.MaskString` (§6.5).

## §9.3 harvestability

Outcome records are schema-stable structured injects, never prose, so
a harvester extracts labeled trajectories (symptom → diagnosis →
action → externally verified outcome) from a captured eventlog by
pure schema walks. Reference implementation: `pkg/corpus` (CLI:
`go run ./dev/tools/harvest-corpus`), validated end-to-end against
the real dispatcher in `TestDrill_CorpusHarvest_EndToEnd`.

## Amendments (dated pre-consumer corrections)

Gari's standing policy for this window: there are **zero deployed
consumers** of lookout today (only kube-agents' in-tree watcher fork
and the core-agent demos), so frozen pins and vectors may be amended
**cleanly, once**, with no migration machinery or compat shims — each
amendment recorded here with its date. This section closes when the
first external consumer deploys.

- **2026-07-27 — reason-class table corrected pre-any-consumer:**
  pull-related `BackOff`/`Failed` events classify as
  `ImagePullBackOff` (message-aware `engine.CanonicalReasonForEvent`,
  adopted from kube-agents' watcher #406). Consequence: dedup keys,
  session bindings, store `canonical_reason` rows, and fingerprints
  computed for pull-shaped `BackOff`/`Failed` **events** change class
  from `CrashLoopBackOff`/`Failed` to `ImagePullBackOff`. The
  `Fingerprint` recipe itself (hash, separator, field order) is
  untouched and the pinned vectors in `fingerprint_test.go` stand
  unchanged — only the reason-class INPUT for those event shapes was
  corrected. Messageless `CanonicalReason` keeps its old mapping.
- **2026-07-27 — `type` field added; M0 byte pins re-baselined:** the
  frozen M0 `k8s-event`/`k8s-event-followup` payloads (and every
  `Payload`-shaped kind) gained `type` — the k8s `Event.Type` — after
  `context`, not omitempty, matching kube-agents' watcher wire
  exactly. The M0 "byte-identical" pins in `internal/watch` and the
  webhook-sink wire pins were re-pinned once to the new frozen truth.
  Scan-side `emit.Finding` deliberately does NOT gain `type`: scan
  findings are point-in-time observations of object state, not
  Events — there is no `Event.Type` to report, and inventing one from
  severity would be a lie.
- **2026-08-20 — `key_source` added to `StormPayload` (#334):** last
  field, omitempty, set only when the correlation key did NOT come
  from the topology graph's ancestor relation —
  `"registry-host"` (an external extractor), `"mined:<dimension>"`,
  or `"simultaneity"` (the cluster fallback: nodes grouped because
  they failed together, the weakest claim the correlator makes). A
  storm keyed on a modelled ancestor omits it, so the pinned
  `kind=storm` bytes are unchanged for every storm that had one. The
  same change adds `Zone` and the synthetic `Cluster` to the values
  `ancestor_kind` can take — always an open object-class string, never
  an enum, so this is not a v1 break either.
- **2026-08-29 — `member_fingerprints_truncated` added to
  `StormPayload` (#336):** boolean, omitempty, after
  `member_fingerprints`. Set only when the fit guard had to cut the
  member list to bring the payload under the daemon's per-inject
  ceiling; a storm that fit whole omits it, so the pinned `kind=storm`
  bytes are unchanged for every storm that ever fit. When it is true,
  `member_fingerprints` holds the EARLIEST arrivals only and
  `affected_count` remains the true member count — consumers counting
  members must read `affected_count`, never `len(member_fingerprints)`,
  which was already the documented contract. The list was previously
  uncapped and unsheddable, so a storm past ~330 members exceeded the
  ceiling even after a full fit and was rejected whole.
- **2026-08-29 — `entries_dropped` added to
  `WatchboardDigestPayload` (#337):** integer, omitempty, last field.
  Set only when the fit guard had to cut the digest to clear the
  daemon's per-inject ceiling; a digest that fit whole omits it, so the
  pinned `kind=watchboard.digest` bytes are unchanged at the default
  `--watchboard-batch`. When it is non-zero, `entries` holds the NEWEST
  warnings in the window and the count names how many older ones were
  shed — the opposite end from a truncated storm's member list, because
  the watchboard reports current state rather than one event's leading
  symptom. The digest previously had no fit guard at all, so a
  `--watchboard-batch` past roughly 22 made every flush fail and
  discard its whole buffer.
- **2026-09-10 — cluster identity split into `region` + `zone`, and
  stamped on the frozen `k8s-event` pair (#389); `pull_cause` added
  (#387). M0 byte pins re-baselined.** One amendment, because both
  land on the same frozen payload.

  *Identity.* A cluster has a **region and a zone**, and they are
  different properties: a zonal cluster has both, a **regional cluster
  has a region and no zone of its own** — its nodes are spread across
  the region's zones. `Payload` carried a single `zone` holding
  whichever one the provider reported as the cluster's *location*, so
  roughly half of a real fleet reported a region in a field named
  zone. `region` is now its own field (omitempty, before `zone`), and
  `zone` means a zone. A consumer wanting the provider's one-string
  location reads `zone`, else `region` — which is also kube-agents'
  `location`, so nothing needs a third field to interoperate.

  *No fingerprint moved.* The hash's location input is the FAILURE
  DOMAIN (`engine.FailureDomain` — zone when set, else region), which
  is byte-for-byte the string the single old field held, for both
  cluster shapes. The `Fingerprint` recipe, separator and field order
  are untouched and the pinned vectors stand.

  *Frozen pair.* `project`/`region`/`zone` are now stamped on
  `k8s-event` and `k8s-event-followup` too, which the M0 contract had
  excluded. A cluster NAME is unique only within a (project, location)
  pair, so once `--clusters` made one process watch a fleet, two
  clusters called `prod` were indistinguishable on the wire and a
  consumer could not build a context to reach either.
  `source`/`severity`/`fingerprint` stay excluded: those are the
  pipeline's verdicts about a signal, not facts about where it
  happened.

  *`pull_cause`.* Omitempty, after `zone`. The registry's own error
  text for an image-pull failure whose own `message` does not carry
  it, inherited from the last cause-bearing event for the same object
  or registry host. kubelet states the cause exactly once and then
  emits three causeless follow-ons that fold onto the same dedup key,
  so the single payload that reaches a reader was usually
  `Error: ImagePullBackOff` and nothing else — a 429 and a typo'd tag
  read identically, which defeats the classifier that already tells
  them apart. Omitted when `message` already states the cause, and on
  every non-pull kind. Masked on the same §6.5 terms as `message`,
  because it *is* message text.

  *Additive throughout.* Every new field is omitempty and every new
  stamp lands on a field that is, so a deployment that stamps no
  identity and sees no pull failure emits the M0 bytes exactly. The
  `Payload` entry in `frozenFields` was re-baselined once for the two
  insertions — the only observable change is field ORDER, and only to
  a byte-pin.

## Additive changes (v1.x, after the amendment window)

- **2026-10-08 — `reason_class` added (#574):** omitempty, APPENDED as
  the last field of `Payload`, `TriageRegressedPayload`,
  `StormIncidentRef` and `WatchboardEntry` per §Evolution, so every
  existing field keeps its position and no fingerprint input changed.
  It hands consumers the reason family lookout already computed
  (`engine.CanonicalReasonForEvent`) — before it, a crash loop arrived
  as `reason: BackOff` and a consumer routing on `reason` sent it to a
  generic BackOff handler. The byte pins in `internal/watch` that
  cover these structs gained the trailing field; see §Frozen field
  sets for the rule.
- **2026-10-08 — `context.controller_ref` filled on k8s-event pod
  signals (#583):** no field added, moved or retagged — an existing
  omitempty field that the k8s-events source always left empty now
  carries the pod's workload owner as `Kind/name` (same namespace),
  resolved from the pod and ReplicaSet informer caches: the Deployment
  for a ReplicaSet-owned pod when the ReplicaSet's own ownerReference
  proves it, else the ReplicaSet; the StatefulSet, DaemonSet or Job
  otherwise; empty when the pod is not cached or has no controller.
  Like the expiry source's `Certificate/<name>` (#542) it names the
  owner the incident belongs to, which may be above the immediate
  controller. Not a fingerprint input, so no fingerprint changed; the
  field-set ledger is unchanged.
- **2026-10-10 — `repeat_count` added (#599):** omitempty, APPENDED as
  the last field of `Payload` per §Evolution, so every existing field
  keeps its position and no fingerprint input changed. An incident that
  stayed broken past its dedup window used to be opened again, the full
  payload delivered as a new incident every window (225 sessions in 24h
  for one unschedulable pod in the #585 soak); it is now a followup into
  the bound session, and `N` > 0 tells the reader it is the N-th
  reminder with nothing material changed (see §Frozen field sets). The
  same change makes `k8s-event-followup` an emitted kind in practice —
  its shape is the frozen `Payload` it always named, with
  `source`/`severity`/`fingerprint` still unstamped like `k8s-event`.
  Absent from every payload that predates it, so a consumer that
  ignores it sees what it saw before, minus the duplicate opens. The
  ledger, the round-trip fixture and the reminder byte pin
  (`TestDispatchRepeat_ExactWireShape`) gained the field.
- **2026-11-22 — `message` added to `WatchboardEntry` (#846):**
  omitempty, APPENDED as the last field of `WatchboardEntry` (after
  `reason_class`) per §Evolution, so every existing field keeps its
  position and no fingerprint input changed. Previously `digestPayload`
  read `Signal.Message` only to compute `reason_class` and dropped it
  from the wire, leaving warning digests with bare object coordinates
  and no symptom text. Each entry now carries the signal's message
  sanitized first via `emit.MaskString` (§6.5 — run before truncation so
  a PEM block, JWT, or URL credential straddling the cut boundary cannot
  lose its closing delimiter and evade redaction) and capped at **`512`
  UTF-8 bytes** (`inject.MaxWatchboardMessageBytes = 512`,
  `inject.CapWatchboardMessage`) on a UTF-8 rune boundary, inclusive of
  the `"…[truncated]"` suffix when shortened. Sources cap
  `Signal.Message` at `2048` bytes for single-incident `Payload`s, which
  would push a default `--watchboard-batch=5` digest past
  `inject.MaxInjectBytes` (`8192`); `512` UTF-8 bytes keeps ordinary
  leading-indicator messages whole while leaving a full 5-entry batch at
  roughly 58% of the `8192`-byte ceiling before
  `WatchboardDigestPayload.FitTo` ever drops oldest entries. Omitted
  when the signal carried an empty message. The ledger, the round-trip
  fixture, and the watchboard digest byte pins
  (`TestWatchboardDigest_ExactWireShape`,
  `TestWebhookDispatch_ExactWatchboardDigestWireShape`) gained the
  trailing field.
- **2026-11-23 — eight `leeway.*` wire kinds retired and reserved (#842):**
  `leeway.domain_unavailable`, `leeway.contract_violated`,
  `leeway.placement_drift`, `leeway.baseline_breach`,
  `leeway.rank_wedged`, `leeway.rank_degraded`,
  `leeway.rank_no_migration`, and `leeway.rank_tier_unused` are marked
  **retired, name reserved, never reused** (`KindSpec.Retired = true` in
  `pkg/inject/schema/schema.go`) alongside the Phase 2 removal of
  `lookout watch`'s `topology-drift` and `compute-class` sources in
  favor of [`github.com/go-steer/leeway`](https://github.com/go-steer/leeway).
  `lookout watch` no longer emits these eight kinds, but all eight remain
  pinned to `Payload` in `TestSchemaV1_KindInventory` (52 active + 8
  retired = 60 reserved v1 names since #950) so existing v1 consumers and corpus
  harvesters reading historical eventlogs or stores continue to decode
  them without breaking, and no future source can reuse a retired wire
  name. Per the repository owner's (`garisingh`) explicit decision
  recorded on the `go-steer/shipmind#134` follow-up — because the
  owner/team are the sole consumers of `k8s-lookout` — the time-based
  deprecation window in `docs/cli-stability-policy.md` Rule 3 (`>= 2`
  minor releases and `>= 60` calendar days) was explicitly waived for
  `#842` only, while keeping `docs/cli-stability-policy.md` intact as
  general policy.
- **2026-12-17 — `applogs.error_surge` added (#950):** one new
  source-namespaced kind on `Payload`, from the explicit-only `app-logs`
  source. No field changes; the ledger grows to 60 reserved names (52
  active + 8 retired). The fingerprint recipe is unchanged: `uid` is the
  workload's top controller (Deployment/StatefulSet/DaemonSet), so every
  replica folds into one identity, and `reason` is `error_rate_jump`.

## Evolution

- **Additive (v1.x):** new field at the END of a struct, omitempty,
  same change updates `frozenFields` + this doc. New kinds extend the
  inventory (source-namespaced or design-doc'd cross-cutting).
- **Breaking (v2):** removing/renaming a field, changing a json tag,
  reordering, or touching the fingerprint recipe (encoding,
  separator, field order, field set). Requires coordination with
  fleet consumers and a coordinated fleet upgrade — a unilateral change silently
  splits every fleet-wide rollup into disjoint halves during a
  rolling upgrade.

**Envelope vs. wire.** The §4.2 finding envelope
(`emit.EnvelopeFields`) and the §8 wire `Payload` are different field
sets that happen to share most of their names, and they evolve
independently. Two examples, in both directions:

- `type` (2026-07-27) was added to `Payload` and deliberately NOT to
  `emit.Finding` — a scan observes object state, and there is no
  `Event.Type` to report.
- `exempt_reason` / `exempt_expires` (#234) were added to
  `emit.Finding` and deliberately NOT to `Payload`. They are stamped
  by the Writer when an operator's `--exemptions` file covers a
  finding; they annotate a REPORT, they do not describe the cluster.
  Nothing about the pinned field sets, byte pins, or fingerprint
  recipe changes, and a consumer that ignores them sees exactly the
  stream it saw before. Both are empty and omitted unless
  `--exemptions` was passed.
