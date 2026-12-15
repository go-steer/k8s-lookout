// Copyright 2026 Google LLC
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

// Package bundle implements `lookout bundle` (DESIGN.md §5): the
// first tool call of every incident. Given one workload (or the
// inject payload that opened the incident session), it runs the
// read-path checks scoped to that target and emits ONE correlated
// payload — sanitized spec, abnormal-state delta, dependency-edge
// validity, blast radius, distilled logs — converting 4–5 agent
// round trips into one.
//
// Composition, not new checks: a single List pass (state.LoadCluster)
// feeds the topology graph, the edge validity checks, the delta
// derivations, and the log-target resolution; the spec section
// renders the very object that List returned. Findings carry a
// `section` field (spec|delta|edges|radius|logs) so the stream reads
// as one document.
package bundle

import (
	"context"
	"encoding/json"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes"

	"github.com/go-steer/k8s-lookout/pkg/checks"
	"github.com/go-steer/k8s-lookout/pkg/checks/delta"
	"github.com/go-steer/k8s-lookout/pkg/checks/logs"
	"github.com/go-steer/k8s-lookout/pkg/checks/state"
	"github.com/go-steer/k8s-lookout/pkg/emit"
	"github.com/go-steer/k8s-lookout/pkg/engine"
	"github.com/go-steer/k8s-lookout/pkg/graph"
	"github.com/go-steer/k8s-lookout/pkg/inject"
	"github.com/go-steer/k8s-lookout/pkg/kube"
	"github.com/go-steer/k8s-lookout/pkg/memory"
	"github.com/go-steer/k8s-lookout/pkg/store"
)

func init() {
	checks.Register(New(Deps{}))
}

// Deps injects the cluster-access seams. The zero value is the
// production wiring.
type Deps struct {
	// Client yields the Kubernetes client. Nil means kube.BuildClient
	// with default config resolution.
	Client kube.ClientSource
	// Logs streams one container's logs. Nil means the Client's
	// GetLogs subresource (tests inject fixture streams, §13).
	Logs logs.PodLogGetter
	// Now is the scan clock. Nil means time.Now.
	Now func() time.Time
}

func (d Deps) now() time.Time {
	if d.Now != nil {
		return d.Now()
	}
	return time.Now()
}

// The blast-radius kinds. They live here rather than in
// pkg/checks/triage because `triage radius` imports this package for
// the traversal it shares, so this is the lower of the two — and the
// two must not say different things about the same claim.
const (
	KindRadiusNeighbor = "radius.neighbor"
	KindRadiusMissing  = "radius.missing"
)

// RadiusKinds is the blast-radius ledger, declared once for the two
// commands that render it: `triage radius` and this package's radius
// section.
func RadiusKinds() []checks.KindField {
	return []checks.KindField{
		checks.Kind(KindRadiusNeighbor, "one object in the target's neighborhood, with its direction, relation, and hop distance — an enumeration of impact, not a defect", emit.SeverityInfo),
		checks.Kind(KindRadiusMissing, "a neighbor the graph references but never observed, in a kind the snapshot does watch: the reference is dangling", emit.SeverityWarning),
	}
}

// sections, in emission order.
const (
	sectionSpec   = "spec"
	sectionDelta  = "delta"
	sectionEvents = "events"
	sectionEdges  = "edges"
	sectionRadius = "radius"
	sectionLogs   = "logs"
)

// New builds the `bundle` command around deps.
func New(deps Deps) checks.Command {
	return checks.Command{
		Name:        "bundle",
		MCPName:     "k8s_triage_workload",
		MCPProfiles: []string{"triage"},
		// What an incident agent needs is the target. The rest are
		// knobs it guesses at: an eval saw 7 calls rejected for
		// invented --lists values. --cert-warn tunes one edge class;
		// --store-cluster picks a file of a store the operator pinned,
		// who can pin the per-cluster file instead (#884). Still
		// accepted when passed. --incident stays advertised: it is how
		// a watch incident session hands its opener to the bundle, and
		// the playbooks (skills/playbooks) lead with it.
		MCPProfileViews: map[string]checks.MCPProfileView{
			"triage": {Hide: []string{"cert-warn", "store-cluster", "lists", "lists-preflight"}},
		},
		UsesSince: true, // the events and logs sections' lookback
		Summary:   "The first call of every incident: one correlated snapshot of a workload — sanitized spec, everything abnormal, event timeline, broken dependency edges, blast radius, distilled logs — sectioned into a single payload instead of 5–6 separate reads. The spec carries command/args, pull secrets, volumes, mounts and placement; delta carries the last revisions for a rollback, for an Unschedulable pod its placement checked against the nodes, and, under an autoscaler, any other writer of the replica count (a sync job or kubectl re-setting replicas); routine Normal events and healthy neighbors are summarized, not listed, and a line another section already says is left out — the same event on every pod is one line with pods=N (verbose lists every row).",
		Flags: []emit.FlagSpec{
			{Name: "incident", Type: emit.FlagString, Default: "",
				Help: "inject payload JSON (the message a lookout-watch incident session starts with); its object reference resolves to the target workload via the owner chain, or for a Service via its selector — alternative to --workload"},
			{Name: "depth", Type: emit.FlagInt, Default: "2",
				Help: "blast-radius traversal depth: graph edges followed per direction in the radius section"},
			{Name: "max-templates", Type: emit.FlagInt, Default: "15",
				Help: "cap distilled log template clusters in the logs section (triage logs defaults to 40; the bundle keeps the tighter budget)"},
			{Name: "cert-warn", Type: emit.FlagDuration, Default: "720h",
				Help: "report TLS certificates expiring within this window (edges section)"},
			{Name: "store", Type: emit.FlagString, Default: "",
				Help: "path to a sentinel's SQLite store (its --store file); merges open §9.4 triage-status records so the bundle's findings carry triage_* fields and severity reflects the agent's override"},
			emit.StoreClusterFlag(),
			{Name: "lists", Type: emit.FlagString, Default: "all",
				Help: "which cluster resources the List pass reads: 'all' (default), a comma-separated allowlist (pods,deployments), or subtractions (all,-secrets) for a least-privilege posture. Denied or deselected lists degrade to a partial bundle with a skipped= note on the head, never an error."},
			{Name: "lists-preflight", Type: emit.FlagBool, Default: "false",
				Help: "before listing, SelfSubjectAccessReview each selected resource and drop the denied ones proactively (fewer 403s); falls back to reactive Forbidden-skip if SSAR is not permitted"},
			{Name: "verbose", Type: emit.FlagBool, Default: "false",
				Help: "list every row and every repeat: one event.normal line per Normal event family instead of one event.normal_summary per object, one radius.neighbor line per healthy neighbor instead of the radius.healthy summary (the output before #885), and what the default leaves out because another line of the bundle says it (#911) — Warning events a delta finding explains (kept when they are the only events), one event line per pod instead of one per workload with pods=N, radius lines and routine events of the target's own ReplicaSets, radius lines for objects the delta or edges section names, one spec.condition per condition instead of one per reason and message, the Deployment controller's stock MinimumReplicasUnavailable message, the projected ServiceAccount token volume, inline-script blobs past their first 12 characters, and a Job's or CronJob's spec as the generic spec= flatten"},
		},
		Kinds: append([]checks.KindField{
			checks.Kind("bundle.target", "the head record: which workload the bundle is about and which sections follow", emit.SeverityInfo),
			checks.Kind(KindRolloutRevision, "delta section, Deployment targets: one recent revision of the pod template, from its ReplicaSet, newest first and at most 3 — images, desired/ready replicas, age, and which template fields changed from the revision before (names, never values)", emit.SeverityInfo),
			checks.Kind(KindEventNormalSummary, "events section, default (not --verbose): one object's routine Normal events folded into one line — summed count, reason names, first/last seen; rollout-relevant Normal reasons (ScalingReplicaSet, Killing, DeploymentRollback, Preempted, TriggeredScaleUp, NotTriggerScaleUp, …) stay expanded as event.normal", emit.SeverityInfo),
			checks.Kind(KindScaleForeignWriter, "delta section, Deployment and StatefulSet targets of a HorizontalPodAutoscaler: something other than the autoscaler writes spec.replicas. warning: within --since, the current ReplicaSet was scaled down to a size no SuccessfulRescale event of the autoscaler announced, or the autoscaler scaled up to a size it had already reached while announcing no scale-down; managedFields name the writer at the moment of a visible scale-down, else the object's recent writers, and the field's current owner. info: no such scale-down yet, but a server-side-apply manager owns spec.replicas, so its next apply resets it. Manager strings are tool names, never people", emit.SeverityWarning),
			checks.Kind(KindRadiusHealthy, "radius section, default (not --verbose): the neighbors judged healthy, counted by kind instead of listed — a neighbor is folded only when its own status says healthy and no delta or edges finding names it; anything unjudgeable stays a radius.neighbor line. The target's own ReplicaSets are not counted, and a neighbor a delta or edges finding names is not repeated as a radius.neighbor line by default (#911)", emit.SeverityInfo),
		}, composedKinds()...),
		Output: append([]checks.OutputField{
			{Name: "section", Doc: "which bundle section the finding belongs to: spec|delta|events|edges|radius|logs"},
			{Name: "sections", Doc: "on the bundle.target head finding: the sections that follow"},
			{Name: "resolved_from", Doc: "on the bundle.target head finding: the target as it was given, when the bundle is about a different object — a Service resolves to the one workload its selector selects (the spec section then also carries the Service's own spec.resource line: type, selector, ports as name:port->targetPort/proto), and a Pod name that matches no pod resolves to the one workload of that name in that namespace"},
			{Name: "skipped", Doc: "on the bundle.target head finding: comma-separated resources the List pass could not read (denied) or was told to omit (--lists) — the bundle is a documented partial, secret-free by default under a least-privilege role. When a List was refused, the head's message names each refusal, why this identity lacks it, and the grant that fixes it"},
			{Name: "relation", Doc: "radius neighbor's relation to the target: upstream (routes/owns/governs it), downstream (it points at), lateral (shares a node/volume/config)"},
			{Name: "hop", Doc: "radius neighbor's BFS depth from the target (1 = direct edge)"},
			{Name: "observed", Doc: "unknown on a radius neighbor whose kind the bundle's List pass could not read (skipped= names it): it is referenced, and nothing is claimed about whether it exists"},
			{Name: "via", Doc: "on a radius ConfigMap/Secret neighbor: how the target's pods reach it — env, envFrom, volume, imagePullSecret, comma-joined when more than one; on an edges finding: how the broken reference is reached from the workload — mount, ingress, or imagePullSecret"},
			{Name: "service_account", Doc: "pod's service account (a Pod's spec.resource, a controller's spec.pod_template); on a radius or edges imagePullSecret, the ServiceAccount contributing it, when the pod spec does not name it itself; on an RBAC edges finding, the ServiceAccount it is about; on a logs finding with reason APIForbidden, the ServiceAccount the API server refused (<namespace>/<name> when not the pod's namespace)"},
			{Name: "sa_grants", Doc: "spec section, beside service_account: the RoleBindings (in the workload's namespace) and ClusterRoleBindings naming that ServiceAccount, as <BindingKind>/<name>-><RoleKind>/<name>, first 5 then +N more; (missing) marks a roleRef that does not exist, (group) a grant through the system:serviceaccounts groups (the bootstrap system:* group grants are left out). none = no binding names it; unknown = a binding List was refused (skipped= on the head). Role rules are not shown — set it beside a logs APIForbidden verb/resource. Omitted for the implicit default ServiceAccount when nothing binds it, unless the logs section has an APIForbidden line naming default"},
			{Name: "sa_missing", Doc: "spec section: true when the ServiceAccount the pods run as does not exist; omitted when it exists or the ServiceAccounts List was not read"},
			{Name: "resource", Doc: "on a delta quota finding: the ResourceQuota resource at or near its limit; on a logs finding with reason APIForbidden: the resource the API server refused, as resource[.group] (pods, deployments.apps, pods/log)"},
			{Name: "neighbors", Doc: "on radius.healthy: how many neighbors were judged healthy and folded into it"},
			{Name: "kinds", Doc: "on radius.healthy: the folded neighbors by kind, as Kind:count pairs"},
			{Name: "reasons", Doc: "on event.normal_summary: the Normal reason families folded into it, sorted"},
			{Name: "env_shadows", Doc: "on spec.container: each variable the container sets more than once, as NAME(<winner> over <hidden>+<hidden>) — e.g. DB_HOST(env over ConfigMap/app-config): the env entry is what the process sees, and editing the ConfigMap changes nothing. The kubelet applies envFrom sources in order, then env entries in order, each over everything before it, so an env entry beats every envFrom key, a later envFrom source beats an earlier one, and of duplicate env entries the last wins (env over earlier env). envFrom keys come from the ConfigMaps and Secrets the List pass read, with the source's prefix applied; a source whose List was refused (skipped= on the head) adds nothing. Names only, never values. First 8, then +N more; omitted when every variable is set once"},
			{Name: "pods", Doc: "on the bundle.target head: how many pods the workload has; on an events-section line about a Pod (default, not --verbose): how many of the workload's pods had this same event — same reason, and the same message apart from the pod's own name, IPs and UIDs — folded into the line, which names the pod seen last and carries its message, the summed count and the widest first/last seen (#911); omitted when one pod; on a logs or edges line, as the logs and edges sections document it (distinct pods that emitted the template; pods carrying the broken reference)"},
			{Name: "live_requests", Doc: "on a controller's spec.container: the container's requests on its live Pods, in requests' k=v form (none when empty), when they differ from the template's — after the apiserver's copy of a limit into an unset request, which is not a difference; omitted when they match"},
			{Name: "live_limits", Doc: "on a controller's spec.container: the container's limits on its live Pods, as live_requests is for requests — e.g. memory=96Mi under a template that sets no limit"},
			{Name: "live_source", Doc: "beside live_requests/live_limits: LimitRange/<name> when the LimitRanger admission plugin recorded defaulting them (the Pod's kubernetes.io/limit-ranger annotation), a bare LimitRange when the namespace's LimitRanges could not be read (skipped= names them) or none matches any longer; omitted when something else changed them (a mutating webhook, or a rollout still replacing pods — rollout.revision says whether resources changed)"},
			{Name: "live_pods", Doc: "beside live_requests/live_limits: N/M — how many of the M live pods running the container hold the values shown, when not all of them do"},
			{Name: "hpa", Doc: "on scale.foreign_writer: the HorizontalPodAutoscaler targeting the workload, as HorizontalPodAutoscaler/<name>"},
			{Name: "hpa_desired", Doc: "on scale.foreign_writer: the autoscaler's status.desiredReplicas"},
			{Name: "foreign_scales", Doc: "on scale.foreign_writer: each size the current ReplicaSet was scaled down to that no autoscaler SuccessfulRescale announced, as `to N xCOUNT between FIRST and LAST`, or `at LAST` when once (events aggregate repeats, so COUNT is how often; xCOUNT+ when an event the aggregator combined from different messages contributed, which counts once), joined by \"; \""},
			{Name: "writer", Doc: "on scale.foreign_writer: the managedFields entry that wrote the object within 30s of the last foreign scale-down, as manager (Operation[ subresource], time) — the likely writer, named even after the autoscaler took spec.replicas back"},
			{Name: "hpa_scale_ups", Doc: "on scale.foreign_writer: the autoscaler's SuccessfulRescale scale-ups in the window, as `to N at T` or `to N xCOUNT between FIRST and LAST`, ordered by their last announcement — present when it scaled up to a size it had already reached (to 6 twice, to 4 after 6) and announced no scale-down, so the count fell without it; survives the event aggregator combining the Deployment's own scale events"},
			{Name: "recent_writers", Doc: "on scale.foreign_writer, when no write lines up with a visible scale-down: every managedFields entry other than the autoscaler's and status that wrote the object within --since, newest first, first 3 then +N more, in the writer's form"},
			{Name: "replicas_owner", Doc: "on scale.foreign_writer: the managedFields entries other than the autoscaler's that own spec.replicas now, in the writer's form; omitted when the autoscaler owns it"},
			{Name: "revision", Doc: "on rollout.revision: the ReplicaSet's deployment.kubernetes.io/revision"},
			{Name: "current", Doc: "on rollout.revision: \"true\" on the newest revision, the one the Deployment is rolling to or running"},
			{Name: "images", Doc: "on rollout.revision: the revision's container images, in container order"},
			{Name: "changed", Doc: "on rollout.revision: pod-template fields that differ from the revision listed after it, as rendered by the spec section — pod-level fields bare (volumes, image_pull_secrets, service_account, and placement: node_selector, node_affinity, tolerations, topology_spread, pod_affinity, pod_anti_affinity), container fields as container:field (image, command, args, env, resources, …), an added or removed container as +name / -name; names only, never values"},
			{Name: "age", Doc: "on a delta finding: how long the abnormal state has persisted; on rollout.revision: time since the ReplicaSet was created"},
			{Name: checks.DetailDeletingFor, Doc: "on an object being deleted (metadata.deletionTimestamp set) — the target's spec.resource, a radius neighbor (never folded into radius.healthy while deleting), a delta pod.terminating — how long ago the deletion took effect; for a Pod the timestamp is the end of its grace period, so this is how long past it the pod has outlived (0s while inside it)"},
			{Name: checks.DetailFinalizers, Doc: "beside deleting_for=: the metadata.finalizers still on the object, raw names comma-joined (first 5 then +N more) — it stays until the controller that owns each removes it, which a force delete does not do; omitted when none remain"},
			{Name: memory.DetailTriageStatus, Doc: "triage state from the matched §9.4 record (investigating|triaged|actioned|escalated) — present only with --store on merged findings"},
			{Name: memory.DetailTriageRootCause, Doc: "the incident agent's root-cause hypothesis, from the matched triage-status record"},
			{Name: memory.DetailTriageAction, Doc: "the incident agent's paper trail (PRs opened, escalations), from the matched triage-status record"},
			{Name: memory.DetailTriageSession, Doc: "incident session that wrote the matched triage-status record"},
			{Name: memory.DetailTriageAge, Doc: "how long ago the matched triage-status record was last updated"},
		}, append(checks.JobSpecOutput(), composedOutput()...)...),
		Examples: []string{
			"lookout bundle --workload=Deployment/prod/api",
			"lookout bundle --workload=StatefulSet/db/postgres --since=30m --format=json",
			"lookout bundle --workload=Deployment/prod/api --verbose",
			"lookout bundle --incident='{\"namespace\":\"prod\",\"kind_of_object\":\"Pod\",\"name\":\"api-6d5f8c-x2v9k\"}'",
		},
		TimeoutDefault: 30 * time.Second,
		Run: func(ctx context.Context, inv emit.Invocation) (int, error) {
			return run(ctx, deps, inv)
		},
	}
}

// composedOutput is the union of the composed sections' glossaries:
// every Details key the spec renderer, the delta derivations, the
// event timeline, the edge checks, and the log distiller may emit,
// deduplicated. Sourced from the composed commands' own metadata where
// they are registered, so the glossaries cannot drift apart.
func composedOutput() []checks.OutputField {
	seen := map[string]bool{
		"section": true, "sections": true, "resolved_from": true, "relation": true, "hop": true,
		// Declared by the bundle itself with a doc covering its own
		// use beside the composed section's (#881, #885).
		"via": true, "service_account": true, "age": true, "kinds": true,
		"sa_grants": true, "sa_missing": true, "resource": true, "env_shadows": true,
		"neighbors": true, "reasons": true, "revision": true, "current": true,
		"images": true, "changed": true, "observed": true, "skipped": true,
		"hpa": true, "hpa_desired": true, "foreign_scales": true, "writer": true, "replicas_owner": true,
		"hpa_scale_ups": true, "recent_writers": true,
		checks.DetailDeletingFor: true, checks.DetailFinalizers: true,
		memory.DetailTriageStatus: true, memory.DetailTriageRootCause: true,
		memory.DetailTriageAction: true, memory.DetailTriageSession: true,
		memory.DetailTriageAge: true,
		"pods":                 true, // #911: the head, the events fold, logs and edges
	}
	for _, f := range checks.JobSpecOutput() {
		seen[f.Name] = true
	}
	var out []checks.OutputField
	for _, name := range []string{"triage spec", "triage delta", "triage events", "triage logs", "state edges"} {
		c, ok := checks.Lookup(name)
		if !ok {
			// Not registered (isolated test registry) — the §13
			// contract test in this package asserts all composed
			// checks are present in the default registry.
			continue
		}
		for _, f := range c.Output {
			// The read.unavailable glossary entries describe a record
			// the bundle never emits (its gaps are the skipped= note),
			// so they must not claim a key another section owns.
			if seen[f.Name] || slices.Contains(checks.UnreadFields(), f) {
				continue
			}
			seen[f.Name] = true
			out = append(out, f)
		}
	}
	return out
}

// composedKinds is the union of the composed sections' kind ledgers,
// on the same principle as composedOutput: taken from the composed
// commands where they are registered, so the bundle cannot claim a
// different vocabulary than the checks it runs.
//
// The radius section is the exception. The bundle walks the graph
// itself rather than calling `triage radius`, so that ledger comes
// from RadiusKinds below — the same declaration `triage radius` uses —
// instead of from the registry.
func composedKinds() []checks.KindField {
	seen := map[string]bool{"bundle.target": true}
	var out []checks.KindField
	add := func(kinds []checks.KindField) {
		for _, k := range kinds {
			// delta.ScanObjects does not run the hpa class: the
			// bundle lists no autoscalers. read.unavailable is the
			// standalone commands' record of their own List pass; the
			// bundle reports its gaps as the skipped= note on its head.
			if seen[k.Name] || strings.HasPrefix(k.Name, "hpa.") || k.Name == "event.hpa_thrash" || k.Name == state.KindReadUnavailable {
				continue
			}
			seen[k.Name] = true
			out = append(out, k)
		}
	}
	add(RadiusKinds())
	for _, name := range []string{"triage spec", "triage delta", "triage events", "triage logs", "state edges"} {
		c, ok := checks.Lookup(name)
		if !ok {
			// Not registered (isolated test registry) — the §13
			// contract test in this package asserts all composed
			// checks are present in the default registry.
			continue
		}
		add(c.Kinds)
	}
	return out
}

// run is the CheckFunc.
func run(ctx context.Context, deps Deps, inv emit.Invocation) (int, error) {
	depth := inv.Flags.Int("depth")
	maxTemplates := inv.Flags.Int("max-templates")
	if depth < 1 {
		return 0, emit.UsageErrorf("--depth must be at least 1, got %d", depth)
	}
	if maxTemplates < 1 {
		return 0, emit.UsageErrorf("--max-templates must be at least 1, got %d", maxTemplates)
	}
	seed, err := targetSeed(inv)
	if err != nil {
		return 0, err
	}

	client, err := clientFor(ctx, deps)
	if err != nil {
		return 0, err
	}
	listNS := seed.wl.Namespace
	if inv.Scope.AllNamespaces {
		listNS = metav1.NamespaceAll
	}
	// Partial bundles (§7.6 least-privilege): --lists deselects
	// resources, Tolerate skips ones this credential can't read, and
	// either way the missing resources become a skipped= note on the
	// head rather than an error — a bundle without secrets: list still
	// renders every section that doesn't need Secrets.
	lists, err := state.ParseListSelection(inv.Flags.String("lists"))
	if err != nil {
		return 0, emit.UsageErrorf("--lists: %v", err)
	}
	loadOpts := []state.LoadOption{state.Tolerate(), state.Lists(lists)}
	if inv.Flags.Bool("lists-preflight") {
		loadOpts = append(loadOpts, state.Preflight())
	}
	cluster, err := state.LoadCluster(ctx, client, listNS, loadOpts...)
	if err != nil {
		return 0, err
	}
	wl, resolvedFrom, err := resolveTarget(cluster, seed)
	if err != nil {
		return 0, err
	}
	id, err := cluster.WorkloadNode(wl)
	if err != nil {
		return 0, err
	}
	pods, err := cluster.WorkloadPods(wl)
	if err != nil {
		return 0, err
	}

	// Memory merge (§9.4): with --store, every bundle finding —
	// the head included — joins against the sentinel's open
	// triage-status records, so an incident bundle regenerated
	// mid-triage carries the diagnosis and paper trail instead of
	// re-presenting the raw symptom.
	var joiner *memory.Joiner
	if storePath := emit.StorePath(inv.Flags); storePath != "" {
		st, err := store.OpenRead(storePath)
		if err != nil {
			return 0, err
		}
		defer func() { _ = st.Close() }()
		records, err := st.TriageStatuses(ctx, memory.TriageQuery{OpenOnly: true})
		if err != nil {
			return 0, err
		}
		joiner = memory.NewJoiner(records, deps.now())
	}

	out := func(section string, findings []emit.Finding) error {
		for _, f := range findings {
			f.Details = append([]emit.Field{{Key: "section", Value: section}}, f.Details...)
			if joiner != nil {
				joiner.Annotate(&f)
			}
			if err := inv.Out.Emit(f); err != nil {
				return err
			}
		}
		return nil
	}

	// Fetch bounded workload events up front so any RBAC refusal on core/v1
	// events is recorded on the bundle.target head alongside LoadCluster gaps.
	verbose := inv.Flags.Bool("verbose")
	var podEvents, scaleEvents []corev1.Event
	eventFs, eventCount, eventErr := bundleEvents(ctx, client, cluster.Snapshot(), id, wl, inv.Scope.Since, deps.now(), !verbose, &podEvents, &scaleEvents)
	// The namespace's autoscalers: does one own the target's replica
	// count, and does something else write it too (scale_writer.go).
	hpas, hpaErr := bundleAutoscalers(ctx, client, wl)
	// The namespace's LimitRanges, read only when a pod says one
	// defaulted its resources: they name the source of a limit the
	// template never set (#899).
	limitRanges, limitRangeErr := bundleLimitRanges(ctx, client, wl.Namespace, pods)
	// The claims the pods mount, which the List pass does not read: a
	// claim's existence and its deletion (deletion.go, #908).
	claims, claimErr := bundleClaims(ctx, client, wl.Namespace, pods)

	// Head: what this bundle is about and how to read it.
	head := emit.Finding{
		Kind:         "bundle.target",
		Severity:     emit.SeverityInfo,
		Namespace:    wl.Namespace,
		KindOfObject: wl.Kind,
		Name:         wl.Name,
		Details: []emit.Field{
			{Key: "workload", Value: wl.String()},
			{Key: "pods", Value: strconv.Itoa(len(pods))},
			{Key: "sections", Value: strings.Join([]string{sectionSpec, sectionDelta, sectionEvents, sectionEdges, sectionRadius, sectionLogs}, ",")},
		},
	}
	if resolvedFrom != "" {
		head.Details = append(head.Details, emit.Field{Key: "resolved_from", Value: resolvedFrom})
	}
	note := cluster.SkippedNote()
	// skipped= is the digest; a refused List also says why and which
	// grant fixes it, in the wording every other refusal uses (#584).
	// A --lists deselection is the caller's own choice and needs no
	// explanation.
	var refused []string
	for _, req := range cluster.Skipped() {
		if why := cluster.SkipReason(req); strings.HasPrefix(why, "forbidden: ") {
			refused = append(refused, why)
		}
	}
	if eventErr != nil {
		if r, ok := checks.ForbiddenRefusal(eventErr); ok {
			if note == "" {
				note = "events"
			} else {
				note += ",events"
			}
			refused = append(refused, r.String())
		}
	}
	note, refused = addReadGap(note, refused, "limitranges", limitRangeErr)
	note, refused = addReadGap(note, refused, skippedClaims, claimErr)
	note, refused = addReadGap(note, refused, skippedHPAs, hpaErr)
	if note != "" {
		head.Details = append(head.Details, emit.Field{Key: "skipped", Value: note})
	}
	if len(refused) > 0 {
		head.Message = "partial bundle, the sections that need these reads are incomplete: " + strings.Join(refused, " | ")
	}
	if joiner != nil {
		joiner.Annotate(&head)
	}
	if err := inv.Out.Emit(head); err != nil {
		return 0, err
	}

	// The logs are distilled before the spec is rendered, though they
	// are emitted last: an API refusal in them is what makes the
	// grants of an implicit default ServiceAccount worth showing in
	// the spec (#901).
	getter := deps.Logs
	if getter == nil {
		getter = logs.ClientGetter(client)
	}
	var targets []logs.Target
	for _, p := range pods {
		targets = append(targets, logs.PodTargets(p)...)
	}
	lines, logFs, err := logs.Distill(ctx, getter, targets, logs.DistillOptions{
		Since:        inv.Scope.Since,
		MaxTemplates: maxTemplates,
	})
	if err != nil {
		return 0, err
	}

	// spec: the sanitized target object, straight from the List pass.
	if obj := cluster.WorkloadObject(wl); obj != nil {
		render := checks.CompactSpecFindings
		if verbose {
			render = checks.SpecFindingsAt
		}
		specFs, err := render(deps.now(), wl.Kind, wl.Namespace, wl.Name, obj)
		if err != nil {
			return 0, err
		}
		specFs = withServiceAccountGrants(specFs, wl, obj, cluster, refusedServiceAccounts(logFs))
		specFs = withLiveResources(specFs, obj, pods, limitRanges)
		specFs = withEnvShadows(specFs, wl, obj, cluster)
		if specFs, err = withConfigData(ctx, client, specFs, wl, obj, cluster, deps.now()); err != nil {
			return 0, err
		}
		if !verbose {
			specFs = dietSpec(specFs)
		}
		if err := out(sectionSpec, specFs); err != nil {
			return 0, err
		}
	}
	// ...and the Service it was resolved from, when it was (#900).
	svcFs, err := entryServiceSpec(cluster, seed.wl)
	if err != nil {
		return 0, err
	}
	if err := out(sectionSpec, svcFs); err != nil {
		return 0, err
	}

	// delta: abnormal state of the target's own objects, judged with
	// the pod Events the events section listed (readiness flapping, a
	// young pod a Warning event explains), then the rollout history a
	// rollback would walk back through (#881).
	deltaObjs := deltaObjectsFor(cluster.WorkloadObject(wl), pods)
	deltaObjs.Events = podEvents
	deltaObjs.PlacementNodes = NodesOf(cluster.Objects())
	deltaObjs.PlacementHostPorts = HostPortsOf(ctx, client, cluster, listNS)
	deltaObjs.LimitRanges = limitRanges
	deltaFs := delta.ScanObjects(deps.now(), delta.Config{}, deltaObjs)
	deltaFs = append(deltaFs, scaleWriterFindings(wl, cluster.WorkloadObject(wl), currentReplicaSet(wl, cluster.Objects()),
		hpas, scaleEvents, inv.Scope.Since, deps.now())...)
	if err := out(sectionDelta, append(deltaFs, revisionFindings(wl, cluster.Objects(), deps.now())...)); err != nil {
		return 0, err
	}
	// The target's ownership subtree (its ReplicaSets): by default
	// neither listed as neighbors nor their routine events (#911).
	own := ownedObjects(cluster.Snapshot(), id)

	// events: bounded timeline of Kubernetes Events across the workload
	// and its owned pods/controllers (§5).
	if !verbose {
		eventFs = dietEvents(eventFs, deltaFs, own)
	}
	if err := out(sectionEvents, eventFs); err != nil {
		return 0, err
	}

	// edges: dependency-edge validity, same Cluster, same graph.
	edgeFs, err := cluster.EdgeFindings(wl, inv.Flags.Duration("cert-warn"), deps.now())
	if err != nil {
		return 0, err
	}
	if err := out(sectionEdges, edgeFs); err != nil {
		return 0, err
	}

	// radius: the blast-radius neighborhood (§6.4), with how the
	// target reaches each ConfigMap/Secret (and the imagePullSecrets
	// the graph does not edge, #881); by default the neighbors judged
	// healthy fold into one summary line (#885).
	refs, err := cluster.DependencyRefs(wl)
	if err != nil {
		return 0, err
	}
	radiusFs := withDependencyRelations(radiusFindings(cluster.Snapshot(), id, depth), cluster.Snapshot(), refs)
	objIdx := objectIndex(cluster.Objects())
	addClaims(objIdx, claims)
	radiusFs = withDeletions(withClaims(radiusFs, objIdx, claimErr == nil), objIdx, deps.now())
	if !verbose {
		flagged := map[objKey]bool{}
		for _, fs := range [][]emit.Finding{deltaFs, edgeFs} {
			for _, f := range fs {
				flagged[findingKey(f)] = true
			}
		}
		radiusFs = dietRadius(radiusFs, own, flagged, objIdx)
		radiusFs = foldHealthyNeighbors(radiusFs, wl, objIdx, flagged)
	}
	if err := out(sectionRadius, radiusFs); err != nil {
		return 0, err
	}

	// logs: the pods' streams, distilled above.
	if err := out(sectionLogs, logFs); err != nil {
		return 0, err
	}

	// The summary counts the whole scan: every listed object, matched
	// events, and every raw log line distilled.
	return cluster.Scanned() + eventCount + lines, nil
}

// addReadGap records a scoped read the bundle could not make: its
// name on the head's skipped= note and, when the API refused it, the
// refusal for the head's message. A nil err changes nothing.
func addReadGap(note string, refused []string, name string, err error) (string, []string) {
	if err == nil {
		return note, refused
	}
	if note == "" {
		note = name
	} else {
		note += "," + name
	}
	if r, ok := checks.ForbiddenRefusal(err); ok {
		refused = append(refused, r.String())
	}
	return note, refused
}

const maxBundleEvents = 25

type eventGroupKey struct {
	kind      string
	namespace string
	name      string
	reason    string
}

type eventGroup struct {
	warning   bool
	namespace string
	objKind   string
	name      string
	reason    string
	message   string
	source    string
	count     int64
	firstSeen time.Time
	lastSeen  time.Time
	messages  map[string]bool
	// reasons is set only on a folded Normal entry (foldNormalEvents):
	// the sorted reason families it absorbed.
	reasons []string
}

// bundleEvents lists core/v1 Events in wl.Namespace, matches events
// belonging to the workload or its owner-reference subtree, collapses
// repeated events, and returns at most maxBundleEvents findings ordered
// chronologically.
//
// fold (the CLI and MCP default, #885) replaces each object's Normal
// families with one event.normal_summary line, except the reasons in
// rolloutNormalReasons, which stay expanded; see foldNormalEvents.
//
// podEvents, when non-nil, also collects the matched pod Events the
// delta section reads (delta.WantsEvent) — before the --since cutoff,
// which bounds the timeline, not the evidence (#879, #880). One List
// feeds both sections. scaleEvents, when non-nil, collects the
// workload's ScalingReplicaSet events and every autoscaler's
// SuccessfulRescale in the namespace, for scaleWriterFindings, also
// before the cutoff (it applies --since itself).
func bundleEvents(ctx context.Context, client kubernetes.Interface, snap *graph.Snapshot, root graph.NodeID, wl emit.WorkloadRef, since time.Duration, now time.Time, fold bool, podEvents, scaleEvents *[]corev1.Event) ([]emit.Finding, int, error) {
	if wl.Namespace == "" {
		return nil, 0, nil
	}
	match := map[string]bool{
		wl.Kind + "/" + wl.Namespace + "/" + wl.Name: true,
	}
	addRef := func(ref graph.Ref) {
		if ref.Kind.String() != "" && ref.Name != "" {
			match[ref.Kind.String()+"/"+ref.Namespace+"/"+ref.Name] = true
		}
	}
	if snap != nil && root != graph.NoNode {
		if ref, ok := snap.Resolve(root); ok {
			addRef(ref)
		}
		for _, oid := range snap.OwnerChain(root) {
			if ref, ok := snap.Resolve(oid); ok {
				addRef(ref)
			}
		}
		queue := []graph.NodeID{root}
		visited := map[graph.NodeID]bool{root: true}
		for len(queue) > 0 {
			cur := queue[0]
			queue = queue[1:]
			for _, edge := range snap.Out(cur) {
				if edge.Kind != graph.EdgeOwns || visited[edge.To] {
					continue
				}
				visited[edge.To] = true
				if ref, ok := snap.Resolve(edge.To); ok {
					addRef(ref)
				}
				queue = append(queue, edge.To)
			}
		}
	}

	var cutoff time.Time
	if since > 0 {
		cutoff = now.Add(-since)
	}
	groups := map[eventGroupKey]*eventGroup{}
	var scanned int

	listErr := kube.ListPagesStream(ctx, func(ctx context.Context, opts metav1.ListOptions) ([]corev1.Event, string, error) {
		list, err := client.CoreV1().Events(wl.Namespace).List(ctx, opts)
		if err != nil {
			return nil, "", fmt.Errorf("listing events: %w", err)
		}
		return list.Items, list.Continue, nil
	}, func() {
		clear(groups)
		scanned = 0
		if podEvents != nil {
			*podEvents = (*podEvents)[:0]
		}
		if scaleEvents != nil {
			*scaleEvents = (*scaleEvents)[:0]
		}
	}, func(ev *corev1.Event) {
		// Before the match: an autoscaler's rescales are on the
		// autoscaler, which the workload's subtree does not include.
		if scaleEvents != nil && isScaleEvent(ev, wl) {
			*scaleEvents = append(*scaleEvents, *ev)
		}
		io := ev.InvolvedObject
		ns := io.Namespace
		if ns == "" {
			ns = ev.Namespace
		}
		if !match[io.Kind+"/"+ns+"/"+io.Name] {
			return
		}
		if podEvents != nil && delta.WantsEvent(ev) {
			*podEvents = append(*podEvents, *ev)
		}
		first, last := bundleEventBounds(ev)
		if !cutoff.IsZero() && !last.IsZero() && last.Before(cutoff) {
			return
		}
		scanned++
		addEventToGroup(groups, ev, ns, first, last)
	})
	if listErr != nil {
		return nil, 0, listErr
	}

	if len(groups) == 0 {
		return nil, 0, nil
	}

	list := make([]*eventGroup, 0, len(groups))
	for _, g := range groups {
		list = append(list, g)
	}
	if fold {
		list = foldNormalEvents(list)
	}
	// Prioritize Warning events and most recent occurrences first before bounding.
	slices.SortFunc(list, func(a, b *eventGroup) int {
		if a.warning != b.warning {
			if a.warning {
				return -1
			}
			return 1
		}
		if !a.lastSeen.Equal(b.lastSeen) {
			return b.lastSeen.Compare(a.lastSeen)
		}
		if a.name != b.name {
			return strings.Compare(a.name, b.name)
		}
		return strings.Compare(a.reason, b.reason)
	})
	if len(list) > maxBundleEvents {
		list = list[:maxBundleEvents]
	}
	// Render chronological timeline order.
	slices.SortFunc(list, func(a, b *eventGroup) int {
		if !a.firstSeen.Equal(b.firstSeen) {
			return a.firstSeen.Compare(b.firstSeen)
		}
		if a.name != b.name {
			return strings.Compare(a.name, b.name)
		}
		return strings.Compare(a.reason, b.reason)
	})

	out := make([]emit.Finding, 0, len(list))
	for _, g := range list {
		var details []emit.Field
		if g.count > 1 {
			details = append(details, emit.Field{Key: "count", Value: strconv.FormatInt(g.count, 10)})
		}
		if !g.firstSeen.IsZero() {
			details = append(details, emit.Field{Key: "first_seen", Value: g.firstSeen.UTC().Format(time.RFC3339)})
		}
		if !g.lastSeen.IsZero() {
			details = append(details, emit.Field{Key: "last_seen", Value: g.lastSeen.UTC().Format(time.RFC3339)})
		}
		if g.source != "" {
			details = append(details, emit.Field{Key: "source", Value: g.source})
		}
		if len(g.messages) > 1 {
			details = append(details, emit.Field{Key: "variants", Value: strconv.Itoa(len(g.messages))})
		}
		if g.reasons != nil {
			// A folded entry: the families it absorbed, no single
			// reason or message to speak for them.
			var fd []emit.Field
			fd = append(fd, emit.Field{Key: "count", Value: strconv.FormatInt(g.count, 10)},
				emit.Field{Key: "reasons", Value: strings.Join(g.reasons, ",")})
			for _, d := range details {
				if d.Key == "first_seen" || d.Key == "last_seen" {
					fd = append(fd, d)
				}
			}
			out = append(out, emit.Finding{
				Kind:         KindEventNormalSummary,
				Severity:     emit.SeverityInfo,
				Namespace:    g.namespace,
				KindOfObject: g.objKind,
				Name:         g.name,
				Details:      fd,
			})
			continue
		}
		f := emit.Finding{
			Kind:         "event.normal",
			Severity:     emit.SeverityInfo,
			Namespace:    g.namespace,
			KindOfObject: g.objKind,
			Name:         g.name,
			Reason:       g.reason,
			Message:      g.message,
			Details:      details,
		}
		if g.warning {
			f.Kind = "event.warning"
			f.Severity = emit.SeverityWarning
		}
		out = append(out, f)
	}
	return out, scanned, nil
}

// addEventToGroup folds one matched Event into its (object, canonical
// reason) group, creating the group on first sight: summed count
// (Series-aware), widest first/last seen, the newest message, and every
// distinct message for the variants= count.
func addEventToGroup(groups map[eventGroupKey]*eventGroup, ev *corev1.Event, ns string, first, last time.Time) {
	io := ev.InvolvedObject
	reason := engine.CanonicalReasonForEvent(ev.Reason, ev.Message)
	gk := eventGroupKey{kind: io.Kind, namespace: ns, name: io.Name, reason: reason}
	g, exists := groups[gk]
	if !exists {
		src := ev.Source.Component
		if src == "" {
			src = ev.ReportingController
		}
		g = &eventGroup{
			warning:   ev.Type == corev1.EventTypeWarning,
			namespace: ns,
			objKind:   io.Kind,
			name:      io.Name,
			reason:    reason,
			message:   ev.Message,
			source:    src,
			firstSeen: first,
			lastSeen:  last,
			messages:  map[string]bool{},
		}
		groups[gk] = g
	}
	n := int64(ev.Count)
	if ev.Series != nil && int64(ev.Series.Count) > n {
		n = int64(ev.Series.Count)
	}
	if n < 1 {
		n = 1
	}
	g.count += n
	if g.firstSeen.IsZero() || (!first.IsZero() && first.Before(g.firstSeen)) {
		g.firstSeen = first
	}
	if g.lastSeen.IsZero() || (!last.IsZero() && last.After(g.lastSeen)) {
		g.lastSeen = last
		if ev.Message != "" {
			g.message = ev.Message
		}
	}
	if ev.Message != "" {
		g.messages[ev.Message] = true
	}
}

func bundleEventBounds(ev *corev1.Event) (first, last time.Time) {
	first = ev.FirstTimestamp.Time
	last = ev.LastTimestamp.Time
	if !ev.EventTime.IsZero() {
		if first.IsZero() {
			first = ev.EventTime.Time
		}
		if last.IsZero() {
			last = ev.EventTime.Time
		}
	}
	if ev.Series != nil && !ev.Series.LastObservedTime.IsZero() {
		last = ev.Series.LastObservedTime.Time
	}
	if first.IsZero() {
		first = last
	}
	if last.IsZero() {
		last = first
	}
	return first, last
}

func clientFor(ctx context.Context, deps Deps) (kubernetes.Interface, error) {
	if deps.Client != nil {
		return deps.Client(ctx)
	}
	return kube.DefaultSource()(ctx)
}

// seed is the pre-List target reference: either the workload itself
// or an incident payload's object reference awaiting owner-chain
// resolution.
type seed struct {
	wl            emit.WorkloadRef
	fromIncident  bool
	controllerRef string // "Kind/name" fallback when the object is gone
}

// targetSeed merges --workload and --incident into one target
// reference, usage-checking the combination.
func targetSeed(inv emit.Invocation) (seed, error) {
	incident := inv.Flags.String("incident")
	wl := inv.Scope.Workload
	switch {
	case incident != "" && !wl.IsZero():
		return seed{}, emit.UsageErrorf("give the target either via --workload or --incident, not both")
	case incident == "" && wl.IsZero():
		return seed{}, emit.UsageErrorf("no target: pass --workload=<Kind>/<namespace>/<name> or --incident=<inject payload JSON>")
	case incident == "":
		if inv.Scope.Namespace != "" && inv.Scope.Namespace != wl.Namespace {
			return seed{}, emit.UsageErrorf("--namespace=%s contradicts --workload namespace %s", inv.Scope.Namespace, wl.Namespace)
		}
		return seed{wl: wl}, nil
	}

	var p inject.Payload
	if err := json.Unmarshal([]byte(incident), &p); err != nil {
		return seed{}, emit.UsageErrorf("--incident: not valid inject payload JSON: %v", err)
	}
	if p.Namespace == "" || p.KindOfObject == "" || p.Name == "" {
		return seed{}, emit.UsageErrorf("--incident: payload needs namespace, kind_of_object, and name")
	}
	return seed{
		wl:            emit.WorkloadRef{Kind: p.KindOfObject, Namespace: p.Namespace, Name: p.Name},
		fromIncident:  true,
		controllerRef: p.Context.ControllerRef,
	}, nil
}

// workloadNodeKinds are the graph kinds bundle accepts as a resolved
// target — the same set `state edges` supports.
var workloadNodeKinds = map[graph.NodeKind]bool{
	graph.KindPod:         true,
	graph.KindDeployment:  true,
	graph.KindReplicaSet:  true,
	graph.KindStatefulSet: true,
	graph.KindDaemonSet:   true,
	graph.KindJob:         true,
	graph.KindCronJob:     true,
}

// resolveTarget turns the seed into the workload the bundle is
// about. A --workload seed passes through; an --incident seed
// resolves its object reference up the owner chain to the topmost
// owning workload (Pod → ReplicaSet → Deployment), falling back to
// the payload's controller_ref when the object itself is already
// gone.
//
// A Service goes sideways rather than up: it owns nothing, so the
// chain is empty, but its selector names the workload the signal is
// actually about (issue #366).
//
// A --workload seed resolves too, but only where the answer is
// unambiguous (resolveWorkload, #883); the second result is the target
// as given when it did, for the head's resolved_from= field.
func resolveTarget(cluster *state.Cluster, s seed) (emit.WorkloadRef, string, error) {
	if !s.fromIncident {
		return resolveWorkload(cluster, s.wl)
	}
	wl, err := resolveIncident(cluster, s)
	return wl, "", err
}

// resolveIncident is resolveTarget for an --incident seed.
func resolveIncident(cluster *state.Cluster, s seed) (emit.WorkloadRef, error) {
	if s.wl.Kind == "Service" {
		if wl, ok := cluster.ServiceBackend(s.wl.Namespace, s.wl.Name); ok {
			return wl, nil
		}
		return emit.WorkloadRef{}, fmt.Errorf("--incident object %s: no single workload behind this Service "+
			"(its selector matches nothing, or more than one workload)", s.wl)
	}
	snap := cluster.Snapshot()
	id, err := cluster.WorkloadNode(s.wl)
	if err != nil {
		// The incident object may be gone (crashlooped pod deleted
		// by a rollout); its recorded controller is the next-best
		// target.
		if k, n, ok := strings.Cut(s.controllerRef, "/"); ok && k != "" && n != "" {
			ref := emit.WorkloadRef{Kind: k, Namespace: s.wl.Namespace, Name: n}
			if _, err2 := cluster.WorkloadNode(ref); err2 == nil {
				return resolveOwners(cluster, ref)
			}
		}
		return emit.WorkloadRef{}, fmt.Errorf("--incident object %s: %w", s.wl, err)
	}
	return topmostOwner(snap, id, s.wl)
}

// resolveOwners re-enters owner-chain resolution for a reference
// already known to exist.
func resolveOwners(cluster *state.Cluster, wl emit.WorkloadRef) (emit.WorkloadRef, error) {
	id, err := cluster.WorkloadNode(wl)
	if err != nil {
		return emit.WorkloadRef{}, err
	}
	return topmostOwner(cluster.Snapshot(), id, wl)
}

// topmostOwner walks the owner chain and returns the highest
// observed workload-kind owner (the Deployment behind the pod's
// ReplicaSet), or the reference itself when unowned.
func topmostOwner(snap *graph.Snapshot, id graph.NodeID, fallback emit.WorkloadRef) (emit.WorkloadRef, error) {
	chain := snap.OwnerChain(id)
	for i := len(chain) - 1; i >= 0; i-- {
		ref, ok := snap.Resolve(chain[i])
		if !ok || !ref.Observed || !workloadNodeKinds[ref.Kind] {
			continue
		}
		return emit.WorkloadRef{Kind: ref.Kind.String(), Namespace: ref.Namespace, Name: ref.Name}, nil
	}
	return fallback, nil
}

// deltaObjectsFor scopes the delta derivations to the target: its
// pods plus the workload object itself. Cluster-scoped delta classes
// (nodes, PDBs, quotas, system add-ons) belong to `triage delta` and
// `health`, not to a single-workload bundle. Exported via
// DeltaObjectsFor for the §7.6 enrichment stage.
func deltaObjectsFor(obj any, pods []*corev1.Pod) delta.Objects {
	objs := delta.Objects{}
	for _, p := range pods {
		objs.Pods = append(objs.Pods, *p)
	}
	switch o := obj.(type) {
	case *appsv1.Deployment:
		objs.Deployments = []appsv1.Deployment{*o}
	case *appsv1.StatefulSet:
		objs.StatefulSets = []appsv1.StatefulSet{*o}
	case *appsv1.DaemonSet:
		objs.DaemonSets = []appsv1.DaemonSet{*o}
	case *batchv1.Job:
		objs.Jobs = []batchv1.Job{*o}
	case *batchv1.CronJob:
		objs.CronJobs = []batchv1.CronJob{*o}
	}
	return objs
}

// relation precedence for merging and for emission order.
var relations = []string{"upstream", "lateral", "downstream"}

// Neighbor is one merged blast-radius neighbor of a target: the
// resolved node plus how it relates to the target. It is the shared
// §6.4 radius answer behind the bundle's radius section, the §7.6
// enrichment, and `triage radius` — one traversal-and-merge
// implementation, several renderers.
type Neighbor struct {
	// Ref is the resolved neighbor (Observed=false means it exists
	// only as a dangling reference — triage signal in itself).
	Ref graph.Ref
	// Direction is upstream (routes to / owns / governs the target),
	// lateral (shares a node, volume, or config), or downstream (the
	// target points at it).
	Direction string
	// Hop is the smallest BFS depth at which any of the target's pods
	// reached the neighbor (1 = direct edge).
	Hop int
	// Via is the edge kind that first reached the neighbor at that
	// hop — RoutesTo, Owns, Selects, Governs, RunsOn, Mounts. For
	// lateral neighbors it is the co-tenant's own edge to the shared
	// node (RunsOn or Mounts).
	Via graph.EdgeKind
	// Anchor is the shared-infrastructure node behind a lateral
	// neighbor (resolved: the Node, Zone, ConfigMap, Secret, or PVC
	// both parties touch). Zero for upstream/downstream neighbors.
	Anchor graph.Ref
}

// radiusNeighbors computes the merged §6.4 blast-radius neighborhood:
// upstream (everything that routes to, owns, or governs the target —
// the owner chain and the traffic chain), lateral (co-tenants of its
// nodes/volumes/configs), downstream (everything it points at). The
// traversal starts at the target's pods — a workload object has no
// inbound edges of its own; Services, EndpointSlices, Ingresses, and
// policies all attach at the pod — falling back to the workload node
// when it currently has none. Hits are merged across pods on the
// smallest hop count (direction precedence upstream < lateral <
// downstream on ties). Container nodes are elided (spec detail, not
// neighbors) and the target's own pods are not their own
// neighborhood. Deterministically sorted by (direction, hop, node).
func radiusNeighbors(snap *graph.Snapshot, id graph.NodeID, depth int) []Neighbor {
	origins := snap.PodsUnder(id)
	if len(origins) == 0 {
		origins = []graph.NodeID{id}
	}
	self := map[graph.NodeID]bool{id: true}
	for _, o := range origins {
		self[o] = true
	}

	type hit struct {
		relation int // index into relations
		hop      int
		via      graph.EdgeKind
		anchor   graph.NodeID
	}
	merged := map[graph.NodeID]hit{}
	absorb := func(relation int, hits []graph.Hit) {
		for _, h := range hits {
			if self[h.ID] {
				continue
			}
			cur, seen := merged[h.ID]
			if !seen || h.Depth < cur.hop || (h.Depth == cur.hop && relation < cur.relation) {
				merged[h.ID] = hit{relation: relation, hop: h.Depth, via: h.Via, anchor: h.Anchor}
			}
		}
	}
	for _, o := range origins {
		res := snap.Radius(o, depth)
		absorb(0, res.Up)
		absorb(1, res.Lateral)
		absorb(2, res.Down)
	}

	ids := make([]graph.NodeID, 0, len(merged))
	for n := range merged {
		ids = append(ids, n)
	}
	slices.SortFunc(ids, func(a, b graph.NodeID) int {
		ha, hb := merged[a], merged[b]
		if ha.relation != hb.relation {
			return ha.relation - hb.relation
		}
		if ha.hop != hb.hop {
			return ha.hop - hb.hop
		}
		return int(a) - int(b)
	})

	var out []Neighbor
	for _, n := range ids {
		ref, ok := snap.Resolve(n)
		if !ok || ref.Kind == graph.KindContainer {
			continue
		}
		h := merged[n]
		nb := Neighbor{Ref: ref, Direction: relations[h.relation], Hop: h.hop, Via: h.via}
		if h.anchor != graph.NoNode {
			if aref, ok := snap.Resolve(h.anchor); ok {
				nb.Anchor = aref
			}
		}
		out = append(out, nb)
	}
	return out
}

// radiusFindings renders the neighborhood as the bundle's radius
// section: relation (= direction) + hop, one line per neighbor; a
// neighbor that exists only as a dangling reference is a warning, not
// an info line.
//
// The missing claim is honest about the index's blind spots
// (Snapshot.Watches): radius.missing reason=ReferencedNotFound is
// asserted only for kinds the snapshot's ingest actually watches —
// there, unobserved really means "not on the API server". A neighbor
// of an UNWATCHED kind (the sentinel's live graph holds mounted
// ConfigMaps/Secrets/PVCs identity-only, §6.3) stays a plain
// radius.neighbor carrying observed=unknown: its existence was never
// checked, and claiming a dangling reference would mislead the agent.
// One-shot full-List snapshots watch everything, so CLI bundles are
// unchanged.
func radiusFindings(snap *graph.Snapshot, id graph.NodeID, depth int) []emit.Finding {
	var out []emit.Finding
	for _, nb := range radiusNeighbors(snap, id, depth) {
		f := emit.Finding{
			Kind:         KindRadiusNeighbor,
			Severity:     emit.SeverityInfo,
			Namespace:    nb.Ref.Namespace,
			KindOfObject: nb.Ref.Kind.String(),
			Name:         nb.Ref.Name,
			Details: []emit.Field{
				{Key: "relation", Value: nb.Direction},
				{Key: "hop", Value: strconv.Itoa(nb.Hop)},
			},
		}
		if !nb.Ref.Observed {
			if snap.Watches(nb.Ref.Kind) {
				f.Kind = KindRadiusMissing
				f.Severity = emit.SeverityWarning
				f.Reason = "ReferencedNotFound"
				f.Message = "referenced by the neighborhood but not observed on the API server"
			} else {
				f.Details = append(f.Details, emit.Field{Key: "observed", Value: "unknown"})
			}
		}
		out = append(out, f)
	}
	return out
}
