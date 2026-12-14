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

package watch

// Enrichment (DESIGN.md §7.6): before injecting a per-incident
// session's first message, the sentinel runs the `lookout bundle`
// composition IN-PROCESS — the same pkg/checks code the CLI runs
// (§4.3 surface 3: no fork/exec), scoped to the affected object — and
// attaches the size-capped result to the initial inject payload. The
// session starts warm: the first 2–3 predictable tool calls are
// already answered.
//
// Two read paths, one composition:
//
//   - live (--storm on): the topology graph the graph feed maintains
//     and the shared informer caches already hold the owner chain,
//     the pods, and the blast radius — enrichment reuses them and
//     pays only one API GET (the workload object) plus the log
//     fetches. The edges section is NOT computed here: its validity
//     checks need the Service/EndpointSlice/RBAC index the live
//     informer set deliberately does not carry (§7.5 watches pods/
//     nodes/replicasets only), so the bundle instead carries an
//     `overflow section=edges cmd="lookout state edges …"` trailer —
//     the §4.4.4 posture: the inject itself teaches the next move.
//   - scoped fallback (--storm off, or the object is not in the live
//     topology yet): one namespace-scoped state.LoadCluster pass —
//     exactly what `lookout bundle` does — feeding all five sections.
//
// Failure honesty: enrichment NEVER blocks the inject. Every stage
// error becomes a schema-stable `enrichment_error stage=<s>
// error="…"` trailer plus enrichment_failures_total{stage}; whatever
// succeeded is still attached. The whole run is hard-capped by
// --enrich-timeout via context.
//
// Size cap (§15 Q3 — SESSION DECISION: fixed byte budget now, revisit
// with M2 telemetry): --enrich-cap (default 4 KiB) bounds the head +
// section content. The spec section carries the complete spec and
// status (spec=, status=, #918) only when the whole bundle fits with
// them; otherwise they are dropped first, before any section is cut.
// Truncation happens ONLY at section boundaries —
// the section order is fixed (spec, delta, edges, radius, logs), and
// the first section that does not fit drops it and every later one
// (a prefix cut, never a mid-line splice). Dropped and uncomputed
// sections become `overflow section=<s> cmd="lookout …"` trailers
// with real arguments; trailers (bounded, ≤ ~200B each) ride above
// the cap on purpose so even a tiny cap still teaches the follow-up
// commands.
//
// §6.5: every finding is rendered through an emit.Writer, whose
// DefaultSanitizer masks secret material on every Emit — there is no
// enrichment output path that bypasses it (the trailer lines carry
// only command strings and MaskString-ed error text).

import (
	"context"
	"fmt"
	"log"
	"slices"
	"strconv"
	"strings"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/fields"
	"k8s.io/client-go/kubernetes"

	"github.com/go-steer/k8s-lookout/pkg/checks"
	"github.com/go-steer/k8s-lookout/pkg/checks/bundle"
	"github.com/go-steer/k8s-lookout/pkg/checks/delta"
	"github.com/go-steer/k8s-lookout/pkg/checks/logs"
	"github.com/go-steer/k8s-lookout/pkg/checks/state"
	"github.com/go-steer/k8s-lookout/pkg/emit"
	"github.com/go-steer/k8s-lookout/pkg/engine"
	"github.com/go-steer/k8s-lookout/pkg/graph"
)

// Section names, in the fixed emission (and truncation) order. They
// mirror pkg/checks/bundle's sections — the enrichment bundle IS a
// bundle, so agents parse one shape.
const (
	enrichSectionSpec   = "spec"
	enrichSectionDelta  = "delta"
	enrichSectionEvents = "events"
	enrichSectionEdges  = "edges"
	enrichSectionRadius = "radius"
	enrichSectionLogs   = "logs"
)

// stageResolve is the pre-section stage: target resolution + the
// scoped List pass. Its failure means no section can be computed.
const stageResolve = "resolve"

const (
	// enrichRadiusDepth matches `lookout bundle`'s --depth default.
	enrichRadiusDepth = 2
	// enrichMaxTemplates is the distilled-log template cap.
	// Deliberately tighter than bundle's 15: the enrichment rides
	// inside an inject, not a terminal. Not a flag — any incident
	// needing more runs `lookout triage logs` (the overflow trailer
	// says exactly that).
	enrichMaxTemplates = 10
	// enrichErrMax bounds one enrichment_error trailer's error text.
	enrichErrMax = 200
)

// enrichPolicies are the valid --enrich values: which severities get
// enrichment. "warning" includes critical (§7.7: severity is ordered).
var enrichPolicies = map[string]bool{"critical": true, "warning": true, "off": true}

// enricher runs the §7.6 stage. Constructed in realMain (per-incident
// mode, --enrich != off); nil on the dispatcher means the stage is
// disabled and un-enriched payloads stay byte-identical to M0.
type enricher struct {
	client kubernetes.Interface
	// logGetter streams one container's logs; nil means the client's
	// GetLogs subresource (tests inject fixture streams, §13).
	logGetter logs.PodLogGetter
	// snapshot yields the LIVE topology snapshot (graph feed, --storm
	// on); nil routes every enrichment through the scoped fallback.
	snapshot func() (*graph.Snapshot, error)
	// livePod reads one pod from the shared informer cache; nil (or a
	// cache miss) falls back to an API GET.
	livePod func(namespace, name string) (*corev1.Pod, error)
	now     func() time.Time
	metrics *metrics

	policy   string // critical | warning (off never constructs one)
	cap      int
	logLines int
	timeout  time.Duration

	// lists is the resolved --enrich-lists selection for the
	// scoped-list fallback's LoadCluster pass (nil = all resources);
	// listsPreflight adds the SSAR preflight. Denied/deselected lists
	// degrade to a partial bundle with a skipped= note, never a resolve
	// failure (§7.6 least-privilege).
	lists          []state.ListRequirement
	listsPreflight bool

	// podNamespaces bounds the one cross-namespace read enrichment makes —
	// the pods on an incident's node, on the scoped fallback path — to the
	// --watch-scope namespaces (#407), one List each. Empty is the
	// cluster scope.
	podNamespaces []string
}

// enabledFor reports whether the policy enriches sev.
func (e *enricher) enabledFor(sev engine.Severity) bool {
	switch e.policy {
	case "warning":
		return sev == engine.SeverityCritical || sev == engine.SeverityWarning
	default: // "critical"
		return sev == engine.SeverityCritical
	}
}

// Incident builds the enrichment bundle for one new incident signal.
// Never returns an error: whatever failed is IN the returned string
// as enrichment_error trailers (§7.6 failure honesty).
func (e *enricher) Incident(ctx context.Context, sig engine.Signal) string {
	ctx, cancel := context.WithTimeout(ctx, e.timeout)
	defer cancel()
	what := fmt.Sprintf("%s/%s", sig.Namespace, sig.Name)
	b := newEnrichBundle(e.cap)
	if sig.KindOfObject == "Node" {
		// A Node is enriched as the object it is, on either read path
		// (issue #376): the node_notready family is the one critical
		// signal class whose inject used to arrive bare with --storm
		// off, and with it on carried only the radius.
		e.nodeIncident(ctx, sig, b)
		return e.finish(b, "Node/"+sig.Name)
	}
	if e.snapshot == nil || !e.liveIncident(ctx, sig, b) {
		if !scopedTargetKinds[sig.KindOfObject] {
			// Nothing to build: the scoped path can only produce a
			// workload bundle, and this kind is not one and has no
			// workload behind it. Sending the resolver's complaint
			// instead would spend the inject's enrichment budget
			// saying so on every such signal forever — a fact about
			// the enricher, not about the incident (issue #366). The
			// live path above can still have something to say (the
			// object's radius), which is why this gate is here and
			// not in front of it.
			return e.skipped(what, "no workload behind a "+sig.KindOfObject)
		}
		e.scopedIncident(ctx, sig, b)
	}
	return e.finish(b, what)
}

// scopedTargetKinds are the incident object kinds the scoped path can
// resolve to a workload: the seven workload kinds, plus Service —
// which is not a workload but names one through its selector, and
// endpoints_empty is the signal that needs it (issue #366).
var scopedTargetKinds = map[string]bool{
	"Pod":         true,
	"Deployment":  true,
	"ReplicaSet":  true,
	"StatefulSet": true,
	"DaemonSet":   true,
	"Job":         true,
	"CronJob":     true,
	"Service":     true,
}

// Storm builds the (deliberately cheap) storm enrichment: the
// ancestor's blast radius from the live graph, radius only — no
// logs, no per-member reads. Storms only exist when the graph feed
// runs, so there is no scoped fallback here.
func (e *enricher) Storm(ctx context.Context, info engine.StormInfo) string {
	if e.snapshot == nil {
		return ""
	}
	ctx, cancel := context.WithTimeout(ctx, e.timeout)
	defer cancel()
	b := newEnrichBundle(e.cap)
	b.head = emit.Finding{
		Kind:         "bundle.target",
		Severity:     emit.SeverityInfo,
		Namespace:    info.Ancestor.Namespace,
		KindOfObject: info.Ancestor.Kind,
		Name:         info.Ancestor.Name,
		Details: []emit.Field{
			{Key: "ancestor", Value: info.Ancestor.Display()},
			{Key: "affected", Value: strconv.Itoa(info.AffectedCount)},
			{Key: "affected_namespaces", Value: strconv.Itoa(info.NamespaceCount)},
		},
	}
	snap, err := e.snapshot()
	if err != nil {
		b.fail(stageResolve, err)
		return e.finish(b, "storm "+info.Ancestor.Display())
	}
	kind, known := stormObjectKinds[info.Ancestor.Kind]
	var id graph.NodeID
	ok := known
	if known {
		id, ok = snap.Lookup(kind, info.Ancestor.Namespace, info.Ancestor.Name)
	}
	if !ok {
		b.fail(stageResolve, fmt.Errorf("storm ancestor %s not in the topology graph", info.Ancestor.Display()))
		return e.finish(b, "storm "+info.Ancestor.Display())
	}
	b.stage(ctx, enrichSectionRadius, ancestorRadiusCmd(info.Ancestor), func() ([]emit.Finding, error) {
		return bundle.RadiusFindings(snap, id, enrichRadiusDepth), nil
	})
	return e.finish(b, "storm "+info.Ancestor.Display())
}

// skipped records an enrichment that had nothing to build: no bytes
// at all, which is what the inject wants when the alternative is a
// trailer about the resolver (issue #366). Counted under its own
// outcome so "we chose not to" stays distinguishable from "we tried
// and failed".
func (e *enricher) skipped(what, why string) string {
	if e.metrics != nil {
		e.metrics.enrichments.WithLabelValues("skipped").Inc()
		e.metrics.enrichmentBytes.Observe(0)
	}
	log.Printf("enrich %s: skipped (%s)", what, why)
	return ""
}

// finish renders, records metrics, and logs one line.
func (e *enricher) finish(b *enrichBundle, what string) string {
	out, truncated := b.render()
	outcome := "ok"
	if len(b.errs) > 0 {
		outcome = "partial"
	}
	if b.computed == 0 {
		outcome = "failed"
	}
	if e.metrics != nil {
		e.metrics.enrichments.WithLabelValues(outcome).Inc()
		e.metrics.enrichmentBytes.Observe(float64(len(out)))
		if truncated {
			e.metrics.enrichmentTruncated.Inc()
		}
		for _, se := range b.errs {
			e.metrics.enrichmentFailures.WithLabelValues(se.stage).Inc()
		}
	}
	log.Printf("enrich %s: %dB (outcome=%s, sections=%d, truncated=%v, errors=%d)",
		what, len(out), outcome, b.computed, truncated, len(b.errs))
	return out
}

// liveWorkloadKinds are the graph kinds the live path accepts as an
// owner-chain target — the same set `bundle` targets. Unlike
// bundle's resolution the live walk accepts UNOBSERVED owners: the
// Deployment behind a ReplicaSet exists in the live graph only as a
// referenced identity (the §7.5 informer set watches pods/nodes/
// replicasets), and the object itself is fetched with one API GET.
var liveWorkloadKinds = map[graph.NodeKind]bool{
	graph.KindPod:         true,
	graph.KindDeployment:  true,
	graph.KindReplicaSet:  true,
	graph.KindStatefulSet: true,
	graph.KindDaemonSet:   true,
	graph.KindJob:         true,
	graph.KindCronJob:     true,
}

// liveIncident is the cheap path over the live topology + informer
// caches. Returns false — WITHOUT touching the builder — when the
// object cannot be resolved there (graph not ready yet, kind not in
// the topology, object unseen): the scoped fallback takes over.
// Correctness never depends on the live graph; it is an optimization
// of enrichment cost, exactly like §7.5's "correlation is an
// optimization of session count".
func (e *enricher) liveIncident(ctx context.Context, sig engine.Signal, b *enrichBundle) bool {
	snap, err := e.snapshot()
	if err != nil {
		return false
	}
	if sig.KindOfObject == "Service" {
		// A Service names its workload through its selector, and the
		// live informer set has no Service index or pod templates to
		// evaluate one against (see the file comment: this is the
		// same gap that makes edges an overflow here). The scoped
		// fallback's List pass has both, so hand it over — the live
		// path is an optimization, never the correctness (#366).
		return false
	}
	kind, ok := stormObjectKinds[sig.KindOfObject]
	if !ok {
		return false
	}
	id, ok := snap.Lookup(kind, sig.Namespace, sig.Name)
	if !ok {
		return false
	}
	wid, wl := liveTopOwner(snap, id, sig)

	// Pods from the shared informer cache — the same cache the graph
	// was built from, so a resolved pod node is a cache hit.
	var pods []*corev1.Pod
	for _, pid := range snap.PodsUnder(wid) {
		ref, ok := snap.Resolve(pid)
		if !ok || !ref.Observed {
			continue
		}
		if p, err := e.podByName(ctx, ref.Namespace, ref.Name); err == nil {
			pods = append(pods, p)
		}
	}
	sortPods(pods)
	b.setTarget(wl, len(pods))

	var obj any
	if workloadObjectKinds[wl.Kind] {
		// spec + delta share the one API GET this path pays.
		b.stageSpec(ctx, specCmd(wl), func() ([]emit.Finding, error) {
			o, err := e.workloadObject(ctx, wl)
			if err != nil {
				return nil, err
			}
			obj = o
			return checks.SpecFindings(wl.Kind, wl.Namespace, wl.Name, o)
		})
		b.stage(ctx, enrichSectionDelta, deltaCmd(wl), func() ([]emit.Finding, error) {
			return delta.ScanObjects(e.now(), delta.Config{}, bundle.DeltaObjectsFor(obj, pods)), nil
		})
		// events + edges: not computable without namespace Lists (see file
		// comment) — trailers name the follow-up commands that compute them.
		b.skip(enrichSectionEvents, eventsCmd(wl))
		b.skip(enrichSectionEdges, edgesCmd(wl))
	} else {
		// A target that is not a workload (and not a Node, which
		// nodeIncident handles) has no workload object to GET and no
		// workload edges to validate. Those sections are absent, not
		// broken: running them put `unsupported workload kind` in
		// every such bundle, which describes the enricher rather than
		// the incident (issue #366). The radius below is the part
		// that IS about the incident, so this bundle still earns its
		// bytes.
		cmd := nonWorkloadCmd(wl)
		b.skip(enrichSectionSpec, cmd)
		b.skip(enrichSectionDelta, cmd)
		b.skip(enrichSectionEvents, cmd)
		b.skip(enrichSectionEdges, cmd)
	}
	b.stage(ctx, enrichSectionRadius, radiusCmd(wl), func() ([]emit.Finding, error) {
		return bundle.RadiusFindings(snap, wid, enrichRadiusDepth), nil
	})
	b.stage(ctx, enrichSectionLogs, logsCmd(wl), func() ([]emit.Finding, error) {
		return e.distillFindings(ctx, pods)
	})
	return true
}

// scopedIncident is the fallback read path: one namespace-scoped
// state.LoadCluster pass (the CLI bundle's own List pass, §6.3
// one-shot) feeding all six sections.
func (e *enricher) scopedIncident(ctx context.Context, sig engine.Signal, b *enrichBundle) {
	ref := emit.WorkloadRef{Kind: sig.KindOfObject, Namespace: sig.Namespace, Name: sig.Name}
	var (
		cluster *state.Cluster
		wl      emit.WorkloadRef
		id      graph.NodeID
		pods    []*corev1.Pod
	)
	if err := func() error {
		if err := ctx.Err(); err != nil {
			return err
		}
		loadOpts := []state.LoadOption{state.Tolerate(), state.Lists(e.lists)}
		if e.listsPreflight {
			loadOpts = append(loadOpts, state.Preflight())
		}
		c, err := state.LoadCluster(ctx, e.client, sig.Namespace, loadOpts...)
		if err != nil {
			return err
		}
		w, err := bundle.ResolveIncidentTarget(c, ref, sig.ControllerRef)
		if err != nil {
			return err
		}
		i, err := c.WorkloadNode(w)
		if err != nil {
			return err
		}
		p, err := c.WorkloadPods(w)
		if err != nil {
			return err
		}
		cluster, wl, id, pods = c, w, i, p
		return nil
	}(); err != nil {
		b.fail(stageResolve, err)
		return
	}
	b.setTarget(wl, len(pods))
	// Partial load (§7.6): some lists were denied or deselected. The
	// resolve stage still succeeded (the target's own resources were
	// readable), so render every section we can and mark the gap on the
	// head rather than failing the whole enrichment.
	if note := cluster.SkippedNote(); note != "" {
		b.head.Details = append(b.head.Details, emit.Field{Key: "skipped", Value: note})
	}

	b.stageSpec(ctx, specCmd(wl), func() ([]emit.Finding, error) {
		obj := cluster.WorkloadObject(wl)
		if obj == nil {
			return nil, nil // identity referenced but never listed
		}
		fs, err := checks.SpecFindings(wl.Kind, wl.Namespace, wl.Name, obj)
		if err != nil {
			return nil, err
		}
		// nil: this stage runs before the logs stage, so an unbound
		// implicit default stays quiet here.
		fs = bundle.WithServiceAccountGrants(fs, wl, obj, cluster, nil)
		return bundle.WithEnvShadows(fs, wl, obj, cluster), nil
	})
	b.stage(ctx, enrichSectionDelta, deltaCmd(wl), func() ([]emit.Finding, error) {
		objs := bundle.DeltaObjectsFor(cluster.WorkloadObject(wl), pods)
		objs.PlacementNodes = bundle.NodesOf(cluster.Objects())
		objs.PlacementHostPorts = bundle.HostPortsOf(ctx, e.client, cluster, sig.Namespace)
		return delta.ScanObjects(e.now(), delta.Config{}, objs), nil
	})
	b.stage(ctx, enrichSectionEvents, eventsCmd(wl), func() ([]emit.Finding, error) {
		return bundle.EventFindings(ctx, e.client, cluster.Snapshot(), id, wl, 0, e.now())
	})
	b.stage(ctx, enrichSectionEdges, edgesCmd(wl), func() ([]emit.Finding, error) {
		return cluster.EdgeFindings(wl, 0, e.now())
	})
	b.stage(ctx, enrichSectionRadius, radiusCmd(wl), func() ([]emit.Finding, error) {
		return bundle.RadiusFindings(cluster.Snapshot(), id, enrichRadiusDepth), nil
	})
	b.stage(ctx, enrichSectionLogs, logsCmd(wl), func() ([]emit.Finding, error) {
		return e.distillFindings(ctx, pods)
	})
}

// nodeIncident builds a Node bundle (issue #376): the sections a
// workload bundle has, read against the node instead.
//
//   - spec: the Node itself — labels, taints, kubelet and runtime
//     versions, allocatable vs capacity.
//   - delta: the node's abnormal conditions, taints and cordon, plus
//     whatever is abnormal about the pods on it.
//   - radius: the pods on it, from the live graph when it holds the
//     node, otherwise from a one-shot graph over the node and its pods.
//
// There are no edges (a Node references no Service, ConfigMap or
// RBAC object to validate) and no logs (kubelet logs are not on the
// API server, and a NotReady node's pods cannot serve theirs), so
// those sections are omitted rather than trailed.
//
// Both reads are Lists, not GETs: the watcher is granted list/watch
// on nodes and pods cluster-wide, and nothing more is needed. Either
// may fail alone and the bundle still carries what the other one
// produced; only both failing is a resolve failure.
func (e *enricher) nodeIncident(ctx context.Context, sig engine.Signal, b *enrichBundle) {
	ref := emit.WorkloadRef{Kind: "Node", Name: sig.Name}
	node, nodeErr := e.nodeByName(ctx, sig.Name)
	snap, id, pods, podErr := e.nodeTopology(ctx, sig.Name, node)
	if nodeErr != nil && podErr != nil {
		b.fail(stageResolve, nodeErr)
		return
	}
	// The bundle.target head, with `node=` where a workload bundle has
	// `workload=`: a Node has no Kind/namespace/name workload form, and
	// `workload=Node//x` would read as a flag value no command accepts.
	b.setTarget(ref, len(pods))
	b.head.Details[0] = emit.Field{Key: "node", Value: sig.Name}

	nodeCmd := nonWorkloadCmd(ref)
	b.stage(ctx, enrichSectionSpec, "lookout triage spec Node/"+sig.Name, func() ([]emit.Finding, error) {
		if nodeErr != nil {
			return nil, nodeErr
		}
		return checks.SpecFindings("Node", "", node.Name, node)
	})
	b.stage(ctx, enrichSectionDelta, nodeCmd, func() ([]emit.Finding, error) {
		objs := delta.Objects{Pods: make([]corev1.Pod, 0, len(pods))}
		for _, p := range pods {
			objs.Pods = append(objs.Pods, *p)
		}
		if node != nil {
			objs.Nodes = []corev1.Node{*node}
		}
		return delta.ScanObjects(e.now(), delta.Config{}, objs), nil
	})
	b.stage(ctx, enrichSectionRadius, nodeCmd, func() ([]emit.Finding, error) {
		if podErr != nil {
			return nil, podErr
		}
		return bundle.RadiusFindings(snap, id, enrichRadiusDepth), nil
	})
}

// nodeByName reads one Node by a name-selected List (the watcher holds
// list on nodes, not get). The fake clientset ignores field selectors,
// so the name is matched here too.
func (e *enricher) nodeByName(ctx context.Context, name string) (*corev1.Node, error) {
	l, err := e.client.CoreV1().Nodes().List(ctx, metav1.ListOptions{
		FieldSelector: fields.OneTermEqualSelector("metadata.name", name).String(),
	})
	if err != nil {
		return nil, err
	}
	for i := range l.Items {
		if l.Items[i].Name == name {
			return &l.Items[i], nil
		}
	}
	return nil, fmt.Errorf("node %q not found", name)
}

// nodeTopology returns the pods scheduled on the node and a snapshot
// holding the node's neighborhood. The live graph serves both when it
// has the node — its pods come from the informer cache, as on the
// workload path. Otherwise one field-selected List across namespaces
// finds the pods, and a one-shot graph over them and the node (when
// it was read) carries the same radius shape. That graph declares it
// watched only Nodes and Pods, so the owners and mounts it merely
// references render as observed=unknown, never as missing.
func (e *enricher) nodeTopology(ctx context.Context, name string, node *corev1.Node) (*graph.Snapshot, graph.NodeID, []*corev1.Pod, error) {
	if e.snapshot != nil {
		if snap, err := e.snapshot(); err == nil {
			if id, ok := snap.Lookup(graph.KindNode, "", name); ok {
				var pods []*corev1.Pod
				for _, edge := range snap.In(id) {
					if edge.Kind != graph.EdgeRunsOn {
						continue
					}
					ref, ok := snap.Resolve(edge.To)
					if !ok || !ref.Observed || ref.Kind != graph.KindPod {
						continue
					}
					if p, err := e.podByName(ctx, ref.Namespace, ref.Name); err == nil {
						pods = append(pods, p)
					}
				}
				sortPods(pods)
				return snap, id, pods, nil
			}
		}
	}
	listNS := e.podNamespaces
	if len(listNS) == 0 {
		listNS = []string{metav1.NamespaceAll}
	}
	var items []corev1.Pod
	for _, ns := range listNS {
		l, err := e.client.CoreV1().Pods(ns).List(ctx, metav1.ListOptions{
			FieldSelector: fields.OneTermEqualSelector("spec.nodeName", name).String(),
		})
		if err != nil {
			return nil, 0, nil, err
		}
		items = append(items, l.Items...)
	}
	var pods []*corev1.Pod
	objs := make([]any, 0, len(items)+1)
	if node != nil {
		objs = append(objs, node)
	}
	for i := range items {
		if p := &items[i]; p.Spec.NodeName == name {
			pods = append(pods, p)
			objs = append(objs, p)
		}
	}
	sortPods(pods)
	g := graph.New(graph.Options{SwapInterval: -1, WatchedKinds: []graph.NodeKind{graph.KindNode, graph.KindPod}})
	if err := g.Writer().FromObjects(slices.Values(objs)); err != nil {
		return nil, 0, nil, err
	}
	snap, err := g.Snapshot()
	if err != nil {
		return nil, 0, nil, err
	}
	// A node the List could not read still exists in the graph as the
	// pods' RunsOn target; with no pods either, there is no radius.
	id, ok := snap.Lookup(graph.KindNode, "", name)
	if !ok {
		return nil, 0, nil, fmt.Errorf("node %q: no pods and no node object to build a radius from", name)
	}
	return snap, id, pods, nil
}

func sortPods(pods []*corev1.Pod) {
	slices.SortFunc(pods, func(a, b *corev1.Pod) int {
		return strings.Compare(a.Namespace+"/"+a.Name, b.Namespace+"/"+b.Name)
	})
}

// distillFindings runs the tail-limited log distillation over the
// target pods (--enrich-log-lines per container stream, template cap
// enrichMaxTemplates).
func (e *enricher) distillFindings(ctx context.Context, pods []*corev1.Pod) ([]emit.Finding, error) {
	getter := e.logGetter
	if getter == nil {
		getter = logs.ClientGetter(e.client)
	}
	var targets []logs.Target
	for _, p := range pods {
		targets = append(targets, logs.PodTargets(p)...)
	}
	_, fs, err := logs.Distill(ctx, getter, targets, logs.DistillOptions{
		Tail:         e.logLines,
		MaxTemplates: enrichMaxTemplates,
	})
	return fs, err
}

// podByName reads one pod: informer cache first, API GET fallback.
func (e *enricher) podByName(ctx context.Context, namespace, name string) (*corev1.Pod, error) {
	if e.livePod != nil {
		if p, err := e.livePod(namespace, name); err == nil {
			return p, nil
		}
	}
	return e.client.CoreV1().Pods(namespace).Get(ctx, name, metav1.GetOptions{})
}

// workloadObjectKinds is workloadObject's switch as a set: the kinds
// there is a workload object to read at all.
var workloadObjectKinds = map[string]bool{
	"Pod":         true,
	"Deployment":  true,
	"ReplicaSet":  true,
	"StatefulSet": true,
	"DaemonSet":   true,
	"Job":         true,
	"CronJob":     true,
}

// nonWorkloadCmd names the closest real read for a target that is not
// a workload, so the sections enrichment cannot build still point at
// an invocation the agent can actually run (§7.6: overflow keys are
// real commands).
func nonWorkloadCmd(wl emit.WorkloadRef) string {
	return ancestorRadiusCmd(engine.Ancestor{Kind: wl.Kind, Namespace: wl.Namespace, Name: wl.Name})
}

// workloadObject GETs the resolved target object — the live path's
// one API read.
func (e *enricher) workloadObject(ctx context.Context, wl emit.WorkloadRef) (any, error) {
	opts := metav1.GetOptions{}
	switch wl.Kind {
	case "Pod":
		return e.podByName(ctx, wl.Namespace, wl.Name)
	case "Deployment":
		return e.client.AppsV1().Deployments(wl.Namespace).Get(ctx, wl.Name, opts)
	case "ReplicaSet":
		return e.client.AppsV1().ReplicaSets(wl.Namespace).Get(ctx, wl.Name, opts)
	case "StatefulSet":
		return e.client.AppsV1().StatefulSets(wl.Namespace).Get(ctx, wl.Name, opts)
	case "DaemonSet":
		return e.client.AppsV1().DaemonSets(wl.Namespace).Get(ctx, wl.Name, opts)
	case "Job":
		return e.client.BatchV1().Jobs(wl.Namespace).Get(ctx, wl.Name, opts)
	case "CronJob":
		return e.client.BatchV1().CronJobs(wl.Namespace).Get(ctx, wl.Name, opts)
	}
	return nil, fmt.Errorf("unsupported workload kind %q", wl.Kind)
}

// liveTopOwner walks the live owner chain to the topmost
// workload-kind owner (observed or referenced — see
// liveWorkloadKinds), defaulting to the object itself.
func liveTopOwner(snap *graph.Snapshot, id graph.NodeID, sig engine.Signal) (graph.NodeID, emit.WorkloadRef) {
	chain := snap.OwnerChain(id)
	for i := len(chain) - 1; i >= 0; i-- {
		ref, ok := snap.Resolve(chain[i])
		if !ok || !liveWorkloadKinds[ref.Kind] {
			continue
		}
		return chain[i], emit.WorkloadRef{Kind: ref.Kind.String(), Namespace: ref.Namespace, Name: ref.Name}
	}
	return id, emit.WorkloadRef{Kind: sig.KindOfObject, Namespace: sig.Namespace, Name: sig.Name}
}

// Follow-up commands per section — REAL invocations with real
// arguments (§7.6: overflow keys reference lookout commands the
// agent can run itself; §4.4.4: the inject teaches by example).
func specCmd(wl emit.WorkloadRef) string { return "lookout triage spec --workload=" + wl.String() }
func deltaCmd(wl emit.WorkloadRef) string {
	return "lookout triage delta --namespace=" + wl.Namespace
}
func eventsCmd(wl emit.WorkloadRef) string { return "lookout triage events --workload=" + wl.String() }
func edgesCmd(wl emit.WorkloadRef) string  { return "lookout state edges --workload=" + wl.String() }
func radiusCmd(wl emit.WorkloadRef) string { return "lookout bundle --workload=" + wl.String() }
func logsCmd(wl emit.WorkloadRef) string {
	return "lookout triage logs --workload=" + wl.String() + " --namespace=" + wl.Namespace
}

// ancestorRadiusCmd names the follow-up for a storm ancestor's
// radius: `bundle` for workload ancestors; for the kinds bundle does
// not target, the closest real read.
func ancestorRadiusCmd(a engine.Ancestor) string {
	switch a.Kind {
	case "Node":
		return "lookout triage delta --only=nodes"
	case "Namespace":
		return "lookout triage delta --namespace=" + a.Name
	case "ConfigMap", "Secret", "PersistentVolumeClaim":
		return "lookout triage spec " + a.Kind + "/" + a.Namespace + "/" + a.Name
	}
	return "lookout bundle --workload=" + a.Kind + "/" + a.Namespace + "/" + a.Name
}

// ---------------------------------------------------------------------------
// Bundle builder: sections, cap, trailers
// ---------------------------------------------------------------------------

type enrichSection struct {
	name string
	body []byte // rendered lines; empty = computed, nothing abnormal
	cmd  string // the follow-up command reproducing this section
	// skipped marks a section deliberately not computed in-process
	// (live-path edges): overflow trailer, no error.
	skipped bool
	// lean is the spec section without spec= and status= (the
	// complete spec and status, #918): render ships it in body's place
	// when the full bundle does not fit the cap. nil when the section
	// carries neither.
	lean []byte
}

type enrichStageErr struct {
	stage string
	err   error
}

// enrichBundle accumulates rendered sections and renders the final
// capped string.
type enrichBundle struct {
	cap      int
	head     emit.Finding
	secs     []enrichSection
	errs     []enrichStageErr
	computed int // sections computed successfully (drives the outcome label)
}

func newEnrichBundle(cap int) *enrichBundle {
	return &enrichBundle{cap: cap}
}

// setTarget writes the head finding: the same bundle.target shape
// `lookout bundle` opens with, so agents parse one format. The
// `sections` detail is appended at render time (it lists what
// actually shipped under the cap).
func (b *enrichBundle) setTarget(wl emit.WorkloadRef, pods int) {
	b.head = emit.Finding{
		Kind:         "bundle.target",
		Severity:     emit.SeverityInfo,
		Namespace:    wl.Namespace,
		KindOfObject: wl.Kind,
		Name:         wl.Name,
		Details: []emit.Field{
			{Key: "workload", Value: wl.String()},
			{Key: "pods", Value: strconv.Itoa(pods)},
		},
	}
}

// stage runs one section computation with the ctx budget guard,
// routing failure into an enrichment_error trailer — never out.
func (b *enrichBundle) stage(ctx context.Context, name, cmd string, fn func() ([]emit.Finding, error)) {
	if err := ctx.Err(); err != nil {
		b.fail(name, err)
		return
	}
	fs, err := fn()
	if err != nil {
		b.fail(name, err)
		return
	}
	body, err := renderEnrichFindings(name, fs)
	if err != nil {
		b.fail(name, err)
		return
	}
	sec := enrichSection{name: name, body: body, cmd: cmd}
	if name == enrichSectionSpec {
		if lean, err := renderEnrichFindings(name, checks.WithoutCompleteSpec(fs)); err == nil && len(lean) < len(body) {
			sec.lean = lean
		}
	}
	b.computed++
	b.secs = append(b.secs, sec)
}

// stageSpec is stage for the spec section: it renders the findings
// whole, and also without the complete spec and status
// (checks.WithoutCompleteSpec), which render falls back to when the
// whole bundle does not fit the cap. So spec= and status= ride along
// whenever there is room, and are the first thing given up when there
// is not — before any later section is cut.
func (b *enrichBundle) stageSpec(ctx context.Context, cmd string, fn func() ([]emit.Finding, error)) {
	b.stage(ctx, enrichSectionSpec, cmd, fn)
}

// skip records a section deliberately not computed in-process; it
// renders as an overflow trailer naming cmd.
func (b *enrichBundle) skip(name, cmd string) {
	b.secs = append(b.secs, enrichSection{name: name, cmd: cmd, skipped: true})
}

// fail records one stage failure for the enrichment_error trailer.
func (b *enrichBundle) fail(stage string, err error) {
	b.errs = append(b.errs, enrichStageErr{stage: stage, err: err})
}

// render assembles head + sections under the cap (prefix cut at a
// section boundary) + the trailers, returning the final string and
// whether the cap dropped anything.
func (b *enrichBundle) render() (string, bool) {
	// Size the head against its longest possible `sections` value so
	// the include decision can never overshoot the cap.
	var allNames []string
	for _, s := range b.secs {
		if !s.skipped && len(s.body) > 0 {
			allNames = append(allNames, s.name)
		}
	}
	budget := b.cap - len(b.renderHead(allNames))

	included, names, truncated := b.pick(budget)
	if truncated {
		// The complete spec and status go first: retry with the lean
		// spec section before any later section is cut.
		lean := false
		for i := range b.secs {
			if b.secs[i].lean != nil {
				b.secs[i].body, b.secs[i].lean = b.secs[i].lean, nil
				lean = true
			}
		}
		if lean {
			included, names, truncated = b.pick(budget)
		}
	}

	var sb strings.Builder
	sb.Write(b.renderHead(names))
	for _, s := range b.secs {
		if included[s.name] {
			sb.Write(s.body)
		}
	}
	// Trailers, above the cap by design (bounded; see file comment).
	for _, s := range b.secs {
		if s.skipped || (len(s.body) > 0 && !included[s.name]) {
			sb.WriteString(trailerLine("overflow",
				emit.Field{Key: "section", Value: s.name},
				emit.Field{Key: "cmd", Value: s.cmd}))
		}
	}
	for _, se := range b.errs {
		msg := se.err.Error()
		if len(msg) > enrichErrMax {
			msg = msg[:enrichErrMax] + "…"
		}
		sb.WriteString(trailerLine("enrichment_error",
			emit.Field{Key: "stage", Value: se.stage},
			emit.Field{Key: "error", Value: emit.MaskString(msg)}))
	}
	return sb.String(), truncated
}

// pick decides which sections fit budget: a prefix cut — once one
// section does not fit, every later one is dropped too, so the bundle
// is always a clean prefix of the canonical section order.
func (b *enrichBundle) pick(budget int) (map[string]bool, []string, bool) {
	truncated := false
	included := map[string]bool{}
	var names []string
	for _, s := range b.secs {
		if s.skipped || len(s.body) == 0 {
			continue
		}
		if truncated || len(s.body) > budget {
			truncated = true
			continue
		}
		budget -= len(s.body)
		included[s.name] = true
		names = append(names, s.name)
	}
	return included, names, truncated
}

// renderHead renders the head finding with the given sections list
// appended (omitted when empty — zero nominal state).
func (b *enrichBundle) renderHead(sections []string) []byte {
	f := b.head
	if f.Kind == "" {
		return nil // resolution failed before a target existed
	}
	if len(sections) > 0 {
		f.Details = append(slices.Clone(f.Details),
			emit.Field{Key: "sections", Value: strings.Join(sections, ",")})
	}
	body, err := renderEnrichFindings("", []emit.Finding{f})
	if err != nil {
		return nil // cannot happen: head fields are static
	}
	return body
}

// renderEnrichFindings renders findings as logfmt lines through an
// emit.Writer — the §6.5 seam: DefaultSanitizer masks every finding,
// exactly as on stdout and MCP. section, when non-empty, is prepended
// as the first detail, mirroring `lookout bundle`.
func renderEnrichFindings(section string, fs []emit.Finding) ([]byte, error) {
	var buf strings.Builder
	w, err := emit.NewWriter(&buf, emit.FormatLogfmt)
	if err != nil {
		return nil, err
	}
	for _, f := range fs {
		if section != "" {
			f.Details = append([]emit.Field{{Key: "section", Value: section}}, f.Details...)
		}
		if err := w.Emit(f); err != nil {
			return nil, err
		}
	}
	return []byte(buf.String()), nil
}

// trailerLine renders one schema-stable trailer: a bare marker token
// (`overflow` / `enrichment_error`) followed by logfmt fields, quoted
// by the same rule pkg/emit applies.
func trailerLine(marker string, fields ...emit.Field) string {
	var sb strings.Builder
	sb.WriteString(marker)
	for _, f := range fields {
		sb.WriteByte(' ')
		sb.WriteString(f.Key)
		sb.WriteByte('=')
		sb.WriteString(quoteLogfmt(f.Value))
	}
	sb.WriteByte('\n')
	return sb.String()
}

// quoteLogfmt mirrors pkg/emit's logfmt quoting rule: quote only when
// the value would break splitting on spaces.
func quoteLogfmt(v string) string {
	needs := strings.ContainsAny(v, " =\"")
	if !needs {
		for _, r := range v {
			if r < 0x20 || r == 0x7f {
				needs = true
				break
			}
		}
	}
	if needs {
		return strconv.Quote(v)
	}
	return v
}
