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
// One composition, one read path: a workload incident (a pod or one of
// its owners, or a Service) resolves to its top owning workload and
// runs bundle.Build — the very function `lookout bundle` calls — over
// one namespace-scoped state.LoadCluster pass, so the inject carries
// what the CLI bundle prints: the complete spec with the ConfigMap
// values the pods read (#926), HPAs, LimitRange defaults, revisions,
// scale.foreign_writer (#933), events, edges, radius with the
// Service's callers, and distilled logs. The callers search lists pods
// only in the namespaces the sentinel watches. A test pins the parity
// (TestEnrich_MatchesTheCLIBundle), so the two cannot drift again.
//
// Storms bundle their ancestor the same way when it can explain the
// failure: a workload ancestor gets the workload bundle, a NotReady,
// pressured or cordoned Node the node bundle, and an object with a
// blast radius that radius. A Ready Node, a Namespace or a key naming
// no object explains nothing, so the storm carries the bundles of its
// representative incidents' workloads instead, sharing the cap (#939).
// The live graph serves only Node and object neighborhoods; it never
// stands in for a workload bundle.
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
// the section order is fixed (spec, delta, events, edges, radius,
// logs), and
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
		// A Node is enriched as the object it is (issue #376): the
		// node_notready family is the one critical signal class whose
		// inject used to arrive bare with --storm off, and with it on
		// carried only the radius.
		e.nodeIncident(ctx, sig.Name, b)
		return e.finish(b, "Node/"+sig.Name)
	}
	ref := emit.WorkloadRef{Kind: sig.KindOfObject, Namespace: sig.Namespace, Name: sig.Name}
	if workloadTargetKinds[sig.KindOfObject] {
		e.workloadIncident(ctx, ref, sig.ControllerRef, b)
		return e.finish(b, what)
	}
	if e.objectRadius(ctx, ref, b, true) {
		return e.finish(b, what)
	}
	// Nothing to build: this kind is not a workload, names none, and
	// is not in the live graph. Sending the resolver's complaint
	// instead would spend the inject's enrichment budget saying so on
	// every such signal forever — a fact about the enricher, not about
	// the incident (issue #366).
	return e.skipped(what, "no workload behind a "+sig.KindOfObject)
}

// workloadTargetKinds are the incident object kinds enrichment can
// resolve to a workload and bundle: the seven workload kinds, plus
// Service — which is not a workload but names one through its
// selector, and endpoints_empty is the signal that needs it (#366).
var workloadTargetKinds = map[string]bool{
	"Pod":         true,
	"Deployment":  true,
	"ReplicaSet":  true,
	"StatefulSet": true,
	"DaemonSet":   true,
	"Job":         true,
	"CronJob":     true,
	"Service":     true,
}

// Storm enriches a storm's session with the bundle of what it grouped
// under, when that ancestor can explain the failure: a workload
// ancestor (the ReplicaSet whose pods all failed, the Deployment) gets
// the full bundle of its top workload, a Node that is NotReady, under
// pressure or cordoned the Node bundle, and an object with a blast
// radius (a ConfigMap, a PVC) that radius. A Ready Node, a Namespace,
// and a key that names no object (the cluster, a registry host) explain
// nothing — the members only happened together, or ran side by side —
// so the storm instead carries the bundles of the workloads its
// representative incidents belong to (#939). The head keeps the storm's
// ancestor and counts. Storms only exist when the graph feed runs.
func (e *enricher) Storm(ctx context.Context, info engine.StormInfo) string {
	if e.snapshot == nil {
		return ""
	}
	ctx, cancel := context.WithTimeout(ctx, e.timeout)
	defer cancel()
	a := info.Ancestor
	b := newEnrichBundle(e.cap)
	b.head = emit.Finding{
		Kind: "bundle.target", Severity: emit.SeverityInfo,
		Namespace: a.Namespace, KindOfObject: a.Kind, Name: a.Name,
	}
	what := "storm " + a.Display()
	ref := emit.WorkloadRef{Kind: a.Kind, Namespace: a.Namespace, Name: a.Name}
	stormFields := []emit.Field{
		{Key: "ancestor", Value: a.Display()},
		{Key: "affected", Value: strconv.Itoa(info.AffectedCount)},
		{Key: "affected_namespaces", Value: strconv.Itoa(info.NamespaceCount)},
	}
	switch {
	case workloadTargetKinds[a.Kind]:
		e.workloadIncident(ctx, ref, "", b)
	case a.Kind == "Node":
		node, nodeErr := e.nodeByName(ctx, a.Name)
		if nodeErr == nil && nodeHealthy(node) {
			// Co-location, not a cause: say so, and bundle the members.
			b.head.Details = append(b.head.Details, emit.Field{Key: "node_ready", Value: "True"})
			if out, ok := e.memberBundles(ctx, info, b, stormFields, what); ok {
				return out
			}
			b.head.Details = b.head.Details[:len(b.head.Details)-1]
		}
		e.nodeIncidentWith(ctx, a.Name, node, nodeErr, b)
	default:
		radius := newEnrichBundle(e.cap)
		radius.head = b.head
		if a.Kind != "Namespace" && e.objectRadius(ctx, ref, radius, false) && radius.hasContent() {
			b = radius
			break
		}
		if out, ok := e.memberBundles(ctx, info, b, stormFields, what); ok {
			return out
		}
		b.fail(stageResolve, fmt.Errorf("storm ancestor %s explains nothing and no representative incident names a workload", a.Display()))
	}
	b.head.Details = append(b.head.Details, stormFields...)
	return e.finish(b, what)
}

// maxStormMemberBundles bounds the member bundles one storm inject
// carries; maxStormMemberTries the representatives resolved to find
// them (two pods of one Deployment are one bundle).
const (
	maxStormMemberBundles = 3
	maxStormMemberTries   = 6
)

// memberBundles renders the storm head followed by the bundles of the
// distinct top workloads of the storm's representative incidents, in
// the order they arrived, at most maxStormMemberBundles. The cap is
// shared: each bundle gets an equal part of what is left, so bytes one
// leaves unused pass to the next. ok is false when no representative
// resolves to a workload; the caller falls back.
func (e *enricher) memberBundles(ctx context.Context, info engine.StormInfo, head *enrichBundle, stormFields []emit.Field, what string) (string, bool) {
	clusters := map[string]*state.Cluster{}
	type member struct {
		ref     emit.WorkloadRef
		cluster *state.Cluster
		wl      emit.WorkloadRef
	}
	var members []member
	seen := map[emit.WorkloadRef]bool{}
	for i, rep := range info.Representatives {
		if i == maxStormMemberTries || len(members) == maxStormMemberBundles || ctx.Err() != nil {
			break
		}
		if !workloadTargetKinds[rep.KindOfObject] {
			continue
		}
		ref := emit.WorkloadRef{Kind: rep.KindOfObject, Namespace: rep.Namespace, Name: rep.Name}
		c, wl, err := e.resolveWorkload(ctx, ref, "", clusters)
		if err != nil || seen[wl] {
			continue
		}
		seen[wl] = true
		members = append(members, member{ref, c, wl})
	}
	if len(members) == 0 {
		return "", false
	}
	names := make([]string, len(members))
	for i, m := range members {
		names[i] = m.wl.String()
	}
	head.head.Details = append(head.head.Details, stormFields...)
	head.head.Details = append(head.head.Details, emit.Field{Key: "members_bundled", Value: strings.Join(names, ",")})

	var sb strings.Builder
	sb.Write(head.renderHead(nil))
	left := e.cap - sb.Len()
	computed, errs, truncated := 0, 0, false
	for i, m := range members {
		sub := newEnrichBundle(max(left/(len(members)-i), 0))
		e.buildWorkload(ctx, m.cluster, m.ref, m.wl, sub)
		out, cut := sub.render()
		sb.WriteString(out)
		left -= len(out)
		computed += sub.computed
		errs += len(sub.errs)
		truncated = truncated || cut
		e.recordStageErrs(sub)
	}
	out := sb.String()
	e.record(what, out, computed, errs, truncated)
	return out, true
}

// nodeHealthy reports whether a Node explains nothing about the pods
// on it: Ready, no pressure condition, schedulable.
func nodeHealthy(n *corev1.Node) bool {
	if n.Spec.Unschedulable {
		return false
	}
	ready := false
	for _, c := range n.Status.Conditions {
		switch c.Type {
		case corev1.NodeReady:
			ready = c.Status == corev1.ConditionTrue
		case corev1.NodeMemoryPressure, corev1.NodeDiskPressure, corev1.NodePIDPressure, corev1.NodeNetworkUnavailable:
			if c.Status == corev1.ConditionTrue {
				return false
			}
		}
	}
	return ready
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
	e.recordStageErrs(b)
	e.record(what, out, b.computed, len(b.errs), truncated)
	return out
}

// recordStageErrs counts one bundle's stage failures.
func (e *enricher) recordStageErrs(b *enrichBundle) {
	if e.metrics == nil {
		return
	}
	for _, se := range b.errs {
		e.metrics.enrichmentFailures.WithLabelValues(se.stage).Inc()
	}
}

// record records one enrichment's outcome, size and truncation, and
// logs one line.
func (e *enricher) record(what, out string, computed, errs int, truncated bool) {
	outcome := "ok"
	if errs > 0 {
		outcome = "partial"
	}
	if computed == 0 {
		outcome = "failed"
	}
	if e.metrics != nil {
		e.metrics.enrichments.WithLabelValues(outcome).Inc()
		e.metrics.enrichmentBytes.Observe(float64(len(out)))
		if truncated {
			e.metrics.enrichmentTruncated.Inc()
		}
	}
	log.Printf("enrich %s: %dB (outcome=%s, sections=%d, truncated=%v, errors=%d)",
		what, len(out), outcome, computed, truncated, errs)
}

// objectRadius bundles an object that is not a workload (a PVC, a
// storm's Namespace or ConfigMap) as its blast radius from the live
// graph, the one section about it enrichment can build. For an
// incident (asTarget) it also writes the head and trailers naming the
// closest real read for the sections that are absent, not broken
// (#366); a storm keeps its own head and ships the radius alone. False,
// touching nothing, when there is no live graph or the object is not
// in it.
func (e *enricher) objectRadius(ctx context.Context, ref emit.WorkloadRef, b *enrichBundle, asTarget bool) bool {
	if e.snapshot == nil {
		return false
	}
	snap, err := e.snapshot()
	if err != nil {
		return false
	}
	kind, ok := stormObjectKinds[ref.Kind]
	if !ok {
		return false
	}
	id, ok := snap.Lookup(kind, ref.Namespace, ref.Name)
	if !ok {
		return false
	}
	cmd := nonWorkloadCmd(ref)
	if asTarget {
		b.setTarget(ref, len(snap.PodsUnder(id)))
		b.skip(enrichSectionSpec, cmd)
		b.skip(enrichSectionDelta, cmd)
		b.skip(enrichSectionEvents, cmd)
		b.skip(enrichSectionEdges, cmd)
	}
	b.stage(ctx, enrichSectionRadius, cmd, func() ([]emit.Finding, error) {
		return bundle.RadiusFindings(snap, id, enrichRadiusDepth), nil
	})
	return true
}

// workloadIncident is `lookout bundle` in-process: one namespace-scoped
// state.LoadCluster pass (the CLI's own List pass), resolution of the
// incident's object to its top workload, then bundle.Build — the same
// composition, defaults and folds the CLI emits — cut to the enrichment
// budget at section boundaries by render. An inject and `lookout bundle`
// on the same target carry the same sections.
func (e *enricher) workloadIncident(ctx context.Context, ref emit.WorkloadRef, controllerRef string, b *enrichBundle) {
	cluster, wl, err := e.resolveWorkload(ctx, ref, controllerRef, nil)
	if err != nil {
		b.fail(stageResolve, err)
		return
	}
	e.buildWorkload(ctx, cluster, ref, wl, b)
}

// resolveWorkload runs the namespace's List pass — once per namespace
// when clusters caches them — and resolves ref to its top workload.
func (e *enricher) resolveWorkload(ctx context.Context, ref emit.WorkloadRef, controllerRef string, clusters map[string]*state.Cluster) (*state.Cluster, emit.WorkloadRef, error) {
	if err := ctx.Err(); err != nil {
		return nil, emit.WorkloadRef{}, err
	}
	c := clusters[ref.Namespace]
	if c == nil {
		loadOpts := []state.LoadOption{state.Tolerate(), state.Lists(e.lists)}
		if e.listsPreflight {
			loadOpts = append(loadOpts, state.Preflight())
		}
		var err error
		if c, err = state.LoadCluster(ctx, e.client, ref.Namespace, loadOpts...); err != nil {
			return nil, emit.WorkloadRef{}, err
		}
		if clusters != nil {
			clusters[ref.Namespace] = c
		}
	}
	wl, err := bundle.ResolveIncidentTarget(c, ref, controllerRef)
	if err != nil {
		return nil, emit.WorkloadRef{}, err
	}
	return c, wl, nil
}

// buildWorkload runs bundle.Build for wl, resolved from ref in cluster,
// into b.
func (e *enricher) buildWorkload(ctx context.Context, cluster *state.Cluster, ref, wl emit.WorkloadRef, b *enrichBundle) {
	opts := bundle.BuildOptions{
		Entry:         ref,
		ListNamespace: ref.Namespace,
		Depth:         enrichRadiusDepth,
		Logs:          e.logGetter,
		LogTail:       e.logLines,
		MaxTemplates:  enrichMaxTemplates,
		// Half the budget for the log fetches: a hung stream costs the
		// logs section (an enrichment_error trailer), never the rest.
		LogTimeout:       e.timeout / 2,
		CallerNamespaces: e.podNamespaces,
		Now:              e.now(),
	}
	if wl != ref {
		opts.ResolvedFrom = ref.String()
	}
	built, err := bundle.Build(ctx, e.client, cluster, wl, opts)
	if err != nil {
		b.setTarget(wl, 0)
		b.fail(stageResolve, err)
		return
	}
	// The head as the CLI writes it, less sections=: render lists the
	// sections that actually shipped under the cap.
	b.head = built.Head
	b.head.Details = slices.DeleteFunc(slices.Clone(built.Head.Details), func(f emit.Field) bool { return f.Key == "sections" })
	for _, sec := range built.Sections {
		fs, err := sec.Findings, sec.Err
		b.stage(ctx, sec.Name, sectionCmd(sec.Name, wl), func() ([]emit.Finding, error) { return fs, err })
	}
}

// sectionCmd is the follow-up command that reproduces one section.
func sectionCmd(name string, wl emit.WorkloadRef) string {
	switch name {
	case enrichSectionSpec:
		return specCmd(wl)
	case enrichSectionDelta:
		return deltaCmd(wl)
	case enrichSectionEvents:
		return eventsCmd(wl)
	case enrichSectionEdges:
		return edgesCmd(wl)
	case enrichSectionLogs:
		return logsCmd(wl)
	}
	return radiusCmd(wl)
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
func (e *enricher) nodeIncident(ctx context.Context, name string, b *enrichBundle) {
	node, nodeErr := e.nodeByName(ctx, name)
	e.nodeIncidentWith(ctx, name, node, nodeErr, b)
}

// nodeIncidentWith is nodeIncident with the Node already read.
func (e *enricher) nodeIncidentWith(ctx context.Context, name string, node *corev1.Node, nodeErr error, b *enrichBundle) {
	ref := emit.WorkloadRef{Kind: "Node", Name: name}
	snap, id, pods, podErr := e.nodeTopology(ctx, name, node)
	if nodeErr != nil && podErr != nil {
		b.fail(stageResolve, nodeErr)
		return
	}
	// The bundle.target head, with `node=` where a workload bundle has
	// `workload=`: a Node has no Kind/namespace/name workload form, and
	// `workload=Node//x` would read as a flag value no command accepts.
	b.setTarget(ref, len(pods))
	b.head.Details[0] = emit.Field{Key: "node", Value: name}

	nodeCmd := nonWorkloadCmd(ref)
	b.stage(ctx, enrichSectionSpec, "lookout triage spec Node/"+name, func() ([]emit.Finding, error) {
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

// podByName reads one pod: informer cache first, API GET fallback.
func (e *enricher) podByName(ctx context.Context, namespace, name string) (*corev1.Pod, error) {
	if e.livePod != nil {
		if p, err := e.livePod(namespace, name); err == nil {
			return p, nil
		}
	}
	return e.client.CoreV1().Pods(namespace).Get(ctx, name, metav1.GetOptions{})
}

// nonWorkloadCmd names the closest real read for a target that is not
// a workload, so the sections enrichment cannot build still point at
// an invocation the agent can actually run (§7.6: overflow keys are
// real commands).
func nonWorkloadCmd(wl emit.WorkloadRef) string {
	return ancestorRadiusCmd(engine.Ancestor{Kind: wl.Kind, Namespace: wl.Namespace, Name: wl.Name})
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

// hasContent reports whether any section computed a line.
func (b *enrichBundle) hasContent() bool {
	for _, s := range b.secs {
		if len(s.body) > 0 {
			return true
		}
	}
	return false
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
