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

package bundle

import (
	"context"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/client-go/kubernetes"

	"github.com/go-steer/k8s-lookout/pkg/checks"
	"github.com/go-steer/k8s-lookout/pkg/checks/delta"
	"github.com/go-steer/k8s-lookout/pkg/checks/logs"
	"github.com/go-steer/k8s-lookout/pkg/checks/state"
	"github.com/go-steer/k8s-lookout/pkg/emit"
)

// BuildOptions are one bundle build's knobs. The CLI fills them from
// its flags; the sentinel's enrichment fills them from its own, so an
// incident's inject and `lookout bundle` on the same target carry the
// same sections built by the same code.
type BuildOptions struct {
	// Entry is the object the caller named, before resolution to a
	// workload (a Pod, or the Service an endpoints_empty incident is
	// about). A Service entry adds its own spec (#900) and is where
	// the callers search starts. Zero means the target itself.
	Entry emit.WorkloadRef
	// ResolvedFrom is the head's resolved_from= note ("" for none).
	ResolvedFrom string
	// ListNamespace is the namespace the List pass read
	// (metav1.NamespaceAll for all), for the host-port read.
	ListNamespace string
	// Since bounds events, logs and the scale-writer window (0 = each
	// section's own default).
	Since time.Duration
	// Depth is the radius traversal depth.
	Depth int
	// Logs streams one container's logs; nil means the client's
	// GetLogs subresource.
	Logs logs.PodLogGetter
	// LogTail caps each container stream's lines (0 = the distiller's
	// default); MaxTemplates caps the distilled templates.
	LogTail      int
	MaxTemplates int
	// LogTimeout bounds the log fetches (0 = the build's own context),
	// so a hung stream costs the logs section, not the whole bundle.
	LogTimeout time.Duration
	// CertWarn is the edges section's certificate warning horizon.
	CertWarn time.Duration
	// Verbose keeps every finding: no spec diet, no Normal-event or
	// healthy-neighbor folding (#885).
	Verbose bool
	// CallerPods lists the pods searched for references to the
	// target's Services (callers.go). Nil means one pod List across
	// CallerNamespaces.
	CallerPods func(ctx context.Context) ([]corev1.Pod, error)
	// CallerNamespaces bounds that List (empty = all namespaces).
	CallerNamespaces []string
	// Now is the build clock.
	Now time.Time
}

// Section is one bundle section's findings, in emission order. Names
// are the section= values: spec, delta, events, edges, radius, logs.
type Section struct {
	Name     string
	Findings []emit.Finding
	// Err is why the section could not be built (only the logs section
	// can fail alone today); Findings is then empty. The CLI exits on
	// it, the sentinel's enrichment ships the other sections and an
	// enrichment_error trailer for this one.
	Err error
}

// Built is a bundle ready to emit: the bundle.target head, then the
// sections in order. Scanned counts the matched events and distilled
// log lines (the caller adds its List pass).
type Built struct {
	Head     emit.Finding
	Sections []Section
	Scanned  int
}

// Sections lists the section names in emission order.
func Sections() []string {
	return []string{sectionSpec, sectionDelta, sectionEvents, sectionEdges, sectionRadius, sectionLogs}
}

// Build composes the bundle for wl, already resolved in cluster. It is
// the whole `lookout bundle` composition after the List pass and target
// resolution: the CLI emits what it returns, and the sentinel's
// enrichment cuts it to its byte budget.
func Build(ctx context.Context, client kubernetes.Interface, cluster *state.Cluster, wl emit.WorkloadRef, opts BuildOptions) (*Built, error) {
	now := opts.Now
	id, err := cluster.WorkloadNode(wl)
	if err != nil {
		return nil, err
	}
	pods, err := cluster.WorkloadPods(wl)
	if err != nil {
		return nil, err
	}
	// One cluster-wide pod List at most, shared by the host-port check
	// and the caller search, and only when one of them needs it.
	var (
		podsOnce sync.Once
		allPods  []corev1.Pod
		allErr   error
	)
	clusterPods := func(ctx context.Context) ([]corev1.Pod, error) {
		podsOnce.Do(func() { allPods, allErr = listPods(ctx, client, nil) })
		return allPods, allErr
	}

	// Fetch bounded workload events up front so any RBAC refusal on core/v1
	// events is recorded on the bundle.target head alongside LoadCluster gaps.
	var podEvents, scaleEvents []corev1.Event
	eventFs, eventCount, eventErr := bundleEvents(ctx, client, cluster.Snapshot(), id, wl, opts.Since, now, !opts.Verbose, &podEvents, &scaleEvents)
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
	// Who calls the target: pods anywhere whose environment names one
	// of its Services (callers.go).
	callerFs, callerErr := serviceCallers(ctx, client, cluster, wl, pods, opts, clusterPods)
	// What the target calls: Services its environment names (callees.go).
	calleeFs, calleeErr := serviceCallees(ctx, client, cluster, wl, pods, opts.CallerNamespaces)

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
			{Key: "sections", Value: strings.Join(Sections(), ",")},
		},
	}
	if opts.ResolvedFrom != "" {
		head.Details = append(head.Details, emit.Field{Key: "resolved_from", Value: opts.ResolvedFrom})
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
	note, refused = addReadGap(note, refused, skippedCallers, callerErr)
	note, refused = addReadGap(note, refused, skippedCallees, calleeErr)
	if note != "" {
		head.Details = append(head.Details, emit.Field{Key: "skipped", Value: note})
	}
	if len(refused) > 0 {
		head.Message = "partial bundle, the sections that need these reads are incomplete: " + strings.Join(refused, " | ")
	}
	built := &Built{Head: head}

	// The logs are distilled before the spec is rendered, though they
	// are emitted last: an API refusal in them is what makes the
	// grants of an implicit default ServiceAccount worth showing in
	// the spec (#901).
	getter := opts.Logs
	if getter == nil {
		getter = logs.ClientGetter(client)
	}
	var targets []logs.Target
	for _, p := range pods {
		targets = append(targets, logs.PodTargets(p)...)
	}
	logCtx := ctx
	if opts.LogTimeout > 0 {
		var cancel context.CancelFunc
		logCtx, cancel = context.WithTimeout(ctx, opts.LogTimeout)
		defer cancel()
	}
	lines, logFs, logErr := logs.Distill(logCtx, getter, targets, logs.DistillOptions{
		Since:        opts.Since,
		Tail:         opts.LogTail,
		MaxTemplates: opts.MaxTemplates,
	})
	if logErr != nil {
		logFs = nil
	}

	// spec: the sanitized target object, straight from the List pass,
	// then the Service it was resolved from, when it was (#900).
	var specFs []emit.Finding
	if obj := cluster.WorkloadObject(wl); obj != nil {
		render := checks.CompactSpecFindings
		if opts.Verbose {
			render = checks.SpecFindingsAt
		}
		if specFs, err = render(now, wl.Kind, wl.Namespace, wl.Name, obj); err != nil {
			return nil, err
		}
		specFs = withServiceAccountGrants(specFs, wl, obj, cluster, refusedServiceAccounts(logFs))
		specFs = withLiveResources(specFs, obj, pods, limitRanges)
		specFs = withEnvShadows(specFs, wl, obj, cluster)
		if specFs, err = withConfigData(ctx, client, specFs, wl, obj, cluster, now); err != nil {
			return nil, err
		}
		if !opts.Verbose {
			specFs = dietSpec(specFs)
		}
	}
	svcFs, err := entryServiceSpec(cluster, opts.Entry)
	if err != nil {
		return nil, err
	}
	built.add(sectionSpec, append(specFs, svcFs...))

	// delta: abnormal state of the target's own objects, judged with
	// the pod Events the events section listed (readiness flapping, a
	// young pod a Warning event explains), then the rollout history a
	// rollback would walk back through (#881).
	deltaObjs := deltaObjectsFor(cluster.WorkloadObject(wl), pods)
	deltaObjs.Events = podEvents
	deltaObjs.PlacementNodes = NodesOf(cluster.Objects())
	deltaObjs.PlacementHostPorts = hostPortsOf(ctx, cluster, opts.ListNamespace, clusterPods)
	deltaObjs.LimitRanges = limitRanges
	deltaFs := delta.ScanObjects(now, delta.Config{}, deltaObjs)
	deltaFs = append(deltaFs, scaleWriterFindings(wl, cluster.WorkloadObject(wl), currentReplicaSet(wl, cluster.Objects()),
		hpas, scaleEvents, opts.Since, now)...)
	built.add(sectionDelta, append(deltaFs, revisionFindings(wl, cluster.Objects(), now)...))
	// The target's ownership subtree (its ReplicaSets): by default
	// neither listed as neighbors nor their routine events (#911).
	own := ownedObjects(cluster.Snapshot(), id)

	// events: bounded timeline of Kubernetes Events across the workload
	// and its owned pods/controllers (§5).
	if !opts.Verbose {
		eventFs = dietEvents(eventFs, deltaFs, own)
	}
	built.add(sectionEvents, eventFs)

	// edges: dependency-edge validity, same Cluster, same graph.
	edgeFs, err := cluster.EdgeFindings(wl, opts.CertWarn, now)
	if err != nil {
		return nil, err
	}
	built.add(sectionEdges, edgeFs)

	// radius: the blast-radius neighborhood (§6.4), with how the
	// target reaches each ConfigMap/Secret (and the imagePullSecrets
	// the graph does not edge, #881); by default the neighbors judged
	// healthy fold into one summary line (#885). The callers come
	// last and never fold: they are what an outage of the target
	// breaks next.
	refs, err := cluster.DependencyRefs(wl)
	if err != nil {
		return nil, err
	}
	radiusFs := withDependencyRelations(radiusFindings(cluster.Snapshot(), id, opts.Depth), cluster.Snapshot(), refs)
	objIdx := objectIndex(cluster.Objects())
	addClaims(objIdx, claims)
	radiusFs = withDeletions(withClaims(radiusFs, objIdx, claimErr == nil), objIdx, now)
	if !opts.Verbose {
		flagged := map[objKey]bool{}
		for _, fs := range [][]emit.Finding{deltaFs, edgeFs} {
			for _, f := range fs {
				flagged[findingKey(f)] = true
			}
		}
		radiusFs = dietRadius(radiusFs, own, flagged, objIdx)
		radiusFs = foldHealthyNeighbors(radiusFs, wl, objIdx, flagged)
	}
	built.add(sectionRadius, slices.Concat(radiusFs, calleeFs, callerFs))

	// logs: the pods' streams, distilled above.
	built.Sections = append(built.Sections, Section{Name: sectionLogs, Findings: logFs, Err: logErr})

	built.Scanned = eventCount + lines
	return built, nil
}

func (b *Built) add(name string, fs []emit.Finding) {
	b.Sections = append(b.Sections, Section{Name: name, Findings: fs})
}
