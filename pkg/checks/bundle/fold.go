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

// The radius section's dependency relations (#881) and its healthy-
// neighbor fold (#885).
//
// Two facts about the eval that motivated this file: more than a
// quarter of a typical bundle was radius.neighbor lines naming
// neighbors nothing was wrong with, and the one neighbor a diagnosis
// hinged on — the Secret a workload pulls its image with — was not in
// the radius at all, because the topology graph does not edge an
// imagePullSecret (see state.Cluster.DependencyRefs for why).

import (
	"fmt"
	"slices"
	"strconv"
	"strings"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	discoveryv1 "k8s.io/api/discovery/v1"

	"github.com/go-steer/k8s-lookout/pkg/checks/state"
	"github.com/go-steer/k8s-lookout/pkg/emit"
	"github.com/go-steer/k8s-lookout/pkg/graph"
)

// KindRadiusHealthy is the one-line summary of the neighbors the
// bundle judged healthy and therefore did not list (#885).
const KindRadiusHealthy = "radius.healthy"

// objKey identifies one object across sections: kind/namespace/name.
type objKey struct{ kind, namespace, name string }

func findingKey(f emit.Finding) objKey {
	return objKey{f.KindOfObject, f.Namespace, f.Name}
}

// withDependencyRelations adds the HOW to the radius section's
// ConfigMap and Secret neighbors — via=env|envFrom|volume|
// imagePullSecret, comma-joined when the pods reach one object more
// than one way — and appends the imagePullSecrets the graph has no
// edge for as downstream hop-1 neighbors of their own. The relations
// come from Cluster.DependencyRefs, the reference walk `state edges`
// validates, not from a second derivation here.
//
// An imagePullSecret neighbor is judged like any other: unobserved in
// a kind the snapshot watches is radius.missing (the edges section
// says the same thing as edge.missing_ref), unobserved in an unread
// kind is observed=unknown.
func withDependencyRelations(fs []emit.Finding, snap *graph.Snapshot, refs []state.DependencyRef) []emit.Finding {
	if len(refs) == 0 {
		return fs
	}
	vias := map[objKey][]string{}
	sas := map[objKey]string{}
	kinds := map[objKey]graph.NodeKind{}
	var order []objKey
	for _, r := range refs {
		k := objKey{r.Kind.String(), r.Namespace, r.Name}
		if _, ok := vias[k]; !ok {
			order = append(order, k)
			kinds[k] = r.Kind
		}
		if !slices.Contains(vias[k], r.Via) {
			vias[k] = append(vias[k], r.Via)
		}
		if r.ServiceAccount != "" && sas[k] == "" {
			sas[k] = r.ServiceAccount
		}
	}
	present := map[objKey]bool{}
	for i := range fs {
		k := findingKey(fs[i])
		present[k] = true
		if v, ok := vias[k]; ok {
			fs[i].Details = append(fs[i].Details, emit.Field{Key: "via", Value: strings.Join(v, ",")})
			if sa := sas[k]; sa != "" {
				fs[i].Details = append(fs[i].Details, emit.Field{Key: "service_account", Value: sa})
			}
		}
	}
	for _, k := range order {
		if present[k] {
			continue
		}
		f := emit.Finding{
			Kind:         KindRadiusNeighbor,
			Severity:     emit.SeverityInfo,
			Namespace:    k.namespace,
			KindOfObject: k.kind,
			Name:         k.name,
			Details: []emit.Field{
				{Key: "relation", Value: "downstream"},
				{Key: "hop", Value: "1"},
				{Key: "via", Value: strings.Join(vias[k], ",")},
			},
		}
		if sa := sas[k]; sa != "" {
			f.Details = append(f.Details, emit.Field{Key: "service_account", Value: sa})
		}
		// Looked up as its own kind: a Job with no live pods reaches
		// its envFrom ConfigMap only through this walk, and looking
		// that up as a Secret reported an existing ConfigMap missing
		// (#911).
		observed := false
		if id, ok := snap.Lookup(kinds[k], k.namespace, k.name); ok {
			if ref, ok := snap.Resolve(id); ok {
				observed = ref.Observed
			}
		}
		if !observed {
			if snap.Watches(kinds[k]) {
				f.Kind = KindRadiusMissing
				f.Severity = emit.SeverityWarning
				f.Reason = "ReferencedNotFound"
				f.Message = "referenced by the neighborhood but not observed on the API server"
			} else {
				f.Details = append(f.Details, emit.Field{Key: "observed", Value: "unknown"})
			}
		}
		fs = append(fs, f)
	}
	return fs
}

// foldHealthyNeighbors keeps every radius line that could matter to a
// diagnosis and replaces the rest with one radius.healthy summary
// (#885). The bias is deliberate and one-way: a neighbor is folded
// only when the bundle can positively say it is healthy, and anything
// it cannot judge stays listed — a wrongly listed healthy neighbor
// costs one line, a wrongly folded sick one costs the diagnosis.
//
// Listed, always: radius.missing; a neighbor of a kind the List pass
// could not read (observed=unknown); a neighbor that is the subject of
// a delta or edges finding in this same bundle (a ConfigMap missing a
// key, a Service with no ready endpoints); every kind healthyObject
// has no rule for. Folded: a neighbor whose object healthyObject
// judges healthy.
//
// The summary's subject is the target; neighbors= counts the folded
// lines and kinds= breaks them down by kind.
func foldHealthyNeighbors(fs []emit.Finding, wl emit.WorkloadRef, objects map[objKey]any, flagged map[objKey]bool) []emit.Finding {
	var kept []emit.Finding
	byKind := map[string]int{}
	folded := 0
	for _, f := range fs {
		if f.Kind != KindRadiusNeighbor || flagged[findingKey(f)] || detail(f, "observed") != "" {
			kept = append(kept, f)
			continue
		}
		obj, ok := objects[findingKey(f)]
		if !ok || !healthyObject(obj) {
			kept = append(kept, f)
			continue
		}
		byKind[f.KindOfObject]++
		folded++
	}
	if folded == 0 {
		return kept
	}
	kinds := make([]string, 0, len(byKind))
	for k := range byKind {
		kinds = append(kinds, k)
	}
	slices.Sort(kinds)
	parts := make([]string, 0, len(kinds))
	for _, k := range kinds {
		parts = append(parts, k+":"+strconv.Itoa(byKind[k]))
	}
	return append(kept, emit.Finding{
		Kind:         KindRadiusHealthy,
		Severity:     emit.SeverityInfo,
		Namespace:    wl.Namespace,
		KindOfObject: wl.Kind,
		Name:         wl.Name,
		Details: []emit.Field{
			{Key: "neighbors", Value: strconv.Itoa(folded)},
			{Key: "kinds", Value: strings.Join(parts, ",")},
		},
	})
}

// KindEventNormalSummary is one object's folded Normal events (#885).
const KindEventNormalSummary = "event.normal_summary"

// rolloutNormalReasons are the Normal event reasons the events section
// keeps one line each when it folds the rest. A Normal event is the
// cluster doing what it was told; these are the ones where what it was
// told is the diagnosis, so the message matters:
//
//   - ScalingReplicaSet — each step of a rollout, with the ReplicaSets
//     and counts: the timeline of a bad rollout and of a rollback.
//   - Killing — a container stopped by the kubelet; a liveness-probe
//     restart is a Normal Killing whose message says so.
//   - DeploymentRollback, DeploymentPaused, DeploymentResumed — someone
//     acted on the rollout.
//   - Preempted, TaintManagerEviction — the pod was removed by the
//     scheduler or for a node taint, not by its own failure.
//   - TriggeredScaleUp, NotTriggerScaleUp — the cluster autoscaler's
//     answer to a Pending pod; NotTriggerScaleUp carries the reason no
//     node group could fit it.
//
// Everything else (Scheduled, Pulling, Pulled, Created, Started,
// SuccessfulCreate, …) is the routine lifecycle and folds into the
// object's event.normal_summary, by reason name and count.
var rolloutNormalReasons = map[string]bool{
	"ScalingReplicaSet":    true,
	"Killing":              true,
	"DeploymentRollback":   true,
	"DeploymentPaused":     true,
	"DeploymentResumed":    true,
	"Preempted":            true,
	"TaintManagerEviction": true,
	"TriggeredScaleUp":     true,
	"NotTriggerScaleUp":    true,
}

// foldNormalEvents merges each object's Normal event families — all
// but rolloutNormalReasons — into one entry carrying the summed count,
// the sorted reasons, and the earliest first_seen / latest last_seen.
// Warnings and the kept reasons pass through unchanged. It runs before
// the section's maxBundleEvents bound, so the fold frees room for
// entries the bound would otherwise have dropped.
func foldNormalEvents(list []*eventGroup) []*eventGroup {
	type key struct{ kind, namespace, name string }
	merged := map[key]*eventGroup{}
	reasons := map[key]map[string]bool{}
	out := make([]*eventGroup, 0, len(list))
	for _, g := range list {
		if g.warning || rolloutNormalReasons[g.reason] {
			out = append(out, g)
			continue
		}
		k := key{g.objKind, g.namespace, g.name}
		m, ok := merged[k]
		if !ok {
			m = &eventGroup{
				namespace: g.namespace,
				objKind:   g.objKind,
				name:      g.name,
				firstSeen: g.firstSeen,
				lastSeen:  g.lastSeen,
				messages:  map[string]bool{},
			}
			merged[k] = m
			reasons[k] = map[string]bool{}
			out = append(out, m)
		}
		m.count += g.count
		reasons[k][g.reason] = true
		if m.firstSeen.IsZero() || (!g.firstSeen.IsZero() && g.firstSeen.Before(m.firstSeen)) {
			m.firstSeen = g.firstSeen
		}
		if g.lastSeen.After(m.lastSeen) {
			m.lastSeen = g.lastSeen
		}
	}
	for k, m := range merged {
		for r := range reasons[k] {
			m.reasons = append(m.reasons, r)
		}
		slices.Sort(m.reasons)
		// The reason doubles as the bound's tiebreak sort key.
		m.reason = strings.Join(m.reasons, ",")
	}
	return out
}

func detail(f emit.Finding, key string) string {
	for _, d := range f.Details {
		if d.Key == key {
			return d.Value
		}
	}
	return ""
}

// objectIndex keys the List pass's objects for neighbor judgement.
func objectIndex(objs []any) map[objKey]any {
	out := make(map[objKey]any, len(objs))
	for _, o := range objs {
		var k objKey
		switch t := o.(type) {
		case *corev1.Pod:
			k = objKey{"Pod", t.Namespace, t.Name}
		case *corev1.Node:
			k = objKey{"Node", "", t.Name}
		case *corev1.Service:
			k = objKey{"Service", t.Namespace, t.Name}
		case *corev1.ConfigMap:
			k = objKey{"ConfigMap", t.Namespace, t.Name}
		case *corev1.Secret:
			k = objKey{"Secret", t.Namespace, t.Name}
		case *corev1.PersistentVolumeClaim:
			k = objKey{"PersistentVolumeClaim", t.Namespace, t.Name}
		case *discoveryv1.EndpointSlice:
			k = objKey{"EndpointSlice", t.Namespace, t.Name}
		case *appsv1.Deployment:
			k = objKey{"Deployment", t.Namespace, t.Name}
		case *appsv1.ReplicaSet:
			k = objKey{"ReplicaSet", t.Namespace, t.Name}
		case *appsv1.StatefulSet:
			k = objKey{"StatefulSet", t.Namespace, t.Name}
		case *appsv1.DaemonSet:
			k = objKey{"DaemonSet", t.Namespace, t.Name}
		case *batchv1.Job:
			k = objKey{"Job", t.Namespace, t.Name}
		default:
			continue
		}
		out[k] = o
	}
	return out
}

// healthyObject is the conservative per-kind health rule behind the
// radius fold. Each rule asks only what the object's own status can
// answer; a kind without a rule (Ingress, NetworkPolicy, CronJob, the
// derived Zone, anything new) is never healthy here, so it is listed.
//
//   - ConfigMap, Secret, Service: existence. Their failure modes —
//     a missing key, a selector matching nothing, no ready endpoints —
//     are what the edges section reports, and a neighbor it reports is
//     flagged and listed before this rule is asked.
//   - EndpointSlice: at least one endpoint, and every endpoint ready.
//   - PersistentVolumeClaim: Bound.
//   - Node: Ready, schedulable, and no pressure or network condition.
//   - Pod: Succeeded, or Running with Ready=True and every container
//     ready.
//   - ReplicaSet, Deployment, StatefulSet, DaemonSet: the controller
//     has observed its latest spec and every desired replica is ready
//     (and, where the status says so, updated and available).
//   - Job: completed, or running with no failed pod.
//
// An object being deleted is never healthy here, whatever its status:
// a claim Bound while its deletion waits on kubernetes.io/pvc-
// protection is the neighbor a stuck replacement pod hinges on
// (deletion.go, #908).
func healthyObject(obj any) bool {
	if deleting(obj) {
		return false
	}
	switch o := obj.(type) {
	case *corev1.ConfigMap, *corev1.Secret, *corev1.Service:
		return true
	case *discoveryv1.EndpointSlice:
		if len(o.Endpoints) == 0 {
			return false
		}
		for _, ep := range o.Endpoints {
			// Per the EndpointSlice API, a nil ready condition is
			// to be read as ready.
			if ep.Conditions.Ready != nil && !*ep.Conditions.Ready {
				return false
			}
		}
		return true
	case *corev1.PersistentVolumeClaim:
		return o.Status.Phase == corev1.ClaimBound
	case *corev1.Node:
		if o.Spec.Unschedulable {
			return false
		}
		ready := false
		for _, c := range o.Status.Conditions {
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
	case *corev1.Pod:
		switch o.Status.Phase {
		case corev1.PodSucceeded:
			return true
		case corev1.PodRunning:
		default:
			return false
		}
		ready := false
		for _, c := range o.Status.Conditions {
			if c.Type == corev1.PodReady {
				ready = c.Status == corev1.ConditionTrue
			}
		}
		if !ready || len(o.Status.ContainerStatuses) == 0 {
			return false
		}
		for _, cs := range o.Status.ContainerStatuses {
			if !cs.Ready {
				return false
			}
		}
		return true
	case *appsv1.ReplicaSet:
		want := replicasOf(o.Spec.Replicas)
		return o.Status.ObservedGeneration >= o.Generation &&
			o.Status.ReadyReplicas == want && o.Status.AvailableReplicas == want
	case *appsv1.Deployment:
		want := replicasOf(o.Spec.Replicas)
		return o.Status.ObservedGeneration >= o.Generation &&
			o.Status.ReadyReplicas == want && o.Status.UpdatedReplicas == want &&
			o.Status.AvailableReplicas == want && o.Status.UnavailableReplicas == 0
	case *appsv1.StatefulSet:
		want := replicasOf(o.Spec.Replicas)
		return o.Status.ObservedGeneration >= o.Generation &&
			o.Status.ReadyReplicas == want && o.Status.UpdatedReplicas == want
	case *appsv1.DaemonSet:
		want := o.Status.DesiredNumberScheduled
		return o.Status.ObservedGeneration >= o.Generation &&
			o.Status.NumberReady == want && o.Status.UpdatedNumberScheduled == want &&
			o.Status.NumberUnavailable == 0
	case *batchv1.Job:
		for _, c := range o.Status.Conditions {
			if c.Status != corev1.ConditionTrue {
				continue
			}
			switch c.Type {
			case batchv1.JobComplete:
				return true
			case batchv1.JobFailed:
				return false
			}
		}
		return o.Status.Failed == 0
	}
	return false
}

func replicasOf(p *int32) int32 {
	if p == nil {
		return 1
	}
	return *p
}

// compactAge renders a duration as kubectl renders an AGE column
// (45s, 3h20m, 12d); findings stay deterministic under a pinned clock.
func compactAge(d time.Duration) string {
	if d < 0 {
		d = 0
	}
	switch {
	case d >= 48*time.Hour:
		return fmt.Sprintf("%dd", int(d.Hours())/24)
	case d >= time.Hour:
		if m := int(d.Minutes()) % 60; m != 0 {
			return fmt.Sprintf("%dh%dm", int(d.Hours()), m)
		}
		return fmt.Sprintf("%dh", int(d.Hours()))
	case d >= time.Minute:
		if s := int(d.Seconds()) % 60; s != 0 {
			return fmt.Sprintf("%dm%ds", int(d.Minutes()), s)
		}
		return fmt.Sprintf("%dm", int(d.Minutes()))
	}
	return fmt.Sprintf("%ds", int(d.Seconds()))
}
