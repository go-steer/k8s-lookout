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

// Exported seams for the §7.6 enrichment stage: `lookout watch` runs
// the SAME bundle composition in-process before injecting an incident
// session's first message, so the pieces the CLI command wires
// together privately are exported here for the sentinel to reuse.
// Each entry point is a thin veneer over the corresponding internal
// function — no second implementation, per the composition-not-new-
// checks rule this package is built on.

import (
	"context"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes"

	"github.com/go-steer/k8s-lookout/pkg/checks/delta"
	"github.com/go-steer/k8s-lookout/pkg/checks/state"
	"github.com/go-steer/k8s-lookout/pkg/emit"
	"github.com/go-steer/k8s-lookout/pkg/graph"
)

// ResolveIncidentTarget resolves an incident's object reference to
// the workload the bundle should be about: the reference's topmost
// observed owning workload (Pod → ReplicaSet → Deployment), falling
// back to controllerRef ("Kind/name", the inject payload's
// context.controller_ref) when the object itself is already gone. A
// Service goes sideways instead of up, to the workload its selector
// picks (issue #366).
// This is exactly the --incident resolution `lookout bundle` runs;
// the sentinel calls it with the Signal's object fields (§7.6).
func ResolveIncidentTarget(cluster *state.Cluster, ref emit.WorkloadRef, controllerRef string) (emit.WorkloadRef, error) {
	return resolveIncident(cluster, seed{wl: ref, fromIncident: true, controllerRef: controllerRef})
}

// RadiusFindings renders the §6.4 blast-radius neighborhood of id as
// the bundle's radius section findings. It only reads the snapshot,
// so it serves both the CLI bundle's one-shot graph and the
// sentinel's live topology snapshot (§4.3 surface 3).
func RadiusFindings(snap *graph.Snapshot, id graph.NodeID, depth int) []emit.Finding {
	return radiusFindings(snap, id, depth)
}

// RadiusNeighbors is the traversal-and-merge core behind
// RadiusFindings, exposed for renderers that need the full relation
// detail (`triage radius`: direction + via edge kind + lateral
// anchor) rather than the bundle section's compact form. Snapshot-
// only, like RadiusFindings — it serves live and §6.6 point-in-time
// snapshots identically.
func RadiusNeighbors(snap *graph.Snapshot, id graph.NodeID, depth int) []Neighbor {
	return radiusNeighbors(snap, id, depth)
}

// DeltaObjectsFor scopes the delta derivations to one workload: its
// pods plus the workload object itself (any of the apps/batch kinds
// the bundle targets; other types contribute only the pods).
// Cluster-scoped delta classes (nodes, PDBs, quotas, system add-ons)
// belong to `triage delta` and `health`, not to a single-workload
// bundle — the same scoping rule the CLI bundle applies.
func DeltaObjectsFor(obj any, pods []*corev1.Pod) delta.Objects {
	return deltaObjectsFor(obj, pods)
}

// NodesOf picks the Nodes out of a List pass's objects
// (state.Cluster.Objects): what delta.Objects.PlacementNodes evaluates
// an Unschedulable pod's placement against (#898). Nil when the pass
// read no Nodes — refused or deselected, which the bundle head's
// skipped= already names.
func NodesOf(objs []any) []corev1.Node {
	var out []corev1.Node
	for _, o := range objs {
		if n, ok := o.(*corev1.Node); ok {
			out = append(out, *n)
		}
	}
	return out
}

// HostPortsOf indexes the host ports bound by the pods a List pass
// read from ns ("" for every namespace): what
// delta.Objects.PlacementHostPorts judges an Unschedulable pod's
// hostPorts against (#909). Nil when the pass read no pods, which the
// head's skipped= names. Read from one namespace, it may list every
// pod through client once, when that namespace's pods alone cannot
// settle an Unschedulable pod's hostPort (delta.HostPorts.WithClusterRead).
func HostPortsOf(ctx context.Context, client kubernetes.Interface, cluster *state.Cluster, ns string) *delta.HostPorts {
	for _, r := range cluster.Skipped() {
		if r.Group == "" && r.Resource == "pods" {
			return nil
		}
	}
	var pods []*corev1.Pod
	for _, o := range cluster.Objects() {
		if p, ok := o.(*corev1.Pod); ok {
			pods = append(pods, p)
		}
	}
	return delta.NewHostPorts(pods, ns).WithClusterRead(func() (*delta.HostPorts, error) {
		return delta.ClusterHostPorts(ctx, client)
	})
}

// hostPortsOf is HostPortsOf with the cluster-wide read taken from
// clusterPods, which Build shares with the caller search so the two
// cost one List.
func hostPortsOf(ctx context.Context, cluster *state.Cluster, ns string, clusterPods func(context.Context) ([]corev1.Pod, error)) *delta.HostPorts {
	for _, r := range cluster.Skipped() {
		if r.Group == "" && r.Resource == "pods" {
			return nil
		}
	}
	return delta.NewHostPorts(listedPods(cluster), ns).WithClusterRead(func() (*delta.HostPorts, error) {
		all, err := clusterPods(ctx)
		if err != nil {
			return nil, err
		}
		ptrs := make([]*corev1.Pod, len(all))
		for i := range all {
			ptrs[i] = &all[i]
		}
		return delta.NewHostPorts(ptrs, metav1.NamespaceAll), nil
	})
}

// listedPods are the pods the List pass read.
func listedPods(cluster *state.Cluster) []*corev1.Pod {
	var pods []*corev1.Pod
	for _, o := range cluster.Objects() {
		if p, ok := o.(*corev1.Pod); ok {
			pods = append(pods, p)
		}
	}
	return pods
}

// EventFindings lists bounded Kubernetes Events matching wl and its owned
// subtree for the bundle's events section. It renders every family one
// line each — the CLI's --verbose form; the CLI and MCP default folds
// routine Normal events per object (#885).
func EventFindings(ctx context.Context, client kubernetes.Interface, snap *graph.Snapshot, id graph.NodeID, wl emit.WorkloadRef, since time.Duration, now time.Time) ([]emit.Finding, error) {
	fs, _, err := bundleEvents(ctx, client, snap, id, wl, since, now, false, nil, nil)
	return fs, err
}

// WithServiceAccountGrants adds the workload ServiceAccount's
// binding->role pairs (sa_grants, sa_missing) to the spec section's
// findings, as `lookout bundle` does (#901), so an enrichment spec
// section carries the same authz join. refused is the set of
// ServiceAccounts a logs-section API refusal names (nil when the logs
// are not distilled yet); it is what shows an unbound implicit default.
func WithServiceAccountGrants(specFs []emit.Finding, wl emit.WorkloadRef, obj any, cluster *state.Cluster, refused map[string]bool) []emit.Finding {
	return withServiceAccountGrants(specFs, wl, obj, cluster, refused)
}

// WithEnvShadows completes env_shadows on the spec section's
// spec.container findings with the envFrom ConfigMap and Secret keys
// the List pass read, as `lookout bundle` does (#910), so an
// enrichment spec section says which source sets a variable named
// twice.
func WithEnvShadows(specFs []emit.Finding, wl emit.WorkloadRef, obj any, cluster *state.Cluster) []emit.Finding {
	return withEnvShadows(specFs, wl, obj, cluster)
}
