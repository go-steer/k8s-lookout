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
	"errors"
	"fmt"
	"strings"

	"github.com/go-steer/k8s-lookout/pkg/checks"
	"github.com/go-steer/k8s-lookout/pkg/checks/state"
	"github.com/go-steer/k8s-lookout/pkg/emit"
	"github.com/go-steer/k8s-lookout/pkg/graph"
)

// resolveWorkload turns a --workload target into the workload the
// bundle is about, absorbing the two near misses an agent eval saw cost
// a round trip each (#883) where the intent is unambiguous:
//
//   - A Service. It is not a workload, but the workload its selector
//     selects is what "bundle this Service" means, the way `state
//     edges` and the --incident path already read a Service. Exactly
//     one is bundled, with resolved_from= on the head saying so;
//     several is the caller's choice to make, so it is a usage error
//     naming each as a ready-to-paste target; none is a fact about the
//     Service, said plainly.
//   - A Pod name that matches no pod while exactly one workload of
//     that name exists in the namespace (Pod/prod/leaker for
//     Deployment/prod/leaker). Controller-made pods carry generated
//     suffixes, so a pod literally named after a workload is rare and
//     the slip is the common reading; the name and namespace still
//     have to match exactly, and the head says what was resolved.
//     Resolving rather than answering "did you mean" because the
//     correction is mechanical and certain, and the round trip it
//     would cost is the whole problem. Two same-named workloads of
//     different kinds is ambiguous, so that one is a usage error
//     listing both.
//
// Anything else passes through unchanged, and the caller's lookup
// reports it as it always did.
func resolveWorkload(cluster *state.Cluster, wl emit.WorkloadRef) (emit.WorkloadRef, string, error) {
	if wl.Kind == "Service" {
		got, err := resolveService(cluster, wl)
		if err != nil {
			return emit.WorkloadRef{}, "", err
		}
		return got, wl.String(), nil
	}
	if wl.Kind != "Pod" {
		return wl, "", nil
	}
	_, err := cluster.WorkloadNode(wl)
	var refusal *checks.RefusalError
	if err == nil || errors.As(err, &refusal) || emit.IsUsageError(err) {
		return wl, "", nil
	}
	var named []emit.WorkloadRef
	for _, kind := range []string{"Deployment", "StatefulSet", "DaemonSet", "Job", "CronJob", "ReplicaSet"} {
		ref := emit.WorkloadRef{Kind: kind, Namespace: wl.Namespace, Name: wl.Name}
		if _, err := cluster.WorkloadNode(ref); err == nil {
			named = append(named, ref)
		}
	}
	switch len(named) {
	case 0:
		return wl, "", nil
	case 1:
		return named[0], wl.String(), nil
	default:
		return emit.WorkloadRef{}, "", emit.UsageErrorf("no pod %s/%s, and %d workloads in %s carry that name; bundle one: %s",
			wl.Namespace, wl.Name, len(named), wl.Namespace, workloadFlags(named))
	}
}

// resolveService is resolveWorkload for a Service target.
func resolveService(cluster *state.Cluster, svc emit.WorkloadRef) (emit.WorkloadRef, error) {
	b := cluster.ServiceBackends(svc.Namespace, svc.Name)
	edges := fmt.Sprintf("state edges --workload=%s (k8s_state_edges)", svc)
	switch {
	case !b.Found:
		if r, refused := cluster.RefusedKind(graph.KindService); refused {
			return emit.WorkloadRef{}, &checks.RefusalError{Refusal: r, What: "Service " + svc.Namespace + "/" + svc.Name + " cannot be resolved to its workload without it"}
		}
		for _, req := range cluster.Skipped() {
			if req.Resource == "services" {
				return emit.WorkloadRef{}, emit.UsageErrorf("the Service %s/%s cannot be resolved to a workload: --lists left services out of the List pass", svc.Namespace, svc.Name)
			}
		}
		return emit.WorkloadRef{}, fmt.Errorf("no Service %s/%s in this cluster", svc.Namespace, svc.Name)
	case b.Selector == "":
		return emit.WorkloadRef{}, fmt.Errorf("the Service %s/%s has no selector, so no workload is behind it to bundle: its endpoints are managed by hand; %s checks what it routes to",
			svc.Namespace, svc.Name, edges)
	case len(b.Workloads) == 0:
		return emit.WorkloadRef{}, fmt.Errorf("the Service %s/%s selects no workload: nothing in %s matches its selector %s, which is likely the fault itself; %s shows which workload it was probably meant for",
			svc.Namespace, svc.Name, svc.Namespace, b.Selector, edges)
	case len(b.Workloads) > 1:
		return emit.WorkloadRef{}, emit.UsageErrorf("the Service %s/%s selects %d workloads; bundle one: %s",
			svc.Namespace, svc.Name, len(b.Workloads), workloadFlags(b.Workloads))
	}
	return b.Workloads[0], nil
}

// workloadFlags renders candidates as ready-to-paste targets, in the
// flag spelling the MCP surface rewrites to its property name.
func workloadFlags(refs []emit.WorkloadRef) string {
	out := make([]string, len(refs))
	for i, r := range refs {
		out[i] = "--workload=" + r.String()
	}
	return strings.Join(out, " or ")
}
