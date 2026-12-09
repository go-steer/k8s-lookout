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

package delta

// Pods stuck in deletion (#908).
//
// A deleted pod stays until two things have happened: its kubelet has
// stopped the containers and confirmed it, and every finalizer is
// off. Which one is missing is the diagnosis — a finalizer names the
// controller that should remove it; containers still running past the
// grace period, or a node that is gone or NotReady, point at the
// kubelet — and a force delete fixes neither the finalizer nor the
// node. So one finding carries the facts that tell them apart.
//
// Before this, such a pod was reported only by accident: the kubelet
// sets a terminal phase once the containers exit, so a pod held by a
// finalizer read as Succeeded (nominal, silent) or Failed (pod.failed,
// as if it had crashed). And a StatefulSet does not create an
// ordinal's replacement until the old pod object is gone, so its
// workload.rollout finding names the pods it waits on.

import (
	"slices"
	"strconv"
	"strings"

	corev1 "k8s.io/api/core/v1"

	"github.com/go-steer/k8s-lookout/pkg/checks"
	"github.com/go-steer/k8s-lookout/pkg/emit"
)

const (
	kindPodTerminating = "pod.terminating"

	detailRunning         = "running"
	detailNode            = "node"
	detailNodeReady       = "node_ready"
	detailTerminatingPods = "terminating_pods"

	// maxTerminatingPods caps terminating_pods=; past it +N more.
	maxTerminatingPods = 3
)

// checkTerminating reports pod as pod.terminating when it has outlived
// its deletionTimestamp by checks.StuckDeletionAfter, and says whether
// it did. The deletion is then the pod's whole story: its phase and
// container states are what the shutdown left behind.
func (s *scanner) checkTerminating(pod *corev1.Pod) bool {
	dt := pod.DeletionTimestamp
	if dt == nil || !checks.DeletionStuck(dt.Time, s.now) {
		return false
	}
	running, total := runningContainers(pod)
	f := emit.Finding{
		Kind:         kindPodTerminating,
		Severity:     emit.SeverityWarning,
		Namespace:    pod.Namespace,
		KindOfObject: "Pod",
		Name:         pod.Name,
		Reason:       "Terminating",
		Details:      checks.DeletionFieldsOf(pod, s.now),
	}
	f.Details = append(f.Details, emit.Field{Key: detailRunning, Value: strconv.Itoa(running) + "/" + strconv.Itoa(total)})
	if pod.Spec.NodeName != "" {
		f.Details = append(f.Details, emit.Field{Key: detailNode, Value: pod.Spec.NodeName})
	}
	// The message is the reading of running= and finalizers=, which
	// stay beside it as the facts it rests on.
	hasFinalizers := len(pod.Finalizers) > 0
	switch {
	case running == 0 && hasFinalizers:
		f.Message = "every container has exited; only the finalizers hold the pod"
	case running == 0:
		f.Message = "every container has exited and no finalizer is set; the kubelet has not confirmed the deletion"
	case hasFinalizers:
		f.Message = "containers still running past the grace period, and finalizers set"
	default:
		f.Message = "containers still running past the grace period"
	}
	s.add(f)
	if owner := controllerOf(pod, "StatefulSet"); owner != "" {
		if s.terminatingPods == nil {
			s.terminatingPods = map[string][]string{}
		}
		k := pod.Namespace + "/" + owner
		s.terminatingPods[k] = append(s.terminatingPods[k], pod.Name)
	}
	return true
}

// runningContainers counts the pod's containers the kubelet last
// reported running, of its main containers plus restartable init
// containers (sidecars), which also run for the pod's lifetime.
func runningContainers(pod *corev1.Pod) (running, total int) {
	total = len(pod.Spec.Containers)
	for i := range pod.Spec.InitContainers {
		if rp := pod.Spec.InitContainers[i].RestartPolicy; rp != nil && *rp == corev1.ContainerRestartPolicyAlways {
			total++
		}
	}
	for _, statuses := range [][]corev1.ContainerStatus{pod.Status.InitContainerStatuses, pod.Status.ContainerStatuses} {
		for i := range statuses {
			if statuses[i].State.Running != nil {
				running++
			}
		}
	}
	// A spec the cache trimmed still has its statuses.
	total = max(total, running, len(pod.Status.ContainerStatuses))
	return running, total
}

// controllerOf is the name of pod's controlling owner when it is of
// kind, else "".
func controllerOf(pod *corev1.Pod, kind string) string {
	for _, r := range pod.OwnerReferences {
		if r.Controller != nil && *r.Controller && r.Kind == kind {
			return r.Name
		}
	}
	return ""
}

// terminatingPodsOf renders the pods of StatefulSet ns/name that are
// stuck in deletion, sorted, first maxTerminatingPods then +N more;
// "" when none.
func (s *scanner) terminatingPodsOf(ns, name string) string {
	names := slices.Clone(s.terminatingPods[ns+"/"+name])
	if len(names) == 0 {
		return ""
	}
	slices.Sort(names)
	if len(names) <= maxTerminatingPods {
		return strings.Join(names, ",")
	}
	return strings.Join(names[:maxTerminatingPods], ",") + ",+" + strconv.Itoa(len(names)-maxTerminatingPods) + " more"
}

// annotateTerminatingNodes adds node_ready= to each pod.terminating
// finding in fs whose node is not Ready — False or Unknown — or no
// longer exists (missing): a kubelet that cannot reach the API server
// never confirms the deletion, and the containers' running count is
// then only its last report. No nodes, no detail.
func annotateTerminatingNodes(fs []emit.Finding, nodes []corev1.Node) {
	if len(nodes) == 0 {
		return
	}
	byName := make(map[string]*corev1.Node, len(nodes))
	for i := range nodes {
		byName[nodes[i].Name] = &nodes[i]
	}
	for i := range fs {
		if fs[i].Kind != kindPodTerminating {
			continue
		}
		name := ""
		for _, d := range fs[i].Details {
			if d.Key == detailNode {
				name = d.Value
			}
		}
		if name == "" {
			continue
		}
		state := "missing"
		if n := byName[name]; n != nil {
			state = string(corev1.ConditionUnknown)
			for _, c := range n.Status.Conditions {
				if c.Type == corev1.NodeReady {
					state = string(c.Status)
				}
			}
		}
		if state != string(corev1.ConditionTrue) {
			fs[i].Details = append(fs[i].Details, emit.Field{Key: detailNodeReady, Value: state})
		}
	}
}
