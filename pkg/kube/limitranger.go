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

package kube

import (
	"strings"

	corev1 "k8s.io/api/core/v1"
)

// LimitRangerAnnotation is the annotation the LimitRanger admission
// plugin writes on a Pod whose resources it defaulted. It is the one
// record, on the live object, of which requests and limits the
// workload's own manifest never set: by the time the Pod exists, a
// defaulted value and a declared one look the same in its spec.
const LimitRangerAnnotation = "kubernetes.io/limit-ranger"

// limitRangerPrefix opens the annotation's value.
const limitRangerPrefix = "LimitRanger plugin set:"

// Defaulted is what LimitRanger set on one container: the resource
// names (cpu, memory, …) whose request, and whose limit, it filled in.
type Defaulted struct {
	Requests map[corev1.ResourceName]bool
	Limits   map[corev1.ResourceName]bool
}

// LimitRangerDefaults parses pod's kubernetes.io/limit-ranger
// annotation into what LimitRanger set, per container name (init
// containers included: Kubernetes requires container names to be
// unique across both lists). Nil when the pod carries no annotation,
// or none this parser recognizes.
//
// The plugin writes one clause per container and kind, joined by "; "
// after a fixed prefix:
//
//	LimitRanger plugin set: cpu, memory request for container app; memory limit for container app; cpu request for init container setup
//
// The annotation names neither the LimitRange nor the values; a caller
// that needs the LimitRange matches the namespace's LimitRanges
// against the value the spec now holds.
func LimitRangerDefaults(pod *corev1.Pod) map[string]Defaulted {
	if pod == nil {
		return nil
	}
	v, ok := pod.Annotations[LimitRangerAnnotation]
	if !ok {
		return nil
	}
	rest, ok := strings.CutPrefix(strings.TrimSpace(v), limitRangerPrefix)
	if !ok {
		return nil
	}
	var out map[string]Defaulted
	for _, clause := range strings.Split(rest, ";") {
		clause = strings.TrimSpace(clause)
		var (
			dims, container string
			limit           bool
		)
		for _, sep := range []struct {
			text  string
			limit bool
		}{
			{" request for init container ", false},
			{" limit for init container ", true},
			{" request for container ", false},
			{" limit for container ", true},
		} {
			if d, c, found := strings.Cut(clause, sep.text); found {
				dims, container, limit = d, strings.TrimSpace(c), sep.limit
				break
			}
		}
		if container == "" {
			continue
		}
		if out == nil {
			out = map[string]Defaulted{}
		}
		d, ok := out[container]
		if !ok {
			d = Defaulted{Requests: map[corev1.ResourceName]bool{}, Limits: map[corev1.ResourceName]bool{}}
			out[container] = d
		}
		for _, dim := range strings.Split(dims, ",") {
			if dim = strings.TrimSpace(dim); dim == "" {
				continue
			}
			if limit {
				d.Limits[corev1.ResourceName(dim)] = true
			} else {
				d.Requests[corev1.ResourceName(dim)] = true
			}
		}
	}
	return out
}
