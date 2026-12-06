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

// Effective limits (#899): an OOM kill carries the limit it hit.
//
// An OOMKilled container was killed at its memory limit, and the next
// question is always "which limit?". The answer is on the LIVE Pod,
// not on the controller's template: a namespace LimitRange fills in a
// default the manifest never set, at admission, and from then on the
// Pod's spec holds it as if the author had written it. An agent
// reading the Deployment sees no limit at all and has to guess. So the
// finding carries the live Pod's memory limit and request, and where
// the limit came from: spec when the Pod was created with it, or
// LimitRange/<name> when the LimitRanger admission plugin set it (its
// kubernetes.io/limit-ranger annotation records exactly that).
//
// An OOM kill with no memory limit at all says limit=none: the kernel
// killed the container for the NODE's memory, not its own ceiling,
// and that is a different remedy.
//
// The annotation does not name the LimitRange. Naming it takes one
// List of the namespace's LimitRanges, done only when a finding needs
// it; a refused List leaves limit_source=LimitRange, unnamed, and a
// read.unavailable record says why (PartLimitRanges).

import (
	"context"

	"github.com/go-steer/k8s-lookout/pkg/checks/state"
	"github.com/go-steer/k8s-lookout/pkg/emit"
	"github.com/go-steer/k8s-lookout/pkg/kube"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
)

const (
	// sourceSpec and sourceLimitRange are limit_source's values;
	// sourceLimitRange is completed to LimitRange/<name> when the
	// namespace's LimitRanges were read.
	sourceSpec       = "spec"
	sourceLimitRange = "LimitRange"
)

// podContainer finds a container of pod by name, init containers
// included.
func podContainer(pod *corev1.Pod, name string) *corev1.Container {
	for i := range pod.Spec.Containers {
		if pod.Spec.Containers[i].Name == name {
			return &pod.Spec.Containers[i]
		}
	}
	for i := range pod.Spec.InitContainers {
		if pod.Spec.InitContainers[i].Name == name {
			return &pod.Spec.InitContainers[i]
		}
	}
	return nil
}

// memoryLimitDetails is the live Pod's memory limit= and request= for
// container, and limit_source= when there is a limit. Nil when the
// container is not in the pod's spec.
func memoryLimitDetails(pod *corev1.Pod, container string) []emit.Field {
	c := podContainer(pod, container)
	if c == nil {
		return nil
	}
	var out []emit.Field
	lim, hasLimit := c.Resources.Limits[corev1.ResourceMemory]
	if hasLimit {
		out = append(out, emit.Field{Key: "limit", Value: lim.String()})
	} else {
		out = append(out, emit.Field{Key: "limit", Value: "none"})
	}
	if req, ok := c.Resources.Requests[corev1.ResourceMemory]; ok {
		out = append(out, emit.Field{Key: "request", Value: req.String()})
	}
	if hasLimit {
		src := sourceSpec
		if kube.LimitRangerDefaults(pod)[container].Limits[corev1.ResourceMemory] {
			src = sourceLimitRange
		}
		out = append(out, emit.Field{Key: "limit_source", Value: src})
	}
	return out
}

// needLimitRanges reports whether a finding's limit_source still
// waits for a LimitRange name.
func needLimitRanges(findings []emit.Finding) bool {
	for i := range findings {
		if findingDetail(findings[i], "limit_source") == sourceLimitRange {
			return true
		}
	}
	return false
}

// nameLimitSources completes each limit_source=LimitRange to
// LimitRange/<name>, matching the finding's memory limit against the
// defaults the namespace's LimitRanges supply. A finding whose
// LimitRange no longer defaults memory (deleted or edited since the
// pod was admitted) keeps the bare LimitRange: the annotation's claim
// still stands, only the object behind it is gone.
func nameLimitSources(findings []emit.Finding, lrs *state.LimitRangeDefaults) {
	if lrs == nil {
		return
	}
	for i := range findings {
		f := &findings[i]
		if findingDetail(*f, "limit_source") != sourceLimitRange {
			continue
		}
		q, err := resource.ParseQuantity(findingDetail(*f, "limit"))
		if err != nil {
			continue
		}
		names := lrs.LimitSource(f.Namespace, string(corev1.ResourceMemory), true, q)
		if names == "" {
			continue
		}
		setFindingDetail(f, "limit_source", state.LimitRangeRef(names))
	}
}

// readLimitRanges lists the scan scope's LimitRanges when a finding
// waits for a name, and names them. Like the Events read, it is
// evidence about pods already counted, so it adds nothing to scanned=.
func (s *scanner) readLimitRanges(ctx context.Context) error {
	if !needLimitRanges(s.findings) {
		return nil
	}
	lrs, _, err := state.LoadLimitRanges(ctx, s.client, s.ns)
	if err != nil {
		return err
	}
	nameLimitSources(s.findings, lrs)
	return nil
}

func findingDetail(f emit.Finding, key string) string {
	for _, d := range f.Details {
		if d.Key == key {
			return d.Value
		}
	}
	return ""
}

func setFindingDetail(f *emit.Finding, key, value string) {
	for i := range f.Details {
		if f.Details[i].Key == key {
			f.Details[i].Value = value
			return
		}
	}
}
