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

// The live Pod against the template (#899). The spec section renders
// the controller's pod template: what the author wrote. The containers
// run with what admission left in the Pod, and on resources the two
// can differ — a namespace LimitRange defaults a request or limit the
// template never set, a mutating webhook rewrites one. An agent that
// reads requests/limits off spec.container then reasons about numbers
// the container does not have; the held-out case was a 96Mi LimitRange
// default under an OOM kill, with a template that set no limit at all.
//
// So a spec.container whose live Pods differ on resources says so, on
// the same line: live_requests= and live_limits= (the live values, in
// the spec's own k=v form, only for the half that differs),
// live_source=LimitRange/<name> when the LimitRanger admission plugin
// recorded setting them, and live_pods=N/M when not every pod agrees.
// Matching pods add nothing. The one difference that is not a
// difference — the apiserver copies a limit down into an unset request
// on every Pod — is applied to the template before comparing.

import (
	"context"
	"slices"
	"sort"
	"strconv"
	"strings"

	appsv1 "k8s.io/api/apps/v1"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/client-go/kubernetes"

	"github.com/go-steer/k8s-lookout/pkg/checks/state"
	"github.com/go-steer/k8s-lookout/pkg/emit"
	"github.com/go-steer/k8s-lookout/pkg/kube"
)

// bundleLimitRanges lists the namespace's LimitRanges when one of the
// target's pods says LimitRanger defaulted its resources — the only
// case that needs a name. Nil, nil otherwise.
func bundleLimitRanges(ctx context.Context, client kubernetes.Interface, ns string, pods []*corev1.Pod) (*state.LimitRangeDefaults, error) {
	if !slices.ContainsFunc(pods, func(p *corev1.Pod) bool { return kube.LimitRangerDefaults(p) != nil }) {
		return nil, nil
	}
	lrs, _, err := state.LoadLimitRanges(ctx, client, ns)
	return lrs, err
}

// templateSpec is the pod template of a controller object; nil for a
// Pod (whose spec section is the live object) and anything else.
func templateSpec(obj any) *corev1.PodSpec {
	switch o := obj.(type) {
	case *appsv1.Deployment:
		return &o.Spec.Template.Spec
	case *appsv1.StatefulSet:
		return &o.Spec.Template.Spec
	case *appsv1.DaemonSet:
		return &o.Spec.Template.Spec
	case *appsv1.ReplicaSet:
		return &o.Spec.Template.Spec
	case *batchv1.Job:
		return &o.Spec.Template.Spec
	case *batchv1.CronJob:
		return &o.Spec.JobTemplate.Spec.Template.Spec
	}
	return nil
}

func specContainer(spec *corev1.PodSpec, name string, init bool) *corev1.Container {
	list := spec.Containers
	if init {
		list = spec.InitContainers
	}
	for i := range list {
		if list[i].Name == name {
			return &list[i]
		}
	}
	return nil
}

// withLiveResources appends the live-vs-template resource difference
// to each spec.container finding whose live pods differ (see the file
// comment).
func withLiveResources(specFs []emit.Finding, obj any, pods []*corev1.Pod, lrs *state.LimitRangeDefaults) []emit.Finding {
	tpl := templateSpec(obj)
	if tpl == nil || len(pods) == 0 {
		return specFs
	}
	for i := range specFs {
		f := &specFs[i]
		if f.Kind != "spec.container" {
			continue
		}
		name, init := specDetail(*f, "container"), specDetail(*f, "init") == "true"
		tc := specContainer(tpl, name, init)
		if tc == nil {
			continue
		}
		f.Details = append(f.Details, liveDiff(f.Namespace, name, init, expectedResources(tc.Resources), pods, lrs)...)
	}
	return specFs
}

// expectedResources is what a Pod created from the template holds
// before any admission plugin: the template's resources with each
// limit copied into an unset request, as the apiserver's Pod defaulting
// does.
func expectedResources(r corev1.ResourceRequirements) corev1.ResourceRequirements {
	out := corev1.ResourceRequirements{Limits: r.Limits, Requests: corev1.ResourceList{}}
	for k, v := range r.Requests {
		out.Requests[k] = v
	}
	for k, v := range r.Limits {
		if _, ok := out.Requests[k]; !ok {
			out.Requests[k] = v
		}
	}
	return out
}

// liveDiff compares one template container with the same container in
// each live pod and renders the most common difference.
func liveDiff(ns, name string, init bool, want corev1.ResourceRequirements, pods []*corev1.Pod, lrs *state.LimitRangeDefaults) []emit.Field {
	type variant struct {
		res   corev1.ResourceRequirements
		pod   *corev1.Pod
		count int
	}
	variants := map[string]*variant{}
	total := 0
	for _, p := range pods {
		c := specContainer(&p.Spec, name, init)
		if c == nil {
			continue
		}
		total++
		if sameList(want.Requests, c.Resources.Requests) && sameList(want.Limits, c.Resources.Limits) {
			continue
		}
		key := renderList(c.Resources.Requests) + "|" + renderList(c.Resources.Limits)
		v := variants[key]
		if v == nil {
			v = &variant{res: c.Resources, pod: p}
			variants[key] = v
		}
		v.count++
	}
	if len(variants) == 0 {
		return nil
	}
	keys := make([]string, 0, len(variants))
	for k := range variants {
		keys = append(keys, k)
	}
	sort.Slice(keys, func(i, j int) bool {
		a, b := variants[keys[i]], variants[keys[j]]
		if a.count != b.count {
			return a.count > b.count
		}
		return keys[i] < keys[j]
	})
	top := variants[keys[0]]

	var out []emit.Field
	if !sameList(want.Requests, top.res.Requests) {
		out = append(out, emit.Field{Key: "live_requests", Value: orNone(renderList(top.res.Requests))})
	}
	if !sameList(want.Limits, top.res.Limits) {
		out = append(out, emit.Field{Key: "live_limits", Value: orNone(renderList(top.res.Limits))})
	}
	if src := liveSource(ns, name, top.pod, top.res, lrs); src != "" {
		out = append(out, emit.Field{Key: "live_source", Value: src})
	}
	if top.count != total {
		out = append(out, emit.Field{Key: "live_pods", Value: strconv.Itoa(top.count) + "/" + strconv.Itoa(total)})
	}
	return out
}

// liveSource attributes a live difference to the LimitRange(s) whose
// defaults LimitRanger recorded setting on the container: named when
// the index can match them, a bare LimitRange when it cannot. "" when
// LimitRanger set nothing on it.
func liveSource(ns, container string, pod *corev1.Pod, res corev1.ResourceRequirements, lrs *state.LimitRangeDefaults) string {
	d, ok := kube.LimitRangerDefaults(pod)[container]
	if !ok {
		return ""
	}
	names := map[string]bool{}
	add := func(set map[corev1.ResourceName]bool, values corev1.ResourceList, limit bool) {
		for r := range set {
			q, ok := values[r]
			if !ok {
				continue
			}
			for _, n := range strings.Split(lrs.LimitSource(ns, string(r), limit, q), ",") {
				if n != "" {
					names[n] = true
				}
			}
		}
	}
	add(d.Limits, res.Limits, true)
	add(d.Requests, res.Requests, false)
	if len(names) == 0 {
		return "LimitRange"
	}
	list := make([]string, 0, len(names))
	for n := range names {
		list = append(list, n)
	}
	sort.Strings(list)
	return state.LimitRangeRef(strings.Join(list, ","))
}

// sameList compares two ResourceLists by quantity value, so 1Gi and
// 1024Mi are the same limit.
func sameList(a, b corev1.ResourceList) bool {
	if len(a) != len(b) {
		return false
	}
	for k, av := range a {
		bv, ok := b[k]
		if !ok || av.Cmp(bv) != 0 {
			return false
		}
	}
	return true
}

// renderList is the spec section's k=v,k=v form of a ResourceList.
func renderList(l corev1.ResourceList) string {
	keys := make([]string, 0, len(l))
	for k := range l {
		keys = append(keys, string(k))
	}
	sort.Strings(keys)
	parts := make([]string, 0, len(keys))
	for _, k := range keys {
		q := l[corev1.ResourceName(k)]
		parts = append(parts, k+"="+q.String())
	}
	return strings.Join(parts, ",")
}

func orNone(s string) string {
	if s == "" {
		return "none"
	}
	return s
}

func specDetail(f emit.Finding, key string) string {
	for _, d := range f.Details {
		if d.Key == key {
			return d.Value
		}
	}
	return ""
}
