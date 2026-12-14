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
	"reflect"
	"slices"
	"sort"
	"strconv"
	"strings"
	"time"

	appsv1 "k8s.io/api/apps/v1"

	"github.com/go-steer/k8s-lookout/pkg/checks"
	"github.com/go-steer/k8s-lookout/pkg/emit"
)

// KindRolloutRevision is one recent revision of a Deployment's pod
// template, from its ReplicaSet (#881).
const KindRolloutRevision = "rollout.revision"

// maxRevisions bounds the history the delta section shows: the
// current revision, the one a rollback restores, and one before that
// for "was the previous one healthy, or just older".
const maxRevisions = 3

// revisionAnnotation is the Deployment controller's revision stamp on
// each ReplicaSet it owns.
const revisionAnnotation = "deployment.kubernetes.io/revision"

// revisionFindings renders a Deployment's recent rollout history, one
// rollout.revision line per ReplicaSet, newest first: revision, the
// containers' images, desired and ready replicas, age, and on each
// line `changed=` — which pod-template fields differ from the
// revision before it. That makes "what does a rollback restore" one
// read: the second line's images, and the first line's changed= for
// what else comes back with them.
//
// changed= names fields, never values. The comparison runs over the
// SAME rendering the spec section uses (checks.SpecFindings on each
// ReplicaSet: sanitized, then flattened), so it can only ever say a
// field differs, and the current values are in the spec section; an
// env change reads as `api:env` whether a name, a reference, or a
// literal value moved. Pod-level fields (service_account,
// image_pull_secrets, volumes) are named bare; container fields as
// container:field; a container present in only one of the two
// revisions as +name or -name.
//
// A field the dedicated renderers don't pick (#918) is named by its
// pod-spec or container field name, after the rendered ones: a rollout
// that adds dnsPolicy: Default reads changed=dnsPolicy, one that
// changes a securityContext api:securityContext, `kubectl rollout
// restart` annotations. The comparison runs over checks.CompleteSpec
// (sanitized, defaults left out), so a field moving to its default
// value still counts, and the pod-template-hash label the controller
// stamps on each ReplicaSet does not.
//
// Only Deployments have ReplicaSet revisions. StatefulSet and
// DaemonSet history lives in ControllerRevisions, which the bundle's
// List pass does not read, so those targets get no revision lines.
func revisionFindings(wl emit.WorkloadRef, objs []any, now time.Time) []emit.Finding {
	if wl.Kind != "Deployment" {
		return nil
	}
	type rev struct {
		n  int
		rs *appsv1.ReplicaSet
	}
	var revs []rev
	for _, o := range objs {
		rs, ok := o.(*appsv1.ReplicaSet)
		if !ok || rs.Namespace != wl.Namespace || !ownedBy(rs, wl.Name) {
			continue
		}
		n, err := strconv.Atoi(rs.Annotations[revisionAnnotation])
		if err != nil {
			continue
		}
		revs = append(revs, rev{n, rs})
	}
	if len(revs) == 0 {
		return nil
	}
	slices.SortFunc(revs, func(a, b rev) int { return b.n - a.n })

	shown := min(len(revs), maxRevisions)
	out := make([]emit.Finding, 0, shown)
	for i := range shown {
		rs := revs[i].rs
		details := []emit.Field{
			{Key: "revision", Value: strconv.Itoa(revs[i].n)},
		}
		if i == 0 {
			details = append(details, emit.Field{Key: "current", Value: "true"})
		}
		var images []string
		for _, c := range rs.Spec.Template.Spec.Containers {
			images = append(images, c.Image)
		}
		details = append(details,
			emit.Field{Key: "images", Value: strings.Join(images, ",")},
			emit.Field{Key: "desired", Value: strconv.Itoa(int(replicasOf(rs.Spec.Replicas)))},
			emit.Field{Key: "ready", Value: strconv.Itoa(int(rs.Status.ReadyReplicas))},
		)
		if !rs.CreationTimestamp.IsZero() {
			details = append(details, emit.Field{Key: "age", Value: compactAge(now.Sub(rs.CreationTimestamp.Time))})
		}
		if i+1 < len(revs) {
			if changed := templateDiff(revs[i+1].rs, rs); len(changed) > 0 {
				details = append(details, emit.Field{Key: "changed", Value: strings.Join(changed, ",")})
			}
		}
		out = append(out, emit.Finding{
			Kind:         KindRolloutRevision,
			Severity:     emit.SeverityInfo,
			Namespace:    rs.Namespace,
			KindOfObject: "ReplicaSet",
			Name:         rs.Name,
			Details:      details,
		})
	}
	return out
}

func ownedBy(rs *appsv1.ReplicaSet, deployment string) bool {
	for _, o := range rs.OwnerReferences {
		if o.Kind == "Deployment" && o.Name == deployment {
			return true
		}
	}
	return false
}

// templateDiff names the rendered pod-template fields that differ
// between two revisions, in rendering order.
func templateDiff(prev, cur *appsv1.ReplicaSet) []string {
	pPod, pContainers, pOrder := renderedTemplate(prev)
	cPod, cContainers, cOrder := renderedTemplate(cur)
	var changed []string
	for _, k := range fieldUnion(pPod, cPod) {
		if pPod.get(k) != cPod.get(k) {
			changed = append(changed, k)
		}
	}
	for _, name := range cOrder {
		p, ok := pContainers[name]
		if !ok {
			changed = append(changed, "+"+name)
			continue
		}
		c := cContainers[name]
		for _, k := range fieldUnion(p, c) {
			if p.get(k) != c.get(k) {
				changed = append(changed, name+":"+k)
			}
		}
	}
	for _, name := range pOrder {
		if _, ok := cContainers[name]; !ok {
			changed = append(changed, "-"+name)
		}
	}
	return append(changed, rawTemplateDiff(prev, cur, changed)...)
}

// renderedPodField maps a pod-spec field to the rendered keys that
// cover it; renderedContainerField does the same for a container field.
// A raw field whose rendered keys are already in changed= is not named
// again.
var (
	renderedPodField = map[string][]string{
		"serviceAccountName":        {"service_account"},
		"imagePullSecrets":          {"image_pull_secrets"},
		"volumes":                   {"volumes"},
		"nodeSelector":              {"node_selector"},
		"affinity":                  {"node_affinity", "pod_affinity", "pod_anti_affinity"},
		"tolerations":               {"tolerations"},
		"topologySpreadConstraints": {"topology_spread"},
	}
	renderedContainerField = map[string][]string{
		"image":          {"image"},
		"command":        {"command"},
		"args":           {"args"},
		"volumeMounts":   {"mounts"},
		"resources":      {"requests", "limits"},
		"ports":          {"ports"},
		"livenessProbe":  {"liveness"},
		"readinessProbe": {"readiness"},
		"env":            {"env"},
		"envFrom":        {"env_from"},
	}
	containerLists = []string{"initContainers", "containers", "ephemeralContainers"}
)

// rawTemplateDiff names the pod-template fields that differ between two
// revisions and that changed (the rendered diff) does not already
// cover, pod-level fields first, then container:field, each group
// sorted.
func rawTemplateDiff(prev, cur *appsv1.ReplicaSet, changed []string) []string {
	pTpl, pOK := completeTemplate(prev)
	cTpl, cOK := completeTemplate(cur)
	if !pOK || !cOK {
		return nil
	}
	named := map[string]bool{}
	for _, c := range changed {
		named[c] = true
	}
	covered := func(prefix string, keys []string) bool {
		for _, k := range keys {
			if named[prefix+k] {
				return true
			}
		}
		return false
	}
	var out []string
	pMeta, cMeta := subMapOf(pTpl, "metadata"), subMapOf(cTpl, "metadata")
	for _, k := range []string{"labels", "annotations"} {
		p, c := subMapOf(pMeta, k), subMapOf(cMeta, k)
		if k == "labels" {
			p, c = without(p, "pod-template-hash"), without(c, "pod-template-hash")
		}
		if !reflect.DeepEqual(p, c) {
			out = append(out, k)
		}
	}
	pSpec, cSpec := subMapOf(pTpl, "spec"), subMapOf(cTpl, "spec")
	var pod []string
	for _, k := range keyUnion(pSpec, cSpec) {
		if slices.Contains(containerLists, k) || reflect.DeepEqual(pSpec[k], cSpec[k]) {
			continue
		}
		if keys, ok := renderedPodField[k]; ok && covered("", keys) {
			continue
		}
		pod = append(pod, k)
	}
	out = append(out, pod...)
	pC, cC := containersByName(pSpec), containersByName(cSpec)
	names := make([]string, 0, len(cC))
	for n := range cC {
		if _, ok := pC[n]; ok {
			names = append(names, n)
		}
	}
	sort.Strings(names)
	for _, n := range names {
		for _, k := range keyUnion(pC[n], cC[n]) {
			if k == "name" || reflect.DeepEqual(pC[n][k], cC[n][k]) {
				continue
			}
			if keys, ok := renderedContainerField[k]; ok && covered(n+":", keys) {
				continue
			}
			out = append(out, n+":"+k)
		}
	}
	return out
}

func completeTemplate(rs *appsv1.ReplicaSet) (map[string]any, bool) {
	c, err := checks.CompleteSpec("ReplicaSet", rs)
	if err != nil {
		return nil, false
	}
	tpl := subMapOf(subMapOf(c, "spec"), "template")
	return tpl, tpl != nil
}

func subMapOf(m map[string]any, key string) map[string]any {
	if m == nil {
		return nil
	}
	v, _ := m[key].(map[string]any)
	return v
}

func without(m map[string]any, key string) map[string]any {
	if _, ok := m[key]; !ok {
		return m
	}
	out := make(map[string]any, len(m))
	for k, v := range m {
		if k != key {
			out[k] = v
		}
	}
	if len(out) == 0 {
		return nil
	}
	return out
}

// keyUnion is both maps' keys, sorted.
func keyUnion(a, b map[string]any) []string {
	seen := map[string]bool{}
	var keys []string
	for _, m := range []map[string]any{a, b} {
		for k := range m {
			if !seen[k] {
				seen[k] = true
				keys = append(keys, k)
			}
		}
	}
	sort.Strings(keys)
	return keys
}

func containersByName(spec map[string]any) map[string]map[string]any {
	out := map[string]map[string]any{}
	for _, list := range containerLists {
		items, _ := spec[list].([]any)
		for _, c := range items {
			m, _ := c.(map[string]any)
			if name, _ := m["name"].(string); name != "" {
				out[name] = m
			}
		}
	}
	return out
}

// fields is one rendered finding's details, in order.
type fields []emit.Field

func (fs fields) get(key string) string {
	for _, f := range fs {
		if f.Key == key {
			return f.Value
		}
	}
	return ""
}

// fieldUnion is a's keys in order, then b's keys a lacks.
func fieldUnion(a, b fields) []string {
	var keys []string
	seen := map[string]bool{}
	for _, fs := range []fields{a, b} {
		for _, f := range fs {
			if !seen[f.Key] {
				seen[f.Key] = true
				keys = append(keys, f.Key)
			}
		}
	}
	return keys
}

// renderedTemplate is a ReplicaSet's pod template as the spec section
// renders it: the spec.pod_template details, and each container's
// spec.container details keyed by container name (the name itself and
// the init marker dropped — they are the key, not a field).
func renderedTemplate(rs *appsv1.ReplicaSet) (fields, map[string]fields, []string) {
	fs, err := checks.SpecFindings("ReplicaSet", rs.Namespace, rs.Name, rs)
	if err != nil {
		return nil, nil, nil
	}
	var pod fields
	containers := map[string]fields{}
	var order []string
	for _, f := range fs {
		switch f.Kind {
		case "spec.pod_template":
			pod = f.Details
		case "spec.container":
			var name string
			var rest fields
			for _, d := range f.Details {
				switch d.Key {
				case "container":
					name = d.Value
				case "init":
				case "env_shadows":
					// Derived from env (#910): an env change already
					// reads as container:env.
				default:
					rest = append(rest, d)
				}
			}
			containers[name] = rest
			order = append(order, name)
		}
	}
	return pod, containers, order
}
