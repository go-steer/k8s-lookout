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
	"slices"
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
	return changed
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
