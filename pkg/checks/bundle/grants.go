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
	"strconv"
	"strings"

	appsv1 "k8s.io/api/apps/v1"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"

	"github.com/go-steer/k8s-lookout/pkg/checks/state"
	"github.com/go-steer/k8s-lookout/pkg/emit"
)

// maxGrants bounds sa_grants. A workload ServiceAccount has one or two
// bindings; a list longer than this is a platform account, and the
// count is what matters there.
const maxGrants = 5

// withServiceAccountGrants puts the workload ServiceAccount's RBAC
// beside the ServiceAccount name in the spec section (#901): on the
// spec.pod_template finding for a controller, on spec.resource for a
// Pod. sa_grants lists the binding->role pairs naming it (none when
// nothing does, unknown when a binding List was not read), and
// sa_missing=true says the ServiceAccount object itself does not
// exist. Rule contents stay out: the role names are the join with an
// API refusal in the logs section, and the 403 already says which
// verb was refused.
//
// The implicit `default` ServiceAccount with no grants is the nominal
// state of every pod that never asks for API access, so it adds
// nothing; `default` gains the fields when something binds it, or when
// the logs section holds an API refusal naming it (refused, from
// refusedServiceAccounts) — the 403 is exactly when its grants, most
// likely none, are the answer. A missing default is the edges
// section's edge.missing_ref already. A controller kind whose template
// the spec renderer does not split out (Job, CronJob), or a template
// that set nothing else, gets a spec.pod_template finding of its own
// to carry them.
func withServiceAccountGrants(specFs []emit.Finding, wl emit.WorkloadRef, obj any, cluster *state.Cluster, refused map[string]bool) []emit.Finding {
	podSpec := podSpecOf(obj)
	if podSpec == nil || len(specFs) == 0 {
		return specFs
	}
	sa := podSpec.ServiceAccountName
	if sa == "" {
		sa = "default"
	}
	g := cluster.ServiceAccountGrants(wl.Namespace, sa)
	if sa == "default" && len(g.Grants) == 0 && !refused[sa] {
		return specFs
	}
	fields := []emit.Field{{Key: "sa_grants", Value: renderGrants(g)}}
	if g.Missing {
		fields = append(fields, emit.Field{Key: "sa_missing", Value: "true"})
	}

	for i := range specFs {
		f := &specFs[i]
		if f.Kind == "spec.pod_template" || (f.Kind == "spec.resource" && wl.Kind == "Pod") {
			if !hasDetail(*f, "service_account") {
				f.Details = append(f.Details, emit.Field{Key: "service_account", Value: sa})
			}
			f.Details = append(f.Details, fields...)
			return specFs
		}
	}
	head := specFs[0]
	tpl := emit.Finding{
		Kind:         "spec.pod_template",
		Severity:     emit.SeverityInfo,
		Namespace:    head.Namespace,
		KindOfObject: head.KindOfObject,
		Name:         head.Name,
		Details:      append([]emit.Field{{Key: "service_account", Value: sa}}, fields...),
	}
	return append([]emit.Finding{head, tpl}, specFs[1:]...)
}

// renderGrants is the sa_grants value.
func renderGrants(g state.ServiceAccountGrants) string {
	switch {
	case len(g.Grants) == 0 && len(g.Unread) > 0:
		return "unknown"
	case len(g.Grants) == 0:
		return "none"
	case len(g.Grants) > maxGrants:
		return strings.Join(g.Grants[:maxGrants], ",") + ",+" + strconv.Itoa(len(g.Grants)-maxGrants) + " more"
	}
	return strings.Join(g.Grants, ",")
}

// podSpecOf is the pod spec a target object runs, nil for a kind that
// has none.
func podSpecOf(obj any) *corev1.PodSpec {
	switch o := obj.(type) {
	case *corev1.Pod:
		return &o.Spec
	case *appsv1.Deployment:
		return &o.Spec.Template.Spec
	case *appsv1.ReplicaSet:
		return &o.Spec.Template.Spec
	case *appsv1.StatefulSet:
		return &o.Spec.Template.Spec
	case *appsv1.DaemonSet:
		return &o.Spec.Template.Spec
	case *batchv1.Job:
		return &o.Spec.Template.Spec
	case *batchv1.CronJob:
		return &o.Spec.JobTemplate.Spec.Template.Spec
	}
	return nil
}

// refusedServiceAccounts is the set of ServiceAccounts, in the pods'
// own namespace, that a logs-section API refusal names: the
// service_account field of a reason=APIForbidden template (or of a
// stack trace whose message is one), split on its comma-joined values.
// A ServiceAccount in another namespace renders as <ns>/<name> and so
// never matches the workload's bare name.
func refusedServiceAccounts(logFs []emit.Finding) map[string]bool {
	out := map[string]bool{}
	for _, f := range logFs {
		for _, d := range f.Details {
			if d.Key != "service_account" {
				continue
			}
			for _, v := range strings.Split(d.Value, ",") {
				out[v] = true
			}
		}
	}
	return out
}

func hasDetail(f emit.Finding, k string) bool {
	for _, d := range f.Details {
		if d.Key == k {
			return true
		}
	}
	return false
}
