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

package checks

// The compact Job/CronJob rendering behind the bundle's default spec
// section (#911). Neither kind has a dedicated renderer in
// specFindings, so both get the generic path-flatten: every field the
// API server defaulted, the controller-uid labels three times over,
// and the container spec as indexed paths — about 2.7 KB for a
// one-container Job, where the facts that explain a failed Job are a
// handful of knobs (activeDeadlineSeconds, backoffLimit) and the
// container. This renders those knobs as fields on the head and the
// pod template the way a Deployment's is rendered: one
// spec.pod_template line, one spec.container line per container.
//
// `triage spec` and the bundle's --verbose keep the flatten.

import (
	"time"

	"github.com/go-steer/k8s-lookout/pkg/emit"
)

// JobSpecOutput is the glossary for the head fields the compact
// rendering adds; the bundle declares it.
func JobSpecOutput() []OutputField {
	return []OutputField{
		{Name: "parallelism", Doc: "on a Job's spec.resource (bundle default): spec.parallelism, when not 1"},
		{Name: "completions", Doc: "on a Job's spec.resource (bundle default): spec.completions, when not 1"},
		{Name: "completion_mode", Doc: "on a Job's spec.resource (bundle default): spec.completionMode, when Indexed"},
		{Name: "backoff_limit", Doc: "on a Job's spec.resource (bundle default): spec.backoffLimit, the pod failures the Job retries before it fails"},
		{Name: "active_deadline", Doc: "on a Job's spec.resource (bundle default): spec.activeDeadlineSeconds, the wall-clock budget after which the Job fails with DeadlineExceeded, however many retries are left"},
		{Name: "ttl_after_finished", Doc: "on a Job's spec.resource (bundle default): spec.ttlSecondsAfterFinished, after which a finished Job and its pods are deleted"},
		{Name: "suspend", Doc: "on a Job's or CronJob's spec.resource (bundle default): true when spec.suspend is set; omitted when false"},
		{Name: "restart_policy", Doc: "on a Job's or CronJob's spec.resource (bundle default): the pod template's restartPolicy (Never: a failed container fails the pod; OnFailure: the kubelet restarts it in place)"},
		{Name: "starting_deadline", Doc: "on a CronJob's spec.resource (bundle default): spec.startingDeadlineSeconds"},
		{Name: "concurrency_policy", Doc: "on a CronJob's spec.resource (bundle default): spec.concurrencyPolicy, when not Allow"},
	}
}

// CompactSpecFindings is SpecFindingsAt with the compact rendering for
// Job and CronJob; every other kind renders exactly as SpecFindingsAt
// does. A Job being deleted keeps deleting_for= and finalizers= (#908).
func CompactSpecFindings(now time.Time, kind, namespace, name string, obj any) ([]emit.Finding, error) {
	if kind != "Job" && kind != "CronJob" {
		return SpecFindingsAt(now, kind, namespace, name, obj)
	}
	u, err := toUnstructured(obj)
	if err != nil {
		return nil, err
	}
	u["kind"] = kind
	u = emit.SanitizeUnstructured(u)
	head := emit.Finding{
		Kind:         "spec.resource",
		Severity:     emit.SeverityInfo,
		Namespace:    namespace,
		KindOfObject: kind,
		Name:         name,
		Details:      metaDetails(u),
	}
	add := func(key, val string) {
		if val != "" {
			head.Details = append(head.Details, emit.Field{Key: key, Value: val})
		}
	}
	spec := subMap(u, "spec")
	jobSpec := spec
	if kind == "CronJob" {
		add("schedule", str(spec, "schedule"))
		if b, _ := spec["suspend"].(bool); b {
			add("suspend", "true")
		}
		if p := str(spec, "concurrencyPolicy"); p != "Allow" {
			add("concurrency_policy", p)
		}
		if v := num(spec, "startingDeadlineSeconds"); v != "" {
			add("starting_deadline", v+"s")
		}
		jobSpec = subMap(spec, "jobTemplate", "spec")
	}
	if v := num(jobSpec, "parallelism"); v != "1" {
		add("parallelism", v)
	}
	if v := num(jobSpec, "completions"); v != "1" {
		add("completions", v)
	}
	if m := str(jobSpec, "completionMode"); m != "NonIndexed" {
		add("completion_mode", m)
	}
	add("backoff_limit", num(jobSpec, "backoffLimit"))
	if v := num(jobSpec, "activeDeadlineSeconds"); v != "" {
		add("active_deadline", v+"s")
	}
	if v := num(jobSpec, "ttlSecondsAfterFinished"); v != "" {
		add("ttl_after_finished", v+"s")
	}
	if kind == "Job" {
		if b, _ := jobSpec["suspend"].(bool); b {
			add("suspend", "true")
		}
	}
	podSpec := subMap(jobSpec, "template", "spec")
	add("restart_policy", str(podSpec, "restartPolicy"))
	if f, ok := completeSpecDetail(kind, u); ok {
		head.Details = append(head.Details, f)
	}
	if f, ok := completeStatusDetail(u); ok {
		head.Details = append(head.Details, f)
	}
	appendPhase(&head, u, nil)
	if now.IsZero() {
		now = time.Now()
	}
	head.Details = append(head.Details, UnstructuredDeletionFields(u, now)...)

	out := []emit.Finding{head}
	if tpl, ok := podTemplateFinding(head, podSpec); ok {
		out = append(out, tpl)
	}
	out = append(out, containerFindings(head, podSpec)...)
	return append(out, abnormalConditionFindings(head, u)...), nil
}
