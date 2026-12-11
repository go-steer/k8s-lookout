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

package checks_test

import (
	"strings"
	"testing"
	"time"

	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/go-steer/k8s-lookout/pkg/checks"
	"github.com/go-steer/k8s-lookout/pkg/emit"
)

const jobCanary = "x9QzJOBSPECargK2pqZ7mW4"

func jobSpec() batchv1.JobSpec {
	return batchv1.JobSpec{
		Parallelism: ptrTo(int32(1)), Completions: ptrTo(int32(4)), BackoffLimit: ptrTo(int32(2)),
		ActiveDeadlineSeconds: ptrTo(int64(600)), TTLSecondsAfterFinished: ptrTo(int32(3600)),
		CompletionMode: ptrTo(batchv1.IndexedCompletion),
		Template: corev1.PodTemplateSpec{Spec: corev1.PodSpec{
			RestartPolicy:      corev1.RestartPolicyOnFailure,
			ServiceAccountName: "reporter",
			Containers: []corev1.Container{{
				Name: "report", Image: "reports:v1",
				Args: []string{"--token", jobCanary},
				Env:  []corev1.EnvVar{{Name: "API_TOKEN", Value: jobCanary}},
			}},
		}},
	}
}

func ptrTo[T any](v T) *T { return &v }

func renderLines(t *testing.T, fs []emit.Finding) string {
	t.Helper()
	var b strings.Builder
	w, err := emit.NewWriter(&b, emit.FormatLogfmt)
	if err != nil {
		t.Fatal(err)
	}
	for _, f := range fs {
		if err := w.Emit(f); err != nil {
			t.Fatal(err)
		}
	}
	return b.String()
}

// The compact Job rendering (#911): the knobs that fail a Job as head
// fields, the pod template and containers as a Deployment's are
// rendered, and no secret value. Since #918 the head also carries the
// complete spec (spec=, defaults left out).
func TestCompactSpecFindingsJob(t *testing.T) {
	job := &batchv1.Job{ObjectMeta: metav1.ObjectMeta{Namespace: "prod", Name: "report"}, Spec: jobSpec()}
	fs, err := checks.CompactSpecFindings(time.Time{}, "Job", "prod", "report", job)
	if err != nil {
		t.Fatal(err)
	}
	got := renderLines(t, fs)
	for _, want := range []string{
		"kind=spec.resource severity=info namespace=prod kind_of_object=Job name=report completions=4 completion_mode=Indexed backoff_limit=2 active_deadline=600s ttl_after_finished=3600s restart_policy=OnFailure spec=",
		"spec.completionMode=Indexed",
		"kind=spec.pod_template severity=info namespace=prod kind_of_object=Job name=report service_account=reporter\n",
		"kind=spec.container severity=info namespace=prod kind_of_object=Job name=report container=report image=reports:v1",
	} {
		if !strings.Contains(got, want) {
			t.Errorf("missing %q in:\n%s", want, got)
		}
	}
	if strings.Contains(got, jobCanary) {
		t.Errorf("a secret value reached the compact rendering:\n%s", got)
	}
	for _, def := range []string{"terminationMessagePath", "dnsPolicy", "schedulerName", "suspend"} {
		if strings.Contains(got, def) {
			t.Errorf("default %s reached spec=:\n%s", def, got)
		}
	}
	// Any other kind renders exactly as SpecFindings does.
	cm := &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Namespace: "prod", Name: "c"}, Data: map[string]string{"k": "v"}}
	a, _ := checks.CompactSpecFindings(time.Time{}, "ConfigMap", "prod", "c", cm)
	b, _ := checks.SpecFindingsAt(time.Time{}, "ConfigMap", "prod", "c", cm)
	if renderLines(t, a) != renderLines(t, b) {
		t.Errorf("a ConfigMap rendered differently:\n%s\nvs\n%s", renderLines(t, a), renderLines(t, b))
	}
}

func TestCompactSpecFindingsCronJob(t *testing.T) {
	cj := &batchv1.CronJob{
		ObjectMeta: metav1.ObjectMeta{Namespace: "prod", Name: "nightly"},
		Spec: batchv1.CronJobSpec{
			Schedule: "0 3 * * *", Suspend: ptrTo(true), ConcurrencyPolicy: batchv1.ForbidConcurrent,
			StartingDeadlineSeconds: ptrTo(int64(120)),
			JobTemplate:             batchv1.JobTemplateSpec{Spec: jobSpec()},
		},
	}
	fs, err := checks.CompactSpecFindings(time.Time{}, "CronJob", "prod", "nightly", cj)
	if err != nil {
		t.Fatal(err)
	}
	got := renderLines(t, fs)
	want := `kind=spec.resource severity=info namespace=prod kind_of_object=CronJob name=nightly schedule="0 3 * * *" suspend=true concurrency_policy=Forbid starting_deadline=120s completions=4 completion_mode=Indexed backoff_limit=2 active_deadline=600s ttl_after_finished=3600s restart_policy=OnFailure spec=`
	if !strings.Contains(got, want) {
		t.Errorf("missing %q in:\n%s", want, got)
	}
	if !strings.Contains(got, "kind=spec.container severity=info namespace=prod kind_of_object=CronJob name=nightly container=report") {
		t.Errorf("the job template's container is missing:\n%s", got)
	}
	if strings.Contains(got, jobCanary) {
		t.Errorf("a secret value reached the compact rendering:\n%s", got)
	}
}

// A Job being deleted keeps what holds it on the compact head (#908).
func TestCompactSpecFindingsJobBeingDeleted(t *testing.T) {
	now := time.Date(2026, 12, 9, 12, 0, 0, 0, time.UTC)
	del := metav1.NewTime(now.Add(-5 * time.Minute))
	job := &batchv1.Job{ObjectMeta: metav1.ObjectMeta{Namespace: "prod", Name: "report",
		DeletionTimestamp: &del, Finalizers: []string{"example.com/hold"}}, Spec: jobSpec()}
	fs, err := checks.CompactSpecFindings(now, "Job", "prod", "report", job)
	if err != nil {
		t.Fatal(err)
	}
	got := renderLines(t, fs)
	if !strings.Contains(got, "deleting_for=5m0s finalizers=example.com/hold") {
		t.Errorf("deletion fields missing from the compact Job head:\n%s", got)
	}
}
