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

package scan_test

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/go-steer/k8s-lookout/pkg/checks"
	"github.com/go-steer/k8s-lookout/pkg/checks/checktest"
	"github.com/go-steer/k8s-lookout/pkg/checks/delta"
	"github.com/go-steer/k8s-lookout/pkg/checks/scan"
	"github.com/go-steer/k8s-lookout/pkg/emit"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/kubernetes/fake"
)

// TestScan_CarriesDeltasEventVerdictsAndYoungNote (#879, #880): scan
// runs the real triage delta as its first stage, so readiness flapping
// and the young= count reach a bare `lookout scan` — the call a
// shell-less agent makes first — with no scan-side change.
func TestScan_CarriesDeltasEventVerdictsAndYoungNote(t *testing.T) {
	now := time.Now()
	at := func(d time.Duration) metav1.Time { return metav1.NewTime(now.Add(-d).Truncate(time.Second)) }
	flapper := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Namespace: "demo", Name: "flapper-1", UID: "uid-flapper", CreationTimestamp: at(10 * time.Minute)},
		Spec: corev1.PodSpec{Containers: []corev1.Container{{
			Name: "flapper", ReadinessProbe: &corev1.Probe{PeriodSeconds: 2, FailureThreshold: 1},
		}}},
		Status: corev1.PodStatus{
			Phase:      corev1.PodRunning,
			StartTime:  ptrTime(at(10 * time.Minute)),
			Conditions: []corev1.PodCondition{{Type: corev1.PodReady, Status: corev1.ConditionTrue, LastTransitionTime: at(8 * time.Second)}},
			ContainerStatuses: []corev1.ContainerStatus{{
				Name: "flapper", Ready: true,
				State: corev1.ContainerState{Running: &corev1.ContainerStateRunning{StartedAt: at(10 * time.Minute)}},
			}},
		},
	}
	unhealthy := &corev1.Event{
		ObjectMeta: metav1.ObjectMeta{Namespace: "demo", Name: "flapper-1.unhealthy"},
		InvolvedObject: corev1.ObjectReference{
			Kind: "Pod", Namespace: "demo", Name: "flapper-1", UID: "uid-flapper", FieldPath: "spec.containers{flapper}",
		},
		Type: corev1.EventTypeWarning, Reason: "Unhealthy",
		Message: "Readiness probe failed: HTTP probe failed with statuscode: 503",
		Count:   25, FirstTimestamp: at(9 * time.Minute), LastTimestamp: at(10 * time.Second),
	}
	young := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Namespace: "demo", Name: "fresh-1", CreationTimestamp: at(time.Minute)},
		Status:     corev1.PodStatus{Phase: corev1.PodPending},
	}
	cs := fake.NewClientset(flapper, unhealthy, young)
	reg := checks.NewRegistry()
	reg.Register(delta.New(func(context.Context) (kubernetes.Interface, error) { return cs, nil }))
	c := scan.New(scan.Deps{
		Registry: reg,
		Client:   func(context.Context) (kubernetes.Interface, error) { return cs, nil },
		Now:      func() time.Time { return now },
	})
	res := checktest.Run(t, c, "--max-drilldown=0", "--namespace=demo")
	if res.Code != emit.ExitData {
		t.Fatalf("exit %d: %s", res.Code, res.Stderr)
	}
	for _, want := range []string{`kind=pod.probe_flap`, `name=flapper-1`, `check="triage delta"`, " young=1"} {
		if !strings.Contains(res.Stdout, want) {
			t.Errorf("missing %q:\n%s", want, res.Stdout)
		}
	}
	if err := checktest.Verify(c, res.Stdout, emit.FormatLogfmt); err != nil {
		t.Errorf("output contract violated: %v", err)
	}
}

func ptrTime(t metav1.Time) *metav1.Time { return &t }
