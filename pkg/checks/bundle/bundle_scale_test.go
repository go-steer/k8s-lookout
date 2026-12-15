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

package bundle_test

// scale.foreign_writer: something besides the autoscaler writes the
// replica count (the held-out case was a GitOps sync re-applying
// replicas: 2 every few minutes against an HPA holding 6).

import (
	"context"
	"strings"
	"testing"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	autoscalingv2 "k8s.io/api/autoscaling/v2"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/kubernetes/fake"
	k8stesting "k8s.io/client-go/testing"

	"github.com/go-steer/k8s-lookout/pkg/checks/bundle"
	"github.com/go-steer/k8s-lookout/pkg/checks/checktest"
	"github.com/go-steer/k8s-lookout/pkg/emit"
)

const ownsReplicas = `{"f:metadata":{"f:labels":{}},"f:spec":{"f:replicas":{},"f:template":{}}}`
const ownsTemplate = `{"f:metadata":{"f:labels":{}},"f:spec":{"f:template":{}}}`

func managed(manager string, op metav1.ManagedFieldsOperationType, sub string, at time.Time, fields string) metav1.ManagedFieldsEntry {
	fv := &metav1.FieldsV1{}
	fv.SetRawString(fields)
	e := metav1.ManagedFieldsEntry{Manager: manager, Operation: op, Subresource: sub, FieldsType: "FieldsV1", FieldsV1: fv}
	if !at.IsZero() {
		e.Time = &metav1.Time{Time: at}
	}
	return e
}

// fightingDeployment is Deployment api at revision 2 (ReplicaSet
// api-7c9d8; revision 1 is api-5f6a1), with the given managedFields.
func fightingDeployment(entries ...metav1.ManagedFieldsEntry) []runtime.Object {
	dep := deployment(6, 6, 6)
	dep.Spec.Replicas = ptr(int32(6))
	dep.ManagedFields = entries
	rs := func(name, rev string, replicas int32) *appsv1.ReplicaSet {
		return &appsv1.ReplicaSet{ObjectMeta: metav1.ObjectMeta{Namespace: ns, Name: name,
			Annotations:     map[string]string{"deployment.kubernetes.io/revision": rev},
			OwnerReferences: []metav1.OwnerReference{{Kind: "Deployment", Name: "api", Controller: ptr(true)}}},
			Spec: appsv1.ReplicaSetSpec{Replicas: ptr(replicas), Template: dep.Spec.Template}}
	}
	return []runtime.Object{dep, rs("api-7c9d8", "2", 6), rs("api-5f6a1", "1", 0), node()}
}

func autoscaler(target string, desired int32) *autoscalingv2.HorizontalPodAutoscaler {
	return &autoscalingv2.HorizontalPodAutoscaler{
		ObjectMeta: metav1.ObjectMeta{Namespace: ns, Name: target},
		Spec: autoscalingv2.HorizontalPodAutoscalerSpec{
			ScaleTargetRef: autoscalingv2.CrossVersionObjectReference{APIVersion: "apps/v1", Kind: "Deployment", Name: target},
			MinReplicas:    ptr(int32(2)), MaxReplicas: 6,
		},
		Status: autoscalingv2.HorizontalPodAutoscalerStatus{CurrentReplicas: 6, DesiredReplicas: desired},
	}
}

func scaleEvent(name, kind, obj, reason, msg string, count int32, first, last time.Time) *corev1.Event {
	return &corev1.Event{
		ObjectMeta:     metav1.ObjectMeta{Namespace: ns, Name: name},
		InvolvedObject: corev1.ObjectReference{Kind: kind, Namespace: ns, Name: obj},
		Type:           corev1.EventTypeNormal, Reason: reason, Message: msg, Count: count,
		FirstTimestamp: metav1.NewTime(first), LastTimestamp: metav1.NewTime(last),
	}
}

// fightEvents: the sync's scale-downs to 2 (x5, the last a minute
// ago), the autoscaler scaling back to 4 and 6, and a rollout's
// scale-down of the old ReplicaSet.
func fightEvents() []runtime.Object {
	t := func(d time.Duration) time.Time { return fixedNow.Add(-d) }
	return []runtime.Object{
		scaleEvent("down2", "Deployment", "api", "ScalingReplicaSet", "Scaled down replica set api-7c9d8 from 6 to 2", 5, t(17*time.Minute), t(time.Minute)),
		scaleEvent("up4", "Deployment", "api", "ScalingReplicaSet", "Scaled up replica set api-7c9d8 from 2 to 4", 5, t(16*time.Minute), t(30*time.Second)),
		scaleEvent("old", "Deployment", "api", "ScalingReplicaSet", "Scaled down replica set api-5f6a1 from 1 to 0", 1, t(20*time.Minute), t(20*time.Minute)),
		scaleEvent("hpa4", "HorizontalPodAutoscaler", "api", "SuccessfulRescale", "New size: 4; reason: cpu resource utilization (percentage of request) above target", 5, t(16*time.Minute), t(30*time.Second)),
		scaleEvent("hpa6", "HorizontalPodAutoscaler", "api", "SuccessfulRescale", "New size: 6; reason: cpu resource utilization (percentage of request) above target", 5, t(15*time.Minute), t(10*time.Second)),
	}
}

func runBundle(t *testing.T, cs kubernetes.Interface) checktest.Result {
	t.Helper()
	cmd := bundle.New(bundle.Deps{
		Client: func(context.Context) (kubernetes.Interface, error) { return cs, nil },
		Logs:   &fakeLogs{},
		Now:    func() time.Time { return fixedNow },
	})
	res := checktest.Run(t, cmd, "--workload=Deployment/prod/api", "--since=1h")
	if res.Code != emit.ExitData {
		t.Fatalf("exit %d: %s", res.Code, res.Stderr)
	}
	return res
}

func lineOf(stdout, kind string) string {
	for _, l := range strings.Split(stdout, "\n") {
		if strings.HasPrefix(l, "kind="+kind+" ") {
			return l
		}
	}
	return ""
}

// TestBundleNamesTheForeignReplicaWriter is the held-out case at the
// moment the autoscaler has taken spec.replicas back: the scale-downs
// to 2 match no rescale, and the sync's managedFields entry, written a
// second after the last one, names it.
func TestBundleNamesTheForeignReplicaWriter(t *testing.T) {
	syncAt := fixedNow.Add(-time.Minute + time.Second)
	objs := fightingDeployment(
		managed("kubectl-client-side-apply", metav1.ManagedFieldsOperationUpdate, "", fixedNow.Add(-2*time.Hour), ownsTemplate),
		managed("manifest-sync", metav1.ManagedFieldsOperationApply, "", syncAt, ownsTemplate),
		managed("vpa-recommender", metav1.ManagedFieldsOperationUpdate, "scale", time.Time{}, `{"f:spec":{"f:replicas":{}}}`),
		managed("kube-controller-manager", metav1.ManagedFieldsOperationUpdate, "status", fixedNow, `{"f:status":{"f:replicas":{}}}`),
	)
	objs = append(objs, autoscaler("api", 6))
	objs = append(objs, fightEvents()...)
	res := runBundle(t, fake.NewClientset(objs...))

	l := lineOf(res.Stdout, bundle.KindScaleForeignWriter)
	if l == "" {
		t.Fatalf("no %s in:\n%s", bundle.KindScaleForeignWriter, res.Stdout)
	}
	for _, want := range []string{
		"severity=warning", "section=delta", "kind_of_object=Deployment", "name=api",
		"hpa=HorizontalPodAutoscaler/api", "hpa_desired=6",
		`foreign_scales="to 2 x5 between 2026-06-30T23:43:00Z and 2026-06-30T23:59:00Z"`,
		`writer="manifest-sync (Apply, 2026-06-30T23:59:01Z)"`,
		"scaled down to 2", "never announced",
	} {
		if !strings.Contains(l, want) {
			t.Errorf("missing %q in:\n%s", want, l)
		}
	}
	// The autoscaler owns spec.replicas right now; the rollout's
	// scale-down of the old ReplicaSet and the announced sizes are not
	// foreign.
	if strings.Contains(l, "replicas_owner=") || strings.Contains(l, "recent_writers=") {
		t.Errorf("the autoscaler owns spec.replicas and the writer is matched:\n%s", l)
	}
	if fs := field(l, "foreign_scales"); strings.Contains(fs, "to 0") || strings.Contains(fs, "to 4") || strings.Contains(fs, "to 6") {
		t.Errorf("only the unannounced size is foreign: %s", fs)
	}
}

// TestBundleForeignWriterOwningTheFieldNow: right after the sync, its
// manager owns spec.replicas, and the finding says so too.
func TestBundleForeignWriterOwningTheFieldNow(t *testing.T) {
	syncAt := fixedNow.Add(-time.Minute)
	objs := fightingDeployment(managed("manifest-sync", metav1.ManagedFieldsOperationApply, "", syncAt, ownsReplicas))
	objs = append(objs, autoscaler("api", 6))
	objs = append(objs, fightEvents()...)
	l := lineOf(runBundle(t, fake.NewClientset(objs...)).Stdout, bundle.KindScaleForeignWriter)
	if !strings.Contains(l, `replicas_owner="manifest-sync (Apply, 2026-06-30T23:59:00Z)"`) || !strings.Contains(l, "severity=warning") {
		t.Errorf("want a warning naming the current owner:\n%s", l)
	}
}

// TestBundleLatentReplicaWriter: no fight in the window yet, but a
// server-side-apply manager owns spec.replicas under an autoscaler.
func TestBundleLatentReplicaWriter(t *testing.T) {
	objs := fightingDeployment(managed("argocd-controller", metav1.ManagedFieldsOperationApply, "", fixedNow.Add(-3*time.Hour), ownsReplicas))
	objs = append(objs, autoscaler("api", 6))
	l := lineOf(runBundle(t, fake.NewClientset(objs...)).Stdout, bundle.KindScaleForeignWriter)
	for _, want := range []string{"severity=info", `replicas_owner="argocd-controller (Apply, 2026-06-30T21:00:00Z)"`, "next apply resets"} {
		if !strings.Contains(l, want) {
			t.Errorf("missing %q in:\n%s", want, l)
		}
	}
	if strings.Contains(l, "foreign_scales=") {
		t.Errorf("no scale-down happened:\n%s", l)
	}
}

// TestBundleNoForeignWriter: the cases that must stay quiet.
func TestBundleNoForeignWriter(t *testing.T) {
	t.Run("the autoscaler announced the size", func(t *testing.T) {
		objs := fightingDeployment(managed("vpa-recommender", metav1.ManagedFieldsOperationUpdate, "scale", time.Time{}, `{"f:spec":{"f:replicas":{}}}`))
		objs = append(objs, autoscaler("api", 2), scaleEvent("hpa2", "HorizontalPodAutoscaler", "api", "SuccessfulRescale",
			"New size: 2; reason: All metrics below target", 5, fixedNow.Add(-17*time.Minute), fixedNow.Add(-time.Minute)))
		objs = append(objs, fightEvents()...)
		if l := lineOf(runBundle(t, fake.NewClientset(objs...)).Stdout, bundle.KindScaleForeignWriter); l != "" {
			t.Errorf("an announced scale-down is the autoscaler's own:\n%s", l)
		}
	})
	t.Run("no autoscaler", func(t *testing.T) {
		objs := fightingDeployment(managed("manifest-sync", metav1.ManagedFieldsOperationApply, "", fixedNow, ownsReplicas))
		objs = append(objs, fightEvents()...)
		if l := lineOf(runBundle(t, fake.NewClientset(objs...)).Stdout, bundle.KindScaleForeignWriter); l != "" {
			t.Errorf("without an autoscaler nobody else owns replicas:\n%s", l)
		}
	})
	t.Run("client-side apply left owning replicas", func(t *testing.T) {
		// kubectl apply without --server-side created it and the
		// autoscaler never had to change the count: nothing re-applies.
		objs := fightingDeployment(managed("kubectl-client-side-apply", metav1.ManagedFieldsOperationUpdate, "", fixedNow.Add(-2*time.Hour), ownsReplicas))
		objs = append(objs, autoscaler("api", 6))
		if l := lineOf(runBundle(t, fake.NewClientset(objs...)).Stdout, bundle.KindScaleForeignWriter); l != "" {
			t.Errorf("an Update owner with no fight is not reported:\n%s", l)
		}
	})
	t.Run("outside --since", func(t *testing.T) {
		objs := fightingDeployment(managed("manifest-sync", metav1.ManagedFieldsOperationApply, "", fixedNow.Add(-3*time.Hour), ownsTemplate))
		objs = append(objs, autoscaler("api", 6), scaleEvent("down2", "Deployment", "api", "ScalingReplicaSet",
			"Scaled down replica set api-7c9d8 from 6 to 2", 1, fixedNow.Add(-3*time.Hour), fixedNow.Add(-3*time.Hour)))
		if l := lineOf(runBundle(t, fake.NewClientset(objs...)).Stdout, bundle.KindScaleForeignWriter); l != "" {
			t.Errorf("a scale-down before the window is not reported:\n%s", l)
		}
	})
}

// TestBundleForeignScaleInACombinedEvent: the event aggregator folds
// a burst of differing messages into "(combined from similar events): …".
func TestBundleForeignScaleInACombinedEvent(t *testing.T) {
	objs := fightingDeployment(managed("kubectl", metav1.ManagedFieldsOperationUpdate, "scale", fixedNow.Add(-2*time.Minute), `{"f:spec":{"f:replicas":{}}}`))
	objs = append(objs, autoscaler("api", 6), scaleEvent("combined", "Deployment", "api", "ScalingReplicaSet",
		"(combined from similar events): Scaled down replica set api-7c9d8 from 5 to 1", 3, fixedNow.Add(-9*time.Minute), fixedNow.Add(-2*time.Minute)))
	l := lineOf(runBundle(t, fake.NewClientset(objs...)).Stdout, bundle.KindScaleForeignWriter)
	// kubectl scale writes through the scale subresource too, but it is
	// not the autoscaler.
	for _, want := range []string{`foreign_scales="to 1 x1+ at 2026-06-30T23:58:00Z"`, `writer="kubectl (Update scale, 2026-06-30T23:58:00Z)"`, `replicas_owner="kubectl (Update scale, 2026-06-30T23:58:00Z)"`} {
		if !strings.Contains(l, want) {
			t.Errorf("missing %q in:\n%s", want, l)
		}
	}
}

// TestBundleAutoscalerListRefused: a refused autoscaler List is a
// skipped= gap on the head, never an error.
func TestBundleAutoscalerListRefused(t *testing.T) {
	objs := fightingDeployment(managed("manifest-sync", metav1.ManagedFieldsOperationApply, "", fixedNow, ownsReplicas))
	objs = append(objs, autoscaler("api", 6))
	objs = append(objs, fightEvents()...)
	cs := fake.NewClientset(objs...)
	cs.PrependReactor("list", "horizontalpodautoscalers", func(k8stesting.Action) (bool, runtime.Object, error) {
		return true, nil, apierrors.NewForbidden(schema.GroupResource{Group: "autoscaling", Resource: "horizontalpodautoscalers"}, "", nil)
	})
	res := runBundle(t, cs)
	head := lineOf(res.Stdout, "bundle.target")
	if !strings.Contains(head, "skipped=horizontalpodautoscalers") {
		t.Errorf("head should name the refused list:\n%s", head)
	}
	if l := lineOf(res.Stdout, bundle.KindScaleForeignWriter); l != "" {
		t.Errorf("nothing to claim without the autoscaler:\n%s", l)
	}
}

// field is a quoted or bare key=value from a logfmt line.
func field(line, key string) string {
	i := strings.Index(line, " "+key+"=")
	if i < 0 {
		return ""
	}
	v := line[i+len(key)+2:]
	if strings.HasPrefix(v, `"`) {
		if j := strings.Index(v[1:], `"`); j >= 0 {
			return v[1 : j+1]
		}
	}
	if j := strings.Index(v, " "); j >= 0 {
		return v[:j]
	}
	return v
}

// TestBundleForeignWriterAfterEventAggregation is what the live cluster
// showed: a rollout pushed the Deployment's ScalingReplicaSet events past
// the aggregator's threshold, so the combined event's latest message is
// the autoscaler's scale back up and the scale-down to 2 is gone. The
// autoscaler's announcements still show it: up to 6, then up to 4 and
// to 6 again, with no scale-down announced.
func TestBundleForeignWriterAfterEventAggregation(t *testing.T) {
	at := func(d time.Duration) time.Time { return fixedNow.Add(-d) }
	objs := fightingDeployment(
		managed("kubectl", metav1.ManagedFieldsOperationApply, "", at(6*time.Minute), ownsTemplate),
		managed("manifest-sync", metav1.ManagedFieldsOperationApply, "", at(90*time.Second), ownsTemplate),
		managed("vpa-recommender", metav1.ManagedFieldsOperationUpdate, "scale", time.Time{}, `{"f:spec":{"f:replicas":{}}}`),
		managed("kubectl-patch", metav1.ManagedFieldsOperationUpdate, "", at(4*time.Minute), ownsTemplate),
	)
	up := "; reason: cpu resource utilization (percentage of request) above target"
	objs = append(objs, autoscaler("api", 6),
		scaleEvent("combined", "Deployment", "api", "ScalingReplicaSet",
			"(combined from similar events): Scaled up replica set api-7c9d8 from 4 to 6", 9, at(4*time.Minute), at(30*time.Second)),
		scaleEvent("hpa3", "HorizontalPodAutoscaler", "api", "SuccessfulRescale", "New size: 3"+up, 1, at(5*time.Minute), at(5*time.Minute)),
		scaleEvent("hpa6", "HorizontalPodAutoscaler", "api", "SuccessfulRescale", "New size: 6"+up, 2, at(4*time.Minute), at(30*time.Second)),
		scaleEvent("hpa4", "HorizontalPodAutoscaler", "api", "SuccessfulRescale", "New size: 4"+up, 1, at(35*time.Second), at(35*time.Second)),
	)
	l := lineOf(runBundle(t, fake.NewClientset(objs...)).Stdout, bundle.KindScaleForeignWriter)
	for _, want := range []string{
		"severity=warning", "scale this Deployment up again", "announced no scale-down",
		`hpa_scale_ups="to 3 at 2026-06-30T23:55:00Z, to 4 at 2026-06-30T23:59:25Z, to 6 x2 between 2026-06-30T23:56:00Z and 2026-06-30T23:59:30Z"`,
		`recent_writers="manifest-sync (Apply, 2026-06-30T23:58:30Z), kubectl-patch (Update, 2026-06-30T23:56:00Z), kubectl (Apply, 2026-06-30T23:54:00Z)"`,
	} {
		if !strings.Contains(l, want) {
			t.Errorf("missing %q in:\n%s", want, l)
		}
	}
	if strings.Contains(l, "foreign_scales=") || strings.Contains(l, " writer=") {
		t.Errorf("no scale-down is visible to match a writer against:\n%s", l)
	}
}

// TestBundleOrdinaryAutoscalingIsQuiet: an autoscaler that scales up
// and back down on its own announces both, and nothing is reported.
func TestBundleOrdinaryAutoscalingIsQuiet(t *testing.T) {
	at := func(d time.Duration) time.Time { return fixedNow.Add(-d) }
	objs := fightingDeployment(managed("vpa-recommender", metav1.ManagedFieldsOperationUpdate, "scale", time.Time{}, `{"f:spec":{"f:replicas":{}}}`))
	objs = append(objs, autoscaler("api", 6),
		scaleEvent("hpa6", "HorizontalPodAutoscaler", "api", "SuccessfulRescale", "New size: 6; reason: cpu resource utilization (percentage of request) above target", 2, at(40*time.Minute), at(5*time.Minute)),
		scaleEvent("hpa3", "HorizontalPodAutoscaler", "api", "SuccessfulRescale", "New size: 3; reason: All metrics below target", 1, at(20*time.Minute), at(20*time.Minute)),
		scaleEvent("down3", "Deployment", "api", "ScalingReplicaSet", "Scaled down replica set api-7c9d8 from 6 to 3", 1, at(20*time.Minute), at(20*time.Minute)),
	)
	if l := lineOf(runBundle(t, fake.NewClientset(objs...)).Stdout, bundle.KindScaleForeignWriter); l != "" {
		t.Errorf("the autoscaler's own up and down is not a fight:\n%s", l)
	}
	// A plain climb (3, then 5, then 6) is not a regrowth either.
	objs = fightingDeployment(managed("vpa-recommender", metav1.ManagedFieldsOperationUpdate, "scale", time.Time{}, `{"f:spec":{"f:replicas":{}}}`))
	up := "; reason: cpu resource utilization (percentage of request) above target"
	objs = append(objs, autoscaler("api", 6),
		scaleEvent("hpa3", "HorizontalPodAutoscaler", "api", "SuccessfulRescale", "New size: 3"+up, 1, at(3*time.Minute), at(3*time.Minute)),
		scaleEvent("hpa5", "HorizontalPodAutoscaler", "api", "SuccessfulRescale", "New size: 5"+up, 1, at(2*time.Minute), at(2*time.Minute)),
		scaleEvent("hpa6", "HorizontalPodAutoscaler", "api", "SuccessfulRescale", "New size: 6"+up, 1, at(time.Minute), at(time.Minute)),
	)
	if l := lineOf(runBundle(t, fake.NewClientset(objs...)).Stdout, bundle.KindScaleForeignWriter); l != "" {
		t.Errorf("a climb is the autoscaler's own:\n%s", l)
	}
}
