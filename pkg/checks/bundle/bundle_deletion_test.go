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

import (
	"context"
	"strings"
	"testing"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/kubernetes/fake"

	"github.com/go-steer/k8s-lookout/pkg/checks/bundle"
	"github.com/go-steer/k8s-lookout/pkg/checks/checktest"
	"github.com/go-steer/k8s-lookout/pkg/emit"
)

// stuckDeletionObjects is a StatefulSet whose ordinal 1 was deleted and
// is held by a finalizer after its container exited, with its claim
// deleted too.
func stuckDeletionObjects() []runtime.Object {
	labels := map[string]string{"app": "pg"}
	sts := &appsv1.StatefulSet{
		ObjectMeta: metav1.ObjectMeta{Namespace: ns, Name: "pg", Labels: labels},
		Spec: appsv1.StatefulSetSpec{
			Replicas: ptr(int32(2)),
			Selector: &metav1.LabelSelector{MatchLabels: labels},
			Template: corev1.PodTemplateSpec{
				ObjectMeta: metav1.ObjectMeta{Labels: labels},
				Spec:       corev1.PodSpec{Containers: []corev1.Container{{Name: "pg", Image: "postgres:16"}}},
			},
		},
		Status: appsv1.StatefulSetStatus{ReadyReplicas: 1, UpdatedReplicas: 2, AvailableReplicas: 1},
	}
	pod := func(name string) *corev1.Pod {
		return &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Namespace: ns, Name: name, Labels: labels,
				OwnerReferences: []metav1.OwnerReference{{Kind: "StatefulSet", Name: "pg", Controller: ptr(true)}},
			},
			Spec: corev1.PodSpec{
				NodeName:   "node-1",
				Containers: []corev1.Container{{Name: "pg", Image: "postgres:16"}},
				Volumes: []corev1.Volume{{Name: "data", VolumeSource: corev1.VolumeSource{
					PersistentVolumeClaim: &corev1.PersistentVolumeClaimVolumeSource{ClaimName: "data-" + name}}}},
			},
			Status: corev1.PodStatus{
				Phase:      corev1.PodRunning,
				StartTime:  ptr(metav1.Time{Time: fixedNow.Add(-time.Hour)}),
				Conditions: []corev1.PodCondition{{Type: corev1.PodReady, Status: corev1.ConditionTrue}},
				ContainerStatuses: []corev1.ContainerStatus{{Name: "pg", Ready: true,
					State: corev1.ContainerState{Running: &corev1.ContainerStateRunning{}}}},
			},
		}
	}
	claim := func(name string) *corev1.PersistentVolumeClaim {
		return &corev1.PersistentVolumeClaim{
			ObjectMeta: metav1.ObjectMeta{Namespace: ns, Name: name, Finalizers: []string{"kubernetes.io/pvc-protection"}},
			Status:     corev1.PersistentVolumeClaimStatus{Phase: corev1.ClaimBound},
		}
	}
	stuck := pod("pg-1")
	stuck.DeletionTimestamp = ptr(metav1.NewTime(fixedNow.Add(-8 * time.Minute)))
	stuck.Finalizers = []string{"example.com/backup-guard"}
	stuck.Status.Phase = corev1.PodSucceeded
	stuck.Status.Conditions = []corev1.PodCondition{{Type: corev1.PodReady, Status: corev1.ConditionFalse}}
	stuck.Status.ContainerStatuses = []corev1.ContainerStatus{{Name: "pg",
		State: corev1.ContainerState{Terminated: &corev1.ContainerStateTerminated{Reason: "Completed"}}}}
	deletedClaim := claim("data-pg-1")
	deletedClaim.DeletionTimestamp = ptr(metav1.NewTime(fixedNow.Add(-9 * time.Minute)))

	return []runtime.Object{sts, pod("pg-0"), stuck, claim("data-pg-0"), deletedClaim, serviceAccount(), node()}
}

func stuckDeletionLogs() *fakeLogs {
	return &fakeLogs{streams: map[string]string{"prod/pg-0/pg": "", "prod/pg-1/pg": ""}}
}

// TestBundleSaysWhatHoldsAStuckDeletion is #908 on the bundle: a
// StatefulSet whose ordinal 1 was deleted and is held by a finalizer
// after its container exited, so the controller cannot recreate it,
// and whose claim is being deleted too. One call says which
// finalizers hold what, that the kubelet is done, and that the
// rollout waits on that pod.
func TestBundleSaysWhatHoldsAStuckDeletion(t *testing.T) {
	objs, logs := stuckDeletionObjects(), stuckDeletionLogs()
	res := checktest.Run(t, testCommand(logs, objs...), "--workload=StatefulSet/prod/pg")
	if res.Code != emit.ExitData {
		t.Fatalf("exit = %d, stderr = %s", res.Code, res.Stderr)
	}
	lineOf := func(prefix, name string) string {
		for _, l := range strings.Split(res.Stdout, "\n") {
			if strings.HasPrefix(l, prefix) && strings.Contains(l, " name="+name+" ") {
				return l
			}
		}
		return ""
	}
	term := lineOf("kind=pod.terminating ", "pg-1")
	for _, want := range []string{"section=delta", "deleting_for=8m0s", "finalizers=example.com/backup-guard", "running=0/1", "node=node-1"} {
		if !strings.Contains(term, want) {
			t.Errorf("pod.terminating lacks %s: %q\n%s", want, term, res.Stdout)
		}
	}
	if r := lineOf("kind=workload.rollout ", "pg"); !strings.Contains(r, "terminating_pods=pg-1") {
		t.Errorf("the StatefulSet's rollout must name the pod it waits on: %q\n%s", r, res.Stdout)
	}
	if c := lineOf("kind=radius.neighbor ", "data-pg-1"); !strings.Contains(c, "deleting_for=9m0s finalizers=kubernetes.io/pvc-protection") {
		t.Errorf("a claim being deleted stays listed with what holds it: %q\n%s", c, res.Stdout)
	}
	if c := lineOf("kind=radius.neighbor ", "data-pg-0"); c != "" {
		t.Errorf("a Bound claim nobody deleted folds into radius.healthy: %q", c)
	}
	if strings.Contains(lineOf("kind=spec.resource ", "pg"), "deleting_for=") {
		t.Errorf("the StatefulSet itself is not being deleted:\n%s", res.Stdout)
	}
	checktest.VerifyContract(t, testCommand(logs, objs...), "--workload=StatefulSet/prod/pg")
}

// TestBundleClaimsReadOrSaidUnread: a claim the pods mount that does
// not exist is radius.missing; a claims List the credential may not
// make leaves every claim observed=unknown and names the refusal on
// the head, never a missing claim invented from a permission gap.
func TestBundleClaimsReadOrSaidUnread(t *testing.T) {
	var objs []runtime.Object
	for _, o := range stuckDeletionObjects() {
		if c, ok := o.(*corev1.PersistentVolumeClaim); ok && c.Name == "data-pg-0" {
			continue
		}
		objs = append(objs, o)
	}
	res := checktest.Run(t, testCommand(stuckDeletionLogs(), objs...), "--workload=StatefulSet/prod/pg")
	if !strings.Contains(res.Stdout, "kind=radius.missing severity=warning namespace=prod kind_of_object=PersistentVolumeClaim name=data-pg-0 ") {
		t.Errorf("a claim that does not exist is radius.missing:\n%s", res.Stdout)
	}

	cs := fake.NewClientset(stuckDeletionObjects()...)
	checktest.RefuseRead(&cs.Fake, schema.GroupResource{Resource: "persistentvolumeclaims"})
	cmd := bundle.New(bundle.Deps{
		Client: func(context.Context) (kubernetes.Interface, error) { return cs, nil },
		Logs:   stuckDeletionLogs(),
		Now:    func() time.Time { return fixedNow },
	})
	res = checktest.Run(t, cmd, "--workload=StatefulSet/prod/pg")
	if res.Code != emit.ExitData {
		t.Fatalf("exit %d: %s", res.Code, res.Stderr)
	}
	head := bundleLine(t, res.Stdout, "bundle.target", "pg")
	if !strings.Contains(head, "skipped=persistentvolumeclaims") || !strings.Contains(head, "list persistentvolumeclaims") {
		t.Errorf("head = %s", head)
	}
	if strings.Contains(res.Stdout, "kind=radius.missing") {
		t.Errorf("an unread claim is not a missing one:\n%s", res.Stdout)
	}
	for _, name := range []string{"data-pg-0", "data-pg-1"} {
		if l := bundleLine(t, res.Stdout, "radius.neighbor", name); !strings.Contains(l, "observed=unknown") {
			t.Errorf("radius.neighbor %s = %s", name, l)
		}
	}
}
