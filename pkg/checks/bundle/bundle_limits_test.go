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

// #899: the live Pod's effective resources beside the template, and
// the probe budget beside a liveness kill.

import (
	"context"
	"strings"
	"testing"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/kubernetes/fake"

	"github.com/go-steer/k8s-lookout/pkg/checks/bundle"
	"github.com/go-steer/k8s-lookout/pkg/checks/checktest"
	"github.com/go-steer/k8s-lookout/pkg/emit"
	"github.com/go-steer/k8s-lookout/pkg/kube"
)

// limitsObjects: Deployment thumbnailer whose template sets no
// resources, in a namespace whose LimitRange defaults memory to 96Mi.
// Pod -a OOM-loops at the default; pod -b runs. When withProbe is set
// the template also declares a liveness probe and pod -b's container
// was last killed by it.
func limitsObjects(withProbe bool) []runtime.Object {
	tpl := corev1.PodSpec{Containers: []corev1.Container{{Name: "thumb", Image: "registry.example.com/thumb:v1"}}}
	if withProbe {
		tpl.Containers[0].LivenessProbe = &corev1.Probe{
			ProbeHandler:        corev1.ProbeHandler{HTTPGet: &corev1.HTTPGetAction{Path: "/healthz"}},
			InitialDelaySeconds: 5, PeriodSeconds: 5, FailureThreshold: 3,
		}
	}
	dep := &appsv1.Deployment{
		ObjectMeta: metav1.ObjectMeta{Namespace: ns, Name: "thumbnailer"},
		Spec: appsv1.DeploymentSpec{
			Replicas: ptr(int32(2)),
			Selector: &metav1.LabelSelector{MatchLabels: map[string]string{"app": "thumb"}},
			Template: corev1.PodTemplateSpec{ObjectMeta: metav1.ObjectMeta{Labels: map[string]string{"app": "thumb"}}, Spec: tpl},
		},
		Status: appsv1.DeploymentStatus{Replicas: 2, ReadyReplicas: 1, UpdatedReplicas: 2, AvailableReplicas: 1},
	}
	rs := &appsv1.ReplicaSet{
		ObjectMeta: metav1.ObjectMeta{Namespace: ns, Name: "thumbnailer-7c9",
			Annotations:     map[string]string{"deployment.kubernetes.io/revision": "1"},
			OwnerReferences: []metav1.OwnerReference{{Kind: "Deployment", Name: "thumbnailer", Controller: ptr(true)}}},
		Spec: appsv1.ReplicaSetSpec{Replicas: ptr(int32(2)), Template: dep.Spec.Template},
	}
	mem := resource.MustParse("96Mi")
	pod := func(name string) *corev1.Pod {
		p := &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{Namespace: ns, Name: name, UID: types.UID("uid-" + name),
				Labels:          map[string]string{"app": "thumb"},
				Annotations:     map[string]string{kube.LimitRangerAnnotation: "LimitRanger plugin set: memory request for container thumb; memory limit for container thumb"},
				OwnerReferences: []metav1.OwnerReference{{Kind: "ReplicaSet", Name: "thumbnailer-7c9", Controller: ptr(true)}}},
			Spec: *tpl.DeepCopy(),
			Status: corev1.PodStatus{Phase: corev1.PodRunning, StartTime: ptr(metav1.NewTime(fixedNow.Add(-time.Hour))),
				Conditions:        []corev1.PodCondition{{Type: corev1.PodReady, Status: corev1.ConditionTrue}},
				ContainerStatuses: []corev1.ContainerStatus{{Name: "thumb", Ready: true}}},
		}
		p.Spec.NodeName = "node-1"
		p.Spec.Containers[0].Resources = corev1.ResourceRequirements{
			Limits: corev1.ResourceList{corev1.ResourceMemory: mem}, Requests: corev1.ResourceList{corev1.ResourceMemory: mem},
		}
		return p
	}
	oom := pod("thumbnailer-7c9-aaaaa")
	oom.Status.Conditions[0].Status = corev1.ConditionFalse
	oom.Status.ContainerStatuses = []corev1.ContainerStatus{{Name: "thumb", RestartCount: 6,
		State:                corev1.ContainerState{Waiting: &corev1.ContainerStateWaiting{Reason: "CrashLoopBackOff"}},
		LastTerminationState: corev1.ContainerState{Terminated: &corev1.ContainerStateTerminated{ExitCode: 137, Reason: "OOMKilled"}}}}
	other := pod("thumbnailer-7c9-bbbbb")
	objs := []runtime.Object{
		dep, rs, oom, other, node(),
		&corev1.LimitRange{
			ObjectMeta: metav1.ObjectMeta{Namespace: ns, Name: "mem-defaults"},
			Spec: corev1.LimitRangeSpec{Limits: []corev1.LimitRangeItem{{
				Type: corev1.LimitTypeContainer, Default: corev1.ResourceList{corev1.ResourceMemory: mem},
			}}},
		},
	}
	if withProbe {
		cs := &other.Status.ContainerStatuses[0]
		cs.RestartCount = 7
		cs.State = corev1.ContainerState{Running: &corev1.ContainerStateRunning{StartedAt: metav1.NewTime(fixedNow.Add(-2 * time.Minute))}}
		cs.LastTerminationState = corev1.ContainerState{Terminated: &corev1.ContainerStateTerminated{ExitCode: 137, Reason: "Error",
			StartedAt: metav1.NewTime(fixedNow.Add(-3 * time.Minute)), FinishedAt: metav1.NewTime(fixedNow.Add(-3*time.Minute + 21*time.Second))}}
		objs = append(objs, &corev1.Event{
			ObjectMeta: metav1.ObjectMeta{Namespace: ns, Name: "kill"},
			InvolvedObject: corev1.ObjectReference{Kind: "Pod", Namespace: ns, Name: other.Name, UID: other.UID,
				FieldPath: "spec.containers{thumb}"},
			Type: corev1.EventTypeNormal, Reason: "Killing", Count: 7,
			Message:        "Container thumb failed liveness probe, will be restarted",
			Source:         corev1.EventSource{Component: "kubelet"},
			FirstTimestamp: metav1.NewTime(fixedNow.Add(-30 * time.Minute)),
			LastTimestamp:  metav1.NewTime(fixedNow.Add(-3*time.Minute + 16*time.Second)),
		})
	}
	return objs
}

func limitsLogs() *fakeLogs {
	return &fakeLogs{streams: map[string]string{
		"prod/thumbnailer-7c9-aaaaa/thumb": "",
		"prod/thumbnailer-7c9-bbbbb/thumb": "",
	}}
}

func bundleLine(t *testing.T, stdout, kind, name string) string {
	t.Helper()
	for _, l := range strings.Split(stdout, "\n") {
		if strings.HasPrefix(l, "kind="+kind+" ") && strings.Contains(l, " name="+name+" ") {
			return l
		}
	}
	t.Fatalf("no %s about %s in:\n%s", kind, name, stdout)
	return ""
}

// TestBundleShowsTheLiveLimitTheTemplateNeverSet is the held-out
// thumbnailer: the spec section's template sets no limit, so its
// spec.container says what the live pods actually run with and which
// LimitRange put it there, and the OOM finding names the same limit.
func TestBundleShowsTheLiveLimitTheTemplateNeverSet(t *testing.T) {
	res := checktest.Run(t, testCommand(limitsLogs(), limitsObjects(false)...), "--workload=Deployment/prod/thumbnailer")
	if res.Code != emit.ExitData {
		t.Fatalf("exit %d: %s", res.Code, res.Stderr)
	}
	spec := bundleLine(t, res.Stdout, "spec.container", "thumbnailer")
	if !strings.HasSuffix(spec, " live_requests=\"memory=96Mi\" live_limits=\"memory=96Mi\" live_source=LimitRange/mem-defaults") {
		t.Errorf("spec.container = %s", spec)
	}
	if strings.Contains(spec, " limits=") {
		t.Errorf("the template sets no limit, yet: %s", spec)
	}
	oom := bundleLine(t, res.Stdout, "pod.crashloop", "thumbnailer-7c9-aaaaa")
	if !strings.HasSuffix(oom, " last_state=OOMKilled exit_code=137 limit=96Mi request=96Mi limit_source=LimitRange/mem-defaults") {
		t.Errorf("pod.crashloop = %s", oom)
	}
}

// TestBundleLiveResourcesMatchingTemplateAddNothing: pods that run
// with exactly what the template says (after the apiserver copies a
// limit into the unset request) carry no live_* fields.
func TestBundleLiveResourcesMatchingTemplateAddNothing(t *testing.T) {
	objs := limitsObjects(false)
	mem := resource.MustParse("96Mi")
	for _, o := range objs {
		switch v := o.(type) {
		case *appsv1.Deployment:
			v.Spec.Template.Spec.Containers[0].Resources.Limits = corev1.ResourceList{corev1.ResourceMemory: mem}
		case *corev1.Pod:
			if v.Labels["app"] == "thumb" {
				delete(v.Annotations, kube.LimitRangerAnnotation)
			}
		}
	}
	res := checktest.Run(t, testCommand(limitsLogs(), objs...), "--workload=Deployment/prod/thumbnailer")
	if spec := bundleLine(t, res.Stdout, "spec.container", "thumbnailer"); strings.Contains(spec, "live_") {
		t.Errorf("spec.container = %s", spec)
	}
}

// TestBundleLimitRangesRefused: a credential that cannot list
// LimitRanges still sees the live difference and that LimitRanger made
// it; the head names the refused read.
func TestBundleLimitRangesRefused(t *testing.T) {
	cs := fake.NewClientset(limitsObjects(false)...)
	checktest.RefuseRead(&cs.Fake, schema.GroupResource{Resource: "limitranges"})
	cmd := bundle.New(bundle.Deps{
		Client: func(context.Context) (kubernetes.Interface, error) { return cs, nil },
		Logs:   limitsLogs(),
		Now:    func() time.Time { return fixedNow },
	})
	res := checktest.Run(t, cmd, "--workload=Deployment/prod/thumbnailer")
	if res.Code != emit.ExitData {
		t.Fatalf("exit %d: %s", res.Code, res.Stderr)
	}
	head := bundleLine(t, res.Stdout, "bundle.target", "thumbnailer")
	if !strings.Contains(head, "skipped=limitranges") || !strings.Contains(head, "list limitranges") {
		t.Errorf("head = %s", head)
	}
	if spec := bundleLine(t, res.Stdout, "spec.container", "thumbnailer"); !strings.HasSuffix(spec, " live_source=LimitRange") {
		t.Errorf("spec.container = %s", spec)
	}
	if oom := bundleLine(t, res.Stdout, "pod.crashloop", "thumbnailer-7c9-aaaaa"); !strings.HasSuffix(oom, " limit_source=LimitRange") {
		t.Errorf("pod.crashloop = %s", oom)
	}
}

// TestBundleLivenessKillCarriesTheBudget: the bundle's own events read
// feeds the probe-kill evidence, so the delta finding carries the
// probe budget against the run.
func TestBundleLivenessKillCarriesTheBudget(t *testing.T) {
	res := checktest.Run(t, testCommand(limitsLogs(), limitsObjects(true)...), "--workload=Deployment/prod/thumbnailer")
	if res.Code != emit.ExitData {
		t.Fatalf("exit %d: %s", res.Code, res.Stderr)
	}
	kill := bundleLine(t, res.Stdout, "pod.crashloop", "thumbnailer-7c9-bbbbb")
	if !strings.HasSuffix(kill, " killed_by=liveness liveness_budget=20s(5s+3x5s) startup_probe=none ran=21s") {
		t.Errorf("pod.crashloop = %s", kill)
	}
}

func TestBundleLimitsContract(t *testing.T) {
	checktest.VerifyContract(t, testCommand(limitsLogs(), limitsObjects(true)...), "--workload=Deployment/prod/thumbnailer")
}
