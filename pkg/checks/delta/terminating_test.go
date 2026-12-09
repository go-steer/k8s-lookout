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

package delta

import (
	"strings"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"

	"github.com/go-steer/k8s-lookout/pkg/checks/checktest"
	"github.com/go-steer/k8s-lookout/pkg/emit"
)

// deletingPod is pod deleted so that its grace period ended pastGrace
// ago, holding finalizers.
func deletingPod(p *corev1.Pod, pastGrace time.Duration, finalizers ...string) *corev1.Pod {
	p.DeletionTimestamp = ptr(ago(pastGrace))
	p.DeletionGracePeriodSeconds = ptr(int64(30))
	p.Finalizers = finalizers
	p.Spec.NodeName = "node-0"
	p.Spec.Containers = []corev1.Container{{Name: "app"}}
	return p
}

// exitedPod is a pod whose only container the kubelet stopped on
// deletion: it set the terminal phase, Succeeded on exit 0.
func exitedPod(ns, name string, phase corev1.PodPhase, exitCode int32) *corev1.Pod {
	p := basePod(ns, name)
	p.Status.Phase = phase
	p.Status.ContainerStatuses = []corev1.ContainerStatus{{
		Name: "app",
		State: corev1.ContainerState{Terminated: &corev1.ContainerStateTerminated{
			Reason: "Completed", ExitCode: exitCode,
		}},
	}}
	return p
}

func stsPod(p *corev1.Pod, sts string) *corev1.Pod {
	p.OwnerReferences = []metav1.OwnerReference{{Kind: "StatefulSet", Name: sts, Controller: ptr(true)}}
	return p
}

// records runs the command and returns its finding lines by
// kind/name, after checking the output against the declared contract.
func records(t *testing.T, objs ...runtime.Object) map[string]map[string]string {
	t.Helper()
	res := checktest.Run(t, testCommand(objs...))
	if res.Code != emit.ExitData {
		t.Fatalf("exit = %d, stderr: %s", res.Code, res.Stderr)
	}
	if err := checktest.Verify(newCommand(nil, nil), res.Stdout, emit.FormatLogfmt); err != nil {
		t.Fatalf("contract: %v\n%s", err, res.Stdout)
	}
	out := map[string]map[string]string{}
	lines := strings.Split(strings.TrimSuffix(res.Stdout, "\n"), "\n")
	for _, line := range lines[:len(lines)-1] {
		rec := parseLogfmtLine(t, line)
		out[rec["kind"]+"/"+rec["name"]] = rec
	}
	return out
}

// TestStuckDeletionSaysWhatHoldsThePod is #908: a pod held by a
// finalizer reads Succeeded or Failed once its containers exit, so it
// was silent, or reported as a crash. Now it is pod.terminating with
// the finalizer by name and running=0/1, the fact that rules the
// kubelet out.
func TestStuckDeletionSaysWhatHoldsThePod(t *testing.T) {
	got := records(t,
		deletingPod(exitedPod("prod", "done-0", corev1.PodSucceeded, 0), 6*time.Minute, "example.com/protect"),
		deletingPod(exitedPod("prod", "failed-0", corev1.PodFailed, 143), 6*time.Minute, "example.com/protect"),
		deletingPod(healthyPod("prod", "running-0"), 3*time.Minute),
		// Inside the grace period, or just past it: normal shutdown.
		deletingPod(healthyPod("prod", "grace-0"), -10*time.Second),
		deletingPod(exitedPod("prod", "fresh-0", corev1.PodSucceeded, 0), 30*time.Second, "example.com/protect"),
	)
	done := got["pod.terminating/done-0"]
	if done == nil {
		t.Fatalf("a Succeeded pod held by a finalizer must be pod.terminating; got %v", got)
	}
	for k, want := range map[string]string{
		"severity": "warning", "reason": "Terminating",
		"deleting_for": "6m0s", "finalizers": "example.com/protect", "running": "0/1", "node": "node-0",
	} {
		if done[k] != want {
			t.Errorf("done-0 %s = %q, want %q", k, done[k], want)
		}
	}
	if !strings.Contains(done["message"], "every container has exited") {
		t.Errorf("message = %q, want it to say the containers have exited", done["message"])
	}
	if got["pod.failed/failed-0"] != nil || got["pod.terminating/failed-0"] == nil {
		t.Errorf("a Failed pod held in deletion is pod.terminating, not pod.failed: %v", got)
	}
	run := got["pod.terminating/running-0"]
	if run == nil || run["running"] != "1/1" || run["finalizers"] != "" ||
		!strings.Contains(run["message"], "still running past the grace period") {
		t.Errorf("running-0 = %v, want running=1/1, no finalizers, containers still running", run)
	}
	for _, name := range []string{"grace-0", "fresh-0"} {
		for k := range got {
			if strings.HasSuffix(k, "/"+name) {
				t.Errorf("%s is shutting down normally, got %s", name, k)
			}
		}
	}
}

// TestStatefulSetRolloutNamesItsPodStuckInDeletion: the controller
// recreates ordinal 2 only once web-2's object is gone, so the
// StatefulSet's rollout finding names it.
func TestStatefulSetRolloutNamesItsPodStuckInDeletion(t *testing.T) {
	sts := rolloutStatefulSet("prod", "web")
	sts.Status.ReadyReplicas = 2
	got := records(t,
		sts,
		stsPod(healthyPod("prod", "web-0"), "web"),
		stsPod(healthyPod("prod", "web-1"), "web"),
		stsPod(deletingPod(exitedPod("prod", "web-2", corev1.PodSucceeded, 0), 10*time.Minute, "example.com/protect"), "web"),
	)
	r := got["workload.rollout/web"]
	if r == nil || r["terminating_pods"] != "web-2" {
		t.Fatalf("workload.rollout/web = %v, want terminating_pods=web-2", r)
	}
	if got["pod.terminating/web-2"] == nil {
		t.Errorf("web-2 must also be its own pod.terminating: %v", got)
	}
}

// TestStuckDeletionNamesANodeThatCannotConfirmIt: the kubelet of a
// NotReady or deleted node never confirms the deletion, and its last
// report is all running= can say.
func TestStuckDeletionNamesANodeThatCannotConfirmIt(t *testing.T) {
	onLost := deletingPod(healthyPod("prod", "lost-0"), 5*time.Minute)
	onGone := deletingPod(healthyPod("prod", "gone-0"), 5*time.Minute)
	onGone.Spec.NodeName = "node-9"
	onFine := deletingPod(exitedPod("prod", "held-0", corev1.PodSucceeded, 0), 5*time.Minute, "example.com/protect")
	onFine.Spec.NodeName = "node-1"
	fs := ScanObjects(testNow, Config{}, Objects{
		Pods:           []corev1.Pod{*onLost, *onGone, *onFine},
		PlacementNodes: []corev1.Node{*notReadyNode("node-0"), *healthyNode("node-1")},
	})
	want := map[string]string{"lost-0": "Unknown", "gone-0": "missing", "held-0": ""}
	for _, f := range fs {
		if f.Kind != kindPodTerminating {
			continue
		}
		got := ""
		for _, d := range f.Details {
			if d.Key == detailNodeReady {
				got = d.Value
			}
		}
		if got != want[f.Name] {
			t.Errorf("%s node_ready = %q, want %q", f.Name, got, want[f.Name])
		}
		delete(want, f.Name)
	}
	if len(want) > 0 {
		t.Errorf("no pod.terminating for %v", want)
	}
	// Without Nodes nothing is claimed about them.
	for _, f := range ScanObjects(testNow, Config{}, Objects{Pods: []corev1.Pod{*onGone}}) {
		for _, d := range f.Details {
			if d.Key == detailNodeReady {
				t.Errorf("node_ready=%s claimed without reading the Nodes", d.Value)
			}
		}
	}
}

func TestRunningContainersCountsSidecars(t *testing.T) {
	p := healthyPod("prod", "p")
	p.Spec.Containers = []corev1.Container{{Name: "app"}}
	p.Spec.InitContainers = []corev1.Container{
		{Name: "setup"},
		{Name: "proxy", RestartPolicy: ptr(corev1.ContainerRestartPolicyAlways)},
	}
	p.Status.InitContainerStatuses = []corev1.ContainerStatus{
		{Name: "setup", State: corev1.ContainerState{Terminated: &corev1.ContainerStateTerminated{}}},
		{Name: "proxy", State: corev1.ContainerState{Running: &corev1.ContainerStateRunning{}}},
	}
	if running, total := runningContainers(p); running != 2 || total != 2 {
		t.Errorf("runningContainers = %d/%d, want 2/2 (app and the proxy sidecar)", running, total)
	}
}
