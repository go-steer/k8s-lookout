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

// Why the container's last run ended (#899): the effective memory
// limit an OOM kill hit and where it came from, and the probe budget
// behind a liveness kill.

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/go-steer/k8s-lookout/pkg/checks"
	"github.com/go-steer/k8s-lookout/pkg/checks/checktest"
	"github.com/go-steer/k8s-lookout/pkg/checks/state"
	"github.com/go-steer/k8s-lookout/pkg/emit"
	"github.com/go-steer/k8s-lookout/pkg/kube"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/kubernetes/fake"
)

// --- fixtures ---------------------------------------------------------------

// oomLimitPod is an OOM-killed container whose live spec holds a
// memory limit and request; annotated, LimitRanger set both.
func oomLimitPod(name, limit string, annotated bool) *corev1.Pod {
	p := oomPod("shop", name)
	c := corev1.Container{Name: "worker"}
	if limit != "" {
		q := resource.MustParse(limit)
		c.Resources = corev1.ResourceRequirements{
			Limits:   corev1.ResourceList{corev1.ResourceMemory: q},
			Requests: corev1.ResourceList{corev1.ResourceMemory: q},
		}
	}
	p.Spec.Containers = []corev1.Container{c}
	if annotated {
		p.Annotations = map[string]string{kube.LimitRangerAnnotation: "LimitRanger plugin set: memory request for container worker; memory limit for container worker"}
	}
	return p
}

// memLimitRange defaults container memory to limit in ns shop.
func memLimitRange(name, limit string) *corev1.LimitRange {
	q := resource.MustParse(limit)
	return &corev1.LimitRange{
		ObjectMeta: metav1.ObjectMeta{Namespace: "shop", Name: name},
		Spec: corev1.LimitRangeSpec{Limits: []corev1.LimitRangeItem{{
			Type:    corev1.LimitTypeContainer,
			Default: corev1.ResourceList{corev1.ResourceMemory: q},
		}}},
	}
}

// slowStarter is a container the kubelet keeps killing for failing its
// liveness probe: delay 10s, period 10s, threshold 3, no startup
// probe; its last run lasted 38s and ended in SIGKILL.
func slowStarter(name string) *corev1.Pod {
	p := crashloopPod("shop", name)
	p.UID = types.UID("uid-" + name)
	p.Spec.Containers = []corev1.Container{{
		Name: "app",
		LivenessProbe: &corev1.Probe{
			ProbeHandler:        corev1.ProbeHandler{HTTPGet: &corev1.HTTPGetAction{Path: "/healthz"}},
			InitialDelaySeconds: 10, PeriodSeconds: 10, FailureThreshold: 3,
		},
	}}
	p.Status.ContainerStatuses[0].LastTerminationState.Terminated = &corev1.ContainerStateTerminated{
		Reason: "Error", ExitCode: 137,
		StartedAt: ago(3 * time.Minute), FinishedAt: ago(3*time.Minute - 38*time.Second),
	}
	return p
}

const livenessRefused = `Liveness probe failed: Get "http://10.4.0.7:8080/healthz": dial tcp 10.4.0.7:8080: connect: connection refused`

func livenessKilling(pod *corev1.Pod, probe string) *corev1.Event {
	return podEventFor(pod, corev1.EventTypeNormal, "Killing",
		"Container app failed "+probe+" probe, will be restarted", "app", 6, 20*time.Minute, 3*time.Minute-30*time.Second)
}

func livenessUnhealthy(pod *corev1.Pod) *corev1.Event {
	return podEventFor(pod, corev1.EventTypeWarning, "Unhealthy", livenessRefused, "app", 18, 20*time.Minute, 3*time.Minute-30*time.Second)
}

// findingLine returns the stdout line of the finding about name.
func findingLine(t *testing.T, stdout, name string) map[string]string {
	t.Helper()
	for _, line := range strings.Split(strings.TrimSuffix(stdout, "\n"), "\n") {
		rec := parseLogfmtLine(t, line)
		if rec["name"] == name {
			return rec
		}
	}
	t.Fatalf("no finding about %s in:\n%s", name, stdout)
	return nil
}

func listed(cs *fake.Clientset, resource string) bool {
	for _, a := range cs.Actions() {
		if a.GetVerb() == "list" && a.GetResource().Resource == resource {
			return true
		}
	}
	return false
}

func fakeCommand(cs *fake.Clientset) checks.Command {
	return newCommand(func(context.Context) (kubernetes.Interface, error) { return cs, nil }, func() time.Time { return testNow })
}

// --- effective limits --------------------------------------------------------

// TestOOMKillNamesTheLimitRangeThatSetIt is the held-out shape: the
// Deployment sets no limit, a LimitRange defaulted 96Mi at admission,
// and the container OOMs at it. The finding names the limit and the
// LimitRange, so nobody has to infer either.
func TestOOMKillNamesTheLimitRangeThatSetIt(t *testing.T) {
	res := deltaWith(t, []runtime.Object{oomLimitPod("thumbnailer-1", "96Mi", true), memLimitRange("mem-defaults", "96Mi")}, "--only=pods")
	want := `kind=pod.oomkilled severity=warning namespace=shop kind_of_object=Pod name=thumbnailer-1 reason=OOMKilled fingerprint=sha256:`
	line := strings.Split(res.Stdout, "\n")[0]
	if !strings.HasPrefix(line, want) || !strings.HasSuffix(line, " container=worker restarts=3 exit_code=137 limit=96Mi request=96Mi limit_source=LimitRange/mem-defaults") {
		t.Errorf("line = %s", line)
	}
}

// TestOOMKillUnderASpecLimit: a limit the Pod was created with reads
// limit_source=spec, and costs no LimitRange read.
func TestOOMKillUnderASpecLimit(t *testing.T) {
	cs := fake.NewClientset(oomLimitPod("api-1", "512Mi", false), memLimitRange("mem-defaults", "96Mi"))
	res := checktest.Run(t, fakeCommand(cs), "--only=pods")
	rec := findingLine(t, res.Stdout, "api-1")
	if rec["limit"] != "512Mi" || rec["request"] != "512Mi" || rec["limit_source"] != "spec" {
		t.Errorf("finding = %v", rec)
	}
	if listed(cs, "limitranges") {
		t.Error("listed LimitRanges with no defaulted limit to name")
	}
}

// TestOOMKillWithoutALimit: no memory limit means the node's memory,
// not the container's, ran out — limit=none, and no source to name.
func TestOOMKillWithoutALimit(t *testing.T) {
	res := deltaWith(t, []runtime.Object{oomLimitPod("batch-1", "", false)}, "--only=pods")
	rec := findingLine(t, res.Stdout, "batch-1")
	if rec["limit"] != "none" {
		t.Errorf("limit = %q, want none", rec["limit"])
	}
	if _, ok := rec["request"]; ok {
		t.Errorf("request present without one: %v", rec)
	}
	if _, ok := rec["limit_source"]; ok {
		t.Errorf("limit_source present without a limit: %v", rec)
	}
}

// TestOOMCrashLoopCarriesTheLimit: an OOM kill the kubelet has turned
// into CrashLoopBackOff is pod.crashloop, and the limit rides there.
func TestOOMCrashLoopCarriesTheLimit(t *testing.T) {
	p := oomLimitPod("thumbnailer-2", "96Mi", true)
	p.Status.ContainerStatuses[0].Ready = false
	p.Status.ContainerStatuses[0].State = corev1.ContainerState{Waiting: &corev1.ContainerStateWaiting{Reason: "CrashLoopBackOff"}}
	res := deltaWith(t, []runtime.Object{p, memLimitRange("mem-defaults", "96Mi")}, "--only=pods")
	rec := findingLine(t, res.Stdout, "thumbnailer-2")
	if rec["kind"] != "pod.crashloop" || rec["last_state"] != "OOMKilled" || rec["limit"] != "96Mi" || rec["limit_source"] != "LimitRange/mem-defaults" {
		t.Errorf("finding = %v", rec)
	}
}

// TestLimitSourcePrefersTheMatchingLimitRange: two LimitRanges both
// default memory; the one whose default is the Pod's value is named.
func TestLimitSourcePrefersTheMatchingLimitRange(t *testing.T) {
	res := deltaWith(t, []runtime.Object{
		oomLimitPod("thumbnailer-3", "96Mi", true),
		memLimitRange("a-generous", "1Gi"),
		memLimitRange("b-tight", "96Mi"),
	}, "--only=pods")
	if rec := findingLine(t, res.Stdout, "thumbnailer-3"); rec["limit_source"] != "LimitRange/b-tight" {
		t.Errorf("limit_source = %q, want LimitRange/b-tight", rec["limit_source"])
	}
}

// TestLimitRangesRefusedKeepsTheClaim: a credential that cannot list
// LimitRanges still learns the limit was defaulted; the name is what
// is lost, and a read.unavailable record says so.
func TestLimitRangesRefusedKeepsTheClaim(t *testing.T) {
	cs := fake.NewClientset(oomLimitPod("thumbnailer-4", "96Mi", true))
	asked := checktest.RefuseRead(&cs.Fake, schema.GroupResource{Resource: "limitranges"})
	res := checktest.Run(t, fakeCommand(cs), "--only=pods")
	if res.Code != emit.ExitData || !asked() {
		t.Fatalf("exit %d (asked %v): %s", res.Code, asked(), res.Stderr)
	}
	lines := strings.Split(strings.TrimSuffix(res.Stdout, "\n"), "\n")
	rec := parseLogfmtLine(t, lines[0])
	if rec["kind"] != checks.KindReadUnavailable || !strings.Contains(rec["message"], "list limitranges") ||
		!strings.Contains(rec["message"], "limit_source=LimitRange without the LimitRange's name") {
		t.Errorf("refusal record = %v", rec)
	}
	if rec := findingLine(t, res.Stdout, "thumbnailer-4"); rec["limit_source"] != "LimitRange" {
		t.Errorf("limit_source = %q, want the bare LimitRange", rec["limit_source"])
	}
}

// --- probe kills ------------------------------------------------------------

// TestLivenessKillCarriesTheBudget is the slow starter: the kubelet
// says it restarted the container for its liveness probe, and the
// finding carries what to weigh — a 40s budget, no startup probe, a
// 38s run — with the probe's own output as the message.
func TestLivenessKillCarriesTheBudget(t *testing.T) {
	pod := slowStarter("stock-index-1")
	res := deltaWith(t, []runtime.Object{pod, livenessKilling(pod, "liveness"), livenessUnhealthy(pod)}, "--only=pods")
	line := strings.Split(res.Stdout, "\n")[0]
	wantHead := `kind=pod.crashloop severity=critical namespace=shop kind_of_object=Pod name=stock-index-1 reason=CrashLoopBackOff message="` + strings.ReplaceAll(livenessRefused, `"`, `\"`) + `" fingerprint=`
	wantTail := ` container=app restarts=12 last_state=Error exit_code=137 killed_by=liveness liveness_budget=40s(10s+3x10s) startup_probe=none ran=38s`
	if !strings.HasPrefix(line, wantHead) || !strings.HasSuffix(line, wantTail) {
		t.Errorf("line = %s\nwant %s…%s", line, wantHead, wantTail)
	}
}

// TestLivenessKillFromUnhealthyEventsAlone: the kubelet's spam filter
// can eat the Killing event; liveness failures in the run that ended
// with a stopped-container exit code still say it.
func TestLivenessKillFromUnhealthyEventsAlone(t *testing.T) {
	pod := slowStarter("stock-index-2")
	pod.Status.ContainerStatuses[0].LastTerminationState.Terminated.ExitCode = 143
	res := deltaWith(t, []runtime.Object{pod, livenessUnhealthy(pod)}, "--only=pods")
	if rec := findingLine(t, res.Stdout, "stock-index-2"); rec["killed_by"] != "liveness" {
		t.Errorf("finding = %v", rec)
	}
}

// TestProbeKillLookAlikes: a crash loop that is not a probe kill
// carries none of it.
func TestProbeKillLookAlikes(t *testing.T) {
	// The process exited 1 on its own; liveness failures alongside
	// it are not what stopped it.
	crashed := slowStarter("crashes-1")
	crashed.Status.ContainerStatuses[0].LastTerminationState.Terminated.ExitCode = 1
	// The liveness kills are from before the last run: the container
	// now dies some other way.
	old := slowStarter("old-kills-1")
	oldKill := livenessKilling(old, "liveness")
	oldKill.FirstTimestamp, oldKill.LastTimestamp = ago(50*time.Minute), ago(45*time.Minute)
	// No probe events at all.
	plain := slowStarter("plain-1")
	res := deltaWith(t, []runtime.Object{crashed, livenessUnhealthy(crashed), old, oldKill, plain}, "--only=pods")
	for _, name := range []string{"crashes-1", "old-kills-1", "plain-1"} {
		rec := findingLine(t, res.Stdout, name)
		if rec["kind"] != "pod.crashloop" {
			t.Errorf("%s: kind = %q", name, rec["kind"])
		}
		for _, k := range []string{"killed_by", "liveness_budget", "startup_probe", "ran"} {
			if _, ok := rec[k]; ok {
				t.Errorf("%s carries %s: %v", name, k, rec)
			}
		}
	}
}

// TestStartupProbeKill: a startup probe that runs out kills too, and
// the finding names it and its budget.
func TestStartupProbeKill(t *testing.T) {
	pod := slowStarter("warmup-1")
	pod.Spec.Containers[0].StartupProbe = &corev1.Probe{PeriodSeconds: 5, FailureThreshold: 6}
	res := deltaWith(t, []runtime.Object{pod, livenessKilling(pod, "startup")}, "--only=pods")
	rec := findingLine(t, res.Stdout, "warmup-1")
	if rec["killed_by"] != "startup" || rec["startup_probe"] != "30s(0s+6x5s)" || rec["liveness_budget"] != "40s(10s+3x10s)" ||
		rec["message"] != "Container app failed startup probe, will be restarted" {
		t.Errorf("finding = %v", rec)
	}
}

// TestProbeKilledRunningPodIsRead: a container with no readiness probe
// reads Ready the moment it restarts, so status alone never sends its
// pod for events. A recent restart under a liveness probe does.
func TestProbeKilledRunningPodIsRead(t *testing.T) {
	pod := slowStarter("churn-1")
	cs := &pod.Status.ContainerStatuses[0]
	cs.Ready, cs.RestartCount = true, 6
	cs.State = corev1.ContainerState{Running: &corev1.ContainerStateRunning{StartedAt: ago(20 * time.Minute)}}
	cs.LastTerminationState.Terminated.StartedAt = ago(21 * time.Minute)
	cs.LastTerminationState.Terminated.FinishedAt = ago(20*time.Minute + 22*time.Second)
	kill := livenessKilling(pod, "liveness")
	kill.LastTimestamp = ago(20*time.Minute + 25*time.Second)
	res := deltaWith(t, []runtime.Object{pod, kill}, "--only=pods")
	rec := findingLine(t, res.Stdout, "churn-1")
	if rec["kind"] != "pod.restarts" || rec["killed_by"] != "liveness" || rec["ran"] != "38s" {
		t.Errorf("finding = %v", rec)
	}

	// An hour on, the events have expired and the read would find
	// nothing: it is not made.
	old := pod.DeepCopy()
	old.Status.ContainerStatuses[0].LastTerminationState.Terminated.FinishedAt = ago(2 * time.Hour)
	c := fake.NewClientset(old)
	checktest.Run(t, fakeCommand(c), "--only=pods")
	if listed(c, "events") {
		t.Error("listed events for a restart older than their retention")
	}
}

// TestProbeKillWithTrimmedProbes is the sentinel's enrichment: its
// cache drops probes, so the kill is reported without budgets rather
// than as a container with no startup probe.
func TestProbeKillWithTrimmedProbes(t *testing.T) {
	pod := slowStarter("stock-index-3")
	pod.Spec.Containers[0].LivenessProbe = nil
	fs := ScanObjects(testNow, Config{}, Objects{Pods: []corev1.Pod{*pod}, Events: []corev1.Event{*livenessKilling(pod, "liveness")}})
	if len(fs) != 1 {
		t.Fatalf("got %+v", fs)
	}
	got := map[string]string{}
	for _, d := range fs[0].Details {
		got[d.Key] = d.Value
	}
	if got["killed_by"] != "liveness" || got["ran"] != "38s" {
		t.Errorf("details = %v", got)
	}
	for _, k := range []string{"liveness_budget", "startup_probe"} {
		if _, ok := got[k]; ok {
			t.Errorf("%s claimed from a trimmed spec: %v", k, got)
		}
	}
}

// TestScanObjectsNamesTheLimitRange is the bundle's path: the caller's
// LimitRange index names the source.
func TestScanObjectsNamesTheLimitRange(t *testing.T) {
	cs := fake.NewClientset(memLimitRange("mem-defaults", "96Mi"))
	lrs, _, err := state.LoadLimitRanges(context.Background(), cs, "shop")
	if err != nil {
		t.Fatal(err)
	}
	pod := oomLimitPod("thumbnailer-5", "96Mi", true)
	for _, tc := range []struct {
		objs Objects
		want string
	}{
		{Objects{Pods: []corev1.Pod{*pod}, LimitRanges: lrs}, "LimitRange/mem-defaults"},
		{Objects{Pods: []corev1.Pod{*pod}}, "LimitRange"},
	} {
		fs := ScanObjects(testNow, Config{}, tc.objs)
		if len(fs) != 1 || findingDetail(fs[0], "limit_source") != tc.want {
			t.Errorf("got %+v, want limit_source=%s", fs, tc.want)
		}
	}
}

func TestProbeBudget(t *testing.T) {
	for _, tc := range []struct {
		probe corev1.Probe
		want  string
	}{
		{corev1.Probe{}, "30s(0s+3x10s)"},
		{corev1.Probe{InitialDelaySeconds: 10, PeriodSeconds: 10, FailureThreshold: 3, TimeoutSeconds: 5}, "40s(10s+3x10s)"},
		// A probe that hangs takes its timeout to fail.
		{corev1.Probe{PeriodSeconds: 5, FailureThreshold: 3, TimeoutSeconds: 15}, "45s(0s+3x15s)"},
	} {
		if got := probeBudget(&tc.probe); got != tc.want {
			t.Errorf("probeBudget(%+v) = %s, want %s", tc.probe, got, tc.want)
		}
	}
}

// TestTerminationContract round-trips the new details through the §13
// contract: every key is declared in the glossary.
func TestTerminationContract(t *testing.T) {
	pod := slowStarter("stock-index-4")
	checktest.VerifyContract(t, testCommand(
		pod, livenessKilling(pod, "liveness"), livenessUnhealthy(pod),
		oomLimitPod("thumbnailer-6", "96Mi", true), memLimitRange("mem-defaults", "96Mi"),
		oomLimitPod("batch-2", "", false),
	))
}

// TestProbeKillMessageIsSanitized: the probe's failure output is
// cluster-authored and becomes the finding's message, so it passes the
// sanitizer. An exec probe that echoes a token is the shape.
func TestProbeKillMessageIsSanitized(t *testing.T) {
	pod := slowStarter("stock-index-5")
	ev := livenessUnhealthy(pod)
	ev.Message = "Liveness probe failed: curl -H Authorization: Bearer c2VjcmV0dG9rZW52YWx1ZQ returned 401"
	res := deltaWith(t, []runtime.Object{pod, livenessKilling(pod, "liveness"), ev}, "--only=pods")
	if strings.Contains(res.Stdout, "c2VjcmV0dG9rZW52YWx1ZQ") || !strings.Contains(res.Stdout, emit.Redacted) {
		t.Errorf("token reached stdout:\n%s", res.Stdout)
	}
}
