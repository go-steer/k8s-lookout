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

// Event evidence: young pods a Warning event explains (#879), the
// young= note for the ones it does not, and readiness flapping (#880).

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/go-steer/k8s-lookout/pkg/checks"
	"github.com/go-steer/k8s-lookout/pkg/checks/checktest"
	"github.com/go-steer/k8s-lookout/pkg/emit"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/kubernetes/fake"
	k8stesting "k8s.io/client-go/testing"
)

// --- fixtures ---------------------------------------------------------------

// creatingPod is a scheduled pod still in ContainerCreating, age old.
func creatingPod(ns, name string, age time.Duration) *corev1.Pod {
	p := basePod(ns, name)
	p.UID = types.UID("uid-" + name)
	p.CreationTimestamp = ago(age)
	p.Spec.NodeName = "node-1"
	p.Status = corev1.PodStatus{
		Phase: corev1.PodPending,
		Conditions: []corev1.PodCondition{
			{Type: corev1.PodScheduled, Status: corev1.ConditionTrue},
		},
		ContainerStatuses: []corev1.ContainerStatus{{
			Name:  "app",
			State: corev1.ContainerState{Waiting: &corev1.ContainerStateWaiting{Reason: "ContainerCreating"}},
		}},
	}
	return p
}

// podEventFor is a kubelet-shaped Event about pod.
func podEventFor(pod *corev1.Pod, typ, reason, message, container string, count int32, first, last time.Duration) *corev1.Event {
	ev := &corev1.Event{
		ObjectMeta: metav1.ObjectMeta{Namespace: pod.Namespace, Name: pod.Name + "." + strings.ToLower(reason)},
		InvolvedObject: corev1.ObjectReference{
			Kind: "Pod", Namespace: pod.Namespace, Name: pod.Name, UID: pod.UID,
		},
		Type:           typ,
		Reason:         reason,
		Message:        message,
		Count:          count,
		FirstTimestamp: ago(first),
		LastTimestamp:  ago(last),
	}
	if container != "" {
		ev.InvolvedObject.FieldPath = "spec.containers{" + container + "}"
	}
	return ev
}

// flapperPod is probe-flap's pod (examples/scenarios/probe-flap): Running
// ten minutes with zero restarts and a readiness probe every 2s that
// takes it down on one failure. ready and lastFlip set the one instant
// this read sees.
func flapperPod(ready bool, lastFlip time.Duration) *corev1.Pod {
	p := basePod("demo", "flapper-7d4b9")
	p.UID = "uid-flapper"
	p.CreationTimestamp = ago(10 * time.Minute)
	p.Status.StartTime = ptr(ago(10 * time.Minute))
	p.Spec.Containers = []corev1.Container{{
		Name: "flapper",
		ReadinessProbe: &corev1.Probe{
			ProbeHandler:  corev1.ProbeHandler{HTTPGet: &corev1.HTTPGetAction{Path: "/"}},
			PeriodSeconds: 2, FailureThreshold: 1, SuccessThreshold: 1,
		},
	}}
	status := corev1.ConditionFalse
	if ready {
		status = corev1.ConditionTrue
	}
	p.Status.Conditions = []corev1.PodCondition{{
		Type: corev1.PodReady, Status: status, LastTransitionTime: ago(lastFlip),
	}}
	p.Status.ContainerStatuses = []corev1.ContainerStatus{{
		Name: "flapper", Ready: ready,
		State: corev1.ContainerState{Running: &corev1.ContainerStateRunning{StartedAt: ago(10 * time.Minute)}},
	}}
	return p
}

const flap503 = "Readiness probe failed: HTTP probe failed with statuscode: 503"

// flapperEvent is the one Unhealthy event the kubelet keeps for it:
// count capped at the spam filter's burst of 25, first failure nine
// minutes ago.
func flapperEvent(pod *corev1.Pod, last time.Duration) *corev1.Event {
	return podEventFor(pod, corev1.EventTypeWarning, "Unhealthy", flap503, "flapper", 25, 9*time.Minute, last)
}

// deltaWith runs triage delta over objs and returns the command result.
func deltaWith(t *testing.T, objs []runtime.Object, args ...string) checktest.Result {
	t.Helper()
	res := checktest.Run(t, testCommand(objs...), args...)
	if res.Code != emit.ExitData {
		t.Fatalf("exit = %d, stderr: %s", res.Code, res.Stderr)
	}
	return res
}

// --- #879: young pods ------------------------------------------------------

// TestYoungPodAWarningEventExplainsIsReported is config-storm: a pod
// two minutes old, stuck in ContainerCreating on a deleted ConfigMap.
// The grace would have called the cluster clean; the FailedMount the
// kubelet keeps re-reporting says it is not starting, it is stuck. The
// reason stays the status's (Pending) so the fingerprint does not move
// when the pod crosses the grace; the event is a detail and lends the
// message.
func TestYoungPodAWarningEventExplainsIsReported(t *testing.T) {
	pod := creatingPod("prod", "consumer-a-1", 2*time.Minute)
	mount := podEventFor(pod, corev1.EventTypeWarning, "FailedMount",
		`MountVolume.SetUp failed for volume "config" : configmap "shared-config" not found`, "", 4, 2*time.Minute, 30*time.Second)
	res := deltaWith(t, []runtime.Object{pod, mount}, "--only=pods")
	want := `kind=pod.pending severity=warning namespace=prod kind_of_object=Pod name=consumer-a-1 reason=Pending message="MountVolume.SetUp failed for volume \"config\" : configmap \"shared-config\" not found" fingerprint=` +
		fingerprintOf(t, res.Stdout) + ` age=2m0s event=FailedMount`
	if got := strings.Split(res.Stdout, "\n")[0]; got != want {
		t.Errorf("got  %s\nwant %s", got, want)
	}
	if strings.Contains(res.Stdout, "young=") {
		t.Errorf("an explained pod is not unjudged:\n%s", res.Stdout)
	}
	// Same pod past the grace: same finding, same fingerprint.
	old := creatingPod("prod", "consumer-a-1", 20*time.Minute)
	resOld := deltaWith(t, []runtime.Object{old, mount}, "--only=pods")
	if a, b := fingerprintOf(t, res.Stdout), fingerprintOf(t, resOld.Stdout); a != b {
		t.Errorf("fingerprint moved across the grace: %s vs %s", a, b)
	}
}

func fingerprintOf(t *testing.T, out string) string {
	t.Helper()
	return parseLogfmtLine(t, strings.Split(out, "\n")[0])["fingerprint"]
}

// TestYoungPodWithoutEvidenceIsCountedNotCalledClean: the grace still
// absorbs normal startup, but the summary says how many pods it held
// back, so findings=0 never silently means "too new to judge".
func TestYoungPodWithoutEvidenceIsCountedNotCalledClean(t *testing.T) {
	res := deltaWith(t, []runtime.Object{
		creatingPod("prod", "fresh-1", time.Minute),
		pendingPod("prod", "fresh-2", time.Minute, false),
		healthyPod("prod", "ok-1"),
	}, "--only=pods")
	if want := "scanned=3 findings=0 elapsed=100ms young=2\n"; res.Stdout != want {
		t.Errorf("stdout = %q, want %q", res.Stdout, want)
	}
}

// TestPendingAgeZeroJudgesEveryPod is #879 (c): 0 means no grace, and
// was rejected outright as "must be positive" — seven times in the
// eval, by agents trying to widen exactly this window.
func TestPendingAgeZeroJudgesEveryPod(t *testing.T) {
	got, _ := runFindings(t, testCommand(creatingPod("prod", "fresh-1", time.Minute)), "--only=pods", "--pending-age=0")
	assertFindings(t, got, []finding{{"pod.pending", "fresh-1", "warning"}})
	res := deltaWith(t, []runtime.Object{creatingPod("prod", "fresh-1", time.Minute)}, "--only=pods", "--pending-age=0s")
	if strings.Contains(res.Stdout, "young=") {
		t.Errorf("no grace, nothing held back by it:\n%s", res.Stdout)
	}
}

// TestStaleWarningEventDoesNotReportYoungPod is the look-alike: a
// Warning event about a failure the pod has since got past.
func TestStaleWarningEventDoesNotReportYoungPod(t *testing.T) {
	scheduled := creatingPod("prod", "was-unschedulable", time.Minute)
	other := creatingPod("prod", "recreated", time.Minute)
	previous := other.DeepCopy()
	previous.UID = "uid-previous-incarnation"
	scaling := pendingPod("prod", "awaiting-node", time.Minute, true)
	scaling.UID = "uid-awaiting-node"
	started := creatingPod("prod", "mounted", time.Minute)
	started.Status.InitContainerStatuses = []corev1.ContainerStatus{{
		Name: "setup", State: corev1.ContainerState{Running: &corev1.ContainerStateRunning{StartedAt: ago(10 * time.Second)}},
	}}
	res := deltaWith(t, []runtime.Object{
		// Unschedulable once, scheduled since.
		scheduled,
		podEventFor(scheduled, corev1.EventTypeWarning, "FailedScheduling", "0/3 nodes are available", "", 2, time.Minute, 50*time.Second),
		// The event is about a pod of the same name that no longer exists.
		other,
		podEventFor(previous, corev1.EventTypeWarning, "FailedMount", "configmap not found", "", 3, 3*time.Minute, 2*time.Minute),
		// Unschedulable, and the autoscaler is adding a node for it.
		scaling,
		podEventFor(scaling, corev1.EventTypeWarning, "FailedScheduling", "0/3 nodes are available", "", 2, time.Minute, 5*time.Second),
		podEventFor(scaling, corev1.EventTypeNormal, "TriggeredScaleUp", "pod triggered scale-up", "", 1, 50*time.Second, 50*time.Second),
		// The mount failed once; an init container is running, so it has
		// since succeeded.
		started,
		podEventFor(started, corev1.EventTypeWarning, "FailedMount", "timed out waiting for the condition", "", 1, 40*time.Second, 40*time.Second),
	}, "--only=pods")
	if want := "scanned=4 findings=0 elapsed=100ms young=4\n"; res.Stdout != want {
		t.Errorf("stdout = %q, want %q", res.Stdout, want)
	}
}

// TestYoungNotReadyAfterReadyIsReported: a two-minute-old pod that had
// come up and fell back on a failing readiness probe is not starting.
func TestYoungNotReadyAfterReadyIsReported(t *testing.T) {
	pod := flapperPod(false, 20*time.Second)
	pod.Name, pod.UID = "api-1", "uid-api-1"
	pod.CreationTimestamp = ago(2 * time.Minute)
	pod.Status.StartTime = ptr(ago(2 * time.Minute))
	pod.Status.ContainerStatuses[0].State.Running.StartedAt = ago(2 * time.Minute)
	pod.Spec.Containers[0].ReadinessProbe.PeriodSeconds = 10
	pod.Spec.Containers[0].ReadinessProbe.FailureThreshold = 3
	ev := podEventFor(pod, corev1.EventTypeWarning, "Unhealthy",
		"Readiness probe failed: Get \"http://10.0.0.7:8080/healthz\": context deadline exceeded", "flapper", 3, 50*time.Second, 5*time.Second)
	res := deltaWith(t, []runtime.Object{pod, ev}, "--only=pods")
	line := parseLogfmtLine(t, strings.Split(res.Stdout, "\n")[0])
	if line["kind"] != "pod.notready" || line["event"] != "Unhealthy" || line["age"] != "2m0s" ||
		!strings.HasPrefix(line["message"], "Readiness probe failed: Get") {
		t.Errorf("got %v", line)
	}
}

// TestStartupReadinessFailuresStayUnderTheGrace is the startup
// look-alike for #879: an application failing readiness until it is
// listening, never Ready yet. That is the normal startup the grace
// exists for, so it is counted, not reported.
func TestStartupReadinessFailuresStayUnderTheGrace(t *testing.T) {
	pod := flapperPod(false, time.Minute)
	pod.CreationTimestamp = ago(time.Minute)
	pod.Status.StartTime = ptr(ago(time.Minute))
	pod.Status.ContainerStatuses[0].State.Running.StartedAt = ago(time.Minute)
	ev := podEventFor(pod, corev1.EventTypeWarning, "Unhealthy",
		"Readiness probe failed: connection refused", "flapper", 20, 55*time.Second, 2*time.Second)
	res := deltaWith(t, []runtime.Object{pod, ev}, "--only=pods")
	if want := "scanned=1 findings=0 elapsed=100ms young=1\n"; res.Stdout != want {
		t.Errorf("stdout = %q, want %q", res.Stdout, want)
	}
}

// --- #880: readiness flapping ----------------------------------------------

// TestProbeFlap is probe-flap read at both of its instants. The bundle
// in the eval showed ready=0 and one Unhealthy event, and agents read
// "down"; the same pod read eight seconds later shows Ready. Both
// reads must say what it is.
func TestProbeFlap(t *testing.T) {
	for _, tc := range []struct {
		name      string
		ready     bool
		lastFlip  time.Duration
		readiness string
	}{
		{"caught not ready", false, 6 * time.Second, "NotReady"},
		{"caught ready", true, 8 * time.Second, "Ready"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			pod := flapperPod(tc.ready, tc.lastFlip)
			res := deltaWith(t, []runtime.Object{pod, flapperEvent(pod, 10*time.Second)}, "--only=pods")
			want := `kind=pod.probe_flap severity=warning namespace=demo kind_of_object=Pod name=flapper-7d4b9 reason=Unhealthy message="readiness keeps failing and recovering — flapping, not down; last probe output: HTTP probe failed with statuscode: 503" fingerprint=` +
				fingerprintOf(t, res.Stdout) +
				` container=flapper restarts=0 readiness=` + tc.readiness + ` last_flip=` + tc.lastFlip.String() + ` probe_failures=25 period_seconds=2 age=9m0s` + "\n" +
				"scanned=1 findings=1 elapsed=100ms\n"
			if res.Stdout != want {
				t.Errorf("got\n%s\nwant\n%s", res.Stdout, want)
			}
		})
	}
}

// TestProbeFlapIsNotHeldBackByTheGrace: two minutes of flapping on a
// two-minute-old pod is flapping.
func TestProbeFlapIsNotHeldBackByTheGrace(t *testing.T) {
	pod := flapperPod(false, 4*time.Second)
	pod.CreationTimestamp = ago(150 * time.Second)
	pod.Status.StartTime = ptr(ago(150 * time.Second))
	pod.Status.ContainerStatuses[0].State.Running.StartedAt = ago(150 * time.Second)
	ev := podEventFor(pod, corev1.EventTypeWarning, "Unhealthy", flap503, "flapper", 25, 140*time.Second, 5*time.Second)
	got, _ := runFindings(t, testCommand(pod, ev), "--only=pods")
	assertFindings(t, got, []finding{{"pod.probe_flap", "flapper-7d4b9", "warning"}})
}

// TestProbeFlapAsTheKubeletRecordsIt is the probe-flap scenario as a
// live kind cluster recorded it three minutes in. The kubelet's spam
// filter had frozen the evidence at its first burst of 25 events: 4
// startup failures (connection refused, before the app listened) and
// 21 failed probes over the next minute, at a 2s period. That is 77% of
// the probes in the span, and the first version of the unbroken-run
// bound (three quarters) rejected it, so a real flap read as nothing
// but young=1 (#880).
func TestProbeFlapAsTheKubeletRecordsIt(t *testing.T) {
	pod := flapperPod(false, 11*time.Second)
	pod.CreationTimestamp = ago(178 * time.Second)
	pod.Status.StartTime = ptr(ago(178 * time.Second))
	pod.Status.ContainerStatuses[0].State.Running.StartedAt = ago(178 * time.Second)
	startup := podEventFor(pod, corev1.EventTypeWarning, "Unhealthy",
		`Readiness probe failed: Get "http://10.244.2.10:8080/": dial tcp 10.244.2.10:8080: connect: connection refused`,
		"flapper", 4, 178*time.Second, 173*time.Second)
	startup.Name = "flapper-7d4b9.startup"
	flaps := podEventFor(pod, corev1.EventTypeWarning, "Unhealthy", flap503, "flapper", 21, 171*time.Second, 113*time.Second)
	got, _ := runFindings(t, testCommand(pod, startup, flaps), "--only=pods")
	assertFindings(t, got, []finding{{"pod.probe_flap", "flapper-7d4b9", "warning"}})
}

// TestProbeFlapLookAlikes holds each exclusion in probeFlap to a
// fixture.
func TestProbeFlapLookAlikes(t *testing.T) {
	// Starting: readiness failed on every probe until the first Ready
	// ten seconds ago — one unbroken run, not a flap.
	starting := flapperPod(true, 10*time.Second)
	starting.Spec.Containers[0].ReadinessProbe.PeriodSeconds = 10
	starting.Spec.Containers[0].ReadinessProbe.FailureThreshold = 3
	startingEv := podEventFor(starting, corev1.EventTypeWarning, "Unhealthy", "Readiness probe failed: connection refused", "flapper", 9, 100*time.Second, 20*time.Second)

	// Down and staying down: the transition is eight minutes old — past
	// a flap phase — so this is pod.notready, not a flap.
	down := flapperPod(false, 8*time.Minute)
	down.Name = "down-1"
	downEv := podEventFor(down, corev1.EventTypeWarning, "Unhealthy", flap503, "flapper", 25, 9*time.Minute, 5*time.Second)

	// Recovered: Ready for ten minutes; the failures are history.
	recovered := flapperPod(true, 10*time.Minute)
	recovered.Name = "recovered-1"
	recoveredEv := podEventFor(recovered, corev1.EventTypeWarning, "Unhealthy", flap503, "flapper", 25, 20*time.Minute, 11*time.Minute)

	// Restarted since the failures began: the dips may be restarts,
	// which are not readiness alone.
	restarted := flapperPod(false, 6*time.Second)
	restarted.Name = "restarted-1"
	restarted.Status.ContainerStatuses[0].RestartCount = 1
	restarted.Status.ContainerStatuses[0].State.Running.StartedAt = ago(3 * time.Minute)
	restartedEv := podEventFor(restarted, corev1.EventTypeWarning, "Unhealthy", flap503, "flapper", 25, 9*time.Minute, 5*time.Second)

	// One dip: fewer failures than two dips take.
	once := flapperPod(false, 6*time.Second)
	once.Name = "once-1"
	once.Spec.Containers[0].ReadinessProbe.FailureThreshold = 3
	onceEv := podEventFor(once, corev1.EventTypeWarning, "Unhealthy", flap503, "flapper", 4, 9*time.Minute, 5*time.Second)

	// A liveness failure is not a readiness one.
	liveness := flapperPod(true, 6*time.Second)
	liveness.Name = "liveness-1"
	livenessEv := podEventFor(liveness, corev1.EventTypeWarning, "Unhealthy", "Liveness probe failed: HTTP probe failed with statuscode: 500", "flapper", 25, 9*time.Minute, 5*time.Second)

	got, _ := runFindings(t, testCommand(
		starting, startingEv, down, downEv, recovered, recoveredEv,
		restarted, restartedEv, once, onceEv, liveness, livenessEv,
	), "--only=pods")
	assertFindings(t, got, []finding{
		{"pod.notready", "down-1", "warning"},
		{"pod.notready", "restarted-1", "warning"},
		{"pod.notready", "once-1", "warning"},
	})
}

// --- cost and permissions ---------------------------------------------------

// TestHealthyPodsCostNoEventsRead: the Events read happens only for
// pods status cannot judge, so a healthy cluster never lists events.
func TestHealthyPodsCostNoEventsRead(t *testing.T) {
	ready := flapperPod(true, time.Hour) // settled long ago
	cs := fake.NewClientset(healthyPod("prod", "ok-1"), ready)
	source := func(context.Context) (kubernetes.Interface, error) { return cs, nil }
	res := checktest.Run(t, newCommand(source, func() time.Time { return testNow }), "--only=pods")
	if res.Code != emit.ExitData {
		t.Fatalf("exit %d: %s", res.Code, res.Stderr)
	}
	for _, a := range cs.Actions() {
		if a.GetResource().Resource == "events" {
			t.Fatalf("listed events with nothing to judge: %v", a)
		}
	}

	// And with one, the read is a single Pod-scoped List.
	cs = fake.NewClientset(creatingPod("prod", "fresh-1", time.Minute))
	res = checktest.Run(t, newCommand(func(context.Context) (kubernetes.Interface, error) { return cs, nil },
		func() time.Time { return testNow }), "--only=pods")
	if res.Code != emit.ExitData {
		t.Fatalf("exit %d: %s", res.Code, res.Stderr)
	}
	var lists []k8stesting.ListAction
	for _, a := range cs.Actions() {
		if l, ok := a.(k8stesting.ListAction); ok && a.GetResource().Resource == "events" {
			lists = append(lists, l)
		}
	}
	if len(lists) != 1 || lists[0].GetListRestrictions().Fields.String() != "involvedObject.kind=Pod" {
		t.Errorf("events lists = %v, want one with involvedObject.kind=Pod", lists)
	}
}

// TestEventsRefusedDegradesToTheGrace: a credential without events
// gets a read.unavailable record saying what that cost, and the pods
// class answers as it did before events were read.
func TestEventsRefusedDegradesToTheGrace(t *testing.T) {
	pod := creatingPod("prod", "fresh-1", time.Minute)
	cs := fake.NewClientset(pod, podEventFor(pod, corev1.EventTypeWarning, "FailedMount", "configmap not found", "", 3, time.Minute, 10*time.Second))
	asked := checktest.RefuseRead(&cs.Fake, schema.GroupResource{Resource: "events"})
	cmd := newCommand(func(context.Context) (kubernetes.Interface, error) { return cs, nil }, func() time.Time { return testNow })
	res := checktest.Run(t, cmd, "--only=pods")
	if res.Code != emit.ExitData || !asked() {
		t.Fatalf("exit %d (events asked: %v): %s", res.Code, asked(), res.Stderr)
	}
	lines := strings.Split(strings.TrimSuffix(res.Stdout, "\n"), "\n")
	if len(lines) != 2 {
		t.Fatalf("want the refusal record and the summary, got:\n%s", res.Stdout)
	}
	rec := parseLogfmtLine(t, lines[0])
	if rec["kind"] != checks.KindReadUnavailable || !strings.Contains(rec["message"], "list events") ||
		!strings.Contains(rec["message"], "pod.probe_flap not checked") {
		t.Errorf("refusal record = %v", rec)
	}
	if !strings.HasSuffix(lines[1], " young=1") {
		t.Errorf("summary = %q, want the held-back pod counted", lines[1])
	}
}

// TestEvidenceContract round-trips every new output through the §13
// contract: pod.probe_flap, the event= detail, and the young= note
// are declared in the ledger and glossary.
func TestEvidenceContract(t *testing.T) {
	flapper := flapperPod(false, 6*time.Second)
	stuck := creatingPod("prod", "consumer-a-1", 2*time.Minute)
	cmd := testCommand(
		flapper, flapperEvent(flapper, 10*time.Second),
		stuck, podEventFor(stuck, corev1.EventTypeWarning, "FailedMount", "configmap not found", "", 3, 2*time.Minute, 20*time.Second),
		creatingPod("prod", "fresh-1", time.Minute),
	)
	checktest.VerifyContract(t, cmd)
	checktest.VerifyContract(t, cmd, "--pending-age=0")
}

// --- composition and sanitization -------------------------------------------

// TestScanObjectsReadsTheCallersEvents is the bundle's path: the same
// verdicts from events the composition listed itself.
func TestScanObjectsReadsTheCallersEvents(t *testing.T) {
	pod := flapperPod(false, 6*time.Second)
	fs := ScanObjects(testNow, Config{}, Objects{Pods: []corev1.Pod{*pod}, Events: []corev1.Event{*flapperEvent(pod, 10*time.Second)}})
	if len(fs) != 1 || fs[0].Kind != kindProbeFlap {
		t.Fatalf("got %+v, want one %s", fs, kindProbeFlap)
	}
	// Without them: status alone, which is the not-ready reading.
	fs = ScanObjects(testNow, Config{}, Objects{Pods: []corev1.Pod{*pod}})
	if len(fs) != 1 || fs[0].Kind != "pod.notready" {
		t.Fatalf("got %+v, want pod.notready", fs)
	}
}

// TestEventMessagesAreSanitized: event text is cluster-authored and
// now reaches a finding's message, so it passes the sanitizer like
// every other message. An exec probe that echoes a token is the shape.
func TestEventMessagesAreSanitized(t *testing.T) {
	pod := flapperPod(false, 6*time.Second)
	ev := flapperEvent(pod, 10*time.Second)
	ev.Message = "Readiness probe failed: sent Authorization: Bearer c2VjcmV0dG9rZW52YWx1ZQ then got 503"
	res := deltaWith(t, []runtime.Object{pod, ev}, "--only=pods")
	if strings.Contains(res.Stdout, "c2VjcmV0dG9rZW52YWx1ZQ") || !strings.Contains(res.Stdout, emit.Redacted) {
		t.Errorf("token reached stdout:\n%s", res.Stdout)
	}
}
