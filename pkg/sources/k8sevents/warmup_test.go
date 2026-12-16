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

package k8sevents

import (
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	corev1listers "k8s.io/client-go/listers/core/v1"
	"k8s.io/client-go/tools/cache"
)

var warmT0 = time.Date(2026, 12, 16, 12, 0, 0, 0, time.UTC)

// warmPod is pod web-1 whose container app started at warmT0. ready
// says whether it is Ready now; readyAt is the pod Ready condition's
// last transition (to True when ready, to False otherwise).
func warmPod(ready bool, readyAt time.Time) *corev1.Pod {
	status := corev1.ConditionFalse
	if ready {
		status = corev1.ConditionTrue
	}
	return &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Namespace: "shop", Name: "web-1", UID: "uid-web-1"},
		Status: corev1.PodStatus{
			Conditions: []corev1.PodCondition{{Type: corev1.PodReady, Status: status, LastTransitionTime: metav1.NewTime(readyAt)}},
			ContainerStatuses: []corev1.ContainerStatus{{
				Name: "app", Ready: ready,
				State: corev1.ContainerState{Running: &corev1.ContainerStateRunning{StartedAt: metav1.NewTime(warmT0)}},
			}},
		},
	}
}

func probeEvent(message string) *corev1.Event {
	return &corev1.Event{
		Reason:  "Unhealthy",
		Message: message,
		InvolvedObject: corev1.ObjectReference{
			Kind: "Pod", Namespace: "shop", Name: "web-1", UID: "uid-web-1", FieldPath: "spec.containers{app}",
		},
	}
}

func resolverWith(t *testing.T, pods ...*corev1.Pod) *ownerResolver {
	t.Helper()
	idx := cache.NewIndexer(cache.MetaNamespaceKeyFunc, cache.Indexers{cache.NamespaceIndex: cache.MetaNamespaceIndexFunc})
	for _, p := range pods {
		if err := idx.Add(p); err != nil {
			t.Fatal(err)
		}
	}
	return &ownerResolver{pods: corev1listers.NewPodLister(idx)}
}

const refused = `Readiness probe failed: Get "http://10.0.0.7:8080/healthz": dial tcp 10.0.0.7:8080: connect: connection refused`

func TestProbeWarmup(t *testing.T) {
	grace := 2 * time.Minute
	cases := []struct {
		name     string
		pod      *corev1.Pod
		message  string
		lastSeen time.Time
		want     bool
	}{
		{"not Ready since start, inside grace", warmPod(false, warmT0.Add(-time.Second)), refused, warmT0.Add(20 * time.Second), true},
		{"startup probe while starting", warmPod(false, warmT0.Add(-time.Second)), "Startup probe failed: HTTP probe failed with statuscode: 503", warmT0.Add(30 * time.Second), true},
		{"Ready now, failures all before its first Ready", warmPod(true, warmT0.Add(12*time.Second)), refused, warmT0.Add(10 * time.Second), true},
		{"still not Ready past the grace fires", warmPod(false, warmT0.Add(-time.Second)), refused, warmT0.Add(3 * time.Minute), false},
		{"was Ready, then failed: a real fault", warmPod(false, warmT0.Add(10*time.Minute)), refused, warmT0.Add(10 * time.Minute), false},
		{"Ready now, failures after it turned Ready", warmPod(true, warmT0.Add(12*time.Second)), refused, warmT0.Add(time.Minute), false},
		{"Ready only after the grace: not a warm-up", warmPod(true, warmT0.Add(3*time.Minute)), refused, warmT0.Add(2 * time.Minute), false},
		{"liveness failures are never dropped", warmPod(false, warmT0.Add(-time.Second)), "Liveness probe failed: connection refused", warmT0.Add(10 * time.Second), false},
		{"failures from an earlier run of the container", warmPod(false, warmT0.Add(-time.Second)), refused, warmT0.Add(-time.Minute), false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			r := resolverWith(t, tc.pod)
			if got := r.probeWarmup(probeEvent(tc.message), tc.lastSeen, grace); got != tc.want {
				t.Errorf("probeWarmup = %v, want %v", got, tc.want)
			}
		})
	}
}

// TestProbeWarmupFailsOpen: whatever cannot be judged is not a warm-up.
func TestProbeWarmupFailsOpen(t *testing.T) {
	inGrace := warmT0.Add(20 * time.Second)
	starting := warmPod(false, warmT0.Add(-time.Second))
	other := warmPod(false, warmT0.Add(-time.Second))
	other.UID = "uid-replacement"
	notRunning := warmPod(false, warmT0.Add(-time.Second))
	notRunning.Status.ContainerStatuses[0].State = corev1.ContainerState{Waiting: &corev1.ContainerStateWaiting{Reason: "ContainerCreating"}}

	if (*ownerResolver)(nil).probeWarmup(probeEvent(refused), inGrace, time.Minute) {
		t.Error("no pod cache: must fail open")
	}
	if resolverWith(t).probeWarmup(probeEvent(refused), inGrace, time.Minute) {
		t.Error("pod not in the cache: must fail open")
	}
	if resolverWith(t, other).probeWarmup(probeEvent(refused), inGrace, time.Minute) {
		t.Error("a same-name pod with another UID is not evidence")
	}
	if resolverWith(t, notRunning).probeWarmup(probeEvent(refused), inGrace, time.Minute) {
		t.Error("a container that is not running is not warming up")
	}
	if resolverWith(t, starting).probeWarmup(probeEvent(refused), inGrace, 0) {
		t.Error("grace 0 disables the check")
	}
	ev := probeEvent(refused)
	ev.InvolvedObject.FieldPath = "spec.containers{sidecar}"
	if resolverWith(t, starting).probeWarmup(ev, inGrace, time.Minute) {
		t.Error("an unknown container must fail open")
	}
}

// TestToSignalStampsProbeWarmup: the source's conversion carries the
// mark from the pod cache onto the Signal, with the event's own last
// sighting as the time it judges.
func TestToSignalStampsProbeWarmup(t *testing.T) {
	ev := probeEvent(refused)
	ev.Count = 3
	ev.FirstTimestamp = metav1.NewTime(warmT0.Add(2 * time.Second))
	ev.LastTimestamp = metav1.NewTime(warmT0.Add(8 * time.Second))
	s := New(nil, 0)
	s.WithStartupGrace(2 * time.Minute)
	s.owners = resolverWith(t, warmPod(false, warmT0.Add(-time.Second)))
	if !s.toSignal(ev).ProbeWarmup {
		t.Error("a warming container's readiness failure should be marked")
	}
	s.WithStartupGrace(0)
	if s.toSignal(ev).ProbeWarmup {
		t.Error("grace 0 must leave the mark off")
	}
}

// synced is resolverWith over a pod cache whose initial LIST is done.
func synced(t *testing.T, pods ...*corev1.Pod) *ownerResolver {
	o := resolverWith(t, pods...)
	o.podsSynced = func() bool { return true }
	return o
}

// TestProbeShutdown: a readiness failure from a pod on its way out, or
// already gone, is a rollout's last probe of the pod it replaced.
func TestProbeShutdown(t *testing.T) {
	deleting := warmPod(false, warmT0.Add(-time.Second))
	now := metav1.NewTime(warmT0.Add(75 * time.Second))
	deleting.DeletionTimestamp = &now
	deleting.Status.ContainerStatuses[0].State = corev1.ContainerState{Terminated: &corev1.ContainerStateTerminated{ExitCode: 143}}
	live := warmPod(false, warmT0.Add(-time.Second))
	other := warmPod(false, warmT0.Add(-time.Second))
	other.UID = "uid-replacement"
	liveness := probeEvent(`Liveness probe failed: Get "http://10.0.0.7:8080/healthz": context deadline exceeded`)

	for _, tc := range []struct {
		name string
		o    *ownerResolver
		ev   *corev1.Event
		want bool
	}{
		{"pod being deleted", synced(t, deleting), probeEvent(refused), true},
		{"pod gone from a synced cache", synced(t), probeEvent(refused), true},
		{"startup probe on a deleted pod", synced(t, deleting), probeEvent("Startup probe failed: HTTP probe failed with statuscode: 503"), true},
		{"live pod", synced(t, live), probeEvent(refused), false},
		{"liveness failure on a deleted pod", synced(t, deleting), liveness, false},
		{"pod missing before the cache synced", resolverWith(t), probeEvent(refused), false},
		{"a same-name pod with another UID", synced(t, other), probeEvent(refused), false},
		{"no pod cache", nil, probeEvent(refused), false},
	} {
		if got := tc.o.probeShutdown(tc.ev, time.Minute); got != tc.want {
			t.Errorf("%s: probeShutdown = %v, want %v", tc.name, got, tc.want)
		}
	}
	notSynced := resolverWith(t)
	notSynced.podsSynced = func() bool { return false }
	if notSynced.probeShutdown(probeEvent(refused), time.Minute) {
		t.Error("a cache that has not synced (pods list refused) proves no pod gone")
	}
	if synced(t, deleting).probeShutdown(probeEvent(refused), 0) {
		t.Error("grace 0 disables the shutdown check with the warm-up one")
	}
}

// TestToSignalStampsProbeShutdown: the conversion carries the mark.
func TestToSignalStampsProbeShutdown(t *testing.T) {
	ev := probeEvent(refused)
	ev.Count = 3
	ev.LastTimestamp = metav1.NewTime(warmT0.Add(75 * time.Second))
	s := New(nil, 0)
	s.WithStartupGrace(2 * time.Minute)
	s.owners = synced(t)
	if sig := s.toSignal(ev); !sig.ProbeShutdown || sig.ProbeWarmup {
		t.Errorf("a vanished pod's readiness failure: shutdown=%v warmup=%v, want true/false", sig.ProbeShutdown, sig.ProbeWarmup)
	}
}

// TestProbeWarmupCrashedRun: readiness failures from a run that ended
// before the container ever came up are the crash's, not their own
// incident.
func TestProbeWarmupCrashedRun(t *testing.T) {
	run := func(start, end time.Duration) *corev1.ContainerStateTerminated {
		return &corev1.ContainerStateTerminated{
			ExitCode: 1, Reason: "Error",
			StartedAt: metav1.NewTime(warmT0.Add(start)), FinishedAt: metav1.NewTime(warmT0.Add(end)),
		}
	}
	pod := func(state corev1.ContainerState, last *corev1.ContainerStateTerminated) *corev1.Pod {
		p := warmPod(false, warmT0.Add(-time.Second))
		p.Status.ContainerStatuses[0].State = state
		p.Status.ContainerStatuses[0].LastTerminationState = corev1.ContainerState{Terminated: last}
		return p
	}
	backoff := corev1.ContainerState{Waiting: &corev1.ContainerStateWaiting{Reason: "CrashLoopBackOff"}}
	restarted := corev1.ContainerState{Running: &corev1.ContainerStateRunning{StartedAt: metav1.NewTime(warmT0.Add(20 * time.Second))}}

	for _, tc := range []struct {
		name     string
		pod      *corev1.Pod
		lastSeen time.Duration
		want     bool
	}{
		{"terminated, not yet restarted", pod(corev1.ContainerState{Terminated: run(0, 3*time.Second)}, nil), 3 * time.Second, true},
		{"in crash-loop back-off", pod(backoff, run(0, 3*time.Second)), 3 * time.Second, true},
		{"restarted since", pod(restarted, run(0, 3*time.Second)), 3 * time.Second, true},
		{"the ended run outlasted the grace", pod(backoff, run(0, 10*time.Minute)), 9 * time.Minute, false},
		{"failures outside the ended run", pod(backoff, run(0, 3*time.Second)), 15 * time.Second, false},
		{"no ended run on record", pod(backoff, nil), 3 * time.Second, false},
	} {
		if got := resolverWith(t, tc.pod).probeWarmup(probeEvent(refused), warmT0.Add(tc.lastSeen), 2*time.Minute); got != tc.want {
			t.Errorf("%s: probeWarmup = %v, want %v", tc.name, got, tc.want)
		}
	}
	liveness := probeEvent(`Liveness probe failed: Get "http://10.0.0.7:8080/healthz": context deadline exceeded`)
	if resolverWith(t, pod(backoff, run(0, 3*time.Second))).probeWarmup(liveness, warmT0.Add(3*time.Second), 2*time.Minute) {
		t.Error("a liveness failure is never dropped")
	}
}
