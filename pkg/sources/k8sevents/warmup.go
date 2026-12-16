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

// Probe warm-up: a readiness or startup probe that fails while its
// container is still coming up is the probe doing its job. The kubelet
// probes a port nothing listens on yet and records "connection refused"
// several times within seconds of the start, so --unhealthy-min-count
// (3) is crossed by every slow-starting pod of every rollout. The
// watch-path eval (#921) opened 6 of its Unhealthy sessions this way,
// all while the fixtures were still deploying.
//
// This is a decision on the pod's current state, made when the event
// arrives — not a deferred queue with a re-check (#214, rejected): the
// event is dropped when its container has not been Ready since it last
// started and the failures fall inside the startup grace, or when they
// all came before the container's first Ready. A container still not
// Ready past the grace keeps producing Unhealthy events (the kubelet
// bumps the same Event's count), and those pass. Anything unknown —
// pod not in the cache, another pod with the same name, a liveness
// probe, a container that is not running — fails open.
//
// A container can also fail readiness and then exit before it ever
// comes up. search-api in the eval exits while its index is
// unreachable: three failures in its first 3s, then a crash. By the
// time the event with count 3 arrived, the container was no longer
// running. When the failures fall inside an ended run shorter than the
// grace, they are dropped too (crashedRun). The restart is the crash-loop
// gates' signal.
//
// Probe shutdown is the other end of a pod's life: a rollout replaces a
// pod, its app stops listening, and the kubelet records one more
// readiness failure while the pod terminates. In the eval that last
// failure crossed the count for a pod the fixture rollout replaced 75s
// after it started. By then the container had exited, so the warm-up
// check failed open. A readiness failure from a pod being deleted, or
// already gone, says nothing about the workload: its replacement
// reports its own. "Gone" needs a synced pod cache, because a cache that
// never synced (pods list refused) would otherwise call every pod gone.

import (
	"strings"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
)

// readySlack absorbs the kubelet's status-write lag between a
// container's start and the Ready condition it records for it.
const readySlack = 5 * time.Second

// probeWarmup reports whether ev is a readiness or startup probe
// failure from a container that is still warming up: not Ready since
// it last started, with the failures inside grace of that start, or
// all of them before its first Ready. grace <= 0 disables the check.
func (o *ownerResolver) probeWarmup(ev *corev1.Event, lastSeen time.Time, grace time.Duration) bool {
	if o == nil || o.pods == nil || grace <= 0 || ev.Reason != "Unhealthy" || lastSeen.IsZero() {
		return false
	}
	if !readinessProbe(ev.Message) {
		return false // a liveness failure restarts the container: never a warm-up
	}
	obj := ev.InvolvedObject
	if obj.Kind != "Pod" {
		return false
	}
	pod, err := o.pods.Pods(obj.Namespace).Get(obj.Name)
	if err != nil || (obj.UID != "" && pod.UID != obj.UID) {
		return false
	}
	cs := containerStatus(pod, obj.FieldPath)
	if cs == nil {
		return false
	}
	if r := cs.State.Running; r == nil || r.StartedAt.IsZero() || lastSeen.Before(r.StartedAt.Add(-readySlack)) {
		// The failures belong to a run of the container that has
		// already ended.
		return crashedRun(cs, lastSeen, grace)
	}
	started := cs.State.Running.StartedAt.Time
	var ready *corev1.PodCondition
	for i := range pod.Status.Conditions {
		if pod.Status.Conditions[i].Type == corev1.PodReady {
			ready = &pod.Status.Conditions[i]
		}
	}
	if cs.Ready {
		// Ready now: a warm-up only if every failure came before it
		// turned Ready, and that happened within grace of the start.
		if ready == nil || ready.Status != corev1.ConditionTrue {
			return false
		}
		readyAt := ready.LastTransitionTime.Time
		return readyAt.After(started) && readyAt.Sub(started) < grace && !lastSeen.After(readyAt.Add(readySlack))
	}
	// Not Ready: a warm-up only if it has not been Ready since it
	// started (the pod's Ready condition has not moved since) and the
	// failures are inside grace of the start.
	if ready != nil && (ready.Status == corev1.ConditionTrue || ready.LastTransitionTime.After(started.Add(readySlack))) {
		return false
	}
	return lastSeen.Sub(started) < grace
}

// containerStatus finds the status of the container an event's field
// path names: spec.containers{name} or spec.initContainers{name} (a
// sidecar).
func containerStatus(pod *corev1.Pod, fieldPath string) *corev1.ContainerStatus {
	name, statuses := "", pod.Status.ContainerStatuses
	switch {
	case strings.HasPrefix(fieldPath, "spec.containers{"):
		name = strings.TrimSuffix(strings.TrimPrefix(fieldPath, "spec.containers{"), "}")
	case strings.HasPrefix(fieldPath, "spec.initContainers{"):
		name = strings.TrimSuffix(strings.TrimPrefix(fieldPath, "spec.initContainers{"), "}")
		statuses = pod.Status.InitContainerStatuses
	default:
		return nil
	}
	for i := range statuses {
		if statuses[i].Name == name {
			return &statuses[i]
		}
	}
	return nil
}

// crashedRun reports whether lastSeen falls inside a run of the
// container that has already ended (the current terminated state, or
// the last one before a restart) and that run lasted less than grace:
// a container that exited before it ever came up. Its readiness
// failures add nothing to the crash. The restart is the crash-loop
// gates' signal (BackOff/CrashLoopBackOff, their own debounce and
// --settle), and a container that keeps crashing fires there.
func crashedRun(cs *corev1.ContainerStatus, lastSeen time.Time, grace time.Duration) bool {
	for _, t := range []*corev1.ContainerStateTerminated{cs.State.Terminated, cs.LastTerminationState.Terminated} {
		if t == nil || t.StartedAt.IsZero() || t.FinishedAt.IsZero() {
			continue
		}
		start, end := t.StartedAt.Time, t.FinishedAt.Time
		if end.Sub(start) < grace && !lastSeen.Before(start.Add(-readySlack)) && !lastSeen.After(end.Add(readySlack)) {
			return true
		}
	}
	return false
}

// probeShutdown reports whether ev is a readiness or startup probe
// failure from a pod that is being deleted, or that a synced pod cache
// no longer holds. Disabled with the warm-up gate (grace <= 0). A
// same-name pod with another UID fails open: it may be the cache
// lagging behind a newer pod rather than a replacement of an older one.
func (o *ownerResolver) probeShutdown(ev *corev1.Event, grace time.Duration) bool {
	if o == nil || o.pods == nil || grace <= 0 || ev.Reason != "Unhealthy" || !readinessProbe(ev.Message) {
		return false
	}
	obj := ev.InvolvedObject
	if obj.Kind != "Pod" || obj.Namespace == "" || obj.Name == "" {
		return false
	}
	pod, err := o.pods.Pods(obj.Namespace).Get(obj.Name)
	switch {
	case apierrors.IsNotFound(err):
		return o.podsSynced != nil && o.podsSynced()
	case err != nil, obj.UID != "" && pod.UID != obj.UID:
		return false
	}
	return pod.DeletionTimestamp != nil
}

// readinessProbe reports whether an Unhealthy message is a readiness or
// startup probe failure: the probes that gate traffic, not restarts.
func readinessProbe(msg string) bool {
	return strings.HasPrefix(msg, "Readiness probe failed") || strings.HasPrefix(msg, "Startup probe failed")
}
