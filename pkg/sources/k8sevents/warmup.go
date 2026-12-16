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

import (
	"strings"
	"time"

	corev1 "k8s.io/api/core/v1"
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
	if !strings.HasPrefix(ev.Message, "Readiness probe failed") && !strings.HasPrefix(ev.Message, "Startup probe failed") {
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
	if cs == nil || cs.State.Running == nil {
		return false
	}
	started := cs.State.Running.StartedAt.Time
	if started.IsZero() || lastSeen.Before(started.Add(-readySlack)) {
		return false // the failures belong to an earlier run of the container
	}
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
