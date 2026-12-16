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

package bundle

// Start windows: did a client start while the service it calls had no
// ready pod? A client that reads its configuration or warms a cache
// only at startup, and falls back when the service is down, stays
// degraded long after the service recovers. Every pod is Ready, the
// specs are identical, and only one pod's start time sets it apart, so
// the bundle states the timing outright on both sides of the call: the
// caller line on a service's bundle (#940) and the callee line on a
// client's bundle (#941).
//
// The window is read from the service's CURRENT pods: from the
// earliest one's creation to the first time any of them turned Ready
// (its Ready condition's last transition). Before that window an older
// pod, gone now, may have served; inside it none of the current pods
// could. With a Recreate rollout or a single replica that is the
// outage. A window counts only when the Service existed a minute
// before it opened, so a first deploy, where every client starts beside
// the service, flags nothing. A client pod "started" at its containers' latest start, so a
// container that restarted after the service came back does not count.

import (
	"slices"
	"strconv"
	"strings"
	"time"

	corev1 "k8s.io/api/core/v1"
)

// maxStartNames bounds the pod names on a started_before_* field.
const maxStartNames = 5

// minServiceLead is how long the Service must have existed before the
// window opened for the window to count. On a first deploy every
// client starts beside the service it calls and retries; that is no
// outage, and naming every client pod as "started before the target
// was Ready" would be noise. The window means something only for a
// service that was already running and went away: a restart, a
// Recreate rollout.
const minServiceLead = time.Minute

// serviceOutlives reports whether a Service created at created existed
// at least minServiceLead before the window opening at from.
func serviceOutlives(created, from time.Time) bool {
	return !created.IsZero() && from.Sub(created) >= minServiceLead
}

// unreadyWindow returns when none of pods had been Ready yet: from the
// earliest creation to the earliest Ready transition among the pods
// Ready now. A zero to means none is Ready now, so the window is still
// open. ok is false without pods.
func unreadyWindow(pods []*corev1.Pod) (from, to time.Time, ok bool) {
	for _, p := range pods {
		if p.DeletionTimestamp != nil {
			continue
		}
		c := p.CreationTimestamp.Time
		if c.IsZero() {
			continue
		}
		if !ok || c.Before(from) {
			from = c
		}
		ok = true
		for _, cond := range p.Status.Conditions {
			if cond.Type == corev1.PodReady && cond.Status == corev1.ConditionTrue {
				t := cond.LastTransitionTime.Time
				if !t.IsZero() && (to.IsZero() || t.Before(to)) {
					to = t
				}
			}
		}
	}
	return from, to, ok
}

// readyCount counts the pods Ready now, terminating ones aside, and
// returns it with the pod total it was counted over.
func readyCount(pods []*corev1.Pod) (ready, total int) {
	for _, p := range pods {
		if p.DeletionTimestamp != nil {
			continue
		}
		total++
		for _, cond := range p.Status.Conditions {
			if cond.Type == corev1.PodReady && cond.Status == corev1.ConditionTrue {
				ready++
				break
			}
		}
	}
	return ready, total
}

// lastStart is the latest start of a running container of p: when
// the pod last (re)started the code that would read a dependency at
// startup. ok is false when no container is running.
func lastStart(p *corev1.Pod) (time.Time, bool) {
	var t time.Time
	for _, cs := range p.Status.ContainerStatuses {
		if r := cs.State.Running; r != nil && r.StartedAt.After(t) {
			t = r.StartedAt.Time
		}
	}
	return t, !t.IsZero()
}

// startedInWindow names the pods of clients whose last start falls in
// the window [from, to) — to zero meaning still open — sorted, at most
// maxStartNames then "+N more".
func startedInWindow(clients []*corev1.Pod, from, to time.Time) string {
	var names []string
	seen := map[string]bool{}
	for _, p := range clients {
		if p.DeletionTimestamp != nil || seen[p.Namespace+"/"+p.Name] {
			continue
		}
		seen[p.Namespace+"/"+p.Name] = true
		s, ok := lastStart(p)
		if !ok || s.Before(from) || (!to.IsZero() && !s.Before(to)) {
			continue
		}
		names = append(names, p.Name)
	}
	if len(names) == 0 {
		return ""
	}
	slices.Sort(names)
	if len(names) > maxStartNames {
		more := len(names) - maxStartNames
		names = append(names[:maxStartNames], "+"+strconv.Itoa(more)+" more")
	}
	return strings.Join(names, ",")
}
