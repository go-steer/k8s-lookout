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

// Event evidence: the pod Events that let the pods class judge what
// object status alone cannot.
//
// Three questions need them.
//
//  1. Is a pod inside the --pending-age grace starting up, or stuck
//     (#879)? The grace exists to absorb normal startup: scheduling
//     latency, an image pull, a slow first readiness. A pod still
//     Pending three minutes in with a FailedMount event is not
//     starting up, and calling the cluster clean because the pod is
//     young sent agents away from a deleted ConfigMap that had four
//     Deployments wedged. So a Warning event that names a failure the
//     pod is still in reports it at any age. Without one the grace
//     holds, and the pod is counted on the summary line (young=) so a
//     quiet answer never silently means "too new to judge".
//
//  2. Is a pod whose readiness reads False right now down, or flapping
//     (#880)? Status is one instant: ready=0 and Available=False read
//     as an outage on half the polls of a pod that is serving on the
//     other half. What remembers the history is the kubelet's
//     Unhealthy event: how many readiness failures, between which
//     times. Compared with the probe's period and the Ready
//     condition's last transition, it says whether the failures held
//     the pod down or kept letting it back up.
//
//  3. Did a probe restart a container (#899)? A liveness kill leaves an
//     exit code that says only "stopped"; the kubelet's Killing and
//     Unhealthy events say which probe did it (termination.go).
//
// The Events read is one paged List over the scan's namespace scope,
// field-selected to Pod events, and only when the pod pass found a pod
// that needs it: a Pending pod, a Running pod with a not-ready
// container, one whose readiness changed recently, or one with a
// container restarted in the last hour under a liveness or startup
// probe. A cluster with
// none pays nothing. Only events about those pods are kept. A refused
// read degrades to a read.unavailable record naming what it cost (the
// built-in view role grants events, so that is a custom-role case),
// and the pods it would have judged fall back to the grace.

import (
	"fmt"
	"strings"
	"time"

	"github.com/go-steer/k8s-lookout/pkg/emit"
	"github.com/go-steer/k8s-lookout/pkg/engine"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/types"
)

const (
	// kindProbeFlap is the read-path counterpart of the watch path's
	// degradation.probe_flap, and borrows its vocabulary.
	kindProbeFlap = "pod.probe_flap"

	// flapWindow and flapFlips mirror degradation.probe_flap's
	// defaults (--degradation-window 15m, FlapCount 4): the watch
	// path calls readiness flapping when it flips four times inside
	// 15 minutes. A read cannot count flips, so the window bounds how
	// recent the failures must be, and window/flips bounds how long
	// the current phase may have lasted: a phase longer than a quarter
	// of the window means there cannot have been four flips in it
	// recently, so readiness has settled — back up, or down for good
	// (pod.notready's claim, not this one).
	flapWindow = 15 * time.Minute
	flapFlips  = 4

	// evidenceFresh is how recent a Warning event must be to explain
	// the state a pod is in now. The kubelet retries every failure
	// these events report, and re-reports it on each retry: volume
	// mounts back off to at most 2m2s, image pulls and sandbox
	// creation to 5m. An event older than that means the kubelet
	// stopped retrying, which means the step succeeded, and the event
	// describes a past the pod has recovered from.
	evidenceFresh = 5 * time.Minute

	// Probe defaults the API server applies when a field is unset.
	defaultProbePeriod    = 10
	defaultProbeThreshold = 3
)

// podKey names a pod an event is about.
type podKey struct{ namespace, name string }

// podEvent is the part of one Event the pods class reads.
type podEvent struct {
	uid types.UID
	// family is the event reason, with kubelet's generic image-pull
	// reasons (Failed, BackOff) folded into ImagePullBackOff.
	family string
	// readiness is set on an Unhealthy event from a readiness probe.
	readiness bool
	// probe names the probe an Unhealthy or Killing event is about:
	// liveness, startup or readiness (termination.go).
	probe   string
	message string
	// container is from the event's fieldPath; "" when it names the
	// pod. Init containers carry the "init:" prefix, as findings do.
	container   string
	first, last time.Time
	count       int
}

// evidence indexes the events of the pods a scan could not judge from
// status alone. The zero value (nil map) holds nothing.
type evidence struct {
	byPod map[podKey][]podEvent
}

// eventFamily classifies an event, or returns "" for one the pods
// class does not read. Every family but TriggeredScaleUp is a Warning
// that names a failure; TriggeredScaleUp is the cluster autoscaler
// saying it is adding a node for the pod, which turns a young pod's
// FailedScheduling back into normal startup.
func eventFamily(ev *corev1.Event) string {
	if ev.Reason == "TriggeredScaleUp" {
		return ev.Reason
	}
	// A Normal event, read only when it says a probe killed the
	// container (termination.go, #899).
	if ev.Reason == "Killing" {
		if eventProbe(ev.Reason, ev.Message) != "" {
			return ev.Reason
		}
		return ""
	}
	if ev.Type != corev1.EventTypeWarning {
		return ""
	}
	switch ev.Reason {
	case "FailedScheduling", "FailedMount", "FailedAttachVolume", "FailedCreatePodSandBox", "Unhealthy":
		return ev.Reason
	case "ErrImageNeverPull", "InspectFailed":
		return "ImagePullBackOff"
	case "Failed", "BackOff":
		// Only the pull-shaped ones: a crash loop's BackOff is the
		// container status's story, told by pod.crashloop.
		if engine.CanonicalReasonForEvent(ev.Reason, ev.Message) == "ImagePullBackOff" {
			return "ImagePullBackOff"
		}
	}
	return ""
}

// WantsEvent reports whether the pods class reads ev: a composition
// that lists Events itself (bundle) keeps these and hands them to
// ScanObjects in Objects.Events, rather than retaining every event.
func WantsEvent(ev *corev1.Event) bool {
	return ev != nil && ev.InvolvedObject.Kind == "Pod" && eventFamily(ev) != ""
}

func eventPodKey(ev *corev1.Event) podKey {
	ns := ev.InvolvedObject.Namespace
	if ns == "" {
		ns = ev.Namespace
	}
	return podKey{ns, ev.InvolvedObject.Name}
}

// add records ev if the pods class reads it.
func (e *evidence) add(ev *corev1.Event) {
	if !WantsEvent(ev) {
		return
	}
	family := eventFamily(ev)
	first, last := eventBounds(ev)
	count := int(ev.Count)
	if ev.Series != nil && int(ev.Series.Count) > count {
		count = int(ev.Series.Count)
	}
	if count < 1 {
		count = 1
	}
	if e.byPod == nil {
		e.byPod = map[podKey][]podEvent{}
	}
	k := eventPodKey(ev)
	e.byPod[k] = append(e.byPod[k], podEvent{
		uid:       ev.InvolvedObject.UID,
		family:    family,
		readiness: family == "Unhealthy" && strings.HasPrefix(ev.Message, "Readiness probe"),
		probe:     eventProbe(family, ev.Message),
		message:   ev.Message,
		container: fieldPathContainer(ev.InvolvedObject.FieldPath),
		first:     first,
		last:      last,
		count:     count,
	})
}

// eventBounds is an event's first and last occurrence across the core
// (firstTimestamp/lastTimestamp) and events.k8s.io (eventTime/series)
// shapes, each falling back to the other.
func eventBounds(ev *corev1.Event) (first, last time.Time) {
	first, last = ev.FirstTimestamp.Time, ev.LastTimestamp.Time
	if !ev.EventTime.IsZero() {
		if first.IsZero() {
			first = ev.EventTime.Time
		}
		if last.IsZero() {
			last = ev.EventTime.Time
		}
	}
	if ev.Series != nil && !ev.Series.LastObservedTime.IsZero() {
		last = ev.Series.LastObservedTime.Time
	}
	if first.IsZero() {
		first = last
	}
	if last.IsZero() {
		last = first
	}
	if first.IsZero() {
		first = ev.CreationTimestamp.Time
		last = first
	}
	return first, last
}

// fieldPathContainer reads the container out of a kubelet fieldPath:
// spec.containers{app} → app, spec.initContainers{setup} → init:setup.
func fieldPathContainer(fp string) string {
	for prefix, label := range map[string]string{"spec.containers{": "", "spec.initContainers{": "init:"} {
		if rest, ok := strings.CutPrefix(fp, prefix); ok {
			if name, ok := strings.CutSuffix(rest, "}"); ok {
				return label + name
			}
		}
	}
	return ""
}

// of returns the events about pod, minus any about an earlier pod of
// the same name (a StatefulSet replica recreated under the same name
// carries a new UID; its predecessor's events say nothing about it).
func (e *evidence) of(pod *corev1.Pod) []podEvent {
	if e == nil || e.byPod == nil {
		return nil
	}
	evs := e.byPod[podKey{pod.Namespace, pod.Name}]
	if pod.UID == "" {
		return evs
	}
	out := evs[:0:0]
	for _, ev := range evs {
		if ev.uid == "" || ev.uid == pod.UID {
			out = append(out, ev)
		}
	}
	return out
}

// needsEvidence reports whether judging pod may need its events: it is
// Pending, or Running with a not-ready container, or Running with a
// readiness probe and a Ready condition that changed within a flap
// phase of now, or Running with a container a probe may just have
// restarted (recentProbeRestart, #899). Everything else is judged from
// status alone, so a healthy cluster never pays for the Events read.
func needsEvidence(pod *corev1.Pod, now time.Time) bool {
	switch pod.Status.Phase {
	case corev1.PodPending:
		return true
	case corev1.PodRunning:
		if pod.DeletionTimestamp != nil {
			return false
		}
		for _, cs := range pod.Status.ContainerStatuses {
			if !cs.Ready {
				return true
			}
		}
		if recentProbeRestart(pod, now) {
			return true
		}
		if c := podCondition(pod, corev1.PodReady); c != nil && !c.LastTransitionTime.IsZero() &&
			now.Sub(c.LastTransitionTime.Time) <= flapWindow/flapFlips {
			for i := range pod.Spec.Containers {
				if pod.Spec.Containers[i].ReadinessProbe != nil {
					return true
				}
			}
		}
	}
	return false
}

// fresh reports whether ev was last seen within evidenceFresh of now.
func (s *scanner) fresh(ev podEvent) bool {
	return s.now.Sub(ev.last) <= evidenceFresh
}

// explainPending returns the freshest Warning event that names a
// failure a Pending pod is still in, if there is one. Each family is
// held to the state that would make it stale:
//
//   - FailedScheduling counts while the pod is unscheduled, and not
//     when the cluster autoscaler has said it is adding a node for it
//     (TriggeredScaleUp): waiting for that node is the normal startup
//     the grace exists for.
//   - FailedMount, FailedAttachVolume and FailedCreatePodSandBox count
//     while no container has started: once one runs, the volumes are
//     mounted and the sandbox exists.
//   - an image-pull failure counts while a container is still waiting.
func (s *scanner) explainPending(pod *corev1.Pod) (podEvent, bool) {
	evs := s.evidence.of(pod)
	if len(evs) == 0 {
		return podEvent{}, false
	}
	scaleUp := false
	for _, ev := range evs {
		if ev.family == "TriggeredScaleUp" {
			scaleUp = true
		}
	}
	scheduled := pod.Spec.NodeName != ""
	if c := podCondition(pod, corev1.PodScheduled); c != nil && c.Status == corev1.ConditionTrue {
		scheduled = true
	}
	started, waiting := false, false
	for _, list := range [][]corev1.ContainerStatus{pod.Status.InitContainerStatuses, pod.Status.ContainerStatuses} {
		for _, cs := range list {
			if cs.State.Running != nil || cs.State.Terminated != nil {
				started = true
			}
			if cs.State.Waiting != nil {
				waiting = true
			}
		}
	}
	var best podEvent
	found := false
	for _, ev := range evs {
		if !s.fresh(ev) {
			continue
		}
		ok := false
		switch ev.family {
		case "FailedScheduling":
			ok = !scheduled && !scaleUp
		case "FailedMount", "FailedAttachVolume", "FailedCreatePodSandBox":
			ok = scheduled && !started
		case "ImagePullBackOff":
			ok = waiting
		}
		if ok && (!found || ev.last.After(best.last)) {
			best, found = ev, true
		}
	}
	return best, found
}

// explainNotReady returns the readiness failure that explains a
// not-ready container in a Running pod, if there is one.
//
// A readiness failure alone is not that evidence: an application
// warming up fails its readiness probe until it is listening, and
// those failures are the normal startup the grace absorbs. What is
// not startup is a pod that had become Ready and fell back: its Ready
// condition is False with a lastTransitionTime after the container
// started, and a readiness failure — fresh — is what put it there.
// Liveness and startup probe failures are not read: the first restarts
// the container (pod.restarts, pod.crashloop), the second is startup
// by definition.
func (s *scanner) explainNotReady(pod *corev1.Pod, cs corev1.ContainerStatus) (podEvent, bool) {
	rc := podCondition(pod, corev1.PodReady)
	if rc == nil || rc.Status != corev1.ConditionFalse || rc.LastTransitionTime.IsZero() || cs.State.Running == nil {
		return podEvent{}, false
	}
	period, threshold := readinessTiming(pod, cs.Name)
	transition := rc.LastTransitionTime.Time
	if transition.Before(cs.State.Running.StartedAt.Add(time.Duration(period) * time.Second)) {
		return podEvent{}, false // never Ready since the container started
	}
	slack := time.Duration(threshold*period+period) * time.Second
	var best podEvent
	found := false
	for _, ev := range s.evidence.of(pod) {
		if !ev.readiness || (ev.container != "" && ev.container != cs.Name) || !s.fresh(ev) {
			continue
		}
		if ev.last.Before(transition.Add(-slack)) {
			continue // a failure from before the pod's latest fall
		}
		if !found || ev.last.After(best.last) {
			best, found = ev, true
		}
	}
	return best, found
}

// readinessTiming is the container's readiness probe period and
// failure threshold in seconds, with the API defaults filled in.
func readinessTiming(pod *corev1.Pod, container string) (period, threshold int) {
	period, threshold = defaultProbePeriod, defaultProbeThreshold
	if p := readinessProbe(pod, container); p != nil {
		if p.PeriodSeconds > 0 {
			period = int(p.PeriodSeconds)
		}
		if p.FailureThreshold > 0 {
			threshold = int(p.FailureThreshold)
		}
	}
	return period, threshold
}

func readinessProbe(pod *corev1.Pod, container string) *corev1.Probe {
	for i := range pod.Spec.Containers {
		if pod.Spec.Containers[i].Name == container {
			return pod.Spec.Containers[i].ReadinessProbe
		}
	}
	return nil
}

// probeFlap judges whether a Running container's readiness is
// flapping: failing intermittently and coming back, rather than down.
// It is degradation.probe_flap's claim made from one read, so every
// clause is an exclusion of a look-alike:
//
//   - The container declares a readiness probe, and its readiness
//     failures add up to at least two dips' worth (2 × failureThreshold
//     failures): one dip is not a flap.
//   - The latest failure is within flapWindow of now: it is still
//     happening.
//   - The Ready condition changed within flapWindow/flapFlips of now
//     (see flapWindow). Readiness that has settled is not flapping;
//     settled False is pod.notready's claim.
//   - That change came after the failures began, by more than the
//     failureThreshold × period it takes the first run of failures to
//     take a pod down. A pod that went down at its first failures and
//     stayed down transitioned then, not later.
//   - The failures are not one unbroken run. If every probe in the
//     span from first to last failure had failed, there would be
//     span/period + 1 of them; at most nine tenths of that means
//     probes kept passing in between. This is what excludes a pod
//     that is simply starting: its readiness fails continuously until
//     the first Ready. The bound is nine tenths, not lower, because
//     the kubelet's spam filter freezes the evidence at its first
//     burst of 25 events, and that window often opens with startup
//     failures. The probe-flap scenario, live, read 4 startup failures
//     plus 21 failed probes over 65s at a 2s period: 77% of probes,
//     a real flap that a three-quarter bound rejected. An unbroken run
//     reads 100% or more, the burst included, so nine tenths still
//     excludes it.
//   - The container has not restarted since the failures began, so
//     every dip was readiness alone. A crash loop resets readiness on
//     each restart, and it is pod.crashloop's to report (it is judged
//     first and wins).
//
// Not excluded, and the limit of a single read: the kubelet's event
// spam filter stops counting after a burst of 25 (then one per five
// minutes), so a slow starter whose readiness failed continuously for
// more than about twenty-eight periods (25 failures ÷ 0.9) can pass the unbroken-run test
// for the few minutes after it first comes up. The watch path counts
// flips and has no such blind spot.
func (s *scanner) probeFlap(pod *corev1.Pod, cs corev1.ContainerStatus) (emit.Finding, bool) {
	if readinessProbe(pod, cs.Name) == nil || cs.State.Running == nil {
		return emit.Finding{}, false
	}
	rc := podCondition(pod, corev1.PodReady)
	if rc == nil || rc.LastTransitionTime.IsZero() {
		return emit.Finding{}, false
	}
	var (
		count       int
		first, last time.Time
		message     string
	)
	for _, ev := range s.evidence.of(pod) {
		if !ev.readiness || (ev.container != "" && ev.container != cs.Name) {
			continue
		}
		count += ev.count
		if first.IsZero() || ev.first.Before(first) {
			first = ev.first
		}
		if !ev.last.Before(last) {
			last, message = ev.last, ev.message
		}
	}
	period, threshold := readinessTiming(pod, cs.Name)
	periodD := time.Duration(period) * time.Second
	transition := rc.LastTransitionTime.Time
	span := last.Sub(first)
	switch {
	case count < 2*threshold,
		s.now.Sub(last) > flapWindow,
		s.now.Sub(transition) > flapWindow/flapFlips,
		!transition.After(first.Add(time.Duration(threshold) * periodD)),
		10*time.Duration(count)*periodD > 9*span,
		cs.State.Running.StartedAt.After(first):
		return emit.Finding{}, false
	}
	readiness := "NotReady"
	if rc.Status == corev1.ConditionTrue {
		readiness = "Ready"
	}
	output := strings.TrimSpace(strings.TrimPrefix(strings.TrimPrefix(message, "Readiness probe failed:"), "Readiness probe errored:"))
	return emit.Finding{
		Kind:         kindProbeFlap,
		Severity:     emit.SeverityWarning,
		Namespace:    pod.Namespace,
		KindOfObject: "Pod",
		Name:         pod.Name,
		// The reactive class the sentinel pushes for the same pod is
		// the kubelet's Unhealthy event, so the §8 fingerprint joins
		// this finding to that incident rather than minting a class.
		Reason: "Unhealthy",
		Message: fmt.Sprintf("readiness keeps failing and recovering — flapping, not down; last probe output: %s",
			output),
		Details: []emit.Field{
			{Key: "container", Value: cs.Name},
			{Key: "restarts", Value: itoa32(cs.RestartCount)},
			{Key: "readiness", Value: readiness},
			{Key: "last_flip", Value: s.age(transition)},
			{Key: "probe_failures", Value: itoa(count)},
			{Key: "period_seconds", Value: itoa(period)},
			{Key: "age", Value: s.age(first)},
		},
	}, true
}
