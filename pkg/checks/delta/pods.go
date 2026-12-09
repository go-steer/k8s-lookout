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

// The pods class: broken workloads. Pod-level container pathologies
// (crashloop, image pull, OOM, restart churn, stuck Pending,
// not-ready), failed Jobs, and workload-level rollout mismatch with
// stalled-progress detection.

import (
	"time"

	"github.com/go-steer/k8s-lookout/pkg/emit"

	appsv1 "k8s.io/api/apps/v1"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

// crashLoopBackOffReset is how long a restarted container must stay
// up before the kubelet forgets its crash-loop backoff: twice the
// 5-minute maximum backoff (kubelet's backOffPeriod doubling, reset
// after 2×MaxContainerBackOff of clean running). Until then a running
// container with a failed last exit is still inside the loop.
const crashLoopBackOffReset = 10 * time.Minute

// imagePullReasons are the waiting reasons that mean "the kubelet
// cannot get the image" — the pod will never start without action.
var imagePullReasons = map[string]bool{
	"ImagePullBackOff":  true,
	"ErrImagePull":      true,
	"InvalidImageName":  true,
	"ErrImageNeverPull": true,
	"ImageInspectError": true,
}

// errorWaitingReasons are the remaining waiting reasons that are
// error states rather than normal startup phases. ContainerCreating
// and PodInitializing are deliberately absent: they are nominal
// unless they persist, which surfaces via pod.pending/pod.notready.
var errorWaitingReasons = map[string]bool{
	"CreateContainerConfigError": true,
	"CreateContainerError":       true,
	"RunContainerError":          true,
	"StartError":                 true,
	"PreCreateHookError":         true,
	"PostStartHookError":         true,
}

// checkPods derives the pod.* findings.
func (s *scanner) checkPods(pods []corev1.Pod) {
	for i := range pods {
		s.checkPod(&pods[i])
	}
}

func (s *scanner) checkPod(pod *corev1.Pod) {
	// A pod stuck in deletion is judged by what holds it, whatever its
	// phase reads (terminating.go, #908).
	if s.checkTerminating(pod) {
		return
	}
	switch pod.Status.Phase {
	case corev1.PodSucceeded:
		return // completed work is nominal
	case corev1.PodFailed:
		// Failed pods of a Job are reported once, at the Job
		// (job.failed), not per retry pod.
		if ownedBy(pod.OwnerReferences, "Job") {
			return
		}
		reason := pod.Status.Reason
		if reason == "" {
			reason = "PodFailed"
		}
		s.add(emit.Finding{
			Kind:         "pod.failed",
			Severity:     emit.SeverityWarning,
			Namespace:    pod.Namespace,
			KindOfObject: "Pod",
			Name:         pod.Name,
			Reason:       reason,
			Message:      pod.Status.Message,
		})
		return
	}

	// A pod whose verdict may turn on its events (evidence.go) waits
	// for them: the streaming pass sets aside the pods it cannot judge
	// from status alone, lists their events once, and judges them
	// after.
	if s.deferEvidence && needsEvidence(pod, s.now) {
		s.deferred = append(s.deferred, *pod)
		return
	}
	before := len(s.findings)
	s.heldByGrace = false
	defer func() {
		// Counted only when the grace was the pod's sole reason for
		// silence: a pod that produced any finding is not unjudged.
		if s.heldByGrace && len(s.findings) == before {
			s.young++
		}
	}()

	// Pending, Running, and Unknown pods: judge per container
	// first — a Pending pod in ImagePullBackOff or with a
	// crashlooping init container has a concrete diagnosis, and
	// the generic aged-pending finding is only the fallback when
	// no container tells a better story. Init container statuses
	// are included: a crashlooping init container wedges the pod
	// exactly like a main one.
	found := false
	for i := range pod.Status.InitContainerStatuses {
		found = s.checkContainer(pod, pod.Status.InitContainerStatuses[i], "init:") || found
	}
	for i := range pod.Status.ContainerStatuses {
		found = s.checkContainer(pod, pod.Status.ContainerStatuses[i], "") || found
	}
	if pod.Status.Phase == corev1.PodPending && !found {
		s.checkPending(pod)
	}
}

// checkPending flags pods stuck in Pending past the threshold, with
// the scheduler's verdict when it has one — and at any age when a
// fresh Warning event says the pod is failing rather than starting
// (#879). The event rides along as event= either way.
func (s *scanner) checkPending(pod *corev1.Pod) {
	pendingFor := s.now.Sub(pod.CreationTimestamp.Time)
	ev, explained := s.explainPending(pod)
	if pendingFor < s.th.pendingAge && !explained {
		// Young Pending with nothing saying otherwise is nominal
		// scheduling latency — and counted (young=), not called clean.
		s.heldByGrace = true
		return
	}
	f := emit.Finding{
		Kind:         "pod.pending",
		Severity:     emit.SeverityWarning,
		Namespace:    pod.Namespace,
		KindOfObject: "Pod",
		Name:         pod.Name,
		Reason:       "Pending",
		Details:      []emit.Field{{Key: "age", Value: s.age(pod.CreationTimestamp.Time)}},
	}
	if c := podCondition(pod, corev1.PodScheduled); c != nil && c.Status == corev1.ConditionFalse {
		if c.Reason != "" {
			f.Reason = c.Reason
		}
		f.Message = c.Message
		// An explicitly unschedulable pod is a capacity/constraint
		// problem, not latency — that is the critical case.
		if c.Reason == corev1.PodReasonUnschedulable {
			f.Severity = emit.SeverityCritical
		}
	}
	if explained {
		// The reason stays the status's: the §8 fingerprint hashes it,
		// and it must not move when the pod crosses the grace.
		if f.Message == "" {
			f.Message = ev.message
		}
		f.Details = append(f.Details, emit.Field{Key: "event", Value: ev.family})
	}
	s.add(f)
}

// checkContainer emits at most one finding per container, worst
// state first: crashloop > image pull > other waiting error >
// OOM history > crashloop the kubelet has not relabelled yet >
// crashloop restarted and briefly running > restart churn > readiness
// flapping > not ready. It reports whether it emitted, so
// checkPod can suppress the generic aged-pending fallback when a
// container already carries the diagnosis.
func (s *scanner) checkContainer(pod *corev1.Pod, cs corev1.ContainerStatus, prefix string) bool {
	name := prefix + cs.Name
	base := emit.Finding{
		Namespace:    pod.Namespace,
		KindOfObject: "Pod",
		Name:         pod.Name,
	}
	details := func(extra ...emit.Field) []emit.Field {
		return append([]emit.Field{{Key: "container", Value: name}}, extra...)
	}
	restarts := emit.Field{Key: "restarts", Value: itoa32(cs.RestartCount)}

	// crashloop builds the finding from whichever termination record
	// is the freshest one available. The reason is pinned to the
	// literal on every call site rather than read from the status,
	// because the §8 fingerprint hashes the reason and it must not
	// move between the three sub-phases below.
	crashloop := func(t *corev1.ContainerStateTerminated) emit.Finding {
		f := base
		f.Kind = "pod.crashloop"
		f.Severity = emit.SeverityCritical
		f.Reason = "CrashLoopBackOff"
		f.Details = details(restarts)
		if t != nil {
			if t.Reason != "" {
				f.Details = append(f.Details, emit.Field{Key: "last_state", Value: t.Reason})
			}
			f.Details = append(f.Details, emit.Field{Key: "exit_code", Value: itoa32(t.ExitCode)})
		}
		s.explainTermination(pod, cs.Name, name, t, &f)
		return f
	}

	if w := cs.State.Waiting; w != nil {
		switch {
		case w.Reason == "CrashLoopBackOff":
			s.add(crashloop(cs.LastTerminationState.Terminated))
			return true
		case imagePullReasons[w.Reason]:
			f := base
			f.Kind = "pod.imagepull"
			f.Severity = emit.SeverityCritical
			f.Reason = w.Reason
			f.Message = w.Message
			f.Details = details(emit.Field{Key: "image", Value: cs.Image})
			s.add(f)
			return true
		case errorWaitingReasons[w.Reason]:
			f := base
			f.Kind = "pod.waiting"
			f.Severity = emit.SeverityWarning
			f.Reason = w.Reason
			f.Message = w.Message
			f.Details = details()
			s.add(f)
			return true
		}
	}

	if t := cs.LastTerminationState.Terminated; t != nil && t.Reason == "OOMKilled" {
		f := base
		f.Kind = "pod.oomkilled"
		f.Severity = emit.SeverityWarning
		f.Reason = "OOMKilled"
		f.Details = details(restarts, emit.Field{Key: "exit_code", Value: itoa32(t.ExitCode)})
		s.explainTermination(pod, cs.Name, name, t, &f)
		s.add(f)
		return true
	}

	// A container that is DOWN right now with a failing exit and a
	// restart count past the threshold is crash-looping, whether or
	// not the kubelet has said so yet. Its restart cycle has two
	// sub-phases: `terminated` is published first and held for
	// roughly the length of the previous backoff, and only then does
	// the state flip to `waiting{CrashLoopBackOff}` with the new one.
	// Reading the waiting reason alone therefore reported one
	// unchanged crash loop as pod.crashloop/critical for part of
	// every cycle and pod.restarts/warning for the rest — two §8
	// fingerprints, since the hash is over the reason, so dedup saw
	// two incidents and a §9.4 triage-status record pinned in one
	// sub-phase went missing in the other. The share of the cycle
	// spent terminated grows with the backoff, so the longer a
	// workload stayed broken the likelier lookout was to call it a
	// warning. Below OOM on purpose: an OOM kill has its own remedy
	// and is the better of the two diagnoses. (#403)
	//
	// Deliberately NOT gated on --restarts, exactly as the waiting
	// branch above is not: a crash loop is a sustained state, and a
	// count threshold is for churn. Require RestartCount >= 2 so a
	// single prior non-zero exit is not misreported as an active loop.
	if t := cs.State.Terminated; t != nil && t.ExitCode != 0 && cs.RestartCount >= 2 {
		s.add(crashloop(t))
		return true
	}

	// The cycle's third sub-phase: the kubelet has restarted the
	// container and it is `running` again, for the seconds it takes
	// to fail next. Neither branch above sees it, and a restart count
	// below --restarts meant this read as healthy, so an enrichment
	// that landed in that window shipped an empty delta section
	// (#522). Require RestartCount >= 2 so a container with a single
	// prior crash that restarted cleanly is not flagged as crash-looping.
	if r, t := cs.State.Running, cs.LastTerminationState.Terminated; r != nil && t != nil &&
		t.ExitCode != 0 && cs.RestartCount >= 2 && s.now.Sub(r.StartedAt.Time) < crashLoopBackOffReset {
		s.add(crashloop(t))
		return true
	}

	// Restart churn proper: a container that is UP now but got here
	// the hard way.
	if int(cs.RestartCount) >= s.th.restarts {
		f := base
		f.Kind = "pod.restarts"
		f.Severity = emit.SeverityWarning
		f.Reason = "ExcessiveRestarts"
		f.Details = details(restarts)
		s.explainTermination(pod, cs.Name, name, cs.LastTerminationState.Terminated, &f)
		s.add(f)
		return true
	}

	// Readiness in a pod that claims Running, never for terminating
	// pods (their containers go not-ready by design on the way down).
	if prefix != "" || pod.Status.Phase != corev1.PodRunning || pod.DeletionTimestamp != nil {
		return false
	}

	// Flapping beats not-ready: a container whose readiness keeps
	// failing and recovering reads not-ready on half the polls and
	// healthy on the other half, and either reading alone is wrong
	// (#880). Not held back by the grace: the evidence is a history,
	// not an age.
	if f, ok := s.probeFlap(pod, cs); ok {
		s.add(f)
		return true
	}

	// Not-ready: flagged past the grace window, or inside it when the
	// pod had been Ready and a fresh readiness failure took it down
	// (#879).
	if !cs.Ready {
		started := pod.CreationTimestamp.Time
		if pod.Status.StartTime != nil {
			started = pod.Status.StartTime.Time
		}
		ev, explained := s.explainNotReady(pod, cs)
		if s.now.Sub(started) < s.th.pendingAge && !explained {
			s.heldByGrace = true
			return false
		}
		f := base
		f.Kind = "pod.notready"
		f.Severity = emit.SeverityWarning
		f.Reason = "ContainersNotReady"
		f.Details = details(restarts, emit.Field{Key: "age", Value: s.age(started)})
		if explained {
			f.Message = ev.message
			f.Details = append(f.Details, emit.Field{Key: "event", Value: ev.family})
		}
		s.add(f)
		return true
	}
	return false
}

// checkWorkloads derives workload.rollout / workload.stalled for
// Deployments, StatefulSets, and DaemonSets whose status has not
// converged on spec. skipAddons excludes kube-system objects the
// system class reports with richer context (addon.degraded), so one
// degraded add-on does not produce two findings.
func (s *scanner) checkWorkloads(deps []appsv1.Deployment, stss []appsv1.StatefulSet, dss []appsv1.DaemonSet, skipAddons bool) {
	for i := range deps {
		d := &deps[i]
		if skipAddons && d.Namespace == metav1.NamespaceSystem && addonRole(d.Name, d.Labels) != "" {
			continue
		}
		s.checkDeployment(d)
	}
	for i := range stss {
		s.checkStatefulSet(&stss[i])
	}
	for i := range dss {
		d := &dss[i]
		if skipAddons && d.Namespace == metav1.NamespaceSystem && addonRole(d.Name, d.Labels) != "" {
			continue
		}
		s.checkDaemonSet(d)
	}
}

func (s *scanner) checkDeployment(d *appsv1.Deployment) {
	if d.Spec.Paused {
		return // an intentionally paused rollout is not a delta
	}
	desired := int32(1)
	if d.Spec.Replicas != nil {
		desired = *d.Spec.Replicas
	}
	if desired == 0 {
		return // scaled to zero on purpose
	}
	rollout := rolloutDetails(desired, d.Status.ReadyReplicas, d.Status.UpdatedReplicas, d.Status.AvailableReplicas)

	// ReplicaFailure beats stalled beats lagging — most specific
	// first, one finding per workload.
	//
	// ReplicaFailure means the pods were never created: a
	// ResourceQuota denial, a PodSecurity admission rejection, a
	// missing ServiceAccount, a LimitRange conflict. It is the one
	// abnormality with NO pod to find, so every pod-level check in
	// this package is silent on it and the workload reports desired=3
	// ready=0 with no explanation anywhere in the scan. The condition
	// message carries the admission error verbatim, which is the whole
	// answer.
	//
	// Read from the Deployment rather than from a ReplicaSet List: the
	// deployment controller moves its newest ReplicaSet's
	// ReplicaFailure condition up onto the Deployment (see
	// syncRolloutStatus), so the claim costs no extra API call, and it
	// names the object the operator actually manages. Bare
	// ReplicaSets — nobody's normal practice — are the one case this
	// does not reach.
	for _, c := range d.Status.Conditions {
		if c.Type == appsv1.DeploymentReplicaFailure && c.Status == corev1.ConditionTrue {
			reason := c.Reason
			if reason == "" {
				reason = "ReplicaFailure"
			}
			s.add(emit.Finding{
				Kind:         "workload.replicafailure",
				Severity:     emit.SeverityCritical,
				Namespace:    d.Namespace,
				KindOfObject: "Deployment",
				Name:         d.Name,
				Reason:       reason,
				Message:      c.Message,
				Details:      rollout,
			})
			return
		}
	}

	// Stalled beats lagging: the controller itself has given up.
	for _, c := range d.Status.Conditions {
		if c.Type == appsv1.DeploymentProgressing && c.Status == corev1.ConditionFalse {
			s.add(emit.Finding{
				Kind:         "workload.stalled",
				Severity:     emit.SeverityCritical,
				Namespace:    d.Namespace,
				KindOfObject: "Deployment",
				Name:         d.Name,
				Reason:       c.Reason,
				Message:      c.Message,
				Details:      rollout,
			})
			return
		}
	}
	if d.Status.ReadyReplicas < desired || d.Status.UpdatedReplicas < desired {
		sev := emit.SeverityWarning
		if d.Status.AvailableReplicas == 0 {
			sev = emit.SeverityCritical // nothing serving at all
		}
		s.add(emit.Finding{
			Kind:         "workload.rollout",
			Severity:     sev,
			Namespace:    d.Namespace,
			KindOfObject: "Deployment",
			Name:         d.Name,
			Reason:       "RolloutIncomplete",
			Details:      rollout,
		})
	}
}

func (s *scanner) checkStatefulSet(st *appsv1.StatefulSet) {
	desired := int32(1)
	if st.Spec.Replicas != nil {
		desired = *st.Spec.Replicas
	}
	if desired == 0 {
		return
	}
	expectedUpdated := desired
	if st.Spec.UpdateStrategy.Type == appsv1.OnDeleteStatefulSetStrategyType {
		expectedUpdated = 0
	} else if st.Spec.UpdateStrategy.RollingUpdate != nil && st.Spec.UpdateStrategy.RollingUpdate.Partition != nil {
		p := *st.Spec.UpdateStrategy.RollingUpdate.Partition
		if p >= desired {
			expectedUpdated = 0
		} else if p > 0 {
			expectedUpdated = desired - p
		}
	}
	if st.Status.ReadyReplicas < desired || st.Status.UpdatedReplicas < expectedUpdated {
		sev := emit.SeverityWarning
		if st.Status.ReadyReplicas == 0 {
			sev = emit.SeverityCritical
		}
		details := rolloutDetails(desired, st.Status.ReadyReplicas, st.Status.UpdatedReplicas, st.Status.AvailableReplicas)
		// The controller recreates an ordinal only once its old pod
		// object is gone (terminating.go, #908).
		if names := s.terminatingPodsOf(st.Namespace, st.Name); names != "" {
			details = append(details, emit.Field{Key: detailTerminatingPods, Value: names})
		}
		s.add(emit.Finding{
			Kind:         "workload.rollout",
			Severity:     sev,
			Namespace:    st.Namespace,
			KindOfObject: "StatefulSet",
			Name:         st.Name,
			Reason:       "RolloutIncomplete",
			Details:      details,
		})
	}
}

func (s *scanner) checkDaemonSet(d *appsv1.DaemonSet) {
	desired := d.Status.DesiredNumberScheduled
	if desired == 0 {
		return // no nodes want this DaemonSet
	}
	expectedUpdated := desired
	if d.Spec.UpdateStrategy.Type == appsv1.OnDeleteDaemonSetStrategyType {
		expectedUpdated = 0
	}
	if d.Status.NumberReady < desired || d.Status.UpdatedNumberScheduled < expectedUpdated {
		sev := emit.SeverityWarning
		if d.Status.NumberReady == 0 {
			sev = emit.SeverityCritical
		}
		s.add(emit.Finding{
			Kind:         "workload.rollout",
			Severity:     sev,
			Namespace:    d.Namespace,
			KindOfObject: "DaemonSet",
			Name:         d.Name,
			Reason:       "RolloutIncomplete",
			Details:      rolloutDetails(desired, d.Status.NumberReady, d.Status.UpdatedNumberScheduled, d.Status.NumberAvailable),
		})
	}
}

// rolloutDetails is the shared desired/ready/updated/available block.
func rolloutDetails(desired, ready, updated, available int32) []emit.Field {
	return []emit.Field{
		{Key: "desired", Value: itoa32(desired)},
		{Key: "ready", Value: itoa32(ready)},
		{Key: "updated", Value: itoa32(updated)},
		{Key: "available", Value: itoa32(available)},
	}
}

// checkJobs flags Jobs the controller has marked Failed. Active and
// suspended Jobs are nominal: a suspension is deliberate and never
// self-clears, so a forgotten one is posture (`audit workloads`,
// audit.suspended_job), exactly as for CronJobs.
func (s *scanner) checkJobs(jobs []batchv1.Job) {
	for i := range jobs {
		j := &jobs[i]
		for _, c := range j.Status.Conditions {
			if c.Type == batchv1.JobFailed && c.Status == corev1.ConditionTrue {
				reason := c.Reason
				if reason == "" {
					reason = "JobFailed"
				}
				s.add(emit.Finding{
					Kind:         "job.failed",
					Severity:     emit.SeverityWarning,
					Namespace:    j.Namespace,
					KindOfObject: "Job",
					Name:         j.Name,
					Reason:       reason,
					Message:      c.Message,
					Details:      []emit.Field{{Key: "failed", Value: itoa32(j.Status.Failed)}},
				})
				break
			}
		}
	}
}

func podCondition(pod *corev1.Pod, t corev1.PodConditionType) *corev1.PodCondition {
	for i := range pod.Status.Conditions {
		if pod.Status.Conditions[i].Type == t {
			return &pod.Status.Conditions[i]
		}
	}
	return nil
}

func ownedBy(refs []metav1.OwnerReference, kind string) bool {
	for _, r := range refs {
		if r.Kind == kind {
			return true
		}
	}
	return false
}
