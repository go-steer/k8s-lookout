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

// Why the container's last run ended (#899): the evidence a restart
// finding carries next to the symptom.
//
// A crash loop or restart churn says the container keeps dying. Two
// causes leave the container's own exit code saying little and are
// read from elsewhere, so the finding carries the join a kubectl user
// would make next:
//
//   - An OOM kill: the live Pod's memory limit and where it came from
//     (limits.go).
//   - A probe kill: the kubelet restarted the container because its
//     liveness (or startup) probe failed. The exit code is whatever the
//     process did with SIGTERM, so the evidence is the kubelet's own
//     record: a Killing event "Container app failed liveness probe,
//     will be restarted", or, when its event spam filter ate that one,
//     liveness Unhealthy events from the run that ended with a
//     SIGTERM/SIGKILL-shaped exit. The finding then carries what to
//     weigh against each other: killed_by=, the probe's budget
//     (liveness_budget=, initialDelaySeconds + failureThreshold ×
//     periodSeconds — the most time a container that never answers
//     gets before the kill), whether a startupProbe holds liveness off
//     until the app is up (startup_probe=none|<budget>), and how long
//     the container actually ran (ran=, lastState startedAt →
//     finishedAt). A slow starter killed by its liveness probe reads
//     ran≈liveness_budget with startup_probe=none; a process that hangs
//     after hours reads ran far above it. The probe's latest failure
//     output becomes the message: "connection refused" is a process
//     not yet listening, a timeout one that stopped answering.
//
// The budget reads the pod's probe spec. A pod read from the
// sentinel's informer cache has none (pkg/kube trimPod drops probes),
// so for such a pod the finding carries killed_by= and ran= without
// the budgets, rather than claiming the pod has no startup probe.

import (
	"fmt"
	"strings"
	"time"

	"github.com/go-steer/k8s-lookout/pkg/emit"

	corev1 "k8s.io/api/core/v1"
)

const (
	probeLiveness  = "liveness"
	probeStartup   = "startup"
	probeReadiness = "readiness"

	// probeEvidenceWindow bounds how recent a probe-kill restart must
	// be for the pods class to read Events for it: the API server keeps
	// Events for an hour by default, so an older restart has no
	// evidence left to read.
	probeEvidenceWindow = time.Hour

	// defaultProbeTimeout is the API default for timeoutSeconds.
	defaultProbeTimeout = 1
)

// eventProbe names the probe an Unhealthy or Killing event is about,
// from the kubelet's message: "Liveness probe failed: …" and
// "Container app failed liveness probe, will be restarted". "" for
// any other message.
func eventProbe(reason, message string) string {
	switch reason {
	case "Unhealthy":
		for _, p := range []string{probeLiveness, probeStartup, probeReadiness} {
			head := strings.ToUpper(p[:1]) + p[1:] + " probe "
			if strings.HasPrefix(message, head) {
				return p
			}
		}
	case "Killing":
		for _, p := range []string{probeLiveness, probeStartup} {
			if strings.Contains(message, " failed "+p+" probe") {
				return p
			}
		}
	}
	return ""
}

// recentProbeRestart reports whether a Running pod has a container
// that restarted within probeEvidenceWindow and declares a liveness or
// startup probe: its restart may have been a probe kill, which only
// the pod's Events can say (needsEvidence).
func recentProbeRestart(pod *corev1.Pod, now time.Time) bool {
	for _, cs := range pod.Status.ContainerStatuses {
		t := cs.LastTerminationState.Terminated
		if cs.RestartCount == 0 || t == nil || now.Sub(t.FinishedAt.Time) > probeEvidenceWindow {
			continue
		}
		if c := podContainer(pod, cs.Name); c != nil && (c.LivenessProbe != nil || c.StartupProbe != nil) {
			return true
		}
	}
	return false
}

// explainTermination appends to f what the container's freshest
// termination record t says about why it stopped: the memory limit
// for an OOM kill, the probe budgets for a probe kill. container is
// the spec name; name is the finding's (init: prefixed).
func (s *scanner) explainTermination(pod *corev1.Pod, container, name string, t *corev1.ContainerStateTerminated, f *emit.Finding) {
	if t == nil {
		return
	}
	if t.Reason == "OOMKilled" {
		f.Details = append(f.Details, memoryLimitDetails(pod, container)...)
		return
	}
	details, message, ok := s.probeKill(pod, container, name, t)
	if !ok {
		return
	}
	f.Details = append(f.Details, details...)
	if f.Message == "" {
		f.Message = message
	}
}

// probeKill judges whether the run t records ended in a probe kill,
// and returns the details and message that say so.
func (s *scanner) probeKill(pod *corev1.Pod, container, name string, t *corev1.ContainerStateTerminated) ([]emit.Field, string, bool) {
	if t.StartedAt.IsZero() {
		return nil, "", false
	}
	// Evidence from the run that ended, or the cycle before it: the
	// kubelet's events can trail its status by a backoff.
	since := t.StartedAt.Add(-evidenceFresh)
	var killing, unhealthy *podEvent
	evs := s.evidence.of(pod)
	for i := range evs {
		ev := &evs[i]
		if (ev.container != "" && ev.container != name) || ev.last.Before(since) {
			continue
		}
		if ev.probe != probeLiveness && ev.probe != probeStartup {
			continue
		}
		switch ev.family {
		case "Killing":
			if killing == nil || ev.last.After(killing.last) {
				killing = ev
			}
		case "Unhealthy":
			if unhealthy == nil || ev.last.After(unhealthy.last) {
				unhealthy = ev
			}
		}
	}
	var by string
	switch {
	case killing != nil:
		by = killing.probe
	case unhealthy != nil && probeKillExit(t.ExitCode):
		// No Killing event survived the spam filter, but the probe
		// was failing in this run and the process exited the way a
		// stopped container does.
		by = unhealthy.probe
	default:
		return nil, "", false
	}
	message := ""
	if unhealthy != nil && unhealthy.probe == by {
		message = unhealthy.message
	} else if killing != nil {
		message = killing.message
	}

	details := []emit.Field{{Key: "killed_by", Value: by}}
	if c := podContainer(pod, container); c != nil {
		killer := c.LivenessProbe
		if by == probeStartup {
			killer = c.StartupProbe
		}
		// Without the probe that killed it, the spec this pod was read
		// from had its probes trimmed: say nothing about either.
		if killer != nil {
			if c.LivenessProbe != nil {
				details = append(details, emit.Field{Key: "liveness_budget", Value: probeBudget(c.LivenessProbe)})
			}
			startup := "none"
			if c.StartupProbe != nil {
				startup = probeBudget(c.StartupProbe)
			}
			details = append(details, emit.Field{Key: "startup_probe", Value: startup})
		}
	}
	if !t.FinishedAt.IsZero() && !t.FinishedAt.Time.Before(t.StartedAt.Time) {
		details = append(details, emit.Field{Key: "ran", Value: t.FinishedAt.Sub(t.StartedAt.Time).Truncate(time.Second).String()})
	}
	return details, message, true
}

// probeKillExit reports whether an exit code is what a container the
// kubelet stopped leaves: 0 or 143 when the process honoured SIGTERM,
// 137 when the grace period ran out and SIGKILL followed.
func probeKillExit(code int32) bool {
	return code == 0 || code == 137 || code == 143
}

// probeBudget renders how long a probe lets a container that never
// passes it live: initialDelaySeconds + failureThreshold × the
// interval between failures, with the arithmetic beside the total so
// it can be checked — "40s(10s+3x10s)". The interval is periodSeconds,
// or timeoutSeconds when that is longer: a probe that hangs takes its
// whole timeout to fail, and the kubelet does not start the next one
// until it has.
func probeBudget(p *corev1.Probe) string {
	delay := int(p.InitialDelaySeconds)
	period, threshold, timeout := defaultProbePeriod, defaultProbeThreshold, defaultProbeTimeout
	if p.PeriodSeconds > 0 {
		period = int(p.PeriodSeconds)
	}
	if p.FailureThreshold > 0 {
		threshold = int(p.FailureThreshold)
	}
	if p.TimeoutSeconds > 0 {
		timeout = int(p.TimeoutSeconds)
	}
	interval := max(period, timeout)
	return fmt.Sprintf("%ds(%ds+%dx%ds)", delay+threshold*interval, delay, threshold, interval)
}
