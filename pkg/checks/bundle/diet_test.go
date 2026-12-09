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

import (
	"testing"

	"github.com/go-steer/k8s-lookout/pkg/emit"
)

func TestElideBlobs(t *testing.T) {
	for _, tc := range []struct{ in, want string }{
		// an encoded payload keeps its first 12 characters
		{`exec(b64decode('eNpdUtFq3DAQfPdXLIKCnbjG6SUUUvRQyAUCpT2StK+HsdYX9WRJ1'))`, `exec(b64decode('eNpdUtFq3DAQ…'))`},
		// one the renderer already cut keeps a single ellipsis
		{`b64decode('eNpdUtFq3DAQfPdXLIKCnbjG6SUUUvRQyAUCpT2StK+HsdYX9WRJ1…`, `b64decode('eNpdUtFq3DAQ…`},
		// a hex digest or a long lower-case identifier is not a blob
		{`--sha=0123456789abcdef0123456789abcdef0123456789abcdef`, `--sha=0123456789abcdef0123456789abcdef0123456789abcdef`},
		{`/opt/app/very-long-directory-name-without-any-capitals/run.sh`, `/opt/app/very-long-directory-name-without-any-capitals/run.sh`},
		// short scripts are untouched
		{`python -c "raise SystemExit(1)"`, `python -c "raise SystemExit(1)"`},
	} {
		if got := elideBlobs(tc.in); got != tc.want {
			t.Errorf("elideBlobs(%q) = %q, want %q", tc.in, got, tc.want)
		}
	}
}

func TestTokenVolumeOnly(t *testing.T) {
	details := []emit.Field{
		{Key: "volumes", Value: "config:configMap/app,kube-api-access-x2x9q:projected"},
		{Key: "mounts", Value: "kube-api-access-x2x9q:/var/run/secrets/kubernetes.io/serviceaccount:ro"},
		{Key: "image", Value: "app"},
	}
	got := dropListItems(dropListItems(details, "volumes", isTokenVolume), "mounts", isTokenVolume)
	want := []emit.Field{{Key: "volumes", Value: "config:configMap/app"}, {Key: "image", Value: "app"}}
	if len(got) != len(want) || got[0] != want[0] || got[1] != want[1] {
		t.Errorf("got %v, want %v", got, want)
	}
	// A projected volume the user named, or one mounted elsewhere, stays.
	for _, item := range []string{"tokens:projected", "kube-api-access-x2x9q:/token"} {
		if isTokenVolume(item) {
			t.Errorf("%q taken for the admission controller's token volume", item)
		}
	}
}

func TestPodTail(t *testing.T) {
	msg := "Back-off restarting failed container app in pod app-1_prod(0b6c2a1e-5d1f-4c3b-9e8a-1f2d3c4b5a61)"
	if got := podTail(msg, "prod", "app-1"); got != " in pod app-1_prod(0b6c2a1e-5d1f-4c3b-9e8a-1f2d3c4b5a61)" {
		t.Errorf("podTail = %q", got)
	}
	// another pod's name, or text after the tail, is not the line's tail
	for _, m := range []string{
		"Back-off restarting failed container app in pod app-2_prod(0b6c2a1e)",
		"in pod app-1_prod(x) and more (y)",
	} {
		if got := podTail(m, "prod", "app-1"); got != "" {
			t.Errorf("podTail(%q) = %q, want none", m, got)
		}
	}
}

func ev(kind, pod, reason, msg, count, first, last string) emit.Finding {
	f := emit.Finding{Kind: kind, Namespace: "prod", KindOfObject: "Pod", Name: pod, Reason: reason, Message: msg}
	if count != "" {
		f.Details = append(f.Details, emit.Field{Key: "count", Value: count})
	}
	f.Details = append(f.Details, emit.Field{Key: "first_seen", Value: first}, emit.Field{Key: "last_seen", Value: last},
		emit.Field{Key: "source", Value: "kubelet"})
	return f
}

func TestFoldSiblingPods(t *testing.T) {
	fs := []emit.Finding{
		ev("event.warning", "app-7c9d8-aaaaa", "Unhealthy", `Readiness probe failed: Get "http://10.0.0.1:8080/": refused`, "3", "2026-07-01T00:00:00Z", "2026-07-01T00:01:00Z"),
		ev("event.warning", "app-7c9d8-bbbbb", "Unhealthy", `Readiness probe failed: Get "http://10.0.0.2:8080/": refused`, "", "2026-06-30T23:59:00Z", "2026-07-01T00:02:00Z"),
		// a different message on a third pod is a different line
		ev("event.warning", "app-7c9d8-ccccc", "Unhealthy", `Readiness probe failed: HTTP probe failed with statuscode: 503`, "2", "2026-07-01T00:00:00Z", "2026-07-01T00:00:30Z"),
		{Kind: "event.normal", Namespace: "prod", KindOfObject: "Deployment", Name: "app", Reason: "ScalingReplicaSet"},
	}
	got := foldSiblingPods(fs)
	if len(got) != 3 {
		t.Fatalf("got %d lines, want 3: %v", len(got), got)
	}
	m := got[0]
	if m.Name != "app-7c9d8-bbbbb" || m.Message != fs[1].Message {
		t.Errorf("the folded line names %s %q, want the pod seen last (b) and its message", m.Name, m.Message)
	}
	for key, want := range map[string]string{"count": "4", "pods": "2", "first_seen": "2026-06-30T23:59:00Z", "last_seen": "2026-07-01T00:02:00Z"} {
		if v := detail(m, key); v != want {
			t.Errorf("%s=%q, want %q", key, v, want)
		}
	}
	if detail(got[1], "pods") != "" || got[1].Name != "app-7c9d8-ccccc" {
		t.Errorf("an event with its own message was folded: %v", got[1])
	}
}

func TestExplainedByDelta(t *testing.T) {
	crash := emit.Finding{Kind: "pod.crashloop", KindOfObject: "Pod", Namespace: "prod", Name: "a", Reason: "CrashLoopBackOff"}
	pending := emit.Finding{Kind: "pod.pending", KindOfObject: "Pod", Namespace: "prod", Name: "a", Reason: "Unschedulable",
		Details: []emit.Field{{Key: "event", Value: "FailedScheduling"}}}
	deltaFs := []emit.Finding{crash, pending}
	for _, tc := range []struct {
		ev   emit.Finding
		want bool
	}{
		{ev("event.warning", "a", "CrashLoopBackOff", "Back-off restarting failed container", "", "", ""), true},
		{ev("event.warning", "a", "FailedScheduling", "0/3 nodes are available", "", "", ""), true},
		// what the delta finding does not say stays
		{ev("event.warning", "a", "ErrImagePull", "Failed to pull image: not found", "", "", ""), false},
		{ev("event.warning", "b", "CrashLoopBackOff", "Back-off restarting failed container", "", "", ""), false},
	} {
		if got := explainedByDelta(tc.ev, deltaFs); got != tc.want {
			t.Errorf("explainedByDelta(%s %s) = %v, want %v", tc.ev.Name, tc.ev.Reason, got, tc.want)
		}
	}
}

func TestDietEventsNeverEmptiesSection(t *testing.T) {
	deltaFs := []emit.Finding{{Kind: "pod.crashloop", KindOfObject: "Pod", Namespace: "prod", Name: "a", Reason: "CrashLoopBackOff"}}
	backoff := ev("event.warning", "a", "CrashLoopBackOff", "Back-off restarting failed container", "7", "2026-07-01T00:00:00Z", "2026-07-01T00:05:00Z")
	pull := ev("event.warning", "a", "ErrImagePull", "Failed to pull image: not found", "", "2026-07-01T00:00:00Z", "2026-07-01T00:00:00Z")

	// an unexplained line survives, so the explained one goes
	if got := dietEvents([]emit.Finding{backoff, pull}, deltaFs, nil); len(got) != 1 || got[0].Reason != "ErrImagePull" {
		t.Fatalf("with an unexplained line: got %+v, want only ErrImagePull", got)
	}
	// only explained lines: they stay, so the section keeps its timestamps
	if got := dietEvents([]emit.Finding{backoff}, deltaFs, nil); len(got) != 1 || got[0].Reason != "CrashLoopBackOff" {
		t.Fatalf("only explained lines: got %+v, want the CrashLoopBackOff warning kept", got)
	}
}
