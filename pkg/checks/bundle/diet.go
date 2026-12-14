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

// The default bundle's diet (#911): what the CLI and MCP default
// leaves out of each section because another line of the same bundle
// already says it, or because it is the same on every pod and every
// cluster. --verbose skips all of it.
//
// Measured on the core eval set's bundle calls (199 of them), before
// this: the envelope every line carries (kind, severity, namespace,
// kind_of_object, name, section) was 40% of the bytes, so the lever is
// lines, not fields. The lines cut here are repeats:
//
//   - events: a Warning event on a pod a delta finding already
//     explains (the kubelet's CrashLoopBackOff next to pod.crashloop,
//     FailedScheduling next to pod.pending event=FailedScheduling), and
//     the same event on every pod of the workload, which folds to one
//     line with pods=N; the routine SuccessfulCreate/SuccessfulDelete
//     summary of the target's own ReplicaSets;
//   - radius: the target's own ReplicaSets (the delta section's
//     rollout.revision lines), and the objects the delta or edges
//     section already names (the Service whose endpoints are unready,
//     and that Service's EndpointSlices);
//   - spec: two conditions with one reason and message (one line,
//     condition= joining them), the Deployment controller's stock
//     "does not have minimum availability" message, the projected
//     ServiceAccount token volume every pod carries, and the base64
//     blob of an inline script (unreadable, and truncated anyway), in
//     command=, args= and the complete spec= alike.
//
// The facts each cut line carried stay in the bundle: nothing here
// drops the only line saying something. Measured against the core
// set's answers, the one place that failed was a Job's failure
// conditions, whose since= was the only timestamp of the failure once
// the DeadlineExceeded event went — so conditions fold, never drop.

import (
	"regexp"
	"strconv"
	"strings"

	discoveryv1 "k8s.io/api/discovery/v1"

	"github.com/go-steer/k8s-lookout/pkg/emit"
	"github.com/go-steer/k8s-lookout/pkg/graph"
)

// --- spec ------------------------------------------------------------------

// stockConditionMessages are condition messages that only restate
// their reason; the reason stays on the line.
var stockConditionMessages = map[string]string{
	"MinimumReplicasUnavailable": "Deployment does not have minimum availability.",
}

// blobRun is a run of base64 alphabet long enough to be an encoded
// payload rather than a word or a path; blobOf requires all three
// character classes so a long hex digest or identifier is not one.
var blobRun = regexp.MustCompile(`[A-Za-z0-9+/=_-]{40,}`)

// blobKeep is how much of an elided blob stays: enough to recognize
// it as one (eNp is zlib, H4sI gzip).
const blobKeep = 12

func blobOf(s string) bool {
	var upper, lower, digit bool
	for _, r := range s {
		switch {
		case r >= 'A' && r <= 'Z':
			upper = true
		case r >= 'a' && r <= 'z':
			lower = true
		case r >= '0' && r <= '9':
			digit = true
		}
	}
	return upper && lower && digit
}

// elideBlobs cuts every encoded payload in a rendered command or args
// line to its first blobKeep characters and an ellipsis.
func elideBlobs(s string) string {
	out := blobRun.ReplaceAllStringFunc(s, func(run string) string {
		if !blobOf(run) {
			return run
		}
		return run[:blobKeep] + "…"
	})
	// A blob the renderer's maxArgv cut already ended in an ellipsis.
	return strings.ReplaceAll(out, "……", "…")
}

// isTokenVolume is the projected ServiceAccount token volume the
// admission controller adds to every pod (kube-api-access-<hash>),
// as rendered in volumes= (name:projected) or mounts=
// (name:/var/run/secrets/kubernetes.io/serviceaccount:ro).
func isTokenVolume(item string) bool {
	if !strings.HasPrefix(item, "kube-api-access-") {
		return false
	}
	_, rest, _ := strings.Cut(item, ":")
	return rest == "projected" || strings.HasPrefix(rest, "/var/run/secrets/kubernetes.io/serviceaccount")
}

// dropListItems removes the comma-separated items of a detail that
// drop matches, and the detail itself when nothing is left.
func dropListItems(details []emit.Field, key string, drop func(string) bool) []emit.Field {
	out := details[:0]
	for _, d := range details {
		if d.Key == key {
			var keep []string
			for _, item := range strings.Split(d.Value, ",") {
				if !drop(item) {
					keep = append(keep, item)
				}
			}
			if len(keep) == 0 {
				continue
			}
			d.Value = strings.Join(keep, ",")
		}
		out = append(out, d)
	}
	return out
}

// dietSpec trims the spec section: see the file comment. Conditions of
// one object with the same reason and message fold into one line,
// condition= joining them and since= the first one's (a Pod's
// Ready=False and ContainersReady=False, both ContainersNotReady; a
// Job's FailureTarget=True and Failed=True, both DeadlineExceeded).
// The condition lines stay even when a delta finding names the same
// reason: they carry the since= timestamp the delta line does not.
func dietSpec(fs []emit.Finding) []emit.Finding {
	type condKey struct {
		obj             objKey
		reason, message string
	}
	out := fs[:0]
	conds := map[condKey]int{} // index in out
	for _, f := range fs {
		switch f.Kind {
		case "spec.resource":
			f.Details = dropListItems(f.Details, "volumes", isTokenVolume)
			for i, d := range f.Details {
				if d.Key == "spec" {
					f.Details[i].Value = elideBlobs(d.Value)
				}
			}
		case "spec.container":
			f.Details = dropListItems(f.Details, "mounts", isTokenVolume)
			for i, d := range f.Details {
				if d.Key == "command" || d.Key == "args" {
					f.Details[i].Value = elideBlobs(d.Value)
				}
			}
		case "spec.config_data": // checks.KindConfigData
			for i, d := range f.Details {
				if d.Key == "data_value" {
					f.Details[i].Value = elideBlobs(d.Value)
				}
			}
		case "spec.condition":
			k := condKey{findingKey(f), f.Reason, f.Message}
			if i, ok := conds[k]; ok {
				setDetail(&out[i], "condition", detail(out[i], "condition")+","+detail(f, "condition"))
				continue
			}
			conds[k] = len(out)
			if stock, ok := stockConditionMessages[f.Reason]; ok && f.Message == stock {
				f.Message = ""
			}
		}
		out = append(out, f)
	}
	return out
}

// --- events ----------------------------------------------------------------

// dietEvents trims the events section: Warning events a delta finding
// already explains are dropped, the kubelet's "in pod <name>_<ns>(<uid>)"
// tail comes off a message whose line already names the pod, and lines
// repeating across the workload's pods fold into one carrying pods=N.
//
// The routine summary of one of the target's own ReplicaSets
// (SuccessfulCreate / SuccessfulDelete, nothing else) goes too: the
// Deployment's ScalingReplicaSet lines and the delta section's
// rollout.revision lines tell that story with the counts.
//
// The diet never empties the section: when every line would go, the
// explained warnings stay, so an events section that is absent still
// means the workload recorded no events, never that they were trimmed.
func dietEvents(fs []emit.Finding, deltaFs []emit.Finding, own map[objKey]bool) []emit.Finding {
	var kept, explained []emit.Finding
	for _, f := range fs {
		if f.KindOfObject == "Pod" {
			f.Message = strings.TrimSuffix(f.Message, podTail(f.Message, f.Namespace, f.Name))
		}
		if f.Kind == "event.warning" && explainedByDelta(f, deltaFs) {
			explained = append(explained, f)
			continue
		}
		if f.Kind == KindEventNormalSummary && f.KindOfObject == "ReplicaSet" && own[findingKey(f)] && onlyPodChurn(detail(f, "reasons")) {
			continue
		}
		kept = append(kept, f)
	}
	if len(kept) == 0 {
		kept = explained
	}
	return foldSiblingPods(kept)
}

// onlyPodChurn: a folded reason list holding nothing but a
// ReplicaSet's pod creations and deletions.
func onlyPodChurn(reasons string) bool {
	if reasons == "" {
		return false
	}
	for _, r := range strings.Split(reasons, ",") {
		if r != "SuccessfulCreate" && r != "SuccessfulDelete" {
			return false
		}
	}
	return true
}

// explainedByDelta: a delta finding on the same pod (or object) has the
// event's reason, names it as its event=, or carries its message.
func explainedByDelta(ev emit.Finding, deltaFs []emit.Finding) bool {
	for _, d := range deltaFs {
		if findingKey(d) != findingKey(ev) {
			continue
		}
		if (ev.Reason != "" && (d.Reason == ev.Reason || detail(d, "event") == ev.Reason)) || (d.Message != "" && d.Message == ev.Message) {
			return true
		}
	}
	return false
}

// podTail is the kubelet's " in pod <name>_<namespace>(<uid>)" suffix
// on msg, or "" when msg does not end with it.
func podTail(msg, namespace, name string) string {
	marker := " in pod " + name + "_" + namespace + "("
	i := strings.LastIndex(msg, marker)
	if i < 0 || !strings.HasSuffix(msg, ")") || strings.ContainsAny(msg[i+len(marker):len(msg)-1], " ()") {
		return ""
	}
	return msg[i:]
}

var (
	ipv4 = regexp.MustCompile(`\b\d{1,3}(\.\d{1,3}){3}\b`)
	uuid = regexp.MustCompile(`[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}`)
)

// siblingKey is what two pods' event lines must share to fold: the
// line's kind, reason (or folded reasons), source, and message with
// the pod's own name, IPs and UIDs taken out.
func siblingKey(f emit.Finding) string {
	msg := strings.ReplaceAll(f.Message, f.Name, "<pod>")
	msg = ipv4.ReplaceAllString(msg, "<ip>")
	msg = uuid.ReplaceAllString(msg, "<uid>")
	return strings.Join([]string{f.Kind, f.Namespace, f.Reason, detail(f, "reasons"), detail(f, "source"), msg}, "\x00")
}

// foldSiblingPods merges Pod event lines that say the same thing about
// different pods into the first of them: counts summed, the widest
// first/last seen, the name and message of the pod seen last, and
// pods=N. Lines about other kinds pass through.
func foldSiblingPods(fs []emit.Finding) []emit.Finding {
	type group struct {
		at    int // index in out
		pods  int
		count int64
		last  string
	}
	groups := map[string]*group{}
	var out []emit.Finding
	for _, f := range fs {
		if f.KindOfObject != "Pod" {
			out = append(out, f)
			continue
		}
		k := siblingKey(f)
		g, ok := groups[k]
		if !ok {
			groups[k] = &group{at: len(out), pods: 1, count: eventCount(f), last: detail(f, "last_seen")}
			out = append(out, f)
			continue
		}
		g.pods++
		g.count += eventCount(f)
		m := &out[g.at]
		if first := detail(f, "first_seen"); first != "" && first < detail(*m, "first_seen") {
			setDetail(m, "first_seen", first)
		}
		if ls := detail(f, "last_seen"); ls >= g.last {
			g.last = ls
			m.Name, m.Message = f.Name, f.Message
		}
	}
	for _, g := range groups {
		if g.pods < 2 {
			continue
		}
		m := &out[g.at]
		setDetail(m, "last_seen", g.last)
		setDetail(m, "count", strconv.FormatInt(g.count, 10))
		m.Details = removeDetail(m.Details, "variants")
		m.Details = insertAfter(m.Details, "count", emit.Field{Key: "pods", Value: strconv.Itoa(g.pods)})
	}
	return out
}

func eventCount(f emit.Finding) int64 {
	if n, err := strconv.ParseInt(detail(f, "count"), 10, 64); err == nil {
		return n
	}
	return 1
}

// setDetail sets key's value, adding the field at the front when the
// finding lacks it (count is the only one that can be missing).
func setDetail(f *emit.Finding, key, value string) {
	for i := range f.Details {
		if f.Details[i].Key == key {
			f.Details[i].Value = value
			return
		}
	}
	f.Details = append([]emit.Field{{Key: key, Value: value}}, f.Details...)
}

func removeDetail(details []emit.Field, key string) []emit.Field {
	out := details[:0]
	for _, d := range details {
		if d.Key != key {
			out = append(out, d)
		}
	}
	return out
}

func insertAfter(details []emit.Field, after string, f emit.Field) []emit.Field {
	for i, d := range details {
		if d.Key == after {
			out := append([]emit.Field{}, details[:i+1]...)
			out = append(out, f)
			return append(out, details[i+1:]...)
		}
	}
	return append(details, f)
}

// --- radius ----------------------------------------------------------------

// ownedObjects is the target's ownership subtree below it (a
// Deployment's ReplicaSets and their pods): the target itself, not its
// neighborhood. The delta section judges them and lists the
// ReplicaSets as rollout.revision lines.
func ownedObjects(snap *graph.Snapshot, root graph.NodeID) map[objKey]bool {
	own := map[objKey]bool{}
	if snap == nil || root == graph.NoNode {
		return own
	}
	queue := []graph.NodeID{root}
	visited := map[graph.NodeID]bool{root: true}
	for len(queue) > 0 {
		cur := queue[0]
		queue = queue[1:]
		for _, e := range snap.Out(cur) {
			if e.Kind != graph.EdgeOwns || visited[e.To] {
				continue
			}
			visited[e.To] = true
			if ref, ok := snap.Resolve(e.To); ok {
				own[objKey{ref.Kind.String(), ref.Namespace, ref.Name}] = true
			}
			queue = append(queue, e.To)
		}
	}
	return own
}

// dietRadius drops the radius.neighbor lines for the target's own
// objects and for the objects another section of this bundle already
// reports — reported holds the delta and edges findings' subjects, and
// an EndpointSlice counts as reported when its Service is. A
// radius.missing line always stays.
func dietRadius(fs []emit.Finding, own, reported map[objKey]bool, objects map[objKey]any) []emit.Finding {
	out := fs[:0]
	for _, f := range fs {
		k := findingKey(f)
		if f.Kind == KindRadiusNeighbor && (own[k] || reported[k] || sliceOfReported(objects[k], reported)) {
			continue
		}
		out = append(out, f)
	}
	return out
}

// sliceOfReported: obj is an EndpointSlice the radius would list (not
// healthy) of a Service another section reports. A healthy slice is
// left to the radius.healthy count.
func sliceOfReported(obj any, reported map[objKey]bool) bool {
	s, ok := obj.(*discoveryv1.EndpointSlice)
	if !ok || healthyObject(s) {
		return false
	}
	svc := s.Labels[discoveryv1.LabelServiceName]
	return svc != "" && reported[objKey{"Service", s.Namespace, svc}]
}
