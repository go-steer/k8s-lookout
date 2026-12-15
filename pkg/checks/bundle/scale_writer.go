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

// Who else sets the replica count. A HorizontalPodAutoscaler owns
// spec.replicas of the workload it targets, and anything else that
// writes the field fights it: a GitOps sync applying a manifest that
// still carries replicas:, a CronJob, a person's kubectl scale. Each
// write overrides the autoscaler, which then scales back, so the
// workload saw-tooths and every scale-down kills pods (and their
// connections) with no crash anywhere. The events say "Scaled down
// replica set … from 6 to 2", which reads like the autoscaler's own
// work; in the held-out case that sent every lookout agent after the
// HPA's configuration instead of the sync job.
//
// Two pieces of evidence, both deterministic:
//
//   - The events. The autoscaler announces each of its decisions as a
//     SuccessfulRescale "New size: N" event on itself. A scale-down of
//     the Deployment's current ReplicaSet to a size the autoscaler
//     never announced was somebody else's write. (The current
//     ReplicaSet only, so a rollout scaling an old one down is not
//     counted.)
//   - managedFields. Each writer of the object has an entry with its
//     manager string and the time of its last write. The entry that
//     wrote at the moment of the last foreign scale-down names the
//     writer, even after the autoscaler has taken the field back; the
//     current owner of spec.replicas says who wrote it last.
//
// Manager strings are tool names (manifest-sync, kubectl,
// argocd-controller), never people.

import (
	"context"
	"encoding/json"
	"fmt"
	"regexp"
	"slices"
	"sort"
	"strconv"
	"strings"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	autoscalingv2 "k8s.io/api/autoscaling/v2"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes"

	"github.com/go-steer/k8s-lookout/pkg/emit"
)

// KindScaleForeignWriter is the delta-section finding this file emits.
const KindScaleForeignWriter = "scale.foreign_writer"

// skippedHPAs is the head's skipped= name for a refused autoscaler List.
const skippedHPAs = "horizontalpodautoscalers"

// writerSlack is how far a managedFields entry's time may sit from the
// last foreign scale-down's event and still be taken as its writer.
// The Deployment controller records the scale within a second of the
// write; the margin covers event aggregation.
const writerSlack = 30 * time.Second

var (
	// "Scaled down replica set web-6d5f8c from 6 to 2" (1.26+) or
	// "Scaled down replica set web-6d5f8c to 2" (before).
	scaledReplicaSet = regexp.MustCompile(`^Scaled (up|down) replica set (\S+) (?:from \d+ )?to (\d+)`)
	// combinedPrefix is what client-go's event aggregator puts before
	// the latest message when it folds similar events into one.
	combinedPrefix = "(combined from similar events): "
	// "New size: 6; reason: cpu resource utilization …"
	rescaledTo = regexp.MustCompile(`New size: (\d+)`)
)

// hpaManagers are the managedFields manager strings the autoscaler
// writes spec.replicas as, always through the scale subresource:
// kube-controller-manager upstream, vpa-recommender on GKE (whose
// autoscaling controller runs outside kube-controller-manager).
var hpaManagers = []string{"kube-controller-manager", "vpa-recommender", "horizontal-pod-autoscaler"}

func hpaWrite(e metav1.ManagedFieldsEntry) bool {
	return e.Subresource == "scale" && slices.Contains(hpaManagers, e.Manager)
}

// isScaleEvent says whether the bundle's event List should keep ev for
// scaleWriterFindings: the workload's ReplicaSet scaling and any
// autoscaler's rescales in the namespace (which autoscaler targets the
// workload is only known after the autoscaler List).
func isScaleEvent(ev *corev1.Event, wl emit.WorkloadRef) bool {
	io := ev.InvolvedObject
	switch {
	case io.Kind == "HorizontalPodAutoscaler":
		return ev.Reason == "SuccessfulRescale"
	case io.Kind == wl.Kind && io.Name == wl.Name:
		return ev.Reason == "ScalingReplicaSet"
	}
	return false
}

// bundleAutoscalers lists the namespace's autoscalers, only for a
// target an autoscaler can scale.
func bundleAutoscalers(ctx context.Context, client kubernetes.Interface, wl emit.WorkloadRef) ([]autoscalingv2.HorizontalPodAutoscaler, error) {
	if wl.Kind != "Deployment" && wl.Kind != "StatefulSet" {
		return nil, nil
	}
	list, err := client.AutoscalingV2().HorizontalPodAutoscalers(wl.Namespace).List(ctx, metav1.ListOptions{})
	if err != nil {
		return nil, fmt.Errorf("listing horizontalpodautoscalers: %w", err)
	}
	return list.Items, nil
}

// foreignScale is one size the current ReplicaSet was scaled down to
// that no autoscaler rescale announced, summed over its events.
type foreignScale struct {
	to          int
	count       int32
	first, last time.Time
	// combined: an event the aggregator combined contributed; its count
	// and first time span other messages, so it counts once, at its
	// last time, and the count is a lower bound.
	combined bool
}

// scaleWriterFindings is the scale.foreign_writer finding for the
// target, or nothing. obj is the target object from the List pass,
// currentRS the Deployment's newest ReplicaSet ("" for a StatefulSet),
// events the ones isScaleEvent kept.
func scaleWriterFindings(wl emit.WorkloadRef, obj any, currentRS string, hpas []autoscalingv2.HorizontalPodAutoscaler, events []corev1.Event, since time.Duration, now time.Time) []emit.Finding {
	var managed []metav1.ManagedFieldsEntry
	switch o := obj.(type) {
	case *appsv1.Deployment:
		managed = o.ManagedFields
	case *appsv1.StatefulSet:
		managed = o.ManagedFields
	default:
		return nil
	}
	var hpa *autoscalingv2.HorizontalPodAutoscaler
	for i := range hpas {
		ref := hpas[i].Spec.ScaleTargetRef
		if ref.Kind == wl.Kind && ref.Name == wl.Name {
			hpa = &hpas[i]
			break
		}
	}
	if hpa == nil {
		return nil
	}
	var cutoff time.Time
	if since > 0 {
		cutoff = now.Add(-since)
	}

	foreign := foreignScales(hpa.Name, currentRS, events, cutoff)
	regrowth := hpaRegrowth(hpa.Name, events, cutoff)

	var lastForeign time.Time
	for _, f := range foreign {
		if f.last.After(lastForeign) {
			lastForeign = f.last
		}
	}
	var owners, writer []string
	var ownerApplies bool
	type recent struct {
		label string
		at    time.Time
	}
	var writers []recent
	var best time.Duration = -1
	for _, e := range managed {
		if hpaWrite(e) || e.Subresource == "status" {
			continue
		}
		if ownsSpecReplicas(e) {
			owners = append(owners, managerLabel(e))
			ownerApplies = ownerApplies || e.Operation == metav1.ManagedFieldsOperationApply
		}
		if e.Time == nil {
			continue
		}
		if cutoff.IsZero() || !e.Time.Time.Before(cutoff) {
			writers = append(writers, recent{managerLabel(e), e.Time.Time})
		}
		if !lastForeign.IsZero() {
			d := e.Time.Sub(lastForeign)
			if d < 0 {
				d = -d
			}
			if d <= writerSlack && (best < 0 || d < best) {
				best, writer = d, []string{managerLabel(e)}
			}
		}
	}
	sort.Strings(owners)
	sort.SliceStable(writers, func(i, j int) bool { return writers[i].at.After(writers[j].at) })
	var recentWriters []string
	for i, w := range writers {
		if i == maxRecentWriters {
			recentWriters = append(recentWriters, fmt.Sprintf("+%d more", len(writers)-i))
			break
		}
		recentWriters = append(recentWriters, w.label)
	}

	fight := len(foreign) > 0 || regrowth != ""
	severity := emit.SeverityWarning
	switch {
	case fight:
	case len(owners) > 0 && ownerApplies:
		// No fight in the window yet, but a declarative writer owns the
		// field: its next apply resets the replica count.
		severity = emit.SeverityInfo
	default:
		return nil
	}

	hpaRef := "HorizontalPodAutoscaler/" + hpa.Name
	details := []emit.Field{
		{Key: "hpa", Value: hpaRef},
		{Key: "hpa_desired", Value: strconv.Itoa(int(hpa.Status.DesiredReplicas))},
	}
	var msg strings.Builder
	switch {
	case len(foreign) > 0:
		var parts, sizes []string
		for _, f := range foreign {
			n := fmt.Sprintf("x%d", f.count)
			if f.combined {
				n += "+"
			}
			if f.first.Equal(f.last) {
				parts = append(parts, fmt.Sprintf("to %d %s at %s", f.to, n, rfc(f.last)))
			} else {
				parts = append(parts, fmt.Sprintf("to %d %s between %s and %s", f.to, n, rfc(f.first), rfc(f.last)))
			}
			sizes = append(sizes, strconv.Itoa(f.to))
		}
		details = append(details, emit.Field{Key: "foreign_scales", Value: strings.Join(parts, "; ")})
		fmt.Fprintf(&msg, "something besides %s sets spec.replicas: the current ReplicaSet was scaled down to %s, a size the autoscaler never announced (no SuccessfulRescale event chose it)",
			hpaRef, strings.Join(sizes, ", "))
		if len(writer) > 0 {
			fmt.Fprintf(&msg, "; managedFields: %s wrote this %s at that moment", writer[0], wl.Kind)
		}
	case regrowth != "":
		fmt.Fprintf(&msg, "something besides %s lowers spec.replicas: the autoscaler had to scale this %s up again (%s) and announced no scale-down in between",
			hpaRef, wl.Kind, regrowth)
	default:
		fmt.Fprintf(&msg, "%s targets this %s, but spec.replicas is owned by %s, a declarative writer: its next apply resets the replica count and the autoscaler scales back",
			hpaRef, wl.Kind, strings.Join(owners, ", "))
	}
	if regrowth != "" {
		details = append(details, emit.Field{Key: "hpa_scale_ups", Value: regrowth})
	}
	if len(writer) > 0 {
		details = append(details, emit.Field{Key: "writer", Value: writer[0]})
	}
	if len(owners) > 0 {
		details = append(details, emit.Field{Key: "replicas_owner", Value: strings.Join(owners, ", ")})
		if fight {
			fmt.Fprintf(&msg, "; spec.replicas is now owned by %s", strings.Join(owners, ", "))
		}
	}
	if fight && len(writer) == 0 && len(recentWriters) > 0 {
		// No write lines up with a visible scale-down: name who wrote the
		// object at all in the window, for the agent to match.
		details = append(details, emit.Field{Key: "recent_writers", Value: strings.Join(recentWriters, ", ")})
		fmt.Fprintf(&msg, "; managedFields: besides the autoscaler, %s wrote this %s within the window (newest first)", strings.Join(recentWriters, ", "), wl.Kind)
	}
	msg.WriteString(". Each such write overrides the autoscaler, and each scale-down deletes pods: remove replicas from what that writer applies, or stop it scaling this workload.")
	return []emit.Finding{{
		Kind:         KindScaleForeignWriter,
		Severity:     severity,
		Namespace:    wl.Namespace,
		KindOfObject: wl.Kind,
		Name:         wl.Name,
		Message:      msg.String(),
		Details:      details,
	}}
}

// maxRecentWriters caps recent_writers.
const maxRecentWriters = 3

func rfc(t time.Time) string { return t.UTC().Format(time.RFC3339) }

// rescale is one autoscaler SuccessfulRescale event: a size, how often
// it was announced, and when.
type rescale struct {
	size        int
	up          bool
	count       int32
	first, last time.Time
}

// hpaRegrowth is the evidence that survives event aggregation. The
// Deployment controller's ScalingReplicaSet events are the first to be
// combined in a busy namespace (one rollout is enough), and a combined
// event keeps only its latest message, so a foreign scale-down can
// vanish from them. The autoscaler's own announcements stay apart,
// one event per size. When it announced only scale-ups in the window,
// yet scaled up to a size it had already reached (to 6 twice, or to 4
// after 6), the count fell in between, and the autoscaler did not
// lower it. Returns the scale-ups as "to 3 at T, to 4 at T, to 6 x2
// between T and T", ordered by their last announcement, or "" when
// there is no such evidence.
func hpaRegrowth(hpa string, events []corev1.Event, cutoff time.Time) string {
	var ups []rescale
	for i := range events {
		ev := &events[i]
		if ev.InvolvedObject.Kind != "HorizontalPodAutoscaler" || ev.InvolvedObject.Name != hpa {
			continue
		}
		m := rescaledTo.FindStringSubmatch(ev.Message)
		if m == nil {
			continue
		}
		first, last := bundleEventBounds(ev)
		if !cutoff.IsZero() && last.Before(cutoff) {
			continue
		}
		if rescaleDown(ev.Message) {
			// The autoscaler lowers the count itself: a regrowth proves
			// nothing about anyone else.
			return ""
		}
		n, _ := strconv.Atoi(m[1])
		ups = append(ups, rescale{size: n, up: true, count: max(ev.Count, 1), first: first, last: last})
	}
	regrown := false
	for _, a := range ups {
		for _, b := range ups {
			same := a.size == b.size && a.first.Equal(b.first)
			if same && a.count >= 2 && a.last.After(a.first) {
				regrown = true
			}
			if !same && b.size <= a.size && b.last.After(a.first) && !b.first.Before(a.first) {
				regrown = true
			}
		}
	}
	if !regrown {
		return ""
	}
	sort.Slice(ups, func(i, j int) bool { return ups[i].last.Before(ups[j].last) })
	parts := make([]string, 0, len(ups))
	for _, u := range ups {
		if u.count > 1 && !u.first.Equal(u.last) {
			parts = append(parts, fmt.Sprintf("to %d x%d between %s and %s", u.size, u.count, rfc(u.first), rfc(u.last)))
		} else {
			parts = append(parts, fmt.Sprintf("to %d at %s", u.size, rfc(u.last)))
		}
	}
	return strings.Join(parts, ", ")
}

// rescaleDown reads the reason the autoscaler gives after "New size:
// N; reason: ": scale-downs are "All metrics below target", "<metric>
// below target" and "Current number of replicas above Spec.MaxReplicas".
func rescaleDown(msg string) bool {
	return strings.Contains(msg, "below target") || strings.Contains(msg, "above Spec.MaxReplicas")
}

// foreignScales sums the current ReplicaSet's scale-downs, within the
// --since window, to sizes the autoscaler named hpa never announced.
// Events aggregate repeats into one object with a count, so the unit
// is a size, not a single scale-down.
func foreignScales(hpa, currentRS string, events []corev1.Event, cutoff time.Time) []foreignScale {
	if currentRS == "" {
		return nil
	}
	announced := map[int]bool{}
	for i := range events {
		ev := &events[i]
		if ev.InvolvedObject.Kind != "HorizontalPodAutoscaler" || ev.InvolvedObject.Name != hpa {
			continue
		}
		if m := rescaledTo.FindStringSubmatch(ev.Message); m != nil {
			n, _ := strconv.Atoi(m[1])
			announced[n] = true
		}
	}
	bySize := map[int]*foreignScale{}
	for i := range events {
		ev := &events[i]
		if ev.Reason != "ScalingReplicaSet" {
			continue
		}
		// The event aggregator rewrites a burst of similar events as one
		// "(combined from similar events): <latest message>".
		combined := strings.HasPrefix(ev.Message, combinedPrefix)
		m := scaledReplicaSet.FindStringSubmatch(strings.TrimPrefix(ev.Message, combinedPrefix))
		if m == nil || m[1] != "down" || m[2] != currentRS {
			continue
		}
		to, _ := strconv.Atoi(m[3])
		if announced[to] {
			continue
		}
		first, last := bundleEventBounds(ev)
		if !cutoff.IsZero() && last.Before(cutoff) {
			continue
		}
		count := max(ev.Count, 1)
		if ev.Series != nil && ev.Series.Count > count {
			count = ev.Series.Count
		}
		if combined {
			count, first = 1, last
		}
		f := bySize[to]
		if f == nil {
			f = &foreignScale{to: to, first: first, last: last}
			bySize[to] = f
		}
		f.combined = f.combined || combined
		f.count += count
		if first.Before(f.first) {
			f.first = first
		}
		if last.After(f.last) {
			f.last = last
		}
	}
	out := make([]foreignScale, 0, len(bySize))
	for _, f := range bySize {
		out = append(out, *f)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].to < out[j].to })
	return out
}

// ownsSpecReplicas says whether a managedFields entry claims
// spec.replicas.
func ownsSpecReplicas(e metav1.ManagedFieldsEntry) bool {
	if e.FieldsV1 == nil {
		return false
	}
	var fields struct {
		Spec map[string]json.RawMessage `json:"f:spec"`
	}
	if json.Unmarshal(e.FieldsV1.GetRawBytes(), &fields) != nil {
		return false
	}
	_, ok := fields.Spec["f:replicas"]
	return ok
}

// managerLabel renders an entry as manager (Operation[ subresource],
// time), the time omitted when the entry carries none.
func managerLabel(e metav1.ManagedFieldsEntry) string {
	op := string(e.Operation)
	if e.Subresource != "" {
		op += " " + e.Subresource
	}
	if e.Time != nil && !e.Time.IsZero() {
		return fmt.Sprintf("%s (%s, %s)", e.Manager, op, e.Time.UTC().Format(time.RFC3339))
	}
	return fmt.Sprintf("%s (%s)", e.Manager, op)
}

// currentReplicaSet is the name of the Deployment's newest ReplicaSet
// by revision, "" when it has none or the target is not a Deployment.
func currentReplicaSet(wl emit.WorkloadRef, objs []any) string {
	if wl.Kind != "Deployment" {
		return ""
	}
	best, name := -1, ""
	for _, o := range objs {
		rs, ok := o.(*appsv1.ReplicaSet)
		if !ok || rs.Namespace != wl.Namespace || !ownedBy(rs, wl.Name) {
			continue
		}
		n, err := strconv.Atoi(rs.Annotations[revisionAnnotation])
		if err == nil && n > best {
			best, name = n, rs.Name
		}
	}
	return name
}
