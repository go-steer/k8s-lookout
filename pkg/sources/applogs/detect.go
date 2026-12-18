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

package applogs

import (
	"fmt"
	"sort"
	"strings"
	"time"

	"github.com/go-steer/k8s-lookout/pkg/emit"
	"github.com/go-steer/k8s-lookout/pkg/engine"
)

// bucket is one minute of a workload's sampled log lines, by kubelet
// timestamp. Probe-noise lines are not counted at all.
type bucket struct {
	lines, errors int
}

// template is one masked error-line shape seen in the evaluation
// window, for the message. Never a raw line.
type template struct {
	n    int
	last time.Time
}

// maxTemplates bounds the per-workload template memory.
const maxTemplates = 32

// workload is the per-workload detector state.
type workload struct {
	ref     workloadRef
	buckets map[int64]*bucket // minute (unix seconds, truncated) → counts
	tpls    map[string]*template

	// lastRead is when the workload's logs were last read: evidence
	// that its buckets up to then are complete enough to judge.
	lastRead time.Time
	// lastTried is when a read was last planned, failed or not: the
	// rotation order, so a workload whose reads keep failing cannot
	// hold the front of the queue.
	lastTried time.Time
	// firstSeen is when the workload first had a readable pod.
	firstSeen time.Time
	// nextPod rotates reads across the workload's replicas.
	nextPod int
	// lastEligible is the last cycle the workload had a readable pod;
	// state older than StateTTL is dropped.
	lastEligible time.Time
	// present is whether any of the workload's pods, eligible or not,
	// was in the cache at the last cycle; false means it was deleted or
	// scaled to zero.
	present bool

	// fired latches after a signal; it clears after ClearAfter with
	// no elevated minute (the §7.4 clearance).
	fired bool
	// firedBase is the baseline share when the signal fired. While
	// fired, minutes are judged against it: a long surge fills the
	// baseline and would otherwise raise the bar until the surge
	// stops looking elevated and "recovers" while still running.
	firedBase    float64
	lastElevated time.Time
	// recoveredSince is when a fired surge was judged over: the
	// clearance observer's StableSince.
	recoveredSince time.Time
}

func newWorkload(ref workloadRef) *workload {
	return &workload{ref: ref, buckets: map[int64]*bucket{}, tpls: map[string]*template{}}
}

// minuteOf is the bucket key of a timestamp.
func minuteOf(t time.Time) int64 { return t.Truncate(time.Minute).Unix() }

// observe counts one non-probe line. Lines older than the retention
// are dropped (a first read backfills at most that far anyway).
func (w *workload) observe(ts time.Time, isErr bool, tpl string, retain time.Time) {
	if ts.Before(retain) {
		return
	}
	k := minuteOf(ts)
	b := w.buckets[k]
	if b == nil {
		b = &bucket{}
		w.buckets[k] = b
	}
	b.lines++
	if !isErr {
		return
	}
	b.errors++
	if tpl == "" {
		return
	}
	t := w.tpls[tpl]
	if t == nil {
		if len(w.tpls) >= maxTemplates {
			w.evictTemplate()
		}
		t = &template{}
		w.tpls[tpl] = t
	}
	t.n++
	if ts.After(t.last) {
		t.last = ts
	}
}

// evictTemplate drops the least-seen template (oldest on a tie).
func (w *workload) evictTemplate() {
	var victim string
	for k, t := range w.tpls {
		if v := w.tpls[victim]; victim == "" || t.n < v.n || (t.n == v.n && t.last.Before(v.last)) {
			victim = k
		}
	}
	delete(w.tpls, victim)
}

// prune drops buckets older than retain and templates not seen since
// windowStart.
func (w *workload) prune(retain, windowStart time.Time) {
	cut := minuteOf(retain)
	for k := range w.buckets {
		if k < cut {
			delete(w.buckets, k)
		}
	}
	for k, t := range w.tpls {
		if t.last.Before(windowStart) {
			delete(w.tpls, k)
		}
	}
}

// verdict is one evaluation of a workload's buckets.
type verdict struct {
	armed                   bool
	baseShare               float64
	baseLines, baseMinutes  int
	winLines, winErrors     int
	elevated                []int64 // elevated minutes in the window, ascending
	elevLines, elevErrors   int
	firstElevated, lastElev time.Time
	chronic, surge, elevNow bool
}

// evaluate judges the workload at now. The evaluation window is the
// last Config.Window of minutes (the current, partial minute
// included); the baseline is the Config.Baseline before it. A baseline
// minute that is itself elevated is left out of the baseline, so a
// surge that ages out of the window cannot become the new normal.
// "Elevated" there is judged against the median per-minute share, which
// a surge filling fewer than half the baseline minutes cannot move; a
// fired workload is judged against its baseline at firing (firedBase).
func (s *Source) evaluate(w *workload, now time.Time) verdict {
	cfg := s.cfg
	winStart := minuteOf(now) - int64((cfg.Window-time.Minute)/time.Second)
	baseStart := winStart - int64(cfg.Baseline/time.Second)

	var v verdict
	share := func(b *bucket) float64 { return float64(b.errors) / float64(b.lines) }
	// Two passes over the baseline: the median per-minute share, then
	// the pooled share without the minutes elevated against it.
	var shares []float64
	for k, b := range w.buckets {
		if k >= baseStart && k < winStart && b.lines > 0 {
			shares = append(shares, share(b))
		}
	}
	ref := 0.0
	if n := len(shares); n > 0 {
		sort.Float64s(shares)
		ref = shares[n/2]
		if n%2 == 0 {
			ref = (shares[n/2-1] + shares[n/2]) / 2
		}
	}
	elevatedAgainst := func(b *bucket, base float64) bool {
		return b.lines > 0 && b.errors >= cfg.ElevatedMinErrors &&
			share(b) >= max(base+cfg.ElevatedLift, cfg.ElevatedFactor*base)
	}
	var baseErrors int
	for k, b := range w.buckets {
		if k >= baseStart && k < winStart && b.lines > 0 && !elevatedAgainst(b, ref) {
			v.baseLines += b.lines
			baseErrors += b.errors
			v.baseMinutes++
		}
	}
	if v.baseLines > 0 {
		v.baseShare = float64(baseErrors) / float64(v.baseLines)
	}
	if w.fired {
		v.baseShare = w.firedBase
	}
	v.chronic = v.baseLines > 0 && v.baseShare >= cfg.ChronicShare
	v.armed = !v.chronic &&
		time.Duration(v.baseMinutes)*time.Minute >= cfg.MinBaseline &&
		v.baseLines >= cfg.MinBaselineLines

	for k, b := range w.buckets {
		if k < winStart {
			continue
		}
		v.winLines += b.lines
		v.winErrors += b.errors
		if elevatedAgainst(b, v.baseShare) {
			v.elevated = append(v.elevated, k)
			v.elevLines += b.lines
			v.elevErrors += b.errors
		}
	}
	sort.Slice(v.elevated, func(i, j int) bool { return v.elevated[i] < v.elevated[j] })
	if n := len(v.elevated); n > 0 {
		v.firstElevated = time.Unix(v.elevated[0], 0).UTC()
		v.lastElev = time.Unix(v.elevated[n-1], 0).UTC()
		v.elevNow = true
		// "Spanning MinSpan" counts the last elevated minute itself:
		// minutes 0, 2 and 3 span four minutes.
		span := v.lastElev.Sub(v.firstElevated) + time.Minute
		v.surge = v.armed && n >= cfg.MinElevated && span >= cfg.MinSpan && v.winErrors >= cfg.MinWindowErrors
	}
	return v
}

// judge applies the latch to a verdict: it returns the signal to emit
// when a surge starts, and clears a fired workload after ClearAfter
// with no elevated minute, once its logs have been read past that
// point.
func (s *Source) judge(w *workload, v verdict, now time.Time) *engine.Signal {
	if w.fired {
		if v.elevNow && v.lastElev.After(w.lastElevated) {
			w.lastElevated = v.lastElev
		}
		quietFrom := w.lastElevated.Add(time.Minute)
		if !w.lastRead.Before(quietFrom.Add(s.cfg.ClearAfter)) {
			w.fired = false
			w.recoveredSince = quietFrom
		}
		return nil
	}
	if !v.surge {
		return nil
	}
	w.fired = true
	w.firedBase = v.baseShare
	w.lastElevated = v.lastElev
	w.recoveredSince = time.Time{}
	sig := s.signal(w, v, now)
	return &sig
}

// maxTemplateBytes and maxMessageBytes bound the free text a signal
// carries (§7.8: logs are attacker-controlled; only masked, quoted,
// capped templates ever leave the source).
const (
	maxTemplateBytes = 160
	maxQuoted        = 3
	maxMessageBytes  = 2048
)

func (s *Source) signal(w *workload, v verdict, now time.Time) engine.Signal {
	elevShare := 0.0
	if v.elevLines > 0 {
		elevShare = float64(v.elevErrors) / float64(v.elevLines)
	}
	// Headline first: demoted to warning, the watchboard digest keeps
	// 512 B of message.
	msg := fmt.Sprintf("error share %s→%s in %d of the last %d minutes (%d errors in %d lines; baseline from %d lines over %dm)",
		pct(v.baseShare), pct(elevShare), len(v.elevated), int(s.cfg.Window/time.Minute),
		v.winErrors, v.winLines, v.baseLines, v.baseMinutes)
	if quoted := w.topTemplates(maxQuoted); len(quoted) > 0 {
		msg += "; errors: " + strings.Join(quoted, "; ")
	}
	msg = emit.MaskString(msg)
	if len(msg) > maxMessageBytes {
		msg = truncateUTF8(msg, maxMessageBytes)
	}
	return engine.Signal{
		Kind:     KindErrorSurge,
		Source:   engine.SourceSentinel,
		Severity: engine.SeverityCritical,
		TriageEvent: engine.TriageEvent{
			Key:          engine.EventKey{UID: w.ref.uid, Reason: ReasonErrorRateJump},
			Namespace:    w.ref.namespace,
			KindOfObject: w.ref.kind,
			Name:         w.ref.name,
			Message:      msg,
			FirstSeen:    v.firstElevated,
			LastSeen:     now,
			Count:        v.winErrors,
			Type:         "Warning",
		},
	}
}

// topTemplates renders the most frequent masked error shapes as quoted
// data: `"<template>" ×N`, with the template's own double quotes as
// single quotes.
func (w *workload) topTemplates(n int) []string {
	type kv struct {
		tpl string
		n   int
	}
	all := make([]kv, 0, len(w.tpls))
	for k, t := range w.tpls {
		all = append(all, kv{k, t.n})
	}
	sort.Slice(all, func(i, j int) bool {
		if all[i].n != all[j].n {
			return all[i].n > all[j].n
		}
		return all[i].tpl < all[j].tpl
	})
	var out []string
	for i := 0; i < len(all) && i < n; i++ {
		// Double quotes inside become single ones first, so a JSON
		// line reads as itself instead of a wall of \" escapes.
		out = append(out, fmt.Sprintf("%q ×%d", strings.ReplaceAll(all[i].tpl, `"`, `'`), all[i].n))
	}
	return out
}

func pct(f float64) string {
	switch {
	case f == 0:
		return "0%"
	case f < 0.01:
		return fmt.Sprintf("%.1f%%", f*100)
	}
	return fmt.Sprintf("%.0f%%", f*100)
}

func truncateUTF8(s string, n int) string {
	if len(s) <= n {
		return s
	}
	cut := n - len("…")
	for cut > 0 && s[cut]&0xC0 == 0x80 {
		cut--
	}
	return s[:cut] + "…"
}
