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

package logs

// Exported seams for the §5 composition commands: `bundle` distills
// the target workload's logs through the same engine `triage logs`
// runs, over pods the caller already resolved.

import (
	"context"
	"regexp"
	"strings"
	"time"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/client-go/kubernetes"

	"github.com/go-steer/k8s-lookout/pkg/emit"
)

// Target is one (pod, container) log stream to distill.
type Target struct {
	Namespace, Pod, Container string
}

// PodTargets expands one pod into its container streams, in spec
// order (init, regular, ephemeral) — the same expansion `triage
// logs` applies.
func PodTargets(pod *corev1.Pod) []Target {
	var out []Target
	for _, c := range podContainers(pod, "") {
		out = append(out, Target{Namespace: pod.Namespace, Pod: pod.Name, Container: c})
	}
	return out
}

// ClientGetter returns the production PodLogGetter backed by the
// clientset's GetLogs subresource.
func ClientGetter(cs kubernetes.Interface) PodLogGetter {
	return clientLogGetter{cs: cs}
}

// DistillOptions tune one Distill run. Zero fields mean the `triage
// logs` flag defaults (Since 1h, Tail 5000, MaxTemplates 40; probe
// lines stripped).
type DistillOptions struct {
	Since        time.Duration
	Previous     bool
	Tail         int
	MaxTemplates int
	KeepProbes   bool
}

// Distill fetches and Drain-clusters the targets' logs, returning
// the distilled findings (log.template / log.stacktrace /
// log.overflow / log.probe_noise, fetch failures as log.fetch_error
// findings) plus the number of raw lines processed. Unlike `triage
// logs` it never aborts on all-streams-failed: a composition caller
// wants its other sections regardless, and the fetch_error findings
// carry the story.
func Distill(ctx context.Context, getter PodLogGetter, targets []Target, opts DistillOptions) (int, []emit.Finding, error) {
	if opts.Since <= 0 {
		opts.Since = defaultSince
	}
	if opts.Tail == 0 {
		opts.Tail = 5000
	}
	if opts.MaxTemplates <= 0 {
		opts.MaxTemplates = 40
	}
	eng := newEngine(!opts.KeepProbes)
	var failures []fetchFailure
	for _, t := range targets {
		if err := ctx.Err(); err != nil {
			return 0, nil, err
		}
		tt := target{namespace: t.Namespace, pod: t.Pod, container: t.Container}
		if err := fetchOne(ctx, getter, eng, tt, opts.Since, opts.Previous, opts.Tail); err != nil {
			failures = append(failures, fetchFailure{target: tt, err: err})
		}
	}
	return eng.lines, collectFindings(eng, failures, opts.MaxTemplates), nil
}

// LineInfo is one log line classified for a streaming consumer: the
// app-logs watch source counts lines and error lines per minute
// without clustering them.
type LineInfo struct {
	// Time is the kubelet timestamp; zero when the line had none.
	Time time.Time
	// Text is the line with the kubelet timestamp stripped.
	Text string
	// Probe marks a health-probe access line: noise, not traffic.
	Probe bool
	// Error marks a guessed ERROR or FATAL level, or an API
	// authorization denial (the same test `triage logs` uses to call
	// a template error-ish, minus stack traces, which span lines).
	Error bool
}

// ClassifyLine classifies one raw line fetched with timestamps=true.
// It applies the same timestamp split, probe-noise patterns, level
// guess and authz-denial parse as `triage logs`, without Drain.
func ClassifyLine(raw string) LineInfo {
	ts, text := splitTimestamp(raw)
	li := LineInfo{Time: ts, Text: text}
	switch {
	case isProbeNoise(text):
		li.Probe = true
	case guessLevel(text) >= levelError:
		li.Error = true
	default:
		_, li.Error = parseAuthz(text, "")
	}
	return li
}

// MaskTemplate masks a line's variable tokens (numbers, ids, IPs,
// timestamps, durations, sizes) the way a Drain template does and cuts
// it to at most max bytes on a rune boundary. The result is a line
// shape, never the raw line. Callers still pass it through
// emit.MaskString before it leaves the process.
func MaskTemplate(text string, max int) string {
	t := strings.Join(tokenizeMask(text), " ")
	// The tokenizer masks whole whitespace tokens. A JSON line packs
	// values into one token ("…after 3012ms","request_id":"4f9c…"),
	// so variable-shaped substrings are masked in place as well.
	t = reInlineVar.ReplaceAllStringFunc(t, func(m string) string {
		if strings.ContainsAny(m, "0123456789") {
			return wildcard
		}
		return m
	})
	return truncate(t, max)
}

// reInlineVar matches variable-shaped substrings inside a token: UUIDs,
// IPs (with a port), hex ids of 8+ characters, prefixed ids (letters
// then 3+ digits: u067311, ord12345 — a path segment like /v1/ keeps
// its one digit), and numbers with an optional duration or size unit.
// Matches without a digit are kept.
var reInlineVar = regexp.MustCompile(`\b(?:[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}|\d{1,3}(?:\.\d{1,3}){3}(?::\d+)?|[0-9a-fA-F]{8,}|[A-Za-z]+\d{3,}[A-Za-z0-9]*|\d+(?:[.,]\d+)*(?:ns|us|µs|ms|s|m|h|[kmgtKMGT]i?[bB])?)\b`)
