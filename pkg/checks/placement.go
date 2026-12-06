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

package checks

// Placement: the pod-spec fields that decide WHERE a pod may run
// (#898). A pod the scheduler cannot place reads, in its own message,
// "2 node(s) didn't match Pod's node affinity/selector" — which term,
// and what the nodes carry instead, is in the spec. So the spec
// renderer names each constraint compactly, only when it is set, and
// the same syntax is exported for `triage delta`, which evaluates the
// required terms against the Nodes (pkg/checks/delta/placement.go).
//
// The syntax is the Kubernetes label-selector string form —
// `key in (a,b)`, `key notin (a)`, `key` (Exists), `!key`
// (DoesNotExist), `key>5`, `key<5` — so a model that knows kubectl
// reads it without a glossary.

import (
	"encoding/json"
	"fmt"
	"sort"
	"strings"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/go-steer/k8s-lookout/pkg/emit"
)

// NodeRequirementString renders one node-selector requirement (a
// matchExpressions or matchFields entry) in label-selector syntax.
func NodeRequirementString(r corev1.NodeSelectorRequirement) string {
	vals := strings.Join(r.Values, ",")
	switch r.Operator {
	case corev1.NodeSelectorOpIn:
		return r.Key + " in (" + vals + ")"
	case corev1.NodeSelectorOpNotIn:
		return r.Key + " notin (" + vals + ")"
	case corev1.NodeSelectorOpExists:
		return r.Key
	case corev1.NodeSelectorOpDoesNotExist:
		return "!" + r.Key
	case corev1.NodeSelectorOpGt:
		return r.Key + ">" + vals
	case corev1.NodeSelectorOpLt:
		return r.Key + "<" + vals
	}
	return r.Key + " " + string(r.Operator) + " (" + vals + ")"
}

// NodeSelectorTermString renders one nodeSelectorTerm: its
// requirements, all of which must hold, comma-joined. A term with
// none matches no node, and says so.
func NodeSelectorTermString(t corev1.NodeSelectorTerm) string {
	parts := make([]string, 0, len(t.MatchExpressions)+len(t.MatchFields))
	for _, r := range t.MatchExpressions {
		parts = append(parts, NodeRequirementString(r))
	}
	for _, r := range t.MatchFields {
		parts = append(parts, NodeRequirementString(r))
	}
	if len(parts) == 0 {
		return "<empty term>"
	}
	return strings.Join(parts, ",")
}

// TolerationString renders one toleration: key=value:Effect for
// Equal, key:Effect for Exists, * for the match-everything Exists with
// no key; no :Effect when it matches every effect; (Ns) for
// tolerationSeconds.
func TolerationString(t corev1.Toleration) string {
	var s string
	switch {
	case t.Key == "" && t.Operator == corev1.TolerationOpExists:
		s = "*"
	case t.Operator == corev1.TolerationOpExists:
		s = t.Key
	default:
		s = t.Key + "=" + t.Value
	}
	if t.Effect != "" {
		s += ":" + string(t.Effect)
	}
	if t.TolerationSeconds != nil {
		s += fmt.Sprintf("(%ds)", *t.TolerationSeconds)
	}
	return s
}

// placementSpec is the slice of a pod spec placementDetails reads,
// decoded from the sanitized unstructured map so the renderer works on
// typed values (and on exactly what the sanitizer let through).
type placementSpec struct {
	NodeSelector              map[string]string                 `json:"nodeSelector"`
	Affinity                  *corev1.Affinity                  `json:"affinity"`
	Tolerations               []corev1.Toleration               `json:"tolerations"`
	TopologySpreadConstraints []corev1.TopologySpreadConstraint `json:"topologySpreadConstraints"`
}

// placementDetails renders the pod spec's scheduling constraints, each
// only when set: node_selector, node_affinity (required, then
// preferred), tolerations, topology_spread, pod_affinity and
// pod_anti_affinity. elide drops tolerations the platform added rather
// than the author (a live Pod's admission defaults); nil keeps all.
func placementDetails(podSpec map[string]any, elide func(corev1.Toleration) bool) []emit.Field {
	if podSpec == nil {
		return nil
	}
	sub := map[string]any{}
	for _, k := range []string{"nodeSelector", "affinity", "tolerations", "topologySpreadConstraints"} {
		if v, ok := podSpec[k]; ok {
			sub[k] = v
		}
	}
	if len(sub) == 0 {
		return nil
	}
	raw, err := json.Marshal(sub)
	if err != nil {
		return nil
	}
	var ps placementSpec
	if err := json.Unmarshal(raw, &ps); err != nil {
		return nil
	}

	var out []emit.Field
	add := func(key, val string) {
		if val != "" {
			out = append(out, emit.Field{Key: key, Value: val})
		}
	}
	if len(ps.NodeSelector) > 0 {
		keys := make([]string, 0, len(ps.NodeSelector))
		for k := range ps.NodeSelector {
			keys = append(keys, k)
		}
		sort.Strings(keys)
		parts := make([]string, 0, len(keys))
		for _, k := range keys {
			parts = append(parts, k+"="+ps.NodeSelector[k])
		}
		add("node_selector", strings.Join(parts, ","))
	}
	if a := ps.Affinity; a != nil {
		add("node_affinity", nodeAffinityString(a.NodeAffinity))
		if a.PodAffinity != nil {
			add("pod_affinity", podAffinityString(a.PodAffinity.RequiredDuringSchedulingIgnoredDuringExecution, a.PodAffinity.PreferredDuringSchedulingIgnoredDuringExecution))
		}
		if a.PodAntiAffinity != nil {
			add("pod_anti_affinity", podAffinityString(a.PodAntiAffinity.RequiredDuringSchedulingIgnoredDuringExecution, a.PodAntiAffinity.PreferredDuringSchedulingIgnoredDuringExecution))
		}
	}
	var tols []string
	for _, t := range ps.Tolerations {
		if elide != nil && elide(t) {
			continue
		}
		tols = append(tols, TolerationString(t))
	}
	add("tolerations", strings.Join(tols, ","))
	var spread []string
	for _, c := range ps.TopologySpreadConstraints {
		s := fmt.Sprintf("%s skew=%d %s", c.TopologyKey, c.MaxSkew, c.WhenUnsatisfiable)
		if c.MinDomains != nil {
			s += fmt.Sprintf(" min_domains=%d", *c.MinDomains)
		}
		if sel := labelSelectorString(c.LabelSelector); sel != "" {
			s += " " + sel
		}
		spread = append(spread, s)
	}
	add("topology_spread", strings.Join(spread, "; "))
	return out
}

// nodeAffinityString renders node affinity as `required <term> | <term>`
// (the terms are alternatives) then `preferred(<weight>) <term>` per
// preference, "; "-joined.
func nodeAffinityString(na *corev1.NodeAffinity) string {
	if na == nil {
		return ""
	}
	var parts []string
	if req := na.RequiredDuringSchedulingIgnoredDuringExecution; req != nil && len(req.NodeSelectorTerms) > 0 {
		terms := make([]string, 0, len(req.NodeSelectorTerms))
		for _, t := range req.NodeSelectorTerms {
			terms = append(terms, NodeSelectorTermString(t))
		}
		parts = append(parts, "required "+strings.Join(terms, " | "))
	}
	for _, p := range na.PreferredDuringSchedulingIgnoredDuringExecution {
		parts = append(parts, fmt.Sprintf("preferred(%d) %s", p.Weight, NodeSelectorTermString(p.Preference)))
	}
	return strings.Join(parts, "; ")
}

// podAffinityString renders pod (anti-)affinity terms as
// `required <topologyKey> <selector>[ ns=…]` and
// `preferred(<weight>) <topologyKey> <selector>[ ns=…]`, "; "-joined.
func podAffinityString(req []corev1.PodAffinityTerm, pref []corev1.WeightedPodAffinityTerm) string {
	var parts []string
	for _, t := range req {
		parts = append(parts, "required "+podAffinityTermString(t))
	}
	for _, p := range pref {
		parts = append(parts, fmt.Sprintf("preferred(%d) %s", p.Weight, podAffinityTermString(p.PodAffinityTerm)))
	}
	return strings.Join(parts, "; ")
}

func podAffinityTermString(t corev1.PodAffinityTerm) string {
	s := t.TopologyKey
	if sel := labelSelectorString(t.LabelSelector); sel != "" {
		s += " " + sel
	}
	switch {
	case len(t.Namespaces) > 0:
		s += " ns=" + strings.Join(t.Namespaces, ",")
	case t.NamespaceSelector != nil:
		if sel := labelSelectorString(t.NamespaceSelector); sel != "" {
			s += " ns_selector=" + sel
		} else {
			s += " ns=*"
		}
	}
	return s
}

// labelSelectorString is metav1.FormatLabelSelector without its
// "<none>" for a nil selector.
func labelSelectorString(sel *metav1.LabelSelector) string {
	if sel == nil {
		return ""
	}
	s := metav1.FormatLabelSelector(sel)
	if s == "<none>" {
		return ""
	}
	return s
}

// platformToleration reports whether a live Pod's toleration was added
// by the platform rather than written in its template: the
// DefaultTolerationSeconds admission pair (not-ready and unreachable,
// NoExecute, 300s) on every pod, and on a DaemonSet's pod the
// node.kubernetes.io/* condition tolerations its controller adds. A
// Pod's own head would otherwise carry them on every read, saying
// nothing about why it runs where it does.
func platformToleration(daemonSetPod bool) func(corev1.Toleration) bool {
	return func(t corev1.Toleration) bool {
		if t.Operator != corev1.TolerationOpExists || !strings.HasPrefix(t.Key, "node.kubernetes.io/") {
			return false
		}
		if daemonSetPod {
			return true
		}
		return (t.Key == "node.kubernetes.io/not-ready" || t.Key == "node.kubernetes.io/unreachable") &&
			t.Effect == corev1.TaintEffectNoExecute && t.TolerationSeconds != nil && *t.TolerationSeconds == 300
	}
}
