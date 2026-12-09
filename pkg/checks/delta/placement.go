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

// Why an Unschedulable pod's own constraints keep it off the nodes
// (#898).
//
// The scheduler's message counts nodes by plugin — "2 node(s) didn't
// match Pod's node affinity/selector, 1 node(s) had untolerated
// taint(s)" — and stops there: which of the pod's terms fails, and
// what the nodes carry instead, takes a read of the pod's affinity and
// another of the Nodes' labels. An agent with kubectl makes that join
// in one `get -o yaml`; one reading lookout got stuck on the count.
//
// So each Unschedulable pod.pending carries placement=: the pod's
// required placement evaluated against the current Nodes, term by
// term — each nodeSelector entry, each required node-affinity
// requirement (a multi-term affinity, whose terms are alternatives, as
// one), and each NoSchedule/NoExecute taint it does not tolerate — as
// matching/total nodes with the distinct values the nodes carry for
// that label; then how many nodes pass every term, and, when the pass
// read every pod in the cluster, how many of those have room for its
// CPU and memory requests, and whether the host ports it asks for are
// free on them (#909, hostports.go). What it sets that is not
// evaluated here (pod affinity, topology spread, PVC volumes) is named
// rather than guessed at. Terms every node satisfies are left out.
// The scheduler's verdict stays the finding's message: placement= is
// the derivation, the message the raw fact it can be checked against.
//
// Per pod, not per cluster: autoscaler.scaleup_blocked accounts the
// nodes against all pending pods together, and only with a cloud
// provider; this is the pod's own spec against the nodes, everywhere.

import (
	"context"
	"fmt"
	"sort"
	"strconv"
	"strings"

	corev1 "k8s.io/api/core/v1"

	"github.com/go-steer/k8s-lookout/pkg/checks"
	"github.com/go-steer/k8s-lookout/pkg/emit"
)

const (
	// detailPlacement is the pod.pending detail this file adds.
	detailPlacement = "placement"
	// maxNodeValues caps the distinct label values named per term.
	maxNodeValues = 6
	// maxPlacement caps the whole detail; a pod with a dozen failing
	// terms is rare and its head says enough.
	maxPlacement = 600
	// unschedulableTaint is the taint the node lifecycle controller
	// mirrors spec.unschedulable into; the scheduler honours the field
	// itself, so a cordoned node without the taint is excluded too.
	unschedulableTaint = "node.kubernetes.io/unschedulable"
)

// nodeRoom is one node's allocatable CPU (millicores) and memory
// (bytes) left after the requests of the pods scheduled on it.
type nodeRoom struct{ cpu, mem int64 }

// isUnschedulable reports whether f is a pod the scheduler declared
// Unschedulable: checkPending makes exactly those pod.pending critical.
func isUnschedulable(f emit.Finding) bool {
	return f.Kind == "pod.pending" && f.Severity == emit.SeverityCritical
}

// explainPlacements adds placement= to the scan's Unschedulable pods.
// It uses the Nodes the pass listed when it listed them (the nodes
// class, cluster-wide), and otherwise lists them for this alone; room
// is judged only when the pass read every pod in the cluster. A
// refused Nodes read is recorded against PartPlacement, so the
// read.unavailable record says what it cost.
func (s *scanner) explainPlacements(ctx context.Context) error {
	if !s.podsRead || unschedulable(s.findings) == 0 {
		return nil
	}
	nodes := s.nodes
	if !s.nodesRead {
		if r, ok := s.refusals[PartNodes]; ok {
			s.refusals[PartPlacement] = r
			s.unavailable[PartPlacement] = s.unavailable[PartNodes]
			return nil
		}
		if why, ok := s.unavailable[PartNodes]; ok {
			s.unavailable[PartPlacement] = why
			return nil
		}
		listed, err := listNodes(ctx, s.client)
		if err != nil {
			if s.refuse(err, PartPlacement) {
				return nil
			}
			return err
		}
		nodes = listed
	}
	// Room needs every pod on every node: only a cluster-wide pass
	// listed them all.
	var room map[string]nodeRoom
	if s.ns == "" {
		room = roomByNode(nodes, s.scheduledPods)
	}
	// Host ports are judged on what was read: every pod cluster-wide,
	// or the namespace's, whose holders are certain but not the only
	// possible ones (hostports.go).
	placeFindings(s.findings, s.pendingCandidates, nodes, room, hostPortsOf(s.scheduledPods, s.ns))
	return nil
}

// roomByNode is each node's allocatable less the requests of the pods
// scheduled on it, as the scheduler's resource fit counts it.
func roomByNode(nodes []corev1.Node, scheduled []scheduledPodReq) map[string]nodeRoom {
	cpu, mem := map[string]int64{}, map[string]int64{}
	for _, p := range scheduled {
		cpu[p.node] += p.cpu
		mem[p.node] += p.mem
	}
	out := make(map[string]nodeRoom, len(nodes))
	for i := range nodes {
		n := &nodes[i]
		out[n.Name] = nodeRoom{
			cpu: n.Status.Allocatable.Cpu().MilliValue() - cpu[n.Name],
			mem: n.Status.Allocatable.Memory().Value() - mem[n.Name],
		}
	}
	return out
}

// placeFindings appends placement= to each Unschedulable pod.pending
// in fs whose pod is among pods, evaluated against nodes; room, when
// non-nil, adds the resource fit; ports, the host ports the read pods
// bind (nil: none read). No nodes, no detail: the scheduler's "no
// nodes available" says it.
func placeFindings(fs []emit.Finding, pods []corev1.Pod, nodes []corev1.Node, room map[string]nodeRoom, ports *HostPorts) {
	if len(nodes) == 0 {
		return
	}
	byKey := make(map[string]*corev1.Pod, len(pods))
	for i := range pods {
		byKey[pods[i].Namespace+"/"+pods[i].Name] = &pods[i]
	}
	for i := range fs {
		if !isUnschedulable(fs[i]) {
			continue
		}
		p := byKey[fs[i].Namespace+"/"+fs[i].Name]
		if p == nil {
			continue
		}
		if text := placementText(p, nodes, room, ports); text != "" {
			fs[i].Details = append(fs[i].Details, emit.Field{Key: detailPlacement, Value: text})
		}
	}
}

// placementTerm is one required constraint of the pod, judged per node.
type placementTerm struct {
	text  string
	key   string // the node label it reads, for the values list; "" for none
	match func(*corev1.Node) bool
}

// placementTerms are the pod's required node constraints: each
// nodeSelector entry and each requirement of a single-term required
// node affinity separately (they must all hold), a multi-term affinity
// as one term (its terms are alternatives).
func placementTerms(pod *corev1.Pod) []placementTerm {
	var terms []placementTerm
	keys := make([]string, 0, len(pod.Spec.NodeSelector))
	for k := range pod.Spec.NodeSelector {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	for _, k := range keys {
		k, v := k, pod.Spec.NodeSelector[k]
		terms = append(terms, placementTerm{
			text:  "requires " + k + "=" + v,
			key:   k,
			match: func(n *corev1.Node) bool { l, ok := n.Labels[k]; return ok && l == v },
		})
	}
	a := pod.Spec.Affinity
	if a == nil || a.NodeAffinity == nil || a.NodeAffinity.RequiredDuringSchedulingIgnoredDuringExecution == nil {
		return terms
	}
	nsTerms := a.NodeAffinity.RequiredDuringSchedulingIgnoredDuringExecution.NodeSelectorTerms
	switch {
	case len(nsTerms) == 1 && len(nsTerms[0].MatchExpressions)+len(nsTerms[0].MatchFields) > 0:
		for _, r := range nsTerms[0].MatchExpressions {
			r := r
			terms = append(terms, placementTerm{
				text:  "requires " + checks.NodeRequirementString(r),
				key:   r.Key,
				match: func(n *corev1.Node) bool { return labelRequirement(n.Labels, r) },
			})
		}
		for _, r := range nsTerms[0].MatchFields {
			r := r
			terms = append(terms, placementTerm{
				text:  "requires " + checks.NodeRequirementString(r),
				match: func(n *corev1.Node) bool { return fieldRequirement(n, r) },
			})
		}
	case len(nsTerms) > 0:
		alts := make([]string, 0, len(nsTerms))
		for _, t := range nsTerms {
			alts = append(alts, checks.NodeSelectorTermString(t))
		}
		terms = append(terms, placementTerm{
			text:  "requires one of (" + strings.Join(alts, " | ") + ")",
			match: func(n *corev1.Node) bool { return anyTerm(n, nsTerms) },
		})
	}
	return terms
}

// anyTerm is required node affinity's OR over nodeSelectorTerms: a
// term matches when all its requirements do, and an empty term matches
// nothing.
func anyTerm(n *corev1.Node, terms []corev1.NodeSelectorTerm) bool {
	for _, t := range terms {
		if len(t.MatchExpressions)+len(t.MatchFields) == 0 {
			continue
		}
		ok := true
		for _, r := range t.MatchExpressions {
			if !labelRequirement(n.Labels, r) {
				ok = false
				break
			}
		}
		for _, r := range t.MatchFields {
			if ok && !fieldRequirement(n, r) {
				ok = false
			}
		}
		if ok {
			return true
		}
	}
	return false
}

// labelRequirement is the scheduler's node-label match for one
// matchExpressions requirement.
func labelRequirement(labels map[string]string, r corev1.NodeSelectorRequirement) bool {
	v, has := labels[r.Key]
	switch r.Operator {
	case corev1.NodeSelectorOpIn:
		return has && contains(r.Values, v)
	case corev1.NodeSelectorOpNotIn:
		return !has || !contains(r.Values, v)
	case corev1.NodeSelectorOpExists:
		return has
	case corev1.NodeSelectorOpDoesNotExist:
		return !has
	case corev1.NodeSelectorOpGt, corev1.NodeSelectorOpLt:
		if !has || len(r.Values) != 1 {
			return false
		}
		got, err1 := strconv.ParseInt(v, 10, 64)
		want, err2 := strconv.ParseInt(r.Values[0], 10, 64)
		if err1 != nil || err2 != nil {
			return false
		}
		if r.Operator == corev1.NodeSelectorOpGt {
			return got > want
		}
		return got < want
	}
	return false
}

// fieldRequirement is a matchFields requirement; metadata.name is the
// only field the scheduler supports.
func fieldRequirement(n *corev1.Node, r corev1.NodeSelectorRequirement) bool {
	if r.Key != "metadata.name" {
		return false
	}
	switch r.Operator {
	case corev1.NodeSelectorOpIn:
		return contains(r.Values, n.Name)
	case corev1.NodeSelectorOpNotIn:
		return !contains(r.Values, n.Name)
	}
	return false
}

func contains(vals []string, v string) bool {
	for _, x := range vals {
		if x == v {
			return true
		}
	}
	return false
}

// schedulingTaints are the node's taints the scheduler filters on —
// NoSchedule and NoExecute — plus the unschedulable taint for a
// cordoned node that does not carry it yet.
func schedulingTaints(n *corev1.Node) []corev1.Taint {
	var out []corev1.Taint
	cordonTaint := false
	for _, t := range n.Spec.Taints {
		if t.Effect != corev1.TaintEffectNoSchedule && t.Effect != corev1.TaintEffectNoExecute {
			continue
		}
		if t.Key == unschedulableTaint {
			cordonTaint = true
		}
		out = append(out, t)
	}
	if n.Spec.Unschedulable && !cordonTaint {
		out = append(out, corev1.Taint{Key: unschedulableTaint, Effect: corev1.TaintEffectNoSchedule})
	}
	return out
}

// placementText is the placement= value for one pod, or "" when there
// is nothing to evaluate it against.
func placementText(pod *corev1.Pod, nodes []corev1.Node, room map[string]nodeRoom, ports *HostPorts) string {
	total := len(nodes)
	if total == 0 {
		return ""
	}
	terms := placementTerms(pod)
	matches := make([]int, len(terms))
	admitted := make([]*corev1.Node, 0, total)
	taintNodes := map[string]int{}
	var taintOrder []string
	for i := range nodes {
		n := &nodes[i]
		ok := true
		for j, t := range terms {
			if t.match(n) {
				matches[j]++
			} else {
				ok = false
			}
		}
		for _, t := range schedulingTaints(n) {
			if toleratesTaint(pod.Spec.Tolerations, t) {
				continue
			}
			ok = false
			k := taintString(t)
			if taintNodes[k] == 0 {
				taintOrder = append(taintOrder, k)
			}
			taintNodes[k]++
		}
		if ok {
			admitted = append(admitted, n)
		}
	}

	var clauses []string
	excludesAll := false
	// Terms that exclude some node, the ones no node satisfies first.
	order := make([]int, 0, len(terms))
	for j := range terms {
		if matches[j] < total {
			order = append(order, j)
		}
	}
	sort.SliceStable(order, func(a, b int) bool { return matches[order[a]] < matches[order[b]] })
	for _, j := range order {
		c := fmt.Sprintf("%s: %d/%d nodes match", terms[j].text, matches[j], total)
		if terms[j].key != "" {
			c += " (node values: " + nodeValues(nodes, terms[j].key) + ")"
		}
		if matches[j] == 0 {
			excludesAll = true
		}
		clauses = append(clauses, c)
	}
	sort.SliceStable(taintOrder, func(a, b int) bool {
		if taintNodes[taintOrder[a]] != taintNodes[taintOrder[b]] {
			return taintNodes[taintOrder[a]] > taintNodes[taintOrder[b]]
		}
		return taintOrder[a] < taintOrder[b]
	})
	for _, k := range taintOrder {
		if taintNodes[k] == total {
			excludesAll = true
		}
		clauses = append(clauses, fmt.Sprintf("untolerated taint %s on %d/%d nodes", k, taintNodes[k], total))
	}

	switch {
	case len(admitted) == 0 && !excludesAll:
		clauses = append(clauses, fmt.Sprintf("together these leave 0/%d nodes", total))
	case len(admitted) > 0:
		c := fmt.Sprintf("%d/%d nodes pass nodeSelector, node affinity and taints", len(admitted), total)
		fits := -1
		if room != nil {
			if rc := roomClause(pod, admitted, room); rc != "" {
				c += ", " + rc
				fits = 0
				if !strings.HasPrefix(rc, "none ") {
					fits = 1
				}
			}
		}
		clauses = append(clauses, c)
		portClauses, portsBlock := hostPortClauses(pod, admitted, ports)
		clauses = append(clauses, portClauses...)
		if fits != 0 && !portsBlock {
			if ne := notEvaluated(pod); ne != "" {
				clauses = append(clauses, "not evaluated here: "+ne)
			}
		}
	}
	return truncateRunes(strings.Join(clauses, "; "), maxPlacement)
}

// roomClause says how many of the admitted nodes have room for the
// pod's CPU and memory requests, with the most any of them has free
// when none does. "" when the pod requests neither.
func roomClause(pod *corev1.Pod, admitted []*corev1.Node, room map[string]nodeRoom) string {
	needCPU, needMem := podRequests(pod.Spec)
	if needCPU == 0 && needMem == 0 {
		return ""
	}
	fit := 0
	var bestCPU, bestMem int64
	for i, n := range admitted {
		r := room[n.Name]
		if r.cpu >= needCPU && r.mem >= needMem {
			fit++
		}
		if i == 0 || r.cpu > bestCPU {
			bestCPU = r.cpu
		}
		if i == 0 || r.mem > bestMem {
			bestMem = r.mem
		}
	}
	need := fmt.Sprintf("cpu %s, memory %s", milli(needCPU), bytesText(needMem))
	if fit == 0 {
		return fmt.Sprintf("none with room for its requests (%s; most free: cpu %s, memory %s)", need, milli(bestCPU), bytesText(bestMem))
	}
	return fmt.Sprintf("%d with room for its requests (%s)", fit, need)
}

// notEvaluated names the constraints the pod sets that placement= does
// not judge, where the rest of the scheduler's reasons live.
func notEvaluated(pod *corev1.Pod) string {
	var out []string
	if a := pod.Spec.Affinity; a != nil {
		if a.PodAffinity != nil && len(a.PodAffinity.RequiredDuringSchedulingIgnoredDuringExecution) > 0 {
			out = append(out, "required pod affinity")
		}
		if a.PodAntiAffinity != nil && len(a.PodAntiAffinity.RequiredDuringSchedulingIgnoredDuringExecution) > 0 {
			out = append(out, "required pod anti-affinity")
		}
	}
	for _, c := range pod.Spec.TopologySpreadConstraints {
		if c.WhenUnsatisfiable == corev1.DoNotSchedule {
			out = append(out, "topology spread (DoNotSchedule)")
			break
		}
	}
	for _, v := range pod.Spec.Volumes {
		if v.PersistentVolumeClaim != nil {
			out = append(out, "PVC volume node affinity")
			break
		}
	}
	return strings.Join(out, ", ")
}

// nodeValues renders the distinct values the nodes carry for a label,
// sorted, at most maxNodeValues of them; "none" when no node has it.
func nodeValues(nodes []corev1.Node, key string) string {
	seen := map[string]bool{}
	var vals []string
	for i := range nodes {
		if v, ok := nodes[i].Labels[key]; ok && !seen[v] {
			seen[v] = true
			if v == "" {
				v = `""`
			}
			vals = append(vals, v)
		}
	}
	if len(vals) == 0 {
		return "none"
	}
	sort.Strings(vals)
	if len(vals) > maxNodeValues {
		return strings.Join(vals[:maxNodeValues], ", ") + fmt.Sprintf(", +%d more", len(vals)-maxNodeValues)
	}
	return strings.Join(vals, ", ")
}

// truncateRunes cuts s to at most n bytes without splitting a rune,
// marking the cut with "…".
func truncateRunes(s string, n int) string {
	if len(s) <= n {
		return s
	}
	cut := n
	for cut > 0 && (s[cut]&0xC0) == 0x80 {
		cut--
	}
	return s[:cut] + "…"
}
