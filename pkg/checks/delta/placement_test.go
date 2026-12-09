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

import (
	"context"
	"strings"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/kubernetes/fake"

	"github.com/go-steer/k8s-lookout/pkg/checks/checktest"
	"github.com/go-steer/k8s-lookout/pkg/emit"
)

const zoneKey = "topology.kubernetes.io/zone"

var controlPlaneTaint = corev1.Taint{Key: "node-role.kubernetes.io/control-plane", Effect: corev1.TaintEffectNoSchedule}

// labeledNode is a Ready node with labels, taints and 2 CPU / 4Gi
// allocatable.
func labeledNode(name string, labels map[string]string, taints ...corev1.Taint) *corev1.Node {
	n := healthyNode(name)
	n.Labels = labels
	n.Spec.Taints = taints
	n.Status.Allocatable = corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("2"), corev1.ResourceMemory: resource.MustParse("4Gi")}
	return n
}

// zonedCluster is three nodes in two zones, the third a control-plane
// node with no zone label.
func zonedCluster() []runtime.Object {
	return []runtime.Object{
		labeledNode("node-b", map[string]string{zoneKey: "europe-west4-b", "disktype": "hdd"}),
		labeledNode("node-c", map[string]string{zoneKey: "europe-west4-c", "disktype": "ssd"}, corev1.Taint{Key: "dedicated", Value: "gpu", Effect: corev1.TaintEffectNoSchedule}),
		labeledNode("cp-0", map[string]string{"disktype": "hdd"}, controlPlaneTaint),
	}
}

func requireZone(p *corev1.Pod, op corev1.NodeSelectorOperator, values ...string) {
	p.Spec.Affinity = &corev1.Affinity{NodeAffinity: &corev1.NodeAffinity{
		RequiredDuringSchedulingIgnoredDuringExecution: &corev1.NodeSelector{NodeSelectorTerms: []corev1.NodeSelectorTerm{{
			MatchExpressions: []corev1.NodeSelectorRequirement{{Key: zoneKey, Operator: op, Values: values}},
		}}},
	}}
}

// placementOf runs triage delta over objs (extra args appended) and
// returns the pod.pending line for prod/<name> and the whole stdout.
func placementOf(t *testing.T, name string, objs []runtime.Object, args ...string) (string, string) {
	t.Helper()
	res := checktest.Run(t, testCommand(objs...), args...)
	if res.Code != emit.ExitData {
		t.Fatalf("exit %d, stderr: %s", res.Code, res.Stderr)
	}
	for _, line := range strings.Split(res.Stdout, "\n") {
		if strings.HasPrefix(line, "kind=pod.pending ") && strings.Contains(line, " name="+name+" ") {
			return line, res.Stdout
		}
	}
	t.Fatalf("no pod.pending for %s:\n%s", name, res.Stdout)
	return "", ""
}

func wantPlacement(t *testing.T, line, want string) {
	t.Helper()
	if !strings.HasSuffix(line, ` placement="`+want+`"`) {
		t.Errorf("placement:\n got: %s\nwant: …placement=%q", line, want)
	}
}

// The case behind #898: a zone no node is in. The term, the count,
// what the nodes carry instead, and the control-plane taint — with the
// scheduler's message left as it was.
func TestPlacementNamesTheZoneNoNodeIsIn(t *testing.T) {
	p := pendingPod("prod", "orders-1", 30*time.Minute, true)
	p.Status.Conditions[0].Message = "0/3 nodes are available: 1 node(s) had untolerated taint {node-role.kubernetes.io/control-plane: }, 2 node(s) didn't match Pod's node affinity/selector."
	requireZone(p, corev1.NodeSelectorOpIn, "europe-west4-a")
	line, _ := placementOf(t, "orders-1", append(zonedCluster(), p))
	if !strings.Contains(line, `message="0/3 nodes are available: 1 node(s) had untolerated taint`) {
		t.Errorf("the scheduler's message is gone: %s", line)
	}
	wantPlacement(t, line, "requires topology.kubernetes.io/zone in (europe-west4-a): 0/3 nodes match (node values: europe-west4-b, europe-west4-c); "+
		"untolerated taint dedicated=gpu:NoSchedule on 1/3 nodes; untolerated taint node-role.kubernetes.io/control-plane:NoSchedule on 1/3 nodes")
}

// No term excludes every node alone; together they do.
func TestPlacementSaysWhenOnlyTheCombinationExcludes(t *testing.T) {
	p := pendingPod("prod", "db-0", 30*time.Minute, true)
	p.Spec.NodeSelector = map[string]string{"disktype": "ssd"}
	line, _ := placementOf(t, "db-0", append(zonedCluster(), p))
	wantPlacement(t, line, "requires disktype=ssd: 1/3 nodes match (node values: hdd, ssd); "+
		"untolerated taint dedicated=gpu:NoSchedule on 1/3 nodes; untolerated taint node-role.kubernetes.io/control-plane:NoSchedule on 1/3 nodes; "+
		"together these leave 0/3 nodes")
}

// A tolerated taint is no reason; a label no node has reads "none".
func TestPlacementToleratedTaintAndMissingLabel(t *testing.T) {
	p := pendingPod("prod", "gpu-0", 30*time.Minute, true)
	p.Spec.Tolerations = []corev1.Toleration{
		{Key: "dedicated", Operator: corev1.TolerationOpEqual, Value: "gpu", Effect: corev1.TaintEffectNoSchedule},
		{Key: "node-role.kubernetes.io/control-plane", Operator: corev1.TolerationOpExists},
	}
	p.Spec.NodeSelector = map[string]string{"cloud.google.com/gke-accelerator": "nvidia-l4"}
	line, _ := placementOf(t, "gpu-0", append(zonedCluster(), p))
	wantPlacement(t, line, "requires cloud.google.com/gke-accelerator=nvidia-l4: 0/3 nodes match (node values: none)")
}

// Placement admits nodes but none has room: the pod's request and the
// most any admitted node has free, measured against every pod listed.
func TestPlacementRoomOnAdmittedNodes(t *testing.T) {
	p := pendingPod("prod", "big-0", 30*time.Minute, true)
	p.Spec.Containers = []corev1.Container{{Name: "c", Resources: cpuMem("3", "1Gi")}}
	objs := append(zonedCluster(), p, runningOn("other", "hog", "node-b", "1500m"))
	line, _ := placementOf(t, "big-0", objs)
	wantPlacement(t, line, "untolerated taint dedicated=gpu:NoSchedule on 1/3 nodes; untolerated taint node-role.kubernetes.io/control-plane:NoSchedule on 1/3 nodes; "+
		"1/3 nodes pass nodeSelector, node affinity and taints, none with room for its requests (cpu 3, memory 1Gi; most free: cpu 500m, memory 3.9Gi)")
}

// With room to spare, the reason lies in a constraint this does not
// evaluate, and the detail names the ones the pod sets.
func TestPlacementNamesWhatItDoesNotEvaluate(t *testing.T) {
	p := pendingPod("prod", "web-2", 30*time.Minute, true)
	p.Spec.Containers = []corev1.Container{{Name: "c", Resources: cpuMem("100m", "64Mi")}}
	p.Spec.Affinity = &corev1.Affinity{PodAntiAffinity: &corev1.PodAntiAffinity{
		RequiredDuringSchedulingIgnoredDuringExecution: []corev1.PodAffinityTerm{{
			TopologyKey: "kubernetes.io/hostname", LabelSelector: &metav1.LabelSelector{MatchLabels: map[string]string{"app": "web"}},
		}},
	}}
	p.Spec.TopologySpreadConstraints = []corev1.TopologySpreadConstraint{{MaxSkew: 1, TopologyKey: zoneKey, WhenUnsatisfiable: corev1.DoNotSchedule}}
	p.Spec.Volumes = []corev1.Volume{{Name: "data", VolumeSource: corev1.VolumeSource{PersistentVolumeClaim: &corev1.PersistentVolumeClaimVolumeSource{ClaimName: "data"}}}}
	p.Spec.Tolerations = []corev1.Toleration{{Operator: corev1.TolerationOpExists}}
	line, _ := placementOf(t, "web-2", append(zonedCluster(), p))
	wantPlacement(t, line, "3/3 nodes pass nodeSelector, node affinity and taints, 3 with room for its requests (cpu 100m, memory 64Mi); "+
		"not evaluated here: required pod anti-affinity, topology spread (DoNotSchedule), PVC volume node affinity")
}

// Alternatives (several nodeSelectorTerms) are one term; NotIn, Gt,
// DoesNotExist and matchFields match as the scheduler does; a cordoned
// node counts as the unschedulable taint.
func TestPlacementOperators(t *testing.T) {
	nodes := []corev1.Node{
		*labeledNode("a", map[string]string{zoneKey: "z1", "gen": "3"}),
		*labeledNode("b", map[string]string{zoneKey: "z2", "gen": "5", "spot": "true"}),
		*labeledNode("c", map[string]string{zoneKey: "z3", "gen": "7"}),
	}
	nodes[2].Spec.Unschedulable = true
	pod := func(terms ...corev1.NodeSelectorTerm) *corev1.Pod {
		p := pendingPod("prod", "p", time.Hour, true)
		p.Spec.Affinity = &corev1.Affinity{NodeAffinity: &corev1.NodeAffinity{
			RequiredDuringSchedulingIgnoredDuringExecution: &corev1.NodeSelector{NodeSelectorTerms: terms},
		}}
		return p
	}
	req := func(key string, op corev1.NodeSelectorOperator, vals ...string) corev1.NodeSelectorRequirement {
		return corev1.NodeSelectorRequirement{Key: key, Operator: op, Values: vals}
	}
	for _, tc := range []struct {
		name string
		pod  *corev1.Pod
		want string
	}{
		{"notin and gt", pod(corev1.NodeSelectorTerm{MatchExpressions: []corev1.NodeSelectorRequirement{
			req(zoneKey, corev1.NodeSelectorOpNotIn, "z1"), req("gen", corev1.NodeSelectorOpGt, "6"),
		}}), "requires gen>6: 1/3 nodes match (node values: 3, 5, 7); requires topology.kubernetes.io/zone notin (z1): 2/3 nodes match (node values: z1, z2, z3); " +
			"untolerated taint node.kubernetes.io/unschedulable:NoSchedule on 1/3 nodes; together these leave 0/3 nodes"},
		{"does not exist", pod(corev1.NodeSelectorTerm{MatchExpressions: []corev1.NodeSelectorRequirement{
			req("spot", corev1.NodeSelectorOpDoesNotExist),
		}}), "requires !spot: 2/3 nodes match (node values: true); untolerated taint node.kubernetes.io/unschedulable:NoSchedule on 1/3 nodes; " +
			"1/3 nodes pass nodeSelector, node affinity and taints"},
		{"alternatives", pod(
			corev1.NodeSelectorTerm{MatchExpressions: []corev1.NodeSelectorRequirement{req(zoneKey, corev1.NodeSelectorOpIn, "z9")}},
			corev1.NodeSelectorTerm{MatchFields: []corev1.NodeSelectorRequirement{req("metadata.name", corev1.NodeSelectorOpIn, "c")}},
		), "requires one of (topology.kubernetes.io/zone in (z9) | metadata.name in (c)): 1/3 nodes match; " +
			"untolerated taint node.kubernetes.io/unschedulable:NoSchedule on 1/3 nodes; together these leave 0/3 nodes"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := placementText(tc.pod, nodes, nil, nil); got != tc.want {
				t.Errorf("placement:\n got: %s\nwant: %s", got, tc.want)
			}
		})
	}
}

// Only Unschedulable pods: a pod Pending for another reason, or one a
// container already explains, carries nothing.
func TestPlacementOnlyOnUnschedulablePods(t *testing.T) {
	slow := pendingPod("prod", "slow", 30*time.Minute, false)
	slow.Spec.NodeSelector = map[string]string{"disktype": "nvme"}
	res := checktest.Run(t, testCommand(append(zonedCluster(), slow)...))
	if strings.Contains(res.Stdout, " placement=") {
		t.Errorf("placement on a pod the scheduler did not refuse:\n%s", res.Stdout)
	}
}

// A namespace-scoped scan lists no Nodes for the nodes class, so it
// lists them for placement alone — and, having read only its own
// namespace's pods, does not judge room.
func TestPlacementInANamespaceScopedScan(t *testing.T) {
	p := pendingPod("prod", "big-0", 30*time.Minute, true)
	p.Spec.Containers = []corev1.Container{{Name: "c", Resources: cpuMem("3", "1Gi")}}
	line, out := placementOf(t, "big-0", append(zonedCluster(), p), "--namespace=prod")
	wantPlacement(t, line, "untolerated taint dedicated=gpu:NoSchedule on 1/3 nodes; untolerated taint node-role.kubernetes.io/control-plane:NoSchedule on 1/3 nodes; "+
		"1/3 nodes pass nodeSelector, node affinity and taints")
	if strings.Contains(out, "kind=node.") {
		t.Errorf("a namespace-scoped scan reported Nodes:\n%s", out)
	}
	// --only=pods cluster-wide: the same lazy read, with room.
	line, _ = placementOf(t, "big-0", append(zonedCluster(), p), "--only=pods")
	if !strings.Contains(line, "none with room for its requests") {
		t.Errorf("--only=pods did not judge room: %s", line)
	}
}

// Under the built-in view role Nodes are refused: no placement, and the
// read.unavailable record names what that cost — joined to the nodes
// class's own cost when it ran.
func TestPlacementUnderViewRole(t *testing.T) {
	run := func(args ...string) string {
		p := pendingPod("prod", "orders-1", 30*time.Minute, true)
		requireZone(p, corev1.NodeSelectorOpIn, "europe-west4-a")
		cs := fake.NewClientset(append(zonedCluster(), p)...)
		checktest.ViewRole(cs)
		cmd := newCommand(func(context.Context) (kubernetes.Interface, error) { return cs, nil }, func() time.Time { return testNow })
		res := checktest.Run(t, cmd, args...)
		if res.Code != emit.ExitData {
			t.Fatalf("exit %d, stderr: %s", res.Code, res.Stderr)
		}
		if strings.Contains(res.Stdout, ` placement="`) {
			t.Errorf("placement without Nodes:\n%s", res.Stdout)
		}
		return res.Stdout
	}
	if out := run("--namespace=prod"); !strings.Contains(out, `kind=read.unavailable`) || !strings.Contains(out, `placement= not computed on Unschedulable pods"`) {
		t.Errorf("namespace scan: no read.unavailable naming placement:\n%s", out)
	}
	if out := run(); !strings.Contains(out, `node.* findings not checked; placement= not computed on Unschedulable pods"`) {
		t.Errorf("cluster scan: the nodes record does not name placement:\n%s", out)
	}
}

// ScanObjects (bundle, enrichment) evaluates against PlacementNodes
// when given them, never judges those Nodes, and never judges room.
func TestScanObjectsPlacementNodes(t *testing.T) {
	p := pendingPod("prod", "orders-1", 30*time.Minute, true)
	requireZone(p, corev1.NodeSelectorOpIn, "europe-west4-a")
	var nodes []corev1.Node
	for _, o := range zonedCluster() {
		nodes = append(nodes, *o.(*corev1.Node))
	}
	nodes[0].Spec.Unschedulable = true // a node.cordoned finding if judged
	fs := ScanObjects(testNow, Config{}, Objects{Pods: []corev1.Pod{*p}, PlacementNodes: nodes})
	if len(fs) != 1 || fs[0].Kind != "pod.pending" {
		t.Fatalf("findings = %+v, want the one pod.pending", fs)
	}
	got := ""
	for _, d := range fs[0].Details {
		if d.Key == detailPlacement {
			got = d.Value
		}
	}
	if !strings.HasPrefix(got, "requires topology.kubernetes.io/zone in (europe-west4-a): 0/3 nodes match") {
		t.Errorf("placement = %q", got)
	}
	fs = ScanObjects(testNow, Config{}, Objects{Pods: []corev1.Pod{*p}})
	for _, d := range fs[0].Details {
		if d.Key == detailPlacement {
			t.Errorf("placement without nodes: %q", d.Value)
		}
	}
}

func TestPlacementContract(t *testing.T) {
	p := pendingPod("prod", "orders-1", 30*time.Minute, true)
	requireZone(p, corev1.NodeSelectorOpIn, "europe-west4-a")
	checktest.VerifyContract(t, testCommand(append(zonedCluster(), p)...))
}
