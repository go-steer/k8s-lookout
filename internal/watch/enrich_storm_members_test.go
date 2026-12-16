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

package watch

import (
	"context"
	"strings"
	"testing"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/client-go/kubernetes/fake"

	"github.com/go-steer/k8s-lookout/pkg/engine"
)

// readyNode is node-1, Ready and schedulable: a key that explains
// nothing about the pods on it.
func readyNode() *corev1.Node {
	n := enrichNode()
	n.Status.Conditions = []corev1.NodeCondition{
		{Type: corev1.NodeReady, Status: corev1.ConditionTrue},
		{Type: corev1.NodeMemoryPressure, Status: corev1.ConditionFalse},
	}
	return n
}

// barePod is an unowned pod in prod on node-1: a second workload.
func barePod() *corev1.Pod {
	p := enrichPod()
	p.Name, p.Labels, p.OwnerReferences = "batch-1", map[string]string{"app": "batch"}, nil
	return p
}

// stormMembers: the api pod twice (one Deployment, one bundle), then
// the unowned batch pod.
func stormMembers() []engine.StormMember {
	second := enrichPod().Name[:len(enrichPod().Name)-5] + "y7q2m"
	return []engine.StormMember{
		{Namespace: enrichNS, KindOfObject: "Pod", Name: enrichPod().Name, Reason: "Unhealthy"},
		{Namespace: enrichNS, KindOfObject: "Pod", Name: second, Reason: "Unhealthy"},
		{Namespace: enrichNS, KindOfObject: "Pod", Name: "batch-1", Reason: "BackOff"},
	}
}

func targetHeads(b string) []string {
	var out []string
	for _, l := range strings.Split(b, "\n") {
		if strings.HasPrefix(l, "kind=bundle.target ") {
			out = append(out, l)
		}
	}
	return out
}

// TestEnrichStorm_HealthyNodeBundlesTheMembers (#939): a storm keyed on a
// Ready node grouped pods that merely share it. The inject carries the
// bundles of the members' workloads, one per workload in arrival order,
// and the head says the node is Ready and which workloads follow — not
// the node bundle.
func TestEnrichStorm_HealthyNodeBundlesTheMembers(t *testing.T) {
	t.Parallel()
	objs := append(enrichFixtureObjects(), barePod())
	objs[3] = readyNode() // enrichFixtureObjects' node
	cs := fake.NewClientset(objs...)
	e := testEnricher(newMetrics(), cs, enrichLogFixture())
	e.snapshot = liveSnapshotOf(t, enrichPod(), barePod(), enrichReplicaSet(), readyNode())
	b := e.Storm(context.Background(), engine.StormInfo{
		ID: "Node//node-1", Ancestor: engine.Ancestor{Kind: "Node", Name: "node-1"},
		Reason: "Unhealthy", Severity: engine.SeverityCritical, AffectedCount: 3, NamespaceCount: 1,
		Representatives: stormMembers(),
	})
	heads := targetHeads(b)
	if len(heads) != 3 {
		t.Fatalf("want the storm head and two member bundles, got %d heads:\n%s", len(heads), b)
	}
	for _, want := range []string{"kind_of_object=Node", "node_ready=True", `ancestor="Node node-1"`, "affected=3",
		"members_bundled=Deployment/prod/api,Pod/prod/batch-1"} {
		if !strings.Contains(heads[0], want) {
			t.Errorf("storm head missing %q:\n%s", want, heads[0])
		}
	}
	if strings.Contains(heads[0], "sections=") {
		t.Errorf("the storm head carries no sections of its own:\n%s", heads[0])
	}
	if !strings.Contains(heads[1], "workload=Deployment/prod/api") || !strings.Contains(heads[2], "workload=Pod/prod/batch-1") {
		t.Errorf("member bundles out of order:\n%s\n%s", heads[1], heads[2])
	}
	if strings.Contains(b, "kind_of_object=Node name=node-1 section=spec") {
		t.Errorf("a healthy node's spec should not be shipped:\n%s", b)
	}
	if strings.Contains(b, plantedSecret) || strings.Contains(b, plantedJWT) {
		t.Errorf("member bundles must pass the sanitizer:\n%s", b)
	}
	if got := len(b); got > e.cap+1024 {
		t.Errorf("member bundles share the cap: %d bytes for a %d cap", got, e.cap)
	}
}

// TestEnrichStorm_UnhealthyNodeKeepsTheNodeBundle: a NotReady node is
// the cause worth bundling, members or not.
func TestEnrichStorm_UnhealthyNodeKeepsTheNodeBundle(t *testing.T) {
	t.Parallel()
	node := readyNode()
	node.Status.Conditions[0].Status = corev1.ConditionUnknown
	cs := fake.NewClientset(enrichPod(), barePod(), node)
	e := testEnricher(newMetrics(), cs, &enrichFakeLogs{})
	e.snapshot = liveSnapshotOf(t, enrichPod(), barePod(), enrichReplicaSet(), node)
	b := e.Storm(context.Background(), engine.StormInfo{
		ID: "Node//node-1", Ancestor: engine.Ancestor{Kind: "Node", Name: "node-1"},
		Severity: engine.SeverityCritical, AffectedCount: 3, NamespaceCount: 1, Representatives: stormMembers(),
	})
	if heads := targetHeads(b); len(heads) != 1 || !strings.Contains(heads[0], "node=node-1") || strings.Contains(heads[0], "members_bundled") {
		t.Errorf("want the node bundle alone:\n%s", b)
	}
}

// TestEnrichStorm_NamespaceBundlesTheMembers: a Namespace has no radius
// worth shipping; the members' workloads stand in. Without a member
// naming a workload the inject says why it carries nothing.
func TestEnrichStorm_NamespaceBundlesTheMembers(t *testing.T) {
	t.Parallel()
	cs := fake.NewClientset(append(enrichFixtureObjects(), barePod())...)
	e := testEnricher(newMetrics(), cs, enrichLogFixture())
	e.snapshot = liveSnapshotOf(t, enrichPod(), barePod(), enrichReplicaSet(), enrichNode())
	info := engine.StormInfo{
		ID: "Namespace//prod", Ancestor: engine.Ancestor{Kind: "Namespace", Name: enrichNS},
		Severity: engine.SeverityCritical, AffectedCount: 3, NamespaceCount: 1, Representatives: stormMembers(),
	}
	b := e.Storm(context.Background(), info)
	heads := targetHeads(b)
	if len(heads) != 3 || !strings.Contains(heads[0], "members_bundled=Deployment/prod/api,Pod/prod/batch-1") {
		t.Fatalf("want the members' bundles:\n%s", b)
	}

	info.Representatives = []engine.StormMember{{Namespace: enrichNS, KindOfObject: "PersistentVolumeClaim", Name: "data"}}
	b = e.Storm(context.Background(), info)
	if !strings.Contains(b, "enrichment_error stage=resolve") || !strings.Contains(b, "explains nothing") {
		t.Errorf("an empty storm inject should say why:\n%s", b)
	}
}

// TestEnrichStorm_MembersShareTheCap: under a small cap each member
// bundle still opens with its head, and the whole stays near the cap
// (trailers ride above it by design).
func TestEnrichStorm_MembersShareTheCap(t *testing.T) {
	t.Parallel()
	cs := fake.NewClientset(append(enrichFixtureObjects(), barePod())...)
	e := testEnricher(newMetrics(), cs, enrichLogFixture())
	e.cap = 2048
	e.snapshot = liveSnapshotOf(t, enrichPod(), barePod(), enrichReplicaSet(), enrichNode())
	b := e.Storm(context.Background(), engine.StormInfo{
		ID: "Namespace//prod", Ancestor: engine.Ancestor{Kind: "Namespace", Name: enrichNS},
		Severity: engine.SeverityCritical, AffectedCount: 3, NamespaceCount: 1, Representatives: stormMembers(),
	})
	if heads := targetHeads(b); len(heads) != 3 {
		t.Fatalf("every member bundle keeps its head under a small cap:\n%s", b)
	}
	body := 0
	for _, l := range strings.SplitAfter(b, "\n") {
		if !strings.HasPrefix(l, "overflow ") && !strings.HasPrefix(l, "enrichment_error ") {
			body += len(l)
		}
	}
	if body > e.cap+600 {
		t.Errorf("non-trailer bytes = %d, cap %d:\n%s", body, e.cap, b)
	}
}
