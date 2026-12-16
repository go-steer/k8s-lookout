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

package bundle_test

import (
	"context"
	"errors"
	"slices"
	"strings"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/kubernetes/fake"
	k8stesting "k8s.io/client-go/testing"

	"github.com/go-steer/k8s-lookout/pkg/checks/bundle"
	"github.com/go-steer/k8s-lookout/pkg/checks/checktest"
	"github.com/go-steer/k8s-lookout/pkg/emit"
)

// TestBundleExplainsAnUnschedulablePod is #898 on the bundle: a pod the
// scheduler refused, with an affinity for a zone no node is in. The
// spec section names the term, the delta section evaluates it against
// the Nodes the List pass read — in the same call.
func TestBundleExplainsAnUnschedulablePod(t *testing.T) {
	zoneAffinity := &corev1.Affinity{NodeAffinity: &corev1.NodeAffinity{
		RequiredDuringSchedulingIgnoredDuringExecution: &corev1.NodeSelector{NodeSelectorTerms: []corev1.NodeSelectorTerm{{
			MatchExpressions: []corev1.NodeSelectorRequirement{{Key: "topology.kubernetes.io/zone", Operator: corev1.NodeSelectorOpIn, Values: []string{"europe-west4-a"}}},
		}}},
	}}
	dep := deployment(0, 2, 0)
	dep.Spec.Template.Spec.Affinity = zoneAffinity
	pending := apiPod("api-"+hash+"-aaaaa", false)
	pending.Spec.NodeName = ""
	pending.Spec.Affinity = zoneAffinity
	pending.CreationTimestamp = metav1.NewTime(fixedNow.Add(-30 * time.Minute))
	pending.Status = corev1.PodStatus{Phase: corev1.PodPending, Conditions: []corev1.PodCondition{{
		Type: corev1.PodScheduled, Status: corev1.ConditionFalse, Reason: corev1.PodReasonUnschedulable,
		Message: "0/2 nodes are available: 2 node(s) didn't match Pod's node affinity/selector.",
	}}}
	n1 := node()
	n1.Labels = map[string]string{"topology.kubernetes.io/zone": "europe-west4-b"}
	n2 := node()
	n2.Name = "node-2"
	n2.Labels = map[string]string{"topology.kubernetes.io/zone": "europe-west4-c"}
	logs := &fakeLogs{streams: map[string]string{}}
	objs := []runtime.Object{dep, replicaSet(), pending, configMap("log.level"), service(), slice(), serviceAccount(), n1, n2}

	res := checktest.Run(t, testCommand(logs, objs...), "--workload=Deployment/prod/api")
	if res.Code != emit.ExitData {
		t.Fatalf("exit = %d, stderr = %s", res.Code, res.Stderr)
	}
	var tpl, pend string
	for _, line := range strings.Split(res.Stdout, "\n") {
		switch {
		case strings.HasPrefix(line, "kind=spec.pod_template "):
			tpl = line
		case strings.HasPrefix(line, "kind=pod.pending "):
			pend = line
		}
	}
	if !strings.Contains(tpl, `section=spec node_affinity="required topology.kubernetes.io/zone in (europe-west4-a)"`) {
		t.Errorf("spec.pod_template lacks the affinity: %q\n%s", tpl, res.Stdout)
	}
	if !strings.Contains(pend, "section=delta") ||
		!strings.Contains(pend, `message="0/2 nodes are available: 2 node(s) didn't match Pod's node affinity/selector."`) ||
		!strings.HasSuffix(pend, ` placement="requires topology.kubernetes.io/zone in (europe-west4-a): 0/2 nodes match (node values: europe-west4-b, europe-west4-c)"`) {
		t.Errorf("delta pod.pending lacks the placement: %q\n%s", pend, res.Stdout)
	}
	if strings.Contains(res.Stdout, "kind=node.") {
		t.Errorf("the bundle judged the Nodes it read for placement:\n%s", res.Stdout)
	}
	checktest.VerifyContract(t, testCommand(logs, objs...), "--workload=Deployment/prod/api")
}

// TestBundleExplainsAHostPortConflict is #909 on the bundle: a rollout
// whose new pod asks for a hostPort the old pod still binds, and
// another namespace's pod holds it on the other node. The spec section
// shows the hostPort. The delta section judges it against the
// namespace's pods and, since those leave it unsettled, lists every
// pod once to settle it; under a namespace-scoped role that read is
// refused and the hedge stays, saying so.
func TestBundleExplainsAHostPortConflict(t *testing.T) {
	port := []corev1.ContainerPort{{Name: "http", ContainerPort: 8080, HostPort: 8080, Protocol: corev1.ProtocolTCP}}
	dep := deployment(1, 1, 1)
	dep.Spec.Template.Spec.Containers[0].Ports = port
	old := apiPod("api-"+hash+"-old01", false)
	old.Spec.Containers[0].Ports = port
	pending := apiPod("api-"+hash+"-new01", false)
	pending.Spec.NodeName = ""
	pending.Spec.Containers[0].Ports = port
	pending.CreationTimestamp = metav1.NewTime(fixedNow.Add(-30 * time.Minute))
	pending.Status = corev1.PodStatus{Phase: corev1.PodPending, Conditions: []corev1.PodCondition{{
		Type: corev1.PodScheduled, Status: corev1.ConditionFalse, Reason: corev1.PodReasonUnschedulable,
		Message: "0/2 nodes are available: 2 node(s) didn't have free ports for the requested pod ports.",
	}}}
	other := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Namespace: "edge", Name: "proxy-0"},
		Spec:       corev1.PodSpec{NodeName: "node-2", Containers: []corev1.Container{{Name: "proxy", Ports: port}}},
		Status:     corev1.PodStatus{Phase: corev1.PodRunning},
	}
	n2 := node()
	n2.Name = "node-2"
	logs := &fakeLogs{streams: map[string]string{}}
	base := []runtime.Object{dep, replicaSet(), configMap("log.level"), service(), slice(), serviceAccount(), node(), n2}

	// run returns the spec.container and pod.pending lines and how many
	// cluster-wide pod Lists the bundle issued; forbid refuses those.
	run := func(objs []runtime.Object, forbid bool, args ...string) (spec, pend string, clusterLists int) {
		t.Helper()
		cs := fake.NewClientset(objs...)
		cs.PrependReactor("list", "pods", func(a k8stesting.Action) (bool, runtime.Object, error) {
			if a.GetNamespace() != metav1.NamespaceAll {
				return false, nil, nil
			}
			clusterLists++
			if forbid {
				return true, nil, apierrors.NewForbidden(schema.GroupResource{Resource: "pods"}, "", errors.New("namespace-scoped role"))
			}
			return false, nil, nil
		})
		cmd := bundle.New(bundle.Deps{
			Client: func(context.Context) (kubernetes.Interface, error) { return cs, nil },
			Logs:   logs,
			Now:    func() time.Time { return fixedNow },
		})
		res := checktest.Run(t, cmd, append([]string{"--workload=Deployment/prod/api"}, args...)...)
		if res.Code != emit.ExitData {
			t.Fatalf("exit = %d, stderr = %s", res.Code, res.Stderr)
		}
		for _, line := range strings.Split(res.Stdout, "\n") {
			switch {
			case strings.HasPrefix(line, "kind=spec.container ") && strings.Contains(line, " section=spec "):
				spec = line
			case strings.HasPrefix(line, "kind=pod.pending "):
				pend = line
			}
		}
		return spec, pend, clusterLists
	}
	const passed = ` placement="2/2 nodes pass nodeSelector, node affinity and taints; `
	objs := slices.Concat(base, []runtime.Object{old, pending, other})

	spec, pend, lists := run(objs, false)
	if !strings.Contains(spec, " ports=http:8080/TCP@hostPort:8080") {
		t.Errorf("spec.container lacks the hostPort: %q", spec)
	}
	if want := passed + `hostPort 8080/TCP: free on 0/2 schedulable nodes (held by edge/proxy-0, prod/api-` + hash + `-old01)"`; !strings.HasSuffix(pend, want) {
		t.Errorf("namespace bundle placement:\n got: %s\nwant: …%s", pend, want)
	}
	if lists != 1 {
		t.Errorf("cluster-wide pod Lists = %d, want the one that settles the port", lists)
	}

	_, pend, _ = run(objs, true)
	if want := passed + `hostPort 8080/TCP: free on at most 1/2 schedulable nodes (held by prod/api-` + hash + `-old01; pods outside prod not read: cluster-wide pod list forbidden)"`; !strings.HasSuffix(pend, want) {
		t.Errorf("refused cluster read:\n got: %s\nwant: …%s", pend, want)
	}

	// -A already read every pod: nothing more to list.
	_, pend, lists = run(objs, false, "-A")
	if want := passed + `hostPort 8080/TCP: free on 0/2 schedulable nodes (held by edge/proxy-0, prod/api-` + hash + `-old01)"`; !strings.HasSuffix(pend, want) {
		t.Errorf("-A bundle placement:\n got: %s\nwant: …%s", pend, want)
	}
	if lists != 1 {
		t.Errorf("-A cluster-wide pod Lists = %d, want only the List pass's own", lists)
	}

	// Settled by the namespace's own pods, or no hostPort asked for: no
	// read for the port. The one cluster-wide List left is the caller
	// search's (callers.go): a Service selects the target. When the port
	// does need one, the two share it (the first case above).
	old2 := apiPod("api-"+hash+"-old02", false)
	old2.Spec.NodeName = "node-2"
	old2.Spec.Containers[0].Ports = port
	if _, pend, lists = run(append(base, old, old2, pending), false); lists != 1 ||
		!strings.HasSuffix(pend, passed+`hostPort 8080/TCP: free on 0/2 schedulable nodes (held by prod/api-`+hash+`-old01, prod/api-`+hash+`-old02)"`) {
		t.Errorf("settled in the namespace: %d cluster-wide Lists, placement %s", lists, pend)
	}
	plain := pending.DeepCopy()
	plain.Spec.Containers[0].Ports = nil
	if _, _, lists = run(append(base, old, plain, other), false); lists != 1 {
		t.Errorf("no hostPort asked for: %d cluster-wide pod Lists, want the caller search's 1", lists)
	}
}
