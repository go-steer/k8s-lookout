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
	"strings"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"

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
