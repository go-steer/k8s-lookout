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

package checks_test

import (
	"strings"
	"testing"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/go-steer/k8s-lookout/pkg/checks/checktest"
	"github.com/go-steer/k8s-lookout/pkg/emit"
)

func int64Ptr(i int64) *int64 { return &i }

// placedPodSpec sets every placement constraint the renderer knows
// (#898).
func placedPodSpec() corev1.PodSpec {
	webSel := &metav1.LabelSelector{MatchLabels: map[string]string{"app": "orders"}}
	return corev1.PodSpec{
		NodeSelector: map[string]string{"disktype": "ssd", "cloud.google.com/gke-nodepool": "orders"},
		Affinity: &corev1.Affinity{
			NodeAffinity: &corev1.NodeAffinity{
				RequiredDuringSchedulingIgnoredDuringExecution: &corev1.NodeSelector{NodeSelectorTerms: []corev1.NodeSelectorTerm{
					{MatchExpressions: []corev1.NodeSelectorRequirement{
						{Key: "topology.kubernetes.io/zone", Operator: corev1.NodeSelectorOpIn, Values: []string{"europe-west4-a", "europe-west4-b"}},
						{Key: "spot", Operator: corev1.NodeSelectorOpDoesNotExist},
					}},
					{MatchExpressions: []corev1.NodeSelectorRequirement{
						{Key: "gen", Operator: corev1.NodeSelectorOpGt, Values: []string{"3"}},
					}},
				}},
				PreferredDuringSchedulingIgnoredDuringExecution: []corev1.PreferredSchedulingTerm{
					{Weight: 50, Preference: corev1.NodeSelectorTerm{MatchExpressions: []corev1.NodeSelectorRequirement{
						{Key: "arch", Operator: corev1.NodeSelectorOpNotIn, Values: []string{"arm64"}},
					}}},
				},
			},
			PodAffinity: &corev1.PodAffinity{
				PreferredDuringSchedulingIgnoredDuringExecution: []corev1.WeightedPodAffinityTerm{{
					Weight: 100, PodAffinityTerm: corev1.PodAffinityTerm{
						TopologyKey:   "topology.kubernetes.io/zone",
						LabelSelector: &metav1.LabelSelector{MatchLabels: map[string]string{"app": "db"}},
						Namespaces:    []string{"data"},
					},
				}},
			},
			PodAntiAffinity: &corev1.PodAntiAffinity{
				RequiredDuringSchedulingIgnoredDuringExecution: []corev1.PodAffinityTerm{{
					TopologyKey: "kubernetes.io/hostname", LabelSelector: webSel,
				}},
			},
		},
		Tolerations: []corev1.Toleration{
			{Key: "dedicated", Operator: corev1.TolerationOpEqual, Value: "orders", Effect: corev1.TaintEffectNoSchedule},
			{Key: "node.kubernetes.io/not-ready", Operator: corev1.TolerationOpExists, Effect: corev1.TaintEffectNoExecute, TolerationSeconds: int64Ptr(30)},
			{Operator: corev1.TolerationOpExists},
		},
		TopologySpreadConstraints: []corev1.TopologySpreadConstraint{{
			MaxSkew: 1, TopologyKey: "topology.kubernetes.io/zone", WhenUnsatisfiable: corev1.DoNotSchedule, LabelSelector: webSel,
		}},
		Containers: []corev1.Container{{Name: "api", Image: "registry.example.com/orders:v2"}},
	}
}

// The pod template carries each constraint compactly, in
// label-selector syntax, and the revision diff can name it.
func TestSpecPodTemplatePlacement(t *testing.T) {
	dep := &appsv1.Deployment{
		ObjectMeta: metav1.ObjectMeta{Name: "orders", Namespace: "prod"},
		Spec: appsv1.DeploymentSpec{
			Selector: &metav1.LabelSelector{MatchLabels: map[string]string{"app": "orders"}},
			Template: corev1.PodTemplateSpec{Spec: placedPodSpec()},
		},
	}
	res := checktest.Run(t, specCmd(dep), "Deployment/prod/orders")
	if res.Code != emit.ExitData {
		t.Fatalf("exit = %d, stderr: %s", res.Code, res.Stderr)
	}
	want := `kind=spec.pod_template severity=info namespace=prod kind_of_object=Deployment name=orders` +
		` node_selector="cloud.google.com/gke-nodepool=orders,disktype=ssd"` +
		` node_affinity="required topology.kubernetes.io/zone in (europe-west4-a,europe-west4-b),!spot | gen>3; preferred(50) arch notin (arm64)"` +
		` pod_affinity="preferred(100) topology.kubernetes.io/zone app=db ns=data"` +
		` pod_anti_affinity="required kubernetes.io/hostname app=orders"` +
		` tolerations="dedicated=orders:NoSchedule,node.kubernetes.io/not-ready:NoExecute(30s),*"` +
		` topology_spread="topology.kubernetes.io/zone skew=1 DoNotSchedule app=orders"`
	if !strings.Contains(res.Stdout, want+"\n") {
		t.Errorf("pod template:\n got: %s\nwant: %s", res.Stdout, want)
	}
	checktest.VerifyContract(t, specCmd(dep), "Deployment/prod/orders")
}

// A live Pod carries the same fields on its head, minus the
// tolerations admission adds to every pod; a template that sets no
// placement adds nothing.
func TestSpecPodPlacementElidesPlatformTolerations(t *testing.T) {
	spec := placedPodSpec()
	spec.Affinity, spec.TopologySpreadConstraints, spec.NodeSelector = nil, nil, nil
	spec.Tolerations = []corev1.Toleration{
		{Key: "dedicated", Operator: corev1.TolerationOpEqual, Value: "orders", Effect: corev1.TaintEffectNoSchedule},
		{Key: "node.kubernetes.io/not-ready", Operator: corev1.TolerationOpExists, Effect: corev1.TaintEffectNoExecute, TolerationSeconds: int64Ptr(300)},
		{Key: "node.kubernetes.io/unreachable", Operator: corev1.TolerationOpExists, Effect: corev1.TaintEffectNoExecute, TolerationSeconds: int64Ptr(300)},
	}
	pod := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: "orders-1", Namespace: "prod"}, Spec: spec}
	res := checktest.Run(t, specCmd(pod), "Pod/prod/orders-1")
	if !strings.Contains(res.Stdout, ` tolerations="dedicated=orders:NoSchedule"`+"\n") {
		t.Errorf("tolerations:\n%s", res.Stdout)
	}

	// A DaemonSet's pod: every node.kubernetes.io/* Exists toleration
	// is the controller's.
	ds := pod.DeepCopy()
	ds.OwnerReferences = []metav1.OwnerReference{{Kind: "DaemonSet", Name: "agent", Controller: boolPtr(true)}}
	ds.Spec.Tolerations = append(ds.Spec.Tolerations[:1:1],
		corev1.Toleration{Key: "node.kubernetes.io/disk-pressure", Operator: corev1.TolerationOpExists, Effect: corev1.TaintEffectNoSchedule},
		corev1.Toleration{Key: "node.kubernetes.io/unreachable", Operator: corev1.TolerationOpExists, Effect: corev1.TaintEffectNoExecute})
	res = checktest.Run(t, specCmd(ds), "Pod/prod/orders-1")
	if !strings.Contains(res.Stdout, ` tolerations="dedicated=orders:NoSchedule"`+"\n") {
		t.Errorf("DaemonSet pod tolerations:\n%s", res.Stdout)
	}

	bare := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: "plain", Namespace: "prod"}}
	res = checktest.Run(t, specCmd(bare), "Pod/prod/plain")
	for _, key := range []string{"node_selector=", "node_affinity=", "tolerations=", "topology_spread=", "pod_affinity=", "pod_anti_affinity="} {
		if strings.Contains(res.Stdout, key) {
			t.Errorf("unset %s rendered:\n%s", key, res.Stdout)
		}
	}
}

// A container port that also binds a node port says so, with its host
// IP when it names one (#909); a plain container port is unchanged.
func TestSpecContainerHostPort(t *testing.T) {
	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: "geo-api-1", Namespace: "maps"},
		Spec: corev1.PodSpec{Containers: []corev1.Container{{
			Name: "api", Image: "registry.example.com/geo-api:v3",
			Ports: []corev1.ContainerPort{
				{Name: "http", ContainerPort: 8080, HostPort: 8080, Protocol: corev1.ProtocolTCP},
				{Name: "dns", ContainerPort: 53, HostPort: 5353, HostIP: "10.0.0.5", Protocol: corev1.ProtocolUDP},
				{Name: "metrics", ContainerPort: 9090, Protocol: corev1.ProtocolTCP},
			},
		}}},
	}
	res := checktest.Run(t, specCmd(pod), "Pod/maps/geo-api-1")
	if res.Code != emit.ExitData {
		t.Fatalf("exit = %d, stderr: %s", res.Code, res.Stderr)
	}
	if want := ` ports=http:8080/TCP@hostPort:8080,dns:53/UDP@hostPort:10.0.0.5:5353,metrics:9090/TCP`; !strings.Contains(res.Stdout, want) {
		t.Errorf("ports:\n got: %s\nwant: …%s", res.Stdout, want)
	}
}
