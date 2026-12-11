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

// The --workload near misses the bundle resolves instead of refusing
// (#883): a Service, and a Pod name that is really a workload's.

import (
	"strings"
	"testing"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"

	"github.com/go-steer/k8s-lookout/pkg/checks/checktest"
	"github.com/go-steer/k8s-lookout/pkg/emit"
)

func headLine(t *testing.T, stdout string) string {
	t.Helper()
	first := strings.SplitN(stdout, "\n", 2)[0]
	if !strings.Contains(first, "kind=bundle.target") {
		t.Fatalf("first line is not the bundle.target head: %s", first)
	}
	return first
}

// A Service selecting exactly one workload bundles that workload, and
// the head says it was resolved from the Service. Apart from that
// field and the Service's own spec line (#900: type, selector, and
// ports as name:port->targetPort/proto, after the workload's spec) the
// answer is the workload's own bundle, byte for byte.
func TestServiceTargetResolvesToItsOneWorkload(t *testing.T) {
	cmd := testCommand(brokenLogs(), brokenObjects()...)
	viaService := checktest.Run(t, cmd, "--workload=Service/prod/api")
	if viaService.Code != emit.ExitData {
		t.Fatalf("exit %d, stderr: %s", viaService.Code, viaService.Stderr)
	}
	head := headLine(t, viaService.Stdout)
	for _, want := range []string{"kind_of_object=Deployment", "name=api", "workload=Deployment/prod/api", "resolved_from=Service/prod/api"} {
		if !strings.Contains(head, want) {
			t.Errorf("head lacks %q: %s", want, head)
		}
	}
	svcSpec := `kind=spec.resource severity=info namespace=prod kind_of_object=Service name=api section=spec selector="app=api" ports=http:80->8080/TCP` +
		` spec="spec.ports[0].name=http spec.ports[0].port=80 spec.ports[0].targetPort=8080 spec.selector.app=api"` + "\n"
	if !strings.Contains(viaService.Stdout, svcSpec) {
		t.Errorf("a Service-resolved bundle lacks the Service's spec line %q:\n%s", svcSpec, viaService.Stdout)
	}
	direct := checktest.Run(t, cmd, "--workload=Deployment/prod/api")
	if strings.Contains(direct.Stdout, "kind_of_object=Service name=api section=spec") {
		t.Errorf("a direct workload bundle carries a Service spec line:\n%s", direct.Stdout)
	}
	got := strings.Replace(viaService.Stdout, " resolved_from=Service/prod/api", "", 1)
	got = strings.Replace(got, svcSpec, "", 1)
	// One more finding line, so the summary's findings= differs by one.
	got = strings.Replace(got, "findings=12 ", "findings=11 ", 1)
	if got != direct.Stdout {
		t.Errorf("a Service-resolved bundle differs from the workload's own:\n got: %s\nwant: %s", got, direct.Stdout)
	}
	checktest.VerifyContract(t, cmd, "--workload=Service/prod/api")
}

// A Service in front of two workloads is a choice for the caller: a
// usage error that names each as a target it can paste.
func TestServiceTargetWithSeveralWorkloadsListsThem(t *testing.T) {
	cache := &appsv1.StatefulSet{
		ObjectMeta: metav1.ObjectMeta{Namespace: ns, Name: "cache"},
		Spec: appsv1.StatefulSetSpec{
			Selector: &metav1.LabelSelector{MatchLabels: map[string]string{"app": "api"}},
			Template: corev1.PodTemplateSpec{ObjectMeta: metav1.ObjectMeta{Labels: map[string]string{"app": "api"}}},
		},
	}
	cachePod := apiPod("cache-0", false)
	cachePod.Labels = map[string]string{"app": "api"}
	cachePod.OwnerReferences = []metav1.OwnerReference{{Kind: "StatefulSet", Name: "cache"}}
	objs := append(brokenObjects(), cache, cachePod)

	res := checktest.Run(t, testCommand(brokenLogs(), objs...), "--workload=Service/prod/api")
	if res.Code != emit.ExitUsage {
		t.Fatalf("exit %d, want %d; stderr: %s", res.Code, emit.ExitUsage, res.Stderr)
	}
	for _, want := range []string{"selects 2 workloads", "--workload=Deployment/prod/api", "--workload=StatefulSet/prod/cache"} {
		if !strings.Contains(res.Stderr, want) {
			t.Errorf("stderr lacks %q: %s", want, res.Stderr)
		}
	}
	if res.Stdout != "" {
		t.Errorf("usage error wrote stdout: %s", res.Stdout)
	}
}

// A Service that selects nothing has no workload to bundle, and that
// emptiness is usually the fault: the error says so plainly and points
// at the edge check that explains it.
func TestServiceTargetWithNoWorkloadSaysWhy(t *testing.T) {
	orphan := &corev1.Service{
		ObjectMeta: metav1.ObjectMeta{Namespace: ns, Name: "orphan"},
		Spec:       corev1.ServiceSpec{Selector: map[string]string{"app": "ap1"}},
	}
	manual := &corev1.Service{ObjectMeta: metav1.ObjectMeta{Namespace: ns, Name: "manual"}}
	objs := append(brokenObjects(), orphan, manual)
	for _, tc := range []struct {
		target string
		want   []string
	}{
		{"Service/prod/orphan", []string{"selects no workload", "app=ap1", "likely the fault", "state edges --workload=Service/prod/orphan", "k8s_state_edges"}},
		{"Service/prod/manual", []string{"has no selector", "state edges --workload=Service/prod/manual"}},
		{"Service/prod/nonesuch", []string{"no Service prod/nonesuch"}},
	} {
		res := checktest.Run(t, testCommand(brokenLogs(), objs...), "--workload="+tc.target)
		if res.Code != emit.ExitRuntime {
			t.Errorf("%s: exit %d, want %d; stderr: %s", tc.target, res.Code, emit.ExitRuntime, res.Stderr)
			continue
		}
		for _, want := range tc.want {
			if !strings.Contains(res.Stderr, want) {
				t.Errorf("%s: stderr lacks %q: %s", tc.target, want, res.Stderr)
			}
		}
		if strings.Contains(res.Stderr, "unsupported workload kind") {
			t.Errorf("%s: still refused as an unsupported kind: %s", tc.target, res.Stderr)
		}
	}

	// Leaving Services out of the List pass is the caller's own doing,
	// and the error says that rather than "not found".
	res := checktest.Run(t, testCommand(brokenLogs(), objs...), "--workload=Service/prod/api", "--lists=all,-services")
	if res.Code != emit.ExitUsage || !strings.Contains(res.Stderr, "--lists left services out") {
		t.Errorf("--lists without services: exit %d, stderr: %s", res.Code, res.Stderr)
	}
}

// Pod/<ns>/<name> where no pod has that name but one workload does is
// the workload, with a note; a pod that does exist is still the pod.
func TestPodNameOfAWorkloadResolvesToIt(t *testing.T) {
	cmd := testCommand(brokenLogs(), brokenObjects()...)
	res := checktest.Run(t, cmd, "--workload=Pod/prod/api")
	if res.Code != emit.ExitData {
		t.Fatalf("exit %d, stderr: %s", res.Code, res.Stderr)
	}
	head := headLine(t, res.Stdout)
	for _, want := range []string{"workload=Deployment/prod/api", "resolved_from=Pod/prod/api"} {
		if !strings.Contains(head, want) {
			t.Errorf("head lacks %q: %s", want, head)
		}
	}
	checktest.VerifyContract(t, cmd, "--workload=Pod/prod/api")

	pod := checktest.Run(t, cmd, "--workload=Pod/prod/api-"+hash+"-aaaaa")
	if pod.Code != emit.ExitData {
		t.Fatalf("a real pod: exit %d, stderr: %s", pod.Code, pod.Stderr)
	}
	if head := headLine(t, pod.Stdout); !strings.Contains(head, "kind_of_object=Pod") || strings.Contains(head, "resolved_from") {
		t.Errorf("a pod that exists was resolved away from itself: %s", head)
	}

	missing := checktest.Run(t, cmd, "--workload=Pod/prod/nonesuch")
	if missing.Code != emit.ExitRuntime || !strings.Contains(missing.Stderr, "not found") {
		t.Errorf("a name nothing carries: exit %d, stderr: %s", missing.Code, missing.Stderr)
	}
}

// Two workloads of different kinds with the pod's name is ambiguous:
// a usage error listing both, not a guess.
func TestPodNameOfTwoWorkloadsIsAmbiguous(t *testing.T) {
	sts := &appsv1.StatefulSet{
		ObjectMeta: metav1.ObjectMeta{Namespace: ns, Name: "api"},
		Spec: appsv1.StatefulSetSpec{
			Selector: &metav1.LabelSelector{MatchLabels: map[string]string{"app": "api-sts"}},
			Template: corev1.PodTemplateSpec{ObjectMeta: metav1.ObjectMeta{Labels: map[string]string{"app": "api-sts"}}},
		},
	}
	objs := append([]runtime.Object{sts}, brokenObjects()...)
	res := checktest.Run(t, testCommand(brokenLogs(), objs...), "--workload=Pod/prod/api")
	if res.Code != emit.ExitUsage {
		t.Fatalf("exit %d, want %d; stderr: %s", res.Code, emit.ExitUsage, res.Stderr)
	}
	for _, want := range []string{"no pod prod/api", "--workload=Deployment/prod/api", "--workload=StatefulSet/prod/api"} {
		if !strings.Contains(res.Stderr, want) {
			t.Errorf("stderr lacks %q: %s", want, res.Stderr)
		}
	}
}
