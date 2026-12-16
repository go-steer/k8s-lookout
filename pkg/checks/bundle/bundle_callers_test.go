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

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/kubernetes/fake"
	k8stesting "k8s.io/client-go/testing"
)

// clientPod is a pod in namespace whose one container sets name=value,
// owned by a ReplicaSet of Deployment deploy when deploy is set.
func clientPod(namespace, pod, deploy, name, value string) *corev1.Pod {
	p := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Namespace: namespace, Name: pod},
		Spec: corev1.PodSpec{Containers: []corev1.Container{{
			Name: "app", Image: "registry.example.com/app:1",
			Env: []corev1.EnvVar{{Name: name, Value: value}},
		}}},
		Status: corev1.PodStatus{Phase: corev1.PodRunning},
	}
	if deploy != "" {
		p.Labels = map[string]string{"pod-template-hash": "5d8f"}
		p.OwnerReferences = []metav1.OwnerReference{{Kind: "ReplicaSet", Name: deploy + "-5d8f", Controller: ptr(true)}}
	}
	return p
}

func healthyAPI() []runtime.Object {
	return []runtime.Object{
		deployment(2, 2, 2), replicaSet(),
		apiPod("api-"+hash+"-aaaaa", false), apiPod("api-"+hash+"-bbbbb", false),
		configMap("log.level"), service(), slice("api-"+hash+"-aaaaa", "api-"+hash+"-bbbbb"),
		serviceAccount(), node(),
	}
}

func callerLines(stdout string) []string {
	var out []string
	for _, l := range strings.Split(stdout, "\n") {
		if strings.Contains(l, " relation=caller ") {
			out = append(out, l)
		}
	}
	return out
}

// TestBundleNamesTheServiceCallers: the store-outage shape. The bundle
// about the workload behind Service prod/api names the workloads whose
// env calls it, by FQDN from another namespace or by bare name from its
// own, and nothing that merely looks like it.
func TestBundleNamesTheServiceCallers(t *testing.T) {
	objs := append(healthyAPI(),
		clientPod("web", "frontend-5d8f-x1", "frontend", "API_URL", "http://api.prod.svc.cluster.local:80/v1"),
		clientPod("web", "frontend-5d8f-x2", "frontend", "API_URL", "http://api.prod.svc.cluster.local:80/v1"),
		clientPod(ns, "batch-1", "", "API_HOST", "api:80"),
		clientPod("jobs", "short-1", "", "TARGET", "api.prod"),
		// Not callers: a bare name from another namespace resolves
		// elsewhere; a host that only contains the name; the target's
		// own pod naming itself is not a caller of itself.
		clientPod("other", "bare-1", "", "API_HOST", "api:80"),
		clientPod("other", "lookalike-1", "", "UPSTREAM", "https://rapid.prod.example.com"),
		clientPod("other", "longer-1", "", "UPSTREAM", "http://api.production.svc"),
	)
	self := apiPod("api-"+hash+"-ccccc", false)
	self.Spec.Containers[0].Env = append(self.Spec.Containers[0].Env, corev1.EnvVar{Name: "SELF", Value: "api.prod.svc"})
	objs = append(objs, self)

	res := runBundle(t, fake.NewClientset(objs...))
	got := callerLines(res.Stdout)
	// Ordered by Kind/namespace/name.
	want := []string{
		"namespace=web kind_of_object=Deployment name=frontend section=radius relation=caller hop=1 via=env calls=Service/prod/api env_vars=API_URL pods=2",
		"namespace=jobs kind_of_object=Pod name=short-1 section=radius relation=caller hop=1 via=env calls=Service/prod/api env_vars=TARGET pods=1",
		"namespace=prod kind_of_object=Pod name=batch-1 section=radius relation=caller hop=1 via=env calls=Service/prod/api env_vars=API_HOST pods=1",
	}
	if len(got) != len(want) {
		t.Fatalf("caller lines = %d, want %d:\n%s", len(got), len(want), strings.Join(got, "\n"))
	}
	for i := range want {
		if !strings.HasSuffix(got[i], want[i]) {
			t.Errorf("caller %d:\n got: %s\nwant: …%s", i, got[i], want[i])
		}
	}
}

// TestBundleCallerSearchRefused: a credential that may list the
// namespace but not every pod gets the bundle anyway, with callers on
// skipped= and the refusal on the head.
func TestBundleCallerSearchRefused(t *testing.T) {
	cs := fake.NewClientset(append(healthyAPI(), clientPod("web", "frontend-5d8f-x1", "frontend", "API_URL", "api.prod"))...)
	cs.PrependReactor("list", "pods", func(a k8stesting.Action) (bool, runtime.Object, error) {
		if a.GetNamespace() != "" {
			return false, nil, nil
		}
		return true, nil, apierrors.NewForbidden(schema.GroupResource{Resource: "pods"}, "", nil)
	})
	res := runBundle(t, cs)
	head := lineOf(res.Stdout, "bundle.target")
	if !strings.Contains(head, "skipped=callers") || !strings.Contains(head, "partial bundle") {
		t.Errorf("head should name the refused caller search:\n%s", head)
	}
	if got := callerLines(res.Stdout); len(got) != 0 {
		t.Errorf("no callers can be claimed without the read:\n%s", strings.Join(got, "\n"))
	}
}

// TestBundleNoServiceNoCallerRead: a workload no Service selects has no
// DNS name to be called by, so the search makes no read.
func TestBundleNoServiceNoCallerRead(t *testing.T) {
	var objs []runtime.Object
	for _, o := range healthyAPI() {
		if _, ok := o.(*corev1.Service); !ok {
			objs = append(objs, o)
		}
	}
	cs := fake.NewClientset(objs...)
	clusterLists := 0
	cs.PrependReactor("list", "pods", func(a k8stesting.Action) (bool, runtime.Object, error) {
		if a.GetNamespace() == "" {
			clusterLists++
		}
		return false, nil, nil
	})
	runBundle(t, cs)
	if clusterLists != 0 {
		t.Errorf("cluster-wide pod Lists = %d, want 0", clusterLists)
	}
}
