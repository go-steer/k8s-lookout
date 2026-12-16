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
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/kubernetes/fake"
	k8stesting "k8s.io/client-go/testing"
)

// startedAt sets a pod's creation and container start to now-age.
func startedAt(p *corev1.Pod, age time.Duration) *corev1.Pod {
	t := metav1.NewTime(fixedNow.Add(-age))
	p.CreationTimestamp = t
	p.Status.ContainerStatuses = []corev1.ContainerStatus{{
		Name: p.Spec.Containers[0].Name, Ready: true,
		State: corev1.ContainerState{Running: &corev1.ContainerStateRunning{StartedAt: t}},
	}}
	return p
}

// readySince marks a pod Ready since now-age, or not Ready when age is 0.
func readySince(p *corev1.Pod, age time.Duration) *corev1.Pod {
	if age == 0 {
		p.Status.Conditions = []corev1.PodCondition{{Type: corev1.PodReady, Status: corev1.ConditionFalse}}
		return p
	}
	p.Status.Conditions = []corev1.PodCondition{{Type: corev1.PodReady, Status: corev1.ConditionTrue,
		LastTransitionTime: metav1.NewTime(fixedNow.Add(-age))}}
	return p
}

func relationLines(stdout, relation string) []string {
	var out []string
	for _, l := range strings.Split(stdout, "\n") {
		if strings.Contains(l, " relation="+relation+" ") {
			out = append(out, l)
		}
	}
	return out
}

func wantSuffixes(t *testing.T, got, want []string) {
	t.Helper()
	if len(got) != len(want) {
		t.Fatalf("lines = %d, want %d:\n%s", len(got), len(want), strings.Join(got, "\n"))
	}
	for i := range want {
		if !strings.HasSuffix(got[i], want[i]) {
			t.Errorf("line %d:\n got: %s\nwant: …%s", i, got[i], want[i])
		}
	}
}

// TestBundleCallerStartedWhileTargetUnready (#940): the stuck-fallback
// shape. The target's current pods were created 10m ago and first Ready
// 9m ago; of the caller's three pods, one started inside that window
// and is named. A pod that started before the window (an older target
// pod may have served it) or after it is not.
func TestBundleCallerStartedWhileTargetUnready(t *testing.T) {
	objs := callerTimingObjects(2 * time.Hour)
	res := runBundle(t, fake.NewClientset(objs...))
	wantSuffixes(t, relationLines(res.Stdout, "caller"), []string{
		"name=frontend section=radius relation=caller hop=1 via=env calls=Service/prod/api env_vars=API_URL pods=3 started_before_target_ready=frontend-5d8f-x3",
		"name=late-1 section=radius relation=caller hop=1 via=env calls=Service/prod/api env_vars=API_URL pods=1",
	})
}

// TestBundleCallerFirstDeployFlagsNothing: on a first deploy the Service
// is as new as its pods, and every client starting beside it is no
// outage: no start timing is claimed.
func TestBundleCallerFirstDeployFlagsNothing(t *testing.T) {
	res := runBundle(t, fake.NewClientset(callerTimingObjects(10*time.Minute)...))
	for _, l := range relationLines(res.Stdout, "caller") {
		if strings.Contains(l, "started_before_target_ready") {
			t.Errorf("a first deploy is no outage:\n%s", l)
		}
	}
}

// callerTimingObjects is the caller-timing fixture with the api Service
// created svcAge ago: target pods created 10m ago and first Ready 9m
// ago, and four caller pods started 1h, 1h, 9m30s and 5m ago.
func callerTimingObjects(svcAge time.Duration) []runtime.Object {
	var objs []runtime.Object
	for _, o := range healthyAPI() {
		switch v := o.(type) {
		case *corev1.Pod:
			readySince(startedAt(v, 10*time.Minute), 9*time.Minute)
		case *corev1.Service:
			v.CreationTimestamp = metav1.NewTime(fixedNow.Add(-svcAge))
		}
		objs = append(objs, o)
	}
	url := "http://api.prod.svc.cluster.local"
	objs = append(objs,
		startedAt(clientPod("web", "frontend-5d8f-x1", "frontend", "API_URL", url), time.Hour),
		startedAt(clientPod("web", "frontend-5d8f-x2", "frontend", "API_URL", url), time.Hour),
		startedAt(clientPod("web", "frontend-5d8f-x3", "frontend", "API_URL", url), 9*time.Minute+30*time.Second),
		startedAt(clientPod("web", "late-1", "", "API_URL", url), 5*time.Minute),
	)
	return objs
}

// calleeEnv sets the env every target pod carries in the callee tests:
// a cross-namespace FQDN, a bare same-namespace host, a key=value list
// that is no host, and an external host with no Service.
func calleeEnv(p *corev1.Pod) *corev1.Pod {
	p.Spec.Containers[0].Env = append(p.Spec.Containers[0].Env,
		corev1.EnvVar{Name: "STORE_URL", Value: "http://store.data.svc.cluster.local:80/v1"},
		corev1.EnvVar{Name: "CACHE_ADDR", Value: "cache:6379"},
		corev1.EnvVar{Name: "WEIGHTS", Value: "ctr=0.6,margin=0.4"},
		corev1.EnvVar{Name: "BILLING", Value: "https://billing.example.com"},
	)
	return p
}

// calleeObjects is the callee fixture with both Services created svcAge
// ago; long before the store's pod (2h) makes its window an outage.
func calleeObjects(svcAge time.Duration) []runtime.Object {
	var objs []runtime.Object
	for _, o := range healthyAPI() {
		if p, ok := o.(*corev1.Pod); ok {
			startedAt(calleeEnv(p), time.Hour)
		}
		objs = append(objs, o)
	}
	// A third target pod, started a minute ago: inside the store's
	// window, since the store's one pod was created 2m ago and is not
	// Ready yet.
	late := startedAt(calleeEnv(apiPod("api-"+hash+"-ccccc", false)), time.Minute)
	store := readySince(startedAt(clientPod("data", "store-5d8f-s1", "store", "X", "y"), 2*time.Minute), 0)
	store.Labels["app"] = "store"
	cache := readySince(startedAt(clientPod(ns, "cache-0", "", "X", "y"), 2*time.Hour), 2*time.Hour)
	cache.Labels = map[string]string{"app": "cache"}
	cache.OwnerReferences = []metav1.OwnerReference{{Kind: "StatefulSet", Name: "cache", Controller: ptr(true)}}
	svc := func(namespace, name string) *corev1.Service {
		return &corev1.Service{
			ObjectMeta: metav1.ObjectMeta{Namespace: namespace, Name: name, CreationTimestamp: metav1.NewTime(fixedNow.Add(-svcAge))},
			Spec:       corev1.ServiceSpec{Selector: map[string]string{"app": name}},
		}
	}
	return append(objs, late, store, cache, svc("data", "store"), svc(ns, "cache"))
}

// TestBundleNamesTheServicesItCalls (#941): the target's env names two
// Services that exist, one in another namespace and one by bare name in
// its own; each is a callee line with the workload behind it, its
// readiness, and the target pods that started while it had no Ready pod.
func TestBundleNamesTheServicesItCalls(t *testing.T) {
	res := runBundle(t, fake.NewClientset(calleeObjects(2*time.Hour)...))
	wantSuffixes(t, relationLines(res.Stdout, "callee"), []string{
		"namespace=data kind_of_object=Deployment name=store section=radius relation=callee hop=1 via=env service=Service/data/store env_vars=STORE_URL ready=0/1 target_started_before_ready=api-" + hash + "-ccccc",
		"namespace=prod kind_of_object=StatefulSet name=cache section=radius relation=callee hop=1 via=env service=Service/prod/cache env_vars=CACHE_ADDR ready=1/1",
	})
	if head := lineOf(res.Stdout, "bundle.target"); strings.Contains(head, "skipped=") {
		t.Errorf("nothing was refused:\n%s", head)
	}
}

// TestBundleCalleeReadRefused: a credential refused the other
// namespace's Services still gets the bundle, with callees on skipped=
// and only the callee it could read.
func TestBundleCalleeReadRefused(t *testing.T) {
	cs := fake.NewClientset(calleeObjects(2 * time.Hour)...)
	cs.PrependReactor("list", "services", func(a k8stesting.Action) (bool, runtime.Object, error) {
		if a.GetNamespace() != "data" {
			return false, nil, nil
		}
		return true, nil, apierrors.NewForbidden(schema.GroupResource{Resource: "services"}, "", nil)
	})
	res := runBundle(t, cs)
	head := lineOf(res.Stdout, "bundle.target")
	if !strings.Contains(head, "skipped=callees") || !strings.Contains(head, "partial bundle") {
		t.Errorf("head should name the refused callee read:\n%s", head)
	}
	if got := relationLines(res.Stdout, "callee"); len(got) != 1 || !strings.Contains(got[0], "service=Service/prod/cache") {
		t.Errorf("only the readable callee:\n%s", strings.Join(got, "\n"))
	}
}

// TestBundleNoEnvHostNoCalleeRead: env without a host makes no read
// outside the List pass.
func TestBundleNoEnvHostNoCalleeRead(t *testing.T) {
	cs := fake.NewClientset(healthyAPI()...)
	reads := 0
	cs.PrependReactor("list", "services", func(a k8stesting.Action) (bool, runtime.Object, error) {
		if a.GetNamespace() != ns {
			reads++
		}
		return false, nil, nil
	})
	runBundle(t, cs)
	if reads != 0 {
		t.Errorf("Service Lists outside the target namespace = %d, want 0", reads)
	}
}

// TestBundleCalleeFirstDeployFlagsNothing: the store's Service is as new
// as its pod, so the target pods starting beside it are no outage.
func TestBundleCalleeFirstDeployFlagsNothing(t *testing.T) {
	res := runBundle(t, fake.NewClientset(calleeObjects(2*time.Minute)...))
	got := relationLines(res.Stdout, "callee")
	if len(got) != 2 {
		t.Fatalf("callee lines = %d, want 2:\n%s", len(got), strings.Join(got, "\n"))
	}
	for _, l := range got {
		if strings.Contains(l, "target_started_before_ready") {
			t.Errorf("a first deploy is no outage:\n%s", l)
		}
	}
}
