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
	"context"
	"strings"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	fakediscovery "k8s.io/client-go/discovery/fake"
	"k8s.io/client-go/dynamic"
	dynamicfake "k8s.io/client-go/dynamic/fake"
	"k8s.io/client-go/kubernetes"
	k8sfake "k8s.io/client-go/kubernetes/fake"

	"github.com/go-steer/k8s-lookout/pkg/checks"
	"github.com/go-steer/k8s-lookout/pkg/checks/checktest"
	"github.com/go-steer/k8s-lookout/pkg/emit"
)

var deletionNow = time.Date(2026, 7, 24, 10, 0, 0, 0, time.UTC)

func TestDeletionFields(t *testing.T) {
	if got := checks.DeletionFields(time.Time{}, []string{"a"}, deletionNow); got != nil {
		t.Errorf("an object not being deleted gets no fields, got %v", got)
	}
	got := checks.DeletionFields(deletionNow.Add(-90*time.Second-300*time.Millisecond), nil, deletionNow)
	if len(got) != 1 || got[0] != (emit.Field{Key: "deleting_for", Value: "1m30s"}) {
		t.Errorf("no finalizers: got %v, want deleting_for=1m30s alone", got)
	}
	if got := checks.DeletingFor(deletionNow.Add(20*time.Second), deletionNow); got != "0s" {
		t.Errorf("inside a pod's grace period deleting_for = %q, want 0s", got)
	}
	fins := []string{"a", "b", "c", "d", "e", "f", "g"}
	if got := checks.FinalizerList(fins); got != "a,b,c,d,e,+2 more" {
		t.Errorf("FinalizerList = %q", got)
	}
	if checks.DeletionStuck(deletionNow.Add(-59*time.Second), deletionNow) || !checks.DeletionStuck(deletionNow.Add(-time.Minute), deletionNow) {
		t.Error("DeletionStuck must turn at StuckDeletionAfter")
	}
}

// TestSpecSaysWhatHoldsADeletion is #908 on `triage spec` (and so on
// the bundle's spec section): an object being deleted carries
// deleting_for= and its finalizers by raw name; the same finalizer on
// an object nobody deleted is not news and stays out.
func TestSpecSaysWhatHoldsADeletion(t *testing.T) {
	deleted := metav1.NewTime(deletionNow.Add(-12 * time.Minute))
	pvc := &corev1.PersistentVolumeClaim{
		ObjectMeta: metav1.ObjectMeta{
			Namespace: "db", Name: "data-pg-0",
			DeletionTimestamp: &deleted,
			Finalizers:        []string{"kubernetes.io/pvc-protection"},
		},
		Status: corev1.PersistentVolumeClaimStatus{Phase: corev1.ClaimBound},
	}
	live := &corev1.PersistentVolumeClaim{
		ObjectMeta: metav1.ObjectMeta{Namespace: "db", Name: "data-pg-1", Finalizers: []string{"kubernetes.io/pvc-protection"}},
		Status:     corev1.PersistentVolumeClaimStatus{Phase: corev1.ClaimBound},
	}
	cmd := func() checks.Command {
		client := k8sfake.NewSimpleClientset(pvc, live)
		return checks.SpecCommand(checks.SpecDeps{
			Typed: func(context.Context) (kubernetes.Interface, error) { return client, nil },
			Now:   func() time.Time { return deletionNow },
		})
	}
	res := checktest.Run(t, cmd(), "pvc/db/data-pg-0")
	if res.Code != emit.ExitData {
		t.Fatalf("exit = %d, stderr: %s", res.Code, res.Stderr)
	}
	if !strings.Contains(res.Stdout, "deleting_for=12m0s finalizers=kubernetes.io/pvc-protection") {
		t.Errorf("deleting PVC must carry deleting_for and its finalizer:\n%s", res.Stdout)
	}
	checktest.VerifyContract(t, cmd(), "pvc/db/data-pg-0")

	res = checktest.Run(t, cmd(), "pvc/db/data-pg-1")
	if strings.Contains(res.Stdout, "finalizers=") || strings.Contains(res.Stdout, "deleting_for=") {
		t.Errorf("a PVC nobody deleted carries no deletion fields:\n%s", res.Stdout)
	}
}

// TestSpecTerminatingNamespaceNamesWhatRemains: a namespace stuck
// Terminating says what is left in it through its
// NamespaceContentRemaining and NamespaceFinalizersRemaining
// conditions, abnormal at True — the polarity the renderer had
// backwards, showing them only once they cleared.
func TestSpecTerminatingNamespaceNamesWhatRemains(t *testing.T) {
	gvr := schema.GroupVersionResource{Version: "v1", Resource: "namespaces"}
	ns := &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "v1",
		"kind":       "Namespace",
		"metadata": map[string]any{
			"name":              "legacy",
			"deletionTimestamp": deletionNow.Add(-2 * time.Hour).Format(time.RFC3339),
		},
		"spec": map[string]any{"finalizers": []any{"kubernetes"}},
		"status": map[string]any{
			"phase": "Terminating",
			"conditions": []any{
				map[string]any{"type": "NamespaceDeletionDiscoveryFailure", "status": "False", "reason": "ResourcesDiscovered"},
				map[string]any{"type": "NamespaceContentRemaining", "status": "True", "reason": "SomeResourcesRemain",
					"message": "Some resources are remaining: widgets.example.com has 1 resource instances"},
				map[string]any{"type": "NamespaceFinalizersRemaining", "status": "True", "reason": "SomeFinalizersRemain",
					"message": "Some content in the namespace has finalizers remaining: example.com/widget-cleanup in 1 resource instances"},
			},
		},
	}}
	resources := []*metav1.APIResourceList{{
		GroupVersion: "v1",
		APIResources: []metav1.APIResource{{Name: "namespaces", Kind: "Namespace", Namespaced: false}},
	}}
	cmd := func() checks.Command {
		client := k8sfake.NewSimpleClientset()
		client.Discovery().(*fakediscovery.FakeDiscovery).Resources = resources
		dyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(),
			map[schema.GroupVersionResource]string{gvr: "NamespaceList"}, ns.DeepCopy())
		return checks.SpecCommand(checks.SpecDeps{
			Typed:   func(context.Context) (kubernetes.Interface, error) { return client, nil },
			Dynamic: func(context.Context) (dynamic.Interface, error) { return dyn, nil },
			Now:     func() time.Time { return deletionNow },
		})
	}
	res := checktest.Run(t, cmd(), "Namespace/legacy")
	if res.Code != emit.ExitData {
		t.Fatalf("exit = %d, stderr: %s", res.Code, res.Stdout+res.Stderr)
	}
	for _, want := range []string{
		"phase=Terminating", "deleting_for=2h0m0s",
		`condition="NamespaceContentRemaining=True"`, "widgets.example.com has 1 resource instances",
		`condition="NamespaceFinalizersRemaining=True"`, "example.com/widget-cleanup",
	} {
		if !strings.Contains(res.Stdout, want) {
			t.Errorf("missing %q:\n%s", want, res.Stdout)
		}
	}
	if strings.Contains(res.Stdout, "NamespaceDeletionDiscoveryFailure") {
		t.Errorf("a Failure condition at False is healthy:\n%s", res.Stdout)
	}
	checktest.VerifyContract(t, cmd(), "Namespace/legacy")
}
