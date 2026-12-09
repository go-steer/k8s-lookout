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

package inventory

import (
	"context"
	"strings"
	"testing"
	"time"

	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/discovery"
	"k8s.io/client-go/dynamic"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/kubernetes/fake"
	"k8s.io/client-go/kubernetes/scheme"

	"github.com/go-steer/k8s-lookout/pkg/checks/checktest"
)

// deleted marks u deleted d ago, held by finalizers.
func deleted(u *unstructured.Unstructured, d time.Duration, finalizers ...string) *unstructured.Unstructured {
	meta := u.Object["metadata"].(map[string]any)
	meta["deletionTimestamp"] = ago(d)
	if len(finalizers) > 0 {
		fs := make([]any, len(finalizers))
		for i, f := range finalizers {
			fs[i] = f
		}
		meta["finalizers"] = fs
	}
	return u
}

// TestRowsOfObjectsBeingDeletedSayWhatHoldsThem is #908 on the
// listing: kubectl shows a claim stuck in deletion as Terminating; this
// row says for how long and which finalizers hold it, on the typed and
// the dynamic path alike. A finalizer on an object nobody deleted is
// not shown.
func TestRowsOfObjectsBeingDeletedSayWhatHoldsThem(t *testing.T) {
	objs := []*unstructured.Unstructured{
		deleted(obj("v1", "PersistentVolumeClaim", "db", "data-pg-1", time.Hour, map[string]any{
			"status": map[string]any{"phase": "Bound"},
		}), 9*time.Minute, "kubernetes.io/pvc-protection"),
		obj("v1", "PersistentVolumeClaim", "db", "data-pg-0", time.Hour, map[string]any{
			"metadata": map[string]any{"name": "data-pg-0", "namespace": "db", "creationTimestamp": ago(time.Hour),
				"finalizers": []any{"kubernetes.io/pvc-protection"}},
			"status": map[string]any{"phase": "Bound"},
		}),
		deleted(obj("v1", "Pod", "db", "pg-1", time.Hour, map[string]any{
			"spec":   map[string]any{"containers": []any{map[string]any{"name": "pg", "image": "postgres:16"}}},
			"status": map[string]any{"phase": "Succeeded"},
		}), 8*time.Minute, "example.com/backup-guard"),
	}
	typedObjs := make([]runtime.Object, 0, len(objs))
	for _, u := range objs {
		typed, err := scheme.Scheme.New(u.GroupVersionKind())
		if err != nil {
			t.Fatal(err)
		}
		if err := runtime.DefaultUnstructuredConverter.FromUnstructured(u.DeepCopy().Object, typed); err != nil {
			t.Fatal(err)
		}
		typedObjs = append(typedObjs, typed)
	}
	typedClient := fake.NewClientset(typedObjs...)
	typedCmd := newCommand(Deps{
		Client: func(context.Context) (kubernetes.Interface, error) { return typedClient, nil },
		Dynamic: func(context.Context) (dynamic.Interface, error) {
			t.Fatal("typed listing reached the dynamic client")
			return nil, nil
		},
		Discovery: func(context.Context) (discovery.DiscoveryInterface, error) {
			t.Fatal("typed listing reached discovery")
			return nil, nil
		},
	}, func() time.Time { return testNow })

	args := []string{"--namespace=db", "--kinds=pods,persistentvolumeclaims"}
	dyn := checktest.Run(t, listCmd(t, objs...), args...)
	typed := checktest.Run(t, typedCmd, args...)
	if dyn.Stdout != typed.Stdout {
		t.Fatalf("typed vs dynamic:\n--- typed ---\n%s\n--- dynamic ---\n%s", typed.Stdout, dyn.Stdout)
	}
	rows := map[string]string{}
	for _, l := range findingLines(t, typed.Stdout) {
		name, _ := field(l, "name")
		rows[name] = l
	}
	if l := rows["data-pg-1"]; !strings.HasSuffix(l, " deleting_for=9m0s finalizers=kubernetes.io/pvc-protection") {
		t.Errorf("deleting claim row = %q", l)
	}
	if l := rows["pg-1"]; !strings.Contains(l, " status=Terminating ") || !strings.HasSuffix(l, " deleting_for=8m0s finalizers=example.com/backup-guard") {
		t.Errorf("deleting pod row = %q", l)
	}
	if l := rows["data-pg-0"]; strings.Contains(l, "finalizers=") || strings.Contains(l, "deleting_for=") {
		t.Errorf("a claim nobody deleted carries no deletion fields: %q", l)
	}
	checktest.VerifyContract(t, typedCmd, args...)
}
