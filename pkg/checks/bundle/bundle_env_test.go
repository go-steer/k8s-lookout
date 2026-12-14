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

// #910: which source sets a variable the container names twice.

import (
	"context"
	"strings"
	"testing"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/kubernetes/fake"

	"github.com/go-steer/k8s-lookout/pkg/checks/bundle"
	"github.com/go-steer/k8s-lookout/pkg/checks/checktest"
	"github.com/go-steer/k8s-lookout/pkg/emit"
)

// Values planted in the fixture: a ConfigMap value, which the spec
// section's spec.config_data line shows, and a Secret value, which
// must never reach output.
const (
	envCMValue     = "db-from-configmap.prod.svc"
	envSecretValue = "Zx9qLm2Vt7Rk4Hs8Wn3Pb6Yc"
)

// envObjects: Deployment reconciler whose container sets DB_HOST in
// env and gets it from ConfigMap/reconciler-config too; sets
// LOG_LEVEL twice in env; and takes APP_TOKEN from a prefixed Secret
// as well as from env. The sidecar sets everything once.
func envObjects() []runtime.Object {
	tpl := corev1.PodSpec{Containers: []corev1.Container{
		{
			Name: "reconciler", Image: "registry.example.com/reconciler:v1",
			EnvFrom: []corev1.EnvFromSource{
				{ConfigMapRef: &corev1.ConfigMapEnvSource{LocalObjectReference: corev1.LocalObjectReference{Name: "reconciler-config"}}},
				{Prefix: "APP_", SecretRef: &corev1.SecretEnvSource{LocalObjectReference: corev1.LocalObjectReference{Name: "reconciler-creds"}}},
			},
			Env: []corev1.EnvVar{
				{Name: "DB_HOST", Value: "db-old.prod.svc"},
				{Name: "LOG_LEVEL", Value: "info"},
				{Name: "APP_TOKEN", Value: "placeholder"},
				{Name: "LOG_LEVEL", Value: "debug"},
			},
		},
		{
			Name: "sidecar", Image: "registry.example.com/sidecar:v1",
			EnvFrom: []corev1.EnvFromSource{
				{ConfigMapRef: &corev1.ConfigMapEnvSource{LocalObjectReference: corev1.LocalObjectReference{Name: "reconciler-config"}}},
			},
			Env: []corev1.EnvVar{{Name: "SIDECAR_PORT", Value: "9090"}},
		},
	}}
	dep := &appsv1.Deployment{
		ObjectMeta: metav1.ObjectMeta{Namespace: ns, Name: "reconciler"},
		Spec: appsv1.DeploymentSpec{
			Replicas: ptr(int32(1)),
			Selector: &metav1.LabelSelector{MatchLabels: map[string]string{"app": "reconciler"}},
			Template: corev1.PodTemplateSpec{ObjectMeta: metav1.ObjectMeta{Labels: map[string]string{"app": "reconciler"}}, Spec: tpl},
		},
		Status: appsv1.DeploymentStatus{Replicas: 1, ReadyReplicas: 1, UpdatedReplicas: 1, AvailableReplicas: 1},
	}
	rs := &appsv1.ReplicaSet{
		ObjectMeta: metav1.ObjectMeta{Namespace: ns, Name: "reconciler-5f6",
			Annotations:     map[string]string{"deployment.kubernetes.io/revision": "1"},
			OwnerReferences: []metav1.OwnerReference{{Kind: "Deployment", Name: "reconciler", Controller: ptr(true)}}},
		Spec: appsv1.ReplicaSetSpec{Replicas: ptr(int32(1)), Template: dep.Spec.Template},
	}
	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Namespace: ns, Name: "reconciler-5f6-aaaaa", UID: types.UID("uid-reconciler"),
			Labels:          map[string]string{"app": "reconciler"},
			OwnerReferences: []metav1.OwnerReference{{Kind: "ReplicaSet", Name: "reconciler-5f6", Controller: ptr(true)}}},
		Spec: *tpl.DeepCopy(),
		Status: corev1.PodStatus{Phase: corev1.PodRunning, StartTime: ptr(metav1.NewTime(fixedNow.Add(-time.Hour))),
			Conditions: []corev1.PodCondition{{Type: corev1.PodReady, Status: corev1.ConditionTrue}},
			ContainerStatuses: []corev1.ContainerStatus{
				{Name: "reconciler", Ready: true}, {Name: "sidecar", Ready: true}}},
	}
	pod.Spec.NodeName = "node-1"
	return []runtime.Object{
		dep, rs, pod, node(), serviceAccount(),
		&corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Namespace: ns, Name: "reconciler-config"},
			Data:       map[string]string{"DB_HOST": envCMValue, "DB_PORT": "5432"},
			BinaryData: map[string][]byte{"LOG_LEVEL": []byte("trace")}}, // binaryData never reaches env
		&corev1.Secret{ObjectMeta: metav1.ObjectMeta{Namespace: ns, Name: "reconciler-creds"},
			Data: map[string][]byte{"TOKEN": []byte(envSecretValue)}},
	}
}

func envLogs() *fakeLogs {
	return &fakeLogs{streams: map[string]string{
		"prod/reconciler-5f6-aaaaa/reconciler": "",
		"prod/reconciler-5f6-aaaaa/sidecar":    "",
	}}
}

func containerLine(t *testing.T, stdout, container string) string {
	t.Helper()
	for _, l := range strings.Split(stdout, "\n") {
		if strings.HasPrefix(l, "kind=spec.container ") && strings.Contains(l, " container="+container+" ") {
			return l
		}
	}
	t.Fatalf("no spec.container for %s in:\n%s", container, stdout)
	return ""
}

// TestBundleEnvShadows is the ho2-reconciler shape: the spec.container
// says the env entry, not the ConfigMap, sets DB_HOST — beside env_from,
// names only — and the ConfigMap's own value follows on a
// spec.config_data line, so both values are on the page. The Secret's
// value never is.
func TestBundleEnvShadows(t *testing.T) {
	res := checktest.Run(t, testCommand(envLogs(), envObjects()...), "--workload=Deployment/prod/reconciler")
	if res.Code != emit.ExitData {
		t.Fatalf("exit %d: %s", res.Code, res.Stderr)
	}
	spec := containerLine(t, res.Stdout, "reconciler")
	want := ` env_from="configMapRef:reconciler-config,secretRef:reconciler-creds(prefix=APP_)"` +
		` env_shadows="APP_TOKEN(env over Secret/reconciler-creds),DB_HOST(env over ConfigMap/reconciler-config),LOG_LEVEL(env over earlier env)"`
	if !strings.Contains(spec, want) {
		t.Errorf("spec.container lacks %s:\n%s", want, spec)
	}
	if side := containerLine(t, res.Stdout, "sidecar"); strings.Contains(side, "env_shadows") {
		t.Errorf("sidecar sets every variable once, yet: %s", side)
	}
	for _, v := range []string{envSecretValue, "trace"} {
		if strings.Contains(res.Stdout, v) {
			t.Errorf("value %q reached the bundle:\n%s", v, res.Stdout)
		}
	}
	if want := "kind=spec.config_data severity=info namespace=prod kind_of_object=ConfigMap name=reconciler-config section=spec data_key=DB_HOST data_value=" + envCMValue; !strings.Contains(res.Stdout, want) {
		t.Errorf("bundle lacks the shadowed ConfigMap value %s:\n%s", want, res.Stdout)
	}
}

// TestBundleEnvShadowsSourceRefused: a credential that cannot list
// Secrets still sees the ConfigMap shadow and the duplicate env entry;
// the Secret's keys are unknown, so APP_TOKEN is left out rather than
// guessed, and the head names the refused read.
func TestBundleEnvShadowsSourceRefused(t *testing.T) {
	cs := fake.NewClientset(envObjects()...)
	checktest.RefuseRead(&cs.Fake, schema.GroupResource{Resource: "secrets"})
	cmd := bundle.New(bundle.Deps{
		Client: func(context.Context) (kubernetes.Interface, error) { return cs, nil },
		Logs:   envLogs(),
		Now:    func() time.Time { return fixedNow },
	})
	res := checktest.Run(t, cmd, "--workload=Deployment/prod/reconciler")
	if res.Code != emit.ExitData {
		t.Fatalf("exit %d: %s", res.Code, res.Stderr)
	}
	spec := containerLine(t, res.Stdout, "reconciler")
	if want := ` env_shadows="DB_HOST(env over ConfigMap/reconciler-config),LOG_LEVEL(env over earlier env)"`; !strings.Contains(spec, want) {
		t.Errorf("spec.container lacks %s:\n%s", want, spec)
	}
	if head := bundleLine(t, res.Stdout, "bundle.target", "reconciler"); !strings.Contains(head, "skipped=secrets") {
		t.Errorf("head does not name the refused read: %s", head)
	}
}
