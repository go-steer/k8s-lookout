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

// The values of the ConfigMaps a target uses, in its spec section.

import (
	"context"
	"strings"
	"testing"
	"time"

	appsv1 "k8s.io/api/apps/v1"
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

func cmRef(name string) corev1.LocalObjectReference {
	return corev1.LocalObjectReference{Name: name}
}

// configObjects: a Deployment reaching four ConfigMaps — a configMap
// volume, a projected source beside the cluster CA bundle, an env
// configMapKeyRef — plus one in the namespace it does not use.
func configObjects() []runtime.Object {
	objs := envObjects()
	for _, o := range objs {
		dep, ok := o.(*appsv1.Deployment)
		if !ok {
			continue
		}
		ps := &dep.Spec.Template.Spec
		ps.Volumes = []corev1.Volume{
			{Name: "files", VolumeSource: corev1.VolumeSource{ConfigMap: &corev1.ConfigMapVolumeSource{LocalObjectReference: cmRef("reconciler-files")}}},
			{Name: "bundle", VolumeSource: corev1.VolumeSource{Projected: &corev1.ProjectedVolumeSource{Sources: []corev1.VolumeProjection{
				{ConfigMap: &corev1.ConfigMapProjection{LocalObjectReference: cmRef("kube-root-ca.crt")}},
				{ConfigMap: &corev1.ConfigMapProjection{LocalObjectReference: cmRef("reconciler-extra")}},
			}}}},
		}
		ps.Containers[1].Env = append(ps.Containers[1].Env, corev1.EnvVar{Name: "MODE", ValueFrom: &corev1.EnvVarSource{
			ConfigMapKeyRef: &corev1.ConfigMapKeySelector{LocalObjectReference: cmRef("reconciler-flags"), Key: "mode"}}})
	}
	cm := func(name string, data map[string]string) *corev1.ConfigMap {
		return &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Namespace: ns, Name: name}, Data: data}
	}
	return append(objs,
		cm("reconciler-files", map[string]string{"app.yaml": "bind: 127.0.0.1\nport: 8080\ndb:\n  password: hunter2\n"}),
		cm("reconciler-extra", map[string]string{"shards": "0,1,2"}),
		cm("reconciler-flags", map[string]string{"mode": "dry-run"}),
		cm("kube-root-ca.crt", map[string]string{"ca.crt": "-----BEGIN CERTIFICATE-----\nMIIB\n-----END CERTIFICATE-----\n"}),
		cm("unrelated", map[string]string{"color": "blue"}),
	)
}

func configDataLines(stdout string) []string {
	var out []string
	for _, l := range strings.Split(stdout, "\n") {
		if strings.HasPrefix(l, "kind=spec.config_data ") {
			out = append(out, l[strings.Index(l, " name=")+1:])
		}
	}
	return out
}

func TestBundleConfigData(t *testing.T) {
	res := checktest.Run(t, testCommand(envLogs(), configObjects()...), "--workload=Deployment/prod/reconciler")
	if res.Code != emit.ExitData {
		t.Fatalf("exit %d: %s", res.Code, res.Stderr)
	}
	want := []string{
		`name=reconciler-files section=spec data_key=app.yaml data_value="bind: 127.0.0.1\nport: 8080\ndb:\n  password: [REDACTED]\n"`,
		`name=reconciler-extra section=spec data_key=shards data_value=0,1,2`,
		`name=reconciler-config section=spec data_key=DB_HOST data_value=` + envCMValue,
		`name=reconciler-config section=spec data_key=DB_PORT data_value=5432`,
		`name=reconciler-flags section=spec data_key=mode data_value=dry-run`,
	}
	got := configDataLines(res.Stdout)
	if strings.Join(got, "\n") != strings.Join(want, "\n") {
		t.Errorf("spec.config_data lines:\n got %q\nwant %q", got, want)
	}
	for _, v := range []string{"hunter2", "BEGIN CERTIFICATE", "color"} {
		if strings.Contains(res.Stdout, v) {
			t.Errorf("%q reached the bundle:\n%s", v, res.Stdout)
		}
	}
}

// TestBundleConfigDataNotRead: a bundle told not to read ConfigMaps
// (--lists) fetches none, and a refused Get adds nothing and fails
// nothing.
func TestBundleConfigDataNotRead(t *testing.T) {
	res := checktest.Run(t, testCommand(envLogs(), configObjects()...), "--workload=Deployment/prod/reconciler", "--lists=all,-configmaps")
	if res.Code != emit.ExitData {
		t.Fatalf("exit %d: %s", res.Code, res.Stderr)
	}
	if got := configDataLines(res.Stdout); len(got) != 0 {
		t.Errorf("--lists=all,-configmaps still rendered values: %q", got)
	}

	cs := fake.NewClientset(configObjects()...)
	cs.PrependReactor("get", "configmaps", func(k8stesting.Action) (bool, runtime.Object, error) {
		return true, nil, apierrors.NewForbidden(schema.GroupResource{Resource: "configmaps"}, "", nil)
	})
	cmd := bundle.New(bundle.Deps{
		Client: func(context.Context) (kubernetes.Interface, error) { return cs, nil },
		Logs:   envLogs(),
		Now:    func() time.Time { return fixedNow },
	})
	res = checktest.Run(t, cmd, "--workload=Deployment/prod/reconciler")
	if res.Code != emit.ExitData {
		t.Fatalf("refused Get: exit %d: %s", res.Code, res.Stderr)
	}
	if got := configDataLines(res.Stdout); len(got) != 0 {
		t.Errorf("refused Get still rendered values: %q", got)
	}
}
