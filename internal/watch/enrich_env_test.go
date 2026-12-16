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

package watch

import (
	"context"
	"strings"
	"testing"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes/fake"
)

// TestEnrich_ScopedPath_EnvShadows: the enrichment bundle's spec
// section says, as `lookout bundle` does (#910), that an env entry
// overrides the envFrom ConfigMap key of the same name, and carries the
// ConfigMap's value only where the CLI does: its spec.config_data line
// (#926), masked by the same sanitizer.
func TestEnrich_ScopedPath_EnvShadows(t *testing.T) {
	t.Parallel()
	dep := enrichDeployment()
	c := &dep.Spec.Template.Spec.Containers[0]
	c.EnvFrom = []corev1.EnvFromSource{{ConfigMapRef: &corev1.ConfigMapEnvSource{
		LocalObjectReference: corev1.LocalObjectReference{Name: "api-env"}}}}
	c.Env = []corev1.EnvVar{{Name: "DB_HOST", Value: "db-override.svc"}}
	cm := &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Namespace: enrichNS, Name: "api-env"},
		Data: map[string]string{"DB_HOST": "db-from-configmap.svc"}}
	cs := fake.NewClientset(dep, enrichReplicaSet(), enrichPod(), enrichNode(), cm)
	e := testEnricher(newMetrics(), cs, enrichLogFixture())

	b := e.Incident(context.Background(), crashSignal())

	want := ` env_from=configMapRef:api-env env_shadows="DB_HOST(env over ConfigMap/api-env)"`
	if !strings.Contains(b, want) {
		t.Errorf("enrichment spec section lacks %s:\n%s", want, b)
	}
	for _, l := range strings.Split(b, "\n") {
		if strings.Contains(l, "db-from-configmap") && !strings.HasPrefix(l, "kind=spec.config_data ") {
			t.Errorf("a ConfigMap value outside its spec.config_data line:\n%s", l)
		}
	}
	if !strings.Contains(b, "kind=spec.config_data ") || !strings.Contains(b, " data_key=DB_HOST data_value=db-from-configmap.svc") {
		t.Errorf("enrichment spec section lacks the ConfigMap's config_data line:\n%s", b)
	}
}
