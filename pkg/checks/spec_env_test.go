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

// #910: env_shadows, the variable set more than once and which source
// wins.

import (
	"fmt"
	"strings"
	"testing"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/go-steer/k8s-lookout/pkg/checks"
	"github.com/go-steer/k8s-lookout/pkg/checks/checktest"
	"github.com/go-steer/k8s-lookout/pkg/emit"
)

func TestEnvShadows(t *testing.T) {
	keys := map[string][]string{
		"ConfigMap/app":   {"DB_HOST", "DB_PORT", "MODE"},
		"ConfigMap/later": {"MODE"},
		"Secret/creds":    {"TOKEN"},
	}
	resolve := func(kind, name string) ([]string, bool) {
		k, ok := keys[kind+"/"+name]
		return k, ok
	}
	cm := func(name string) checks.EnvSource { return checks.EnvSource{Kind: "ConfigMap", Name: name} }
	for _, tc := range []struct {
		name string
		env  []string
		from []checks.EnvSource
		keys checks.EnvKeys
		want string
	}{
		{name: "nothing set twice", env: []string{"A", "B"}, from: []checks.EnvSource{cm("app")}, keys: resolve},
		{name: "env over ConfigMap", env: []string{"DB_HOST"}, from: []checks.EnvSource{cm("app")}, keys: resolve,
			want: "DB_HOST(env over ConfigMap/app)"},
		{name: "duplicate env, last wins", env: []string{"X", "Y", "X"},
			want: "X(env over earlier env)"},
		{name: "env twice over a ConfigMap key", env: []string{"DB_HOST", "DB_HOST"}, from: []checks.EnvSource{cm("app")}, keys: resolve,
			want: "DB_HOST(env over earlier env+ConfigMap/app)"},
		{name: "later envFrom over earlier", from: []checks.EnvSource{cm("app"), cm("later")}, keys: resolve,
			want: "MODE(ConfigMap/later over ConfigMap/app)"},
		{name: "prefix applied", env: []string{"APP_TOKEN", "TOKEN"},
			from: []checks.EnvSource{{Kind: "Secret", Name: "creds", Prefix: "APP_"}}, keys: resolve,
			want: "APP_TOKEN(env over Secret/creds)"},
		{name: "unread source adds nothing", env: []string{"DB_HOST"}, from: []checks.EnvSource{cm("unread")}, keys: resolve},
		{name: "no resolver: envFrom ignored", env: []string{"DB_HOST"}, from: []checks.EnvSource{cm("app")}},
		{name: "same source listed twice", from: []checks.EnvSource{cm("later"), cm("later")}, keys: resolve},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := checks.EnvShadows(tc.env, tc.from, tc.keys); got != tc.want {
				t.Errorf("EnvShadows = %q, want %q", got, tc.want)
			}
		})
	}
}

func TestEnvShadowsBounded(t *testing.T) {
	var env []string
	for i := range 11 {
		v := fmt.Sprintf("V%02d", i)
		env = append(env, v, v)
	}
	got := checks.EnvShadows(env, nil, nil)
	if n := strings.Count(got, "(env over earlier env)"); n != 8 || !strings.HasSuffix(got, ",+3 more") {
		t.Errorf("EnvShadows = %q, want the first 8 then +3 more", got)
	}
}

// TestSpecEnvShadowsDuplicateEnvOnly: `triage spec` reads the one
// object, so it reports the duplicate env entry but not the envFrom
// ConfigMap the same variable also comes from — it did not read that
// ConfigMap's keys, and does not guess. The shadowed and the winning
// values stay out of env_shadows; env= masks the credential one as it
// always has.
func TestSpecEnvShadowsDuplicateEnvOnly(t *testing.T) {
	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Namespace: "prod", Name: "reconciler-0"},
		Spec: corev1.PodSpec{Containers: []corev1.Container{{
			Name: "reconciler", Image: "registry.example.com/reconciler:v1",
			EnvFrom: []corev1.EnvFromSource{{ConfigMapRef: &corev1.ConfigMapEnvSource{
				LocalObjectReference: corev1.LocalObjectReference{Name: "reconciler-config"}}}},
			Env: []corev1.EnvVar{
				{Name: "DB_HOST", Value: "db.prod.svc"},
				{Name: "API_TOKEN", Value: leakMarker + "_first"},
				{Name: "API_TOKEN", Value: leakMarker + "_second"},
			},
		}}},
	}
	cm := &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Namespace: "prod", Name: "reconciler-config"},
		Data: map[string]string{"DB_HOST": "db-cm.prod.svc"}}
	res := checktest.Run(t, specCmd(pod, cm), "Pod/prod/reconciler-0")
	if res.Code != emit.ExitData {
		t.Fatalf("exit = %d, stderr: %s", res.Code, res.Stderr)
	}
	want := ` env="DB_HOST=db.prod.svc,API_TOKEN=[REDACTED],API_TOKEN=[REDACTED]" env_from=configMapRef:reconciler-config env_shadows="API_TOKEN(env over earlier env)"`
	if !strings.Contains(res.Stdout, want) {
		t.Errorf("spec.container lacks %s:\n%s", want, res.Stdout)
	}
	if strings.Contains(res.Stdout, "ConfigMap/reconciler-config") || strings.Contains(res.Stdout, "db-cm") {
		t.Errorf("triage spec attributed a ConfigMap it did not read:\n%s", res.Stdout)
	}
	assertNoLeak(t, res.Stdout)
	checktest.VerifyContract(t, specCmd(pod, cm), "Pod/prod/reconciler-0")
}
