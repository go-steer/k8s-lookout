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

package logs

import (
	"strings"
	"testing"

	"k8s.io/client-go/kubernetes/fake"

	"github.com/go-steer/k8s-lookout/pkg/checks/checktest"
	"github.com/go-steer/k8s-lookout/pkg/emit"
)

func TestParseAuthz(t *testing.T) {
	for _, tc := range []struct {
		name, line string
		want       authzDenial
		ok         bool
	}{
		{
			name: "client-go list, own namespace",
			line: `E0701 08:00:01 reflector.go:147] failed to list *v1.ConfigMap: configmaps is forbidden: User "system:serviceaccount:reports:scheduler" cannot list resource "configmaps" in API group "" in the namespace "reports"`,
			want: authzDenial{serviceAccount: "scheduler", verb: "list", resource: "configmaps", scope: "namespace/reports"},
			ok:   true,
		},
		{
			name: "named object in a group, another namespace's ServiceAccount",
			line: `deployments.apps "web" is forbidden: User "system:serviceaccount:ops:deployer" cannot patch resource "deployments" in API group "apps" in the namespace "web"`,
			want: authzDenial{serviceAccount: "ops/deployer", verb: "patch", resource: "deployments.apps", scope: "namespace/web"},
			ok:   true,
		},
		{
			name: "cluster scope",
			line: `nodes is forbidden: User "system:serviceaccount:reports:scheduler" cannot list resource "nodes" in API group "" at the cluster scope`,
			want: authzDenial{serviceAccount: "scheduler", verb: "list", resource: "nodes", scope: "cluster"},
			ok:   true,
		},
		{
			name: "JSON-escaped Status body (Python client)",
			line: `HTTP response body: {"kind":"Status","apiVersion":"v1","status":"Failure","message":"pods \"x\" is forbidden: User \"system:serviceaccount:reports:scheduler\" cannot get resource \"pods/log\" in API group \"\" in the namespace \"reports\"","reason":"Forbidden","code":403}`,
			want: authzDenial{serviceAccount: "scheduler", verb: "get", resource: "pods/log", scope: "namespace/reports"},
			ok:   true,
		},
		{
			name: "anonymous: no token sent",
			line: `secrets is forbidden: User "system:anonymous" cannot list resource "secrets" in API group "" in the namespace "reports"`,
			want: authzDenial{user: "system:anonymous", verb: "list", resource: "secrets", scope: "namespace/reports"},
			ok:   true,
		},
		{name: "client-go bare 403", line: `error: the server does not allow access to the requested resource`, ok: true},
		{name: "python bare 403", line: `kubernetes.client.exceptions.ApiException: (403)`, ok: true},
		{name: "fabric8", line: `Message: Forbidden!Configured service account doesn't have access. Service account may have been revoked.`, ok: true},
		{name: "an app's own 403 is not the API server", line: `10.0.0.7 - - "GET /admin HTTP/1.1" 403 12 "-" "curl/8.0"`},
		{name: "ordinary error", line: `ERROR cannot connect to database`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got, ok := parseAuthz(tc.line, "reports")
			if ok != tc.ok || got != tc.want {
				t.Errorf("parseAuthz = %+v, %v; want %+v, %v", got, ok, tc.want, tc.ok)
			}
		})
	}
}

// An API refusal surfaces as a log.template with reason APIForbidden
// and the refusal's fields, error-ish whatever level it was logged at
// (here: none), so the template cap cannot drop it under chatty info
// lines.
func TestTriageLogsSurfacesAPIForbidden(t *testing.T) {
	cs := fake.NewClientset(pod("reports", "scheduler-0", "app", nil))
	var lines []string
	for i := 0; i < 5; i++ {
		lines = append(lines, `2026-07-24T09:00:0`+string(rune('0'+i))+`.000000000Z INFO tick `+strings.Repeat("x", i+1)+` done`)
	}
	lines = append(lines,
		`2026-07-24T09:00:10.000000000Z configmaps is forbidden: User "system:serviceaccount:reports:scheduler" cannot list resource "configmaps" in API group "" in the namespace "reports"`,
		`2026-07-24T09:00:20.000000000Z configmaps is forbidden: User "system:serviceaccount:reports:scheduler" cannot watch resource "configmaps" in API group "" in the namespace "reports"`,
	)
	logs := &fakeLogs{streams: map[string]string{"reports/scheduler-0/app": strings.Join(lines, "\n") + "\n"}}
	c := New(deps(cs, logs))
	res := checktest.Run(t, c, "--pod=scheduler-0", "--namespace=reports", "--max-templates=1")
	if res.Code != emit.ExitData {
		t.Fatalf("exit %d, stderr: %s", res.Code, res.Stderr)
	}
	first := strings.SplitN(res.Stdout, "\n", 2)[0]
	for _, want := range []string{"kind=log.template", "severity=warning", "reason=APIForbidden", "count=2", "service_account=scheduler", "verb=list,watch", "resource=configmaps", "api_scope=namespace/reports"} {
		if !strings.Contains(first, want) {
			t.Errorf("first finding missing %q: %s", want, first)
		}
	}
	checktest.VerifyContract(t, c, "--pod=scheduler-0", "--namespace=reports")
}
