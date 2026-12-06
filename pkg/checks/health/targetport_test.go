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

package health_test

import (
	"strings"
	"testing"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/util/intstr"

	"github.com/go-steer/k8s-lookout/pkg/checks/checktest"
)

// #900: a Service whose named targetPort no container declares routes
// nothing while its selector selects Ready pods; the Service routing
// category says so, and the pod categories stay healthy.
func TestServicesCategoryCatchesAnUnresolvedTargetPort(t *testing.T) {
	web := healthyPod("shop", "web-0")
	web.Labels = map[string]string{"app": "web"}
	web.Spec.Containers = []corev1.Container{{
		Name:  "app",
		Ports: []corev1.ContainerPort{{Name: "http-api", ContainerPort: 8080}},
	}}
	svc := selectingService("shop", "web", "web")
	svc.Spec.Ports[0].TargetPort = intstr.FromString("http")
	cmd := testCommand(web, deployment("shop", "web", 1, 1, nil), svc)
	status, kinds, _ := statusesAndKinds(t, cmd, "--namespace=shop")

	if status["services"] != "degraded" {
		t.Fatalf("services = %q, want degraded", status["services"])
	}
	if got := strings.Join(kinds["services"], ","); got != "edge.target_port_unresolved" {
		t.Errorf("services details = %q, want exactly the one edge.target_port_unresolved", got)
	}
	if status["crashloops"] != "healthy" {
		t.Errorf("crashloops = %q, want healthy", status["crashloops"])
	}
	checktest.VerifyContract(t, cmd, "--namespace=shop")
}
