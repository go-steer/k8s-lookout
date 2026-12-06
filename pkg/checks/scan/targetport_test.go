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

package scan_test

// #900: a Service whose named targetPort no container declares routes
// nothing, while every pod is Running and Ready and every rollout is
// Available — nothing for stage 1 to flag. The target-free sweep finds
// it, the way it finds a selector that selects nothing (#331).

import (
	"strings"
	"testing"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/util/intstr"

	"github.com/go-steer/k8s-lookout/pkg/checks/checktest"
	"github.com/go-steer/k8s-lookout/pkg/emit"
)

func targetPortObjects() []runtime.Object {
	labels := map[string]string{"app": "search"}
	objs := selectedWorkload("prod", "search", labels)
	objs[2].(*corev1.Pod).Spec.Containers = []corev1.Container{{
		Name:  "search",
		Ports: []corev1.ContainerPort{{Name: "http-api", ContainerPort: 8080}},
	}}
	svc := service("prod", "search", labels)
	svc.Spec.Ports = []corev1.ServicePort{{Name: "web", Port: 80, TargetPort: intstr.FromString("http")}}
	return append(objs, svc)
}

func TestScan_EdgeSweepFindsAnUnresolvedTargetPort(t *testing.T) {
	c := newScan(t, targetPortObjects(), stage("triage delta", emits()))
	res := checktest.Run(t, c)
	if res.Code != emit.ExitData {
		t.Fatalf("exit %d, stderr: %s", res.Code, res.Stderr)
	}
	want := `kind=edge.target_port_unresolved severity=critical namespace=prod kind_of_object=Service name=search reason=TargetPortNotFound message="targetPort http (port web:80): resolves on 0/1 pods (containers expose http-api:8080) — no traffic reaches them on this port" check="state edges" port=web target_port=http selected=1 resolved=0 container_ports=http-api:8080`
	if !strings.Contains(res.Stdout, want) {
		t.Errorf("stdout missing\n  %s\ngot:\n%s", want, res.Stdout)
	}
	if err := checktest.Verify(c, res.Stdout, emit.FormatLogfmt); err != nil {
		t.Errorf("output contract violated: %v", err)
	}
}

// When stage 1 flags the workload too, the drill-down and the sweep
// both reach the Service; it is reported once, with the workload the
// drill-down traced it from.
func TestScan_UnresolvedTargetPortIsReportedOnce(t *testing.T) {
	c := newScan(t, targetPortObjects(), stage("triage delta", emits(crashloop("prod", "search-rs-0"))))
	res := checktest.Run(t, c)
	if res.Code != emit.ExitData {
		t.Fatalf("exit %d, stderr: %s", res.Code, res.Stderr)
	}
	if got := strings.Count(res.Stdout, "kind=edge.target_port_unresolved"); got != 1 {
		t.Errorf("reported %d times, want 1:\n%s", got, res.Stdout)
	}
	if !strings.Contains(res.Stdout, `check="state edges" workload=Deployment/prod/search port=web`) {
		t.Errorf("the attributed finding should be the one kept:\n%s", res.Stdout)
	}
}
