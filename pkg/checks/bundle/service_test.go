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

// Service routing in the bundle (#900): the Service a target was
// resolved from stays in the spec section, and a targetPort that does
// not resolve against the pods' container ports is an edges finding —
// both in the one call.

import (
	"strings"
	"testing"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/util/intstr"

	"github.com/go-steer/k8s-lookout/pkg/checks/checktest"
	"github.com/go-steer/k8s-lookout/pkg/emit"
)

// routingObjects is a healthy two-pod workload whose Service asks for
// targetPort "http" while the containers name their port "http-api":
// the selector selects, the pods are Ready, the slice lists both.
func routingObjects(targetPort intstr.IntOrString) []runtime.Object {
	svc := service()
	svc.Spec.Ports[0].TargetPort = targetPort
	ports := []corev1.ContainerPort{{Name: "http-api", ContainerPort: 8080, Protocol: corev1.ProtocolTCP}}
	d := deployment(2, 2, 2)
	d.Spec.Template.Spec.Containers[0].Ports = ports
	var objs []runtime.Object
	for _, name := range []string{"api-" + hash + "-aaaaa", "api-" + hash + "-bbbbb"} {
		p := apiPod(name, false)
		p.Spec.Containers[0].Ports = ports
		objs = append(objs, p)
	}
	return append(objs,
		d, replicaSet(), configMap("log.level"), svc,
		slice("api-"+hash+"-aaaaa", "api-"+hash+"-bbbbb"), serviceAccount(), node())
}

func TestServiceTargetKeepsTheServiceAndJudgesItsTargetPort(t *testing.T) {
	cmd := testCommand(brokenLogs(), routingObjects(intstr.FromString("http"))...)
	res := checktest.Run(t, cmd, "--workload=Service/prod/api")
	if res.Code != emit.ExitData {
		t.Fatalf("exit %d, stderr: %s", res.Code, res.Stderr)
	}
	for _, want := range []string{
		// the Service's own spec: selector and port->targetPort...
		`kind=spec.resource severity=info namespace=prod kind_of_object=Service name=api section=spec selector="app=api" ports=http:80->http/TCP`,
		// ...beside the containers' declared ports...
		`kind=spec.container severity=info namespace=prod kind_of_object=Deployment name=api section=spec container=api image=registry.example.com/api:v2 ports=http-api:8080/TCP`,
		// ...and the join between them, with the raw fact it rests on.
		`kind=edge.target_port_unresolved severity=critical namespace=prod kind_of_object=Service name=api reason=TargetPortNotFound message="targetPort http (port http:80): resolves on 0/2 pods (containers expose http-api:8080) — no traffic reaches them on this port" section=edges workload=Deployment/prod/api port=http target_port=http selected=2 resolved=0 container_ports=http-api:8080`,
	} {
		if !strings.Contains(res.Stdout, want) {
			t.Errorf("bundle lacks\n  %s\ngot:\n%s", want, res.Stdout)
		}
	}
	// The flagged Service is not folded away as a healthy neighbor, and
	// by default not repeated as a radius line either: the edges line
	// names it (#911). --verbose lists it.
	radiusLine := `kind=radius.neighbor severity=info namespace=prod kind_of_object=Service name=api section=radius relation=upstream hop=1`
	if strings.Contains(res.Stdout, radiusLine) || strings.Contains(res.Stdout, "Service:1") {
		t.Errorf("the flagged Service is in the default radius:\n%s", res.Stdout)
	}
	if verbose := checktest.Run(t, cmd, "--workload=Service/prod/api", "--verbose"); !strings.Contains(verbose.Stdout, radiusLine) {
		t.Errorf("--verbose lacks %s:\n%s", radiusLine, verbose.Stdout)
	}
	checktest.VerifyContract(t, cmd, "--workload=Service/prod/api")
}

// A workload target judges the Services routing to it the same way,
// without a Service spec line: the Service is a neighbor there, and
// only its broken port is worth reading.
func TestWorkloadTargetJudgesRoutingServices(t *testing.T) {
	res := checktest.Run(t, testCommand(brokenLogs(), routingObjects(intstr.FromString("http"))...), "--workload=Deployment/prod/api")
	if res.Code != emit.ExitData {
		t.Fatalf("exit %d, stderr: %s", res.Code, res.Stderr)
	}
	if strings.Contains(res.Stdout, "kind_of_object=Service name=api section=spec") {
		t.Errorf("a workload target carries a Service spec line:\n%s", res.Stdout)
	}
	if !strings.Contains(res.Stdout, "kind=edge.target_port_unresolved severity=critical namespace=prod kind_of_object=Service name=api reason=TargetPortNotFound") {
		t.Errorf("the edges section lacks the unresolved targetPort:\n%s", res.Stdout)
	}
}

// A Service whose ports resolve adds its spec line and nothing else.
func TestServiceTargetResolvingAddsOnlyItsSpec(t *testing.T) {
	res := checktest.Run(t, testCommand(brokenLogs(), routingObjects(intstr.FromString("http-api"))...), "--workload=Service/prod/api")
	if res.Code != emit.ExitData {
		t.Fatalf("exit %d, stderr: %s", res.Code, res.Stderr)
	}
	if strings.Contains(res.Stdout, "target_port_unresolved") {
		t.Errorf("a resolving targetPort was reported:\n%s", res.Stdout)
	}
	if !strings.Contains(res.Stdout, "kind_of_object=Service name=api section=spec selector=\"app=api\" ports=http:80->http-api/TCP") {
		t.Errorf("the Service spec line is missing:\n%s", res.Stdout)
	}
}

// An incident opened on a Service (objectstate.endpoints_empty, say)
// resolves the same way and keeps the Service's spec line too.
func TestServiceIncidentKeepsTheService(t *testing.T) {
	res := checktest.Run(t, testCommand(brokenLogs(), routingObjects(intstr.FromString("http"))...),
		`--incident={"namespace":"prod","kind_of_object":"Service","name":"api"}`)
	if res.Code != emit.ExitData {
		t.Fatalf("exit %d, stderr: %s", res.Code, res.Stderr)
	}
	if !strings.Contains(res.Stdout, `kind_of_object=Service name=api section=spec selector="app=api" ports=http:80->http/TCP`) {
		t.Errorf("the Service spec line is missing:\n%s", res.Stdout)
	}
}
