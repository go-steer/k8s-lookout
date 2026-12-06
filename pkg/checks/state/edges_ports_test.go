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

package state_test

// edge.target_port_unresolved (#900): a Service port's targetPort
// judged against the container ports of the pods it selects, the way
// the EndpointSlice controller resolves it.

import (
	"context"
	"strings"
	"testing"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/intstr"
	"k8s.io/client-go/kubernetes/fake"

	"github.com/go-steer/k8s-lookout/pkg/checks/checktest"
	"github.com/go-steer/k8s-lookout/pkg/checks/state"
	"github.com/go-steer/k8s-lookout/pkg/emit"
)

// withPorts sets the api container's declared ports on both pods.
func withPorts(c *cluster, a, b []corev1.ContainerPort) {
	c.podA.Spec.Containers[0].Ports = a
	c.podB.Spec.Containers[0].Ports = b
}

func namedTarget(c *cluster, name string) {
	c.svc.Spec.Ports[0].TargetPort = intstr.FromString(name)
}

// sweepFindings runs only the target-free sweep (EdgeSweepFindings,
// what scan's sweep half and health's services category call) over
// the fixture. `state edges -A` also runs every workload's own pass.
func sweepFindings(t *testing.T, c *cluster) []emit.Finding {
	t.Helper()
	loaded, err := state.LoadCluster(context.Background(), fake.NewClientset(c.objects()...), metav1.NamespaceAll)
	if err != nil {
		t.Fatal(err)
	}
	return loaded.EdgeSweepFindings(0, fixedNow)
}

var httpAPI = []corev1.ContainerPort{{Name: "http-api", ContainerPort: 8080, Protocol: corev1.ProtocolTCP}}

// The fault: the Service asks for a port name no container declares.
// Every other edge is healthy — the selector selects, the pods are
// Ready, the slice agrees — so this is the only line, and it carries
// the ports the containers do declare.
func TestTargetPortNamedNotFound(t *testing.T) {
	c := healthy(t)
	namedTarget(c, "http")
	withPorts(c, httpAPI, httpAPI)
	got := findings(t, c)
	wantFindings(t, got, []string{
		`kind=edge.target_port_unresolved severity=critical namespace=prod kind_of_object=Service name=api reason=TargetPortNotFound message="targetPort http (port http:80): resolves on 0/2 pods (containers expose http-api:8080) — no traffic reaches them on this port" workload=Deployment/prod/api port=http target_port=http selected=2 resolved=0 container_ports=http-api:8080`,
	})
}

// A name resolves only with the Service port's protocol, as in
// podutil.FindPort: a UDP port called http does not serve a TCP one.
func TestTargetPortNamedProtocolMismatch(t *testing.T) {
	c := healthy(t)
	namedTarget(c, "http")
	udp := []corev1.ContainerPort{{Name: "http", ContainerPort: 8080, Protocol: corev1.ProtocolUDP}}
	withPorts(c, udp, udp)
	got := findings(t, c)
	if len(got) != 1 || !strings.Contains(got[0], "reason=TargetPortNotFound") || !strings.Contains(got[0], "container_ports=http:8080/UDP") {
		t.Fatalf("want one TargetPortNotFound naming http:8080/UDP, got:\n%s", strings.Join(got, "\n"))
	}
}

// Resolving on some pods only — a rollout that renamed the port — is a
// warning: those pods still serve.
func TestTargetPortNamedPartial(t *testing.T) {
	c := healthy(t)
	namedTarget(c, "http")
	withPorts(c, []corev1.ContainerPort{{Name: "http", ContainerPort: 8080}}, httpAPI)
	got := findings(t, c)
	wantFindings(t, got, []string{
		`kind=edge.target_port_unresolved severity=warning namespace=prod kind_of_object=Service name=api reason=TargetPortPartial message="targetPort http (port http:80): resolves on 1/2 pods (containers expose http-api:8080,http:8080)" workload=Deployment/prod/api port=http target_port=http selected=2 resolved=1 container_ports=http-api:8080,http:8080`,
	})
}

// Silence when it resolves: in an app container, or in a sidecar (a
// restartable init container), which the endpoint controller also
// consults. A plain init container is not one.
func TestTargetPortResolvesIsSilent(t *testing.T) {
	t.Run("app container", func(t *testing.T) {
		c := healthy(t)
		namedTarget(c, "http")
		http := []corev1.ContainerPort{{Name: "http", ContainerPort: 8080}}
		withPorts(c, http, http)
		wantFindings(t, findings(t, c), nil)
	})
	always := corev1.ContainerRestartPolicyAlways
	for _, tc := range []struct {
		name    string
		restart *corev1.ContainerRestartPolicy
		want    int
	}{
		{"sidecar init container", &always, 0},
		{"plain init container", nil, 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := healthy(t)
			namedTarget(c, "proxy")
			for _, p := range []*corev1.Pod{c.podA, c.podB} {
				p.Spec.InitContainers = []corev1.Container{{
					Name: "envoy", RestartPolicy: tc.restart,
					Ports: []corev1.ContainerPort{{Name: "proxy", ContainerPort: 15001}},
				}}
			}
			if got := findings(t, c); len(got) != tc.want {
				t.Errorf("got %d findings, want %d:\n%s", len(got), tc.want, strings.Join(got, "\n"))
			}
		})
	}
}

// The look-alike: a numeric targetPort. Declaring container ports is
// optional, so an undeclared number is silent when the containers
// declare nothing, and only an info hint when they declare others —
// and never in the target-free sweep.
func TestTargetPortNumeric(t *testing.T) {
	t.Run("no declared ports is silent", func(t *testing.T) {
		c := healthy(t)
		c.svc.Spec.Ports[0].TargetPort = intstr.FromInt32(8080)
		wantFindings(t, findings(t, c), nil)
	})
	t.Run("declared and matching is silent", func(t *testing.T) {
		c := healthy(t)
		c.svc.Spec.Ports[0].TargetPort = intstr.FromInt32(8080)
		withPorts(c, httpAPI, httpAPI)
		wantFindings(t, findings(t, c), nil)
	})
	t.Run("declared elsewhere is an info hint", func(t *testing.T) {
		c := healthy(t)
		withPorts(c, httpAPI, httpAPI) // targetPort unset: defaults to 80
		wantFindings(t, findings(t, c), []string{
			`kind=edge.target_port_unresolved severity=info namespace=prod kind_of_object=Service name=api reason=TargetPortUndeclared message="targetPort 80 (port http:80): no selected pod declares it (containers expose http-api:8080) — a hint, not proof: declaring container ports is optional" workload=Deployment/prod/api port=http target_port=80 selected=2 container_ports=http-api:8080`,
		})
		if fs := sweepFindings(t, c); len(fs) != 0 {
			t.Errorf("the target-free sweep must leave a numeric targetPort alone, got %+v", fs)
		}
	})
}

// Target-free: the sweep (and so scan and health) reports a named
// targetPort that resolves nowhere, without a workload= it did not
// trace from, and once even though the workload pass reports it too.
// The Service-entry mode reports it from the Service side.
func TestTargetPortSweepAndServiceEntry(t *testing.T) {
	c := healthy(t)
	namedTarget(c, "http")
	withPorts(c, httpAPI, httpAPI)

	res := checktest.Run(t, testCommand(c.objects()...), "-A")
	if res.Code != emit.ExitData {
		t.Fatalf("exit %d, stderr: %s", res.Code, res.Stderr)
	}
	if n := strings.Count(res.Stdout, "kind=edge.target_port_unresolved"); n != 1 {
		t.Errorf("-A: want the finding once, got %d:\n%s", n, res.Stdout)
	}

	fs := sweepFindings(t, c)
	if len(fs) != 1 || fs[0].Kind != "edge.target_port_unresolved" || fs[0].Severity != emit.SeverityCritical || fs[0].Reason != "TargetPortNotFound" {
		t.Fatalf("the target-free sweep (scan's and health's) must report it once, got %+v", fs)
	}
	for _, d := range fs[0].Details {
		if d.Key == "workload" {
			t.Errorf("a sweep finding names no workload it did not trace from: %+v", fs[0].Details)
		}
	}

	res = checktest.Run(t, testCommand(c.objects()...), "--workload=Service/prod/api")
	if res.Code != emit.ExitData {
		t.Fatalf("exit %d, stderr: %s", res.Code, res.Stderr)
	}
	want := `kind=edge.target_port_unresolved severity=critical namespace=prod kind_of_object=Service name=api reason=TargetPortNotFound message="targetPort http (port http:80): resolves on 0/2 pods (containers expose http-api:8080) — no traffic reaches them on this port" workload=Service/prod/api port=http target_port=http selected=2 resolved=0 container_ports=http-api:8080`
	if !strings.Contains(res.Stdout, want) {
		t.Errorf("Service entry lacks\n  %s\ngot:\n%s", want, res.Stdout)
	}
	checktest.VerifyContract(t, testCommand(c.objects()...), "--workload=Service/prod/api")
	checktest.VerifyContract(t, testCommand(c.objects()...), "-A")
}

// The platform's own Services are skipped by the sweep, as for
// selector_empty (#715), and still reported when they are the target.
func TestTargetPortSweepSkipsAddonManaged(t *testing.T) {
	c := healthy(t)
	namedTarget(c, "http")
	withPorts(c, httpAPI, httpAPI)
	c.svc.Labels = map[string]string{"addonmanager.kubernetes.io/mode": "Reconcile"}
	if fs := sweepFindings(t, c); len(fs) != 0 {
		t.Errorf("the sweep reported an addon-managed Service: %+v", fs)
	}
	if got := findings(t, c); len(got) != 1 {
		t.Errorf("the workload pass must still report it, got:\n%s", strings.Join(got, "\n"))
	}
}

// Many declared ports are capped at five, saying how many were dropped.
func TestTargetPortContainerPortsCapped(t *testing.T) {
	c := healthy(t)
	namedTarget(c, "http")
	var many []corev1.ContainerPort
	for i, n := range []string{"a", "b", "c", "d", "e", "f", "g"} {
		many = append(many, corev1.ContainerPort{Name: n, ContainerPort: int32(9000 + i)})
	}
	withPorts(c, many, many)
	got := findings(t, c)
	if len(got) != 1 || !strings.Contains(got[0], `container_ports="a:9000,b:9001,c:9002,d:9003,e:9004,+2 more"`) {
		t.Fatalf("want capped container_ports, got:\n%s", strings.Join(got, "\n"))
	}
}

// Critical means the Service routes nowhere. When another port of the
// same Service reaches every selected pod (the main port works and
// only a metrics port is broken), the unresolved port is a warning
// and says so with other_ports=resolved.
func TestTargetPortMultiPortSeverity(t *testing.T) {
	ports := []corev1.ContainerPort{{Name: "http", ContainerPort: 8080}}
	t.Run("another port resolves: warning", func(t *testing.T) {
		c := healthy(t)
		withPorts(c, ports, ports)
		c.svc.Spec.Ports = []corev1.ServicePort{
			{Name: "http", Port: 80, TargetPort: intstr.FromString("http")},
			{Name: "metrics", Port: 9090, TargetPort: intstr.FromString("metrics")},
		}
		wantFindings(t, findings(t, c), []string{
			`kind=edge.target_port_unresolved severity=warning namespace=prod kind_of_object=Service name=api reason=TargetPortNotFound message="targetPort metrics (port metrics:9090): resolves on 0/2 pods (containers expose http:8080) — this port reaches no pod; the Service's other ports resolve" workload=Deployment/prod/api port=metrics target_port=metrics selected=2 resolved=0 other_ports=resolved container_ports=http:8080`,
		})
	})
	t.Run("a numeric port routes too: warning", func(t *testing.T) {
		c := healthy(t)
		c.svc.Spec.Ports = []corev1.ServicePort{
			{Name: "http", Port: 80, TargetPort: intstr.FromInt32(8080)},
			{Name: "metrics", Port: 9090, TargetPort: intstr.FromString("metrics")},
		}
		got := findings(t, c)
		if len(got) != 1 || !strings.Contains(got[0], "severity=warning") || !strings.Contains(got[0], "other_ports=resolved") {
			t.Fatalf("want one warning with other_ports=resolved, got:\n%s", strings.Join(got, "\n"))
		}
	})
	t.Run("no port routes: critical on each", func(t *testing.T) {
		c := healthy(t)
		withPorts(c, httpAPI, httpAPI)
		c.svc.Spec.Ports = []corev1.ServicePort{
			{Name: "http", Port: 80, TargetPort: intstr.FromString("http")},
			{Name: "grpc", Port: 9000, TargetPort: intstr.FromString("grpc")},
		}
		got := findings(t, c)
		if len(got) != 2 {
			t.Fatalf("want two findings, got:\n%s", strings.Join(got, "\n"))
		}
		for _, line := range got {
			if !strings.Contains(line, "severity=critical") || strings.Contains(line, "other_ports=") {
				t.Errorf("want critical without other_ports=, got: %s", line)
			}
		}
	})
	t.Run("a port that resolves on only some pods does not count", func(t *testing.T) {
		c := healthy(t)
		withPorts(c, []corev1.ContainerPort{{Name: "http", ContainerPort: 8080}}, httpAPI)
		c.svc.Spec.Ports = []corev1.ServicePort{
			{Name: "http", Port: 80, TargetPort: intstr.FromString("http")},
			{Name: "grpc", Port: 9000, TargetPort: intstr.FromString("grpc")},
		}
		got := findings(t, c)
		if len(got) != 2 || !strings.Contains(got[0], "reason=TargetPortPartial") ||
			!strings.Contains(got[1], "severity=critical") || strings.Contains(got[1], "other_ports=") {
			t.Fatalf("want a partial warning and a critical, got:\n%s", strings.Join(got, "\n"))
		}
	})
	t.Run("contract", func(t *testing.T) {
		c := healthy(t)
		withPorts(c, ports, ports)
		c.svc.Spec.Ports = []corev1.ServicePort{
			{Name: "http", Port: 80, TargetPort: intstr.FromString("http")},
			{Name: "metrics", Port: 9090, TargetPort: intstr.FromString("metrics")},
		}
		checktest.VerifyContract(t, testCommand(c.objects()...), "--workload="+wl)
	})
}
