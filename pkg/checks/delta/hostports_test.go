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

package delta

import (
	"errors"
	"slices"
	"strings"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
)

// withHostPorts gives p one container binding the given ports.
func withHostPorts(p *corev1.Pod, ports ...corev1.ContainerPort) *corev1.Pod {
	p.Spec.Containers = []corev1.Container{{Name: "app", Ports: ports}}
	return p
}

func tcpHostPort(port int32) corev1.ContainerPort {
	return corev1.ContainerPort{ContainerPort: port, HostPort: port, Protocol: corev1.ProtocolTCP}
}

// hostPortPending is the Unschedulable pod of the rollout case: it
// asks for hostPort 8080 and tolerates the gpu taint, so node-b and
// node-c admit it and the control-plane node does not.
func hostPortPending() *corev1.Pod {
	p := pendingPod("maps", "geo-api-new-1", 30*time.Minute, true)
	p.Status.Conditions[0].Message = "0/3 nodes are available: 1 node(s) had untolerated taint {node-role.kubernetes.io/control-plane: }, 2 node(s) didn't have free ports for the requested pod ports."
	p.Spec.Tolerations = []corev1.Toleration{{Key: "dedicated", Operator: corev1.TolerationOpExists}}
	return withHostPorts(p, tcpHostPort(8080))
}

// hostPortCluster is zonedCluster with 8080 held on every node: by the
// old revision on node-b, by another namespace's pod bound to one host
// IP on node-c, and on the control-plane node, which the pod's taints
// already exclude.
func hostPortCluster() []runtime.Object {
	proxy := withHostPorts(runningOn("infra", "edge-proxy-0", "node-c", "100m"), corev1.ContainerPort{ContainerPort: 80, HostPort: 8080, HostIP: "10.0.0.5"})
	return append(zonedCluster(),
		withHostPorts(runningOn("maps", "geo-api-old-1", "node-b", "100m"), tcpHostPort(8080)),
		proxy,
		withHostPorts(runningOn("kube-system", "cp-agent", "cp-0", "100m"), tcpHostPort(8080)),
	)
}

// The case behind #909, cluster-wide: the port is held on every node
// the node terms admit, the holders are named, the control-plane
// node's holder is not (a taint excluded that node first), and with
// the reason found nothing is listed as not evaluated.
func TestPlacementHostPortHeldOnEveryAdmittedNode(t *testing.T) {
	line, _ := placementOf(t, "geo-api-new-1", append(hostPortCluster(), hostPortPending()))
	wantPlacement(t, line, "untolerated taint node-role.kubernetes.io/control-plane:NoSchedule on 1/3 nodes; "+
		"2/3 nodes pass nodeSelector, node affinity and taints; "+
		"hostPort 8080/TCP: free on 0/2 schedulable nodes (held by infra/edge-proxy-0, maps/geo-api-old-1)")
}

// What does not conflict, as the scheduler's NodePorts filter judges
// it: another protocol, another host IP than the one asked for, a
// finished pod. A port free on every admitted node is left out, and
// host ports are no longer named as not evaluated.
func TestPlacementHostPortNonConflicts(t *testing.T) {
	p := pendingPod("maps", "dns-1", 30*time.Minute, true)
	p.Spec.Tolerations = []corev1.Toleration{{Operator: corev1.TolerationOpExists}}
	p.Spec.TopologySpreadConstraints = []corev1.TopologySpreadConstraint{{MaxSkew: 1, TopologyKey: zoneKey, WhenUnsatisfiable: corev1.DoNotSchedule}}
	withHostPorts(p, corev1.ContainerPort{ContainerPort: 53, HostPort: 53, HostIP: "10.0.0.1", Protocol: corev1.ProtocolUDP})
	done := withHostPorts(runningOn("maps", "dns-old", "cp-0", "100m"), corev1.ContainerPort{ContainerPort: 53, HostPort: 53, Protocol: corev1.ProtocolUDP})
	done.Status.Phase = corev1.PodSucceeded
	objs := append(zonedCluster(), p, done,
		withHostPorts(runningOn("maps", "dns-tcp", "node-b", "100m"), corev1.ContainerPort{ContainerPort: 53, HostPort: 53, HostIP: "10.0.0.1", Protocol: corev1.ProtocolTCP}),
		withHostPorts(runningOn("maps", "dns-other-ip", "node-c", "100m"), corev1.ContainerPort{ContainerPort: 53, HostPort: 53, HostIP: "10.0.0.2", Protocol: corev1.ProtocolUDP}),
	)
	line, _ := placementOf(t, "dns-1", objs)
	wantPlacement(t, line, "3/3 nodes pass nodeSelector, node affinity and taints; not evaluated here: topology spread (DoNotSchedule)")

	// A wildcard holder conflicts with a specific-IP request, and a
	// hostNetwork pod binds its container ports.
	objs = append(zonedCluster(), p,
		withHostPorts(runningOn("maps", "dns-any", "node-b", "100m"), corev1.ContainerPort{ContainerPort: 53, HostPort: 53, Protocol: corev1.ProtocolUDP}),
	)
	hn := withHostPorts(runningOn("kube-system", "node-dns", "node-c", "100m"), corev1.ContainerPort{ContainerPort: 53, Protocol: corev1.ProtocolUDP})
	hn.Spec.HostNetwork = true
	line, _ = placementOf(t, "dns-1", append(objs, hn))
	wantPlacement(t, line, "3/3 nodes pass nodeSelector, node affinity and taints; "+
		"hostPort 10.0.0.1:53/UDP: free on 1/3 schedulable nodes (held by kube-system/node-dns, maps/dns-any); not evaluated here: topology spread (DoNotSchedule)")
}

// A namespace-scoped scan read only its namespace's pods: a holder
// there is certain, so the count is an upper bound and says so, and a
// port no pod in the namespace holds is not judged rather than free.
func TestPlacementHostPortInANamespaceScopedScan(t *testing.T) {
	p := hostPortPending()
	p.Spec.Containers[0].Ports = append(p.Spec.Containers[0].Ports, tcpHostPort(9090))
	line, _ := placementOf(t, "geo-api-new-1", append(hostPortCluster(), p), "--namespace=maps")
	wantPlacement(t, line, "untolerated taint node-role.kubernetes.io/control-plane:NoSchedule on 1/3 nodes; "+
		"2/3 nodes pass nodeSelector, node affinity and taints; "+
		"hostPort 8080/TCP: free on at most 1/2 schedulable nodes (held by maps/geo-api-old-1; pods outside maps not read); "+
		"hostPort 9090/TCP: not judged, no pod in maps holds it on the 2 schedulable nodes; pods outside maps not read")

	// Held on every schedulable node by pods it did read: certain, so
	// no hedge.
	objs := append(hostPortCluster(), hostPortPending(),
		withHostPorts(runningOn("maps", "geo-api-old-2", "node-c", "100m"), tcpHostPort(8080)))
	line, _ = placementOf(t, "geo-api-new-1", objs, "--namespace=maps")
	wantPlacement(t, line, "untolerated taint node-role.kubernetes.io/control-plane:NoSchedule on 1/3 nodes; "+
		"2/3 nodes pass nodeSelector, node affinity and taints; "+
		"hostPort 8080/TCP: free on 0/2 schedulable nodes (held by maps/geo-api-old-1, maps/geo-api-old-2)")
}

// Two ports each free somewhere, but never on the same node: together
// they leave none, and that is the reason found.
func TestPlacementHostPortsTogether(t *testing.T) {
	nodes := []corev1.Node{*labeledNode("a", nil), *labeledNode("b", nil)}
	p := withHostPorts(pendingPod("prod", "p", time.Hour, true), tcpHostPort(80), tcpHostPort(443))
	p.Spec.Volumes = []corev1.Volume{{Name: "d", VolumeSource: corev1.VolumeSource{PersistentVolumeClaim: &corev1.PersistentVolumeClaimVolumeSource{ClaimName: "d"}}}}
	idx := NewHostPorts([]*corev1.Pod{
		withHostPorts(runningOn("web", "http-0", "a", "100m"), tcpHostPort(80)),
		withHostPorts(runningOn("web", "https-0", "b", "100m"), tcpHostPort(443)),
		withHostPorts(pendingPod("web", "unscheduled", time.Hour, true), tcpHostPort(443)),
	}, "")
	got := placementText(p, nodes, nil, idx)
	want := "2/2 nodes pass nodeSelector, node affinity and taints; " +
		"hostPort 80/TCP: free on 1/2 schedulable nodes (held by web/http-0); " +
		"hostPort 443/TCP: free on 1/2 schedulable nodes (held by web/https-0); " +
		"together the host ports leave 0/2 schedulable nodes"
	if got != want {
		t.Errorf("placement:\n got: %s\nwant: %s", got, want)
	}
}

// Many holders: two are named and the rest counted.
func TestPlacementHostPortHolderCap(t *testing.T) {
	nodes := []corev1.Node{*labeledNode("a", nil), *labeledNode("b", nil), *labeledNode("c", nil)}
	p := withHostPorts(pendingPod("prod", "p", time.Hour, true), tcpHostPort(80))
	var pods []*corev1.Pod
	for _, n := range []string{"c", "a", "b"} {
		pods = append(pods, withHostPorts(runningOn("web", "http-"+n, n, "100m"), tcpHostPort(80)))
	}
	got := placementText(p, nodes, nil, NewHostPorts(pods, ""))
	if want := "hostPort 80/TCP: free on 0/3 schedulable nodes (held by web/http-a, web/http-b, +1 more)"; !strings.HasSuffix(got, want) {
		t.Errorf("placement:\n got: %s\nwant: …%s", got, want)
	}
}

// ScanObjects (bundle, enrichment): with no pods read every host port
// is not judged; with the namespace's pods it judges like a scoped
// scan.
func TestScanObjectsPlacementHostPorts(t *testing.T) {
	p := hostPortPending()
	var nodes []corev1.Node
	var pods []*corev1.Pod
	for _, o := range hostPortCluster() {
		switch v := o.(type) {
		case *corev1.Node:
			nodes = append(nodes, *v)
		case *corev1.Pod:
			if v.Namespace == "maps" {
				pods = append(pods, v)
			}
		}
	}
	placement := func(hp *HostPorts) string {
		fs := ScanObjects(testNow, Config{}, Objects{Pods: []corev1.Pod{*p}, PlacementNodes: nodes, PlacementHostPorts: hp})
		for _, f := range fs {
			for _, d := range f.Details {
				if d.Key == detailPlacement {
					return d.Value
				}
			}
		}
		t.Fatalf("no placement in %+v", fs)
		return ""
	}
	if got, want := placement(nil), "hostPort 8080/TCP: not judged, the pods on the nodes were not read"; !strings.HasSuffix(got, want) {
		t.Errorf("no pods read:\n got: %s\nwant: …%s", got, want)
	}
	if got, want := placement(NewHostPorts(append(pods, p), "maps")), "hostPort 8080/TCP: free on at most 1/2 schedulable nodes (held by maps/geo-api-old-1; pods outside maps not read)"; !strings.HasSuffix(got, want) {
		t.Errorf("namespace pods:\n got: %s\nwant: …%s", got, want)
	}
}

// WithClusterRead: the cluster-wide read runs only when the
// namespace's pods leave a port hedged, at most once across pods, and
// then settles it; refused, the hedge stays and says why.
func TestHostPortsClusterRead(t *testing.T) {
	objs := hostPortCluster()
	var nodes []corev1.Node
	var all, maps []*corev1.Pod
	for _, o := range objs {
		switch v := o.(type) {
		case *corev1.Node:
			nodes = append(nodes, *v)
		case *corev1.Pod:
			all = append(all, v)
			if v.Namespace == "maps" {
				maps = append(maps, v)
			}
		}
	}
	p, q := hostPortPending(), hostPortPending()
	q.Name = "geo-api-new-2"
	pending := []corev1.Pod{*p, *q}
	placements := func(hp *HostPorts) []string {
		var out []string
		for _, f := range ScanObjects(testNow, Config{}, Objects{Pods: pending, PlacementNodes: nodes, PlacementHostPorts: hp}) {
			for _, d := range f.Details {
				if d.Key == detailPlacement {
					out = append(out, d.Value)
				}
			}
		}
		if len(out) != 2 {
			t.Fatalf("placements = %q, want two", out)
		}
		return out
	}

	reads := 0
	read := func() (*HostPorts, error) { reads++; return NewHostPorts(all, ""), nil }
	for _, got := range placements(NewHostPorts(maps, "maps").WithClusterRead(read)) {
		if want := "hostPort 8080/TCP: free on 0/2 schedulable nodes (held by infra/edge-proxy-0, maps/geo-api-old-1)"; !strings.HasSuffix(got, want) {
			t.Errorf("widened:\n got: %s\nwant: …%s", got, want)
		}
	}
	if reads != 1 {
		t.Errorf("cluster-wide reads = %d, want 1", reads)
	}

	// Settled by the namespace's own pods: no read.
	reads = 0
	settled := slices.Concat(maps, []*corev1.Pod{withHostPorts(runningOn("maps", "geo-api-old-2", "node-c", "100m"), tcpHostPort(8080))})
	placements(NewHostPorts(settled, "maps").WithClusterRead(read))
	if reads != 0 {
		t.Errorf("cluster-wide reads on a settled port = %d, want 0", reads)
	}

	forbidden := func() (*HostPorts, error) {
		return nil, apierrors.NewForbidden(schema.GroupResource{Resource: "pods"}, "", errors.New("namespace-scoped role"))
	}
	for _, got := range placements(NewHostPorts(maps, "maps").WithClusterRead(forbidden)) {
		if want := "hostPort 8080/TCP: free on at most 1/2 schedulable nodes (held by maps/geo-api-old-1; pods outside maps not read: cluster-wide pod list forbidden)"; !strings.HasSuffix(got, want) {
			t.Errorf("refused:\n got: %s\nwant: …%s", got, want)
		}
	}
}

// Only the ports the scheduler counts: containers' and restartable
// (sidecar) init containers', not a plain init container's.
func TestPodHostPortsSources(t *testing.T) {
	always := corev1.ContainerRestartPolicyAlways
	spec := corev1.PodSpec{
		InitContainers: []corev1.Container{
			{Name: "setup", Ports: []corev1.ContainerPort{tcpHostPort(1)}},
			{Name: "sidecar", RestartPolicy: &always, Ports: []corev1.ContainerPort{tcpHostPort(2)}},
		},
		Containers: []corev1.Container{{Name: "app", Ports: []corev1.ContainerPort{tcpHostPort(3), tcpHostPort(3), {ContainerPort: 4}}}},
	}
	var got []string
	for _, h := range podHostPorts(&spec) {
		got = append(got, h.String())
	}
	if strings.Join(got, ",") != "2/TCP,3/TCP" {
		t.Errorf("host ports = %v, want [2/TCP 3/TCP]", got)
	}
}
