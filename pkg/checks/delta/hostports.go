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

// Host ports in placement= (#909).
//
// The scheduler's "N node(s) didn't have free ports for the requested
// pod ports" names neither the port nor who holds it: finding out takes
// the pod's hostPorts and then every pod on the candidate nodes. So
// placement= judges each host port the Unschedulable pod asks for on
// the nodes its node terms admit — the nodes the scheduler's NodePorts
// filter actually reaches, since a node a taint or affinity already
// excluded is never blocked by a port — and names a holder or two.
//
// A port is only "free" when every pod on those nodes was read. A pass
// that read one namespace's pods knows a holder when it sees one there,
// but a port no pod in that namespace holds may be held from another,
// so it says "not judged" rather than "free"; and when no pods were
// read at all, every host port is not judged. The bundle, which lists
// one namespace, lets the index read every pod once when that hedge
// would otherwise stand (WithClusterRead), so the cost falls only on
// the bundle of a pod that asks for a hostPort.

import (
	"context"
	"fmt"
	"slices"
	"sort"
	"strconv"
	"strings"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes"
)

const (
	// bindAll is the host IP a hostPort binds when it names none.
	bindAll = "0.0.0.0"
	// maxPortHolders caps the holder pods named per host port.
	maxPortHolders = 2
)

// hostPort is one host port binding as the scheduler's NodePorts
// filter compares them.
type hostPort struct {
	ip    string // bindAll for every address
	proto string // TCP when the spec names none
	port  int32
}

func (h hostPort) String() string {
	s := strconv.Itoa(int(h.port)) + "/" + h.proto
	if h.ip != bindAll {
		s = h.ip + ":" + s
	}
	return s
}

// conflicts is the NodePorts check: the same protocol and port, and
// either side binds every address or both bind the same one.
func (h hostPort) conflicts(o hostPort) bool {
	return h.port == o.port && h.proto == o.proto && (h.ip == bindAll || o.ip == bindAll || h.ip == o.ip)
}

// podHostPorts are the host ports a pod binds, as the scheduler counts
// them: its containers' and its restartable (sidecar) init
// containers'. A hostNetwork pod binds its container ports even where
// the API server's defaulting has not copied them into hostPort.
// Deduplicated, in spec order; nil when it binds none.
func podHostPorts(spec *corev1.PodSpec) []hostPort {
	// Runs on every pod the pass streams, and most bind no host port:
	// nothing is allocated until one does.
	var out []hostPort
	add := func(cs []corev1.Container, initOnly bool) {
		for i := range cs {
			c := &cs[i]
			if initOnly && (c.RestartPolicy == nil || *c.RestartPolicy != corev1.ContainerRestartPolicyAlways) {
				continue
			}
			for _, p := range c.Ports {
				port := p.HostPort
				if port == 0 && spec.HostNetwork {
					port = p.ContainerPort
				}
				if port <= 0 {
					continue
				}
				h := hostPort{ip: p.HostIP, proto: string(p.Protocol), port: port}
				if h.ip == "" {
					h.ip = bindAll
				}
				if h.proto == "" {
					h.proto = string(corev1.ProtocolTCP)
				}
				if !slices.Contains(out, h) {
					out = append(out, h)
				}
			}
		}
	}
	add(spec.InitContainers, true)
	add(spec.Containers, false)
	return out
}

// HostPorts indexes, by node, the host ports bound by the scheduled
// pods a caller listed: what placement= judges an Unschedulable pod's
// hostPorts against (#909). Build it with NewHostPorts; nil means no
// pods were read, and every host port is then not judged.
type HostPorts struct {
	// namespace the pods were listed from; "" when every namespace
	// was, the only case in which a port no pod holds is free.
	namespace string
	byNode    map[string][]portHolder
	// widen, when set, reads every namespace's pods: called at most
	// once, and only when the namespace's pods leave a port unsettled.
	widen func() (*HostPorts, error)
	// unread says why the pods outside namespace were not read, once
	// widen failed.
	unread string
}

// WithClusterRead lets placement= settle a port the namespace's pods
// cannot, by reading every pod once through read (ClusterHostPorts) —
// only when an Unschedulable pod's hostPort would otherwise be hedged,
// so a caller with no such pod pays nothing. A failed read keeps the
// hedge and says the cluster-wide read was refused. h is returned.
func (h *HostPorts) WithClusterRead(read func() (*HostPorts, error)) *HostPorts {
	if h != nil && h.namespace != "" {
		h.widen = read
	}
	return h
}

// widenNow runs the cluster-wide read, in place: h becomes the whole
// cluster's index, or keeps its own and records why it could not.
func (h *HostPorts) widenNow() {
	read := h.widen
	h.widen = nil
	full, err := read()
	switch {
	case err == nil && full != nil:
		h.namespace, h.byNode = full.namespace, full.byNode
	case apierrors.IsForbidden(err):
		h.unread = "cluster-wide pod list forbidden"
	default:
		h.unread = "cluster-wide pod list failed"
	}
}

// ClusterHostPorts lists every namespace's pods, one page at a time,
// keeping only the host ports the scheduled ones bind: the read
// WithClusterRead makes.
func ClusterHostPorts(ctx context.Context, c kubernetes.Interface) (*HostPorts, error) {
	h := &HostPorts{byNode: map[string][]portHolder{}}
	err := streamPods(ctx, c, metav1.NamespaceAll, func() { clear(h.byNode) }, func(p *corev1.Pod) {
		if req, ok := makeScheduledPodReq(p); ok {
			h.add(req.namespace, req.name, req.node, req.hostPorts)
		}
	})
	if err != nil {
		return nil, err
	}
	return h, nil
}

// portHolder is one scheduled pod that binds host ports.
type portHolder struct {
	pod   string // namespace/name
	ports []hostPort
}

// NewHostPorts indexes the host ports pods bind. pods are everything
// the caller listed from namespace ("" for every namespace); pods not
// yet scheduled, and finished ones, bind nothing.
func NewHostPorts(pods []*corev1.Pod, namespace string) *HostPorts {
	h := &HostPorts{namespace: namespace, byNode: map[string][]portHolder{}}
	for _, p := range pods {
		if p == nil || p.Spec.NodeName == "" || p.Status.Phase == corev1.PodSucceeded || p.Status.Phase == corev1.PodFailed {
			continue
		}
		h.add(p.Namespace, p.Name, p.Spec.NodeName, podHostPorts(&p.Spec))
	}
	return h
}

// hostPortsOf is NewHostPorts over the pod pass's request summaries.
func hostPortsOf(scheduled []scheduledPodReq, namespace string) *HostPorts {
	h := &HostPorts{namespace: namespace, byNode: map[string][]portHolder{}}
	for _, p := range scheduled {
		h.add(p.namespace, p.name, p.node, p.hostPorts)
	}
	return h
}

func (h *HostPorts) add(ns, name, node string, ports []hostPort) {
	if len(ports) > 0 {
		h.byNode[node] = append(h.byNode[node], portHolder{pod: ns + "/" + name, ports: ports})
	}
}

// hostPortClauses judges each host port pod asks for on the admitted
// nodes (those its nodeSelector, node affinity and taints let through):
// `hostPort <port>: free on <f>/<k> schedulable nodes (held by …)` for
// one some read pod holds — "at most" when only one namespace's pods
// were read and some node looked free — and a `not judged` clause for
// those whose holders could not all be seen. When the namespace's pods
// leave a port so hedged and idx may read the whole cluster, it does,
// once, and judges again. A port free everywhere is left out, like a
// term every node satisfies. blocksAll reports a port free on none of
// them: the reason the scheduler gave is then found.
func hostPortClauses(pod *corev1.Pod, admitted []*corev1.Node, idx *HostPorts) (clauses []string, blocksAll bool) {
	want := podHostPorts(&pod.Spec)
	if len(want) == 0 || len(admitted) == 0 {
		return nil, false
	}
	if idx == nil {
		return []string{portsLabel(want) + ": not judged, the pods on the nodes were not read"}, false
	}
	clauses, blocksAll, hedged := judgeHostPorts(want, admitted, idx)
	if hedged && idx.widen != nil {
		idx.widenNow()
		clauses, blocksAll, _ = judgeHostPorts(want, admitted, idx)
	}
	return clauses, blocksAll
}

// judgeHostPorts is hostPortClauses against idx as it stands; hedged
// reports a clause that pods outside idx's namespace could change.
func judgeHostPorts(want []hostPort, admitted []*corev1.Node, idx *HostPorts) (clauses []string, blocksAll, hedged bool) {
	k := len(admitted)
	outside := "pods outside " + idx.namespace + " not read"
	if idx.unread != "" {
		outside += ": " + idx.unread
	}
	var unjudged []hostPort
	freeEvery := make(map[string]bool, k) // node → every wanted port free there
	for _, n := range admitted {
		freeEvery[n.Name] = true
	}
	held := 0 // ports some read pod holds on an admitted node
	for _, w := range want {
		free := 0
		holders := map[string]bool{}
		for _, n := range admitted {
			taken := false
			for _, h := range idx.byNode[n.Name] {
				for _, p := range h.ports {
					if w.conflicts(p) {
						taken = true
						holders[h.pod] = true
						break
					}
				}
			}
			if taken {
				freeEvery[n.Name] = false
			} else {
				free++
			}
		}
		if free == k {
			if idx.namespace != "" {
				unjudged = append(unjudged, w)
			}
			continue
		}
		held++
		// Held on every node by a pod that was read is certain however
		// little was read; otherwise an unread pod may hold the rest.
		partial := idx.namespace != "" && free > 0
		atMost := ""
		if partial {
			atMost = "at most "
			hedged = true
		}
		c := fmt.Sprintf("hostPort %s: free on %s%d/%d schedulable nodes (held by %s", w, atMost, free, k, holderNames(holders))
		if partial {
			c += "; " + outside
		}
		clauses = append(clauses, c+")")
		if free == 0 {
			blocksAll = true
		}
	}
	if held > 1 && !blocksAll {
		left := 0
		for _, ok := range freeEvery {
			if ok {
				left++
			}
		}
		if left == 0 {
			clauses = append(clauses, fmt.Sprintf("together the host ports leave 0/%d schedulable nodes", k))
			blocksAll = true
		}
	}
	if len(unjudged) > 0 {
		hedged = true
		it := "it"
		if len(unjudged) > 1 {
			it = "any"
		}
		clauses = append(clauses, fmt.Sprintf("%s: not judged, no pod in %s holds %s on the %d schedulable nodes; %s", portsLabel(unjudged), idx.namespace, it, k, outside))
	}
	return clauses, blocksAll, hedged
}

// portsLabel is "hostPort 8080/TCP" or "hostPorts 8080/TCP, 53/UDP".
func portsLabel(ps []hostPort) string {
	names := make([]string, len(ps))
	for i, p := range ps {
		names[i] = p.String()
	}
	if len(ps) == 1 {
		return "hostPort " + names[0]
	}
	return "hostPorts " + strings.Join(names, ", ")
}

// holderNames names the holder pods, sorted, at most maxPortHolders.
func holderNames(holders map[string]bool) string {
	names := make([]string, 0, len(holders))
	for n := range holders {
		names = append(names, n)
	}
	sort.Strings(names)
	if len(names) > maxPortHolders {
		return strings.Join(names[:maxPortHolders], ", ") + fmt.Sprintf(", +%d more", len(names)-maxPortHolders)
	}
	return strings.Join(names, ", ")
}
