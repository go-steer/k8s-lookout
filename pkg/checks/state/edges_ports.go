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

package state

// Service → Pod port resolution: edge.target_port_unresolved (#900).
//
// The claim: a Service port whose targetPort is a NAME that no
// container of a selected pod declares (with the Service port's
// protocol) sends no traffic to that pod on that port. This is how the
// EndpointSlice controller resolves it (podutil.FindPort): a named
// targetPort is looked up in the pod's containers' ports, and in its
// restartable (sidecar) init containers'; a pod where the lookup fails
// still gets an endpoint, but one without that port, so kube-proxy
// routes nothing there. The selector matches, the pods are Ready, the
// slices exist and agree with them — every check above this one is
// silent — and `kubectl get endpoints` shows <none>. The derived fact
// ("resolves on 0/2 pods") travels with the raw one it rests on (the
// ports the containers do declare), so the fix — rename one side — is
// readable off the finding without another call.
//
// Severities: critical when the Service routes nowhere — the name
// resolves on none of the selected pods and no other port of the
// Service reaches them all either, like a selector that selects
// nothing. Warning when another port of the same Service does route
// (the main port works and only a metrics port is broken: other_ports=
// resolved says so), and warning when the name resolves on some pods,
// which is a rollout that renamed a port mid-flight or a Service
// fronting two workloads that disagree. A numeric port counts as
// routing: the controller uses the number whether declared or not.
//
// The look-alike is a NUMERIC targetPort no container declares.
// Declaring containerPorts is optional and informational — the kubelet
// does not need it and the endpoint controller uses the number as-is —
// so an undeclared number is not a fault, and a workload that declares
// no ports at all says nothing either way. What is worth a line is a
// number none of the selected pods declares while their containers do
// declare others (targetPort 80 against `http:8080`): the commonest
// wrong-number shape, and still only a hint, since the process may
// listen on ports it never declared (a metrics port, say). So it is
// info, and only from a workload's own pass — `state edges
// --workload`, the bundle's edges section, scan's drill-down into a
// workload stage 1 flagged — where a symptom is already under
// investigation. The target-free sweep (EdgeSweepFindings: scan's
// sweep half, health's Service routing category) leaves it out,
// because across a whole cluster it reads as posture, not an incident.
// `state edges -A` runs every workload's own pass as well as the
// sweep, so it does carry the hint, per workload.
//
// The existing endpoint findings are deliberately unchanged:
// edge.endpoints_missing is about a selecting Service with no
// EndpointSlices at all, and a targetPort that does not resolve does
// not cause that — the controller still writes the slice, with the
// endpoints and without the port — so there is no empty-endpoints
// finding here for this one to explain. It is its own finding instead.

import (
	"fmt"
	"slices"
	"strconv"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/util/intstr"

	"github.com/go-steer/k8s-lookout/pkg/checks"
	"github.com/go-steer/k8s-lookout/pkg/emit"
)

const kindTargetPortUnresolved = "edge.target_port_unresolved"

const (
	reasonTargetPortNotFound   = "TargetPortNotFound"
	reasonTargetPortPartial    = "TargetPortPartial"
	reasonTargetPortUndeclared = "TargetPortUndeclared"
)

// maxContainerPorts bounds the container_ports= detail, the way
// maxSANs bounds sans=.
const maxContainerPorts = 5

func targetPortKind() checks.KindField {
	return checks.Kind(kindTargetPortUnresolved,
		"a Service port's targetPort does not resolve against the selected pods' container ports: a named targetPort no container declares with the port's protocol leaves those endpoints without the port — critical when the Service routes nowhere (it resolves on none of the pods and no other port of the Service reaches them all), warning when another port does (other_ports=resolved) or when it resolves on some pods; info, and only from a workload's own edges pass (never the target-free Service sweep), for a numeric targetPort none of the pods declares while their containers declare other ports (declaring ports is optional, so a hint)",
		emit.SeverityCritical, emit.SeverityWarning, emit.SeverityInfo)
}

// targetPortVerdict is one Service port judged against the pods its
// Service selects.
type targetPortVerdict struct {
	port      corev1.ServicePort
	target    intstr.IntOrString // effective: defaulted to port when unset
	pods      int                // pods judged
	resolved  int                // pods whose containers declare the target
	declaring int                // pods declaring any container port at all
	exposed   []string           // distinct container ports across the pods, rendered
}

// effectiveTargetPort is the targetPort the API server would have
// stored: unset means the port number itself (API defaulting; objects
// that never went through it, like test fixtures, leave it zero).
func effectiveTargetPort(sp corev1.ServicePort) intstr.IntOrString {
	tp := sp.TargetPort
	if (tp.Type == intstr.Int && tp.IntVal == 0) || (tp.Type == intstr.String && tp.StrVal == "") {
		return intstr.FromInt32(sp.Port)
	}
	return tp
}

// protocolOf defaults an empty protocol to TCP, as the API does.
func protocolOf(p corev1.Protocol) corev1.Protocol {
	if p == "" {
		return corev1.ProtocolTCP
	}
	return p
}

// servingPorts is every container port the endpoint controller
// consults for a pod: the app containers', then those of restartable
// (sidecar) init containers, which serve for the pod's lifetime.
func servingPorts(p *corev1.Pod) []corev1.ContainerPort {
	var out []corev1.ContainerPort
	for i := range p.Spec.Containers {
		out = append(out, p.Spec.Containers[i].Ports...)
	}
	for i := range p.Spec.InitContainers {
		c := &p.Spec.InitContainers[i]
		if c.RestartPolicy != nil && *c.RestartPolicy == corev1.ContainerRestartPolicyAlways {
			out = append(out, c.Ports...)
		}
	}
	return out
}

// renderContainerPort is one container port as name:number, bare
// number when unnamed, with the protocol only when it is not TCP.
func renderContainerPort(cp corev1.ContainerPort) string {
	s := strconv.Itoa(int(cp.ContainerPort))
	if cp.Name != "" {
		s = cp.Name + ":" + s
	}
	if proto := protocolOf(cp.Protocol); proto != corev1.ProtocolTCP {
		s += "/" + string(proto)
	}
	return s
}

// judgeTargetPorts resolves every port of svc against pods, the way
// the EndpointSlice controller does (podutil.FindPort): a named target
// matches a container port of that name AND the Service port's
// protocol; a numeric one always resolves for routing, and is counted
// here as resolved only where a container declares that number.
func judgeTargetPorts(svc *corev1.Service, pods []*corev1.Pod) []targetPortVerdict {
	exposedSet := map[string]bool{}
	declaring := 0
	for _, p := range pods {
		ports := servingPorts(p)
		if len(ports) > 0 {
			declaring++
		}
		for _, cp := range ports {
			exposedSet[renderContainerPort(cp)] = true
		}
	}
	exposed := make([]string, 0, len(exposedSet))
	for s := range exposedSet {
		exposed = append(exposed, s)
	}
	slices.Sort(exposed)

	out := make([]targetPortVerdict, 0, len(svc.Spec.Ports))
	for _, sp := range svc.Spec.Ports {
		v := targetPortVerdict{port: sp, target: effectiveTargetPort(sp), pods: len(pods), declaring: declaring, exposed: exposed}
		proto := protocolOf(sp.Protocol)
		for _, p := range pods {
			for _, cp := range servingPorts(p) {
				if protocolOf(cp.Protocol) != proto {
					continue
				}
				if (v.target.Type == intstr.String && cp.Name == v.target.StrVal) ||
					(v.target.Type == intstr.Int && cp.ContainerPort == v.target.IntVal) {
					v.resolved++
					break
				}
			}
		}
		out = append(out, v)
	}
	return out
}

// servicePortLabel names a Service port the way the spec section
// renders one: name:number, bare number when unnamed, protocol only
// when it is not TCP.
func servicePortLabel(sp corev1.ServicePort) string {
	s := strconv.Itoa(int(sp.Port))
	if sp.Name != "" {
		s = sp.Name + ":" + s
	}
	if proto := protocolOf(sp.Protocol); proto != corev1.ProtocolTCP {
		s += "/" + string(proto)
	}
	return s
}

// checkTargetPorts emits edge.target_port_unresolved for the Services
// in scope: in workload and Service-entry mode the candidates whose
// selector selects pods; in the sweep every selecting Service in the
// loaded scope, minus the addon manager's (see sweepCandidates for
// why). The message carries no mode-specific wording, so a caller
// that runs both passes (scan, `state edges -A`) deduplicates it on
// the message.
func (e *edgeScan) checkTargetPorts() {
	if e.unread("", "pods") {
		return // no pods read, nothing to resolve against
	}
	var services []*corev1.Service
	if e.sweep {
		for _, k := range sortedKeys(e.ix.services) {
			svc := e.ix.services[k]
			if len(svc.Spec.Selector) == 0 || svc.Labels[labelAddonManagerMode] == valueAddonManagerReconcile {
				continue
			}
			services = append(services, svc)
		}
	} else {
		for _, k := range sortedKeys(e.candidates) {
			if c := e.candidates[k]; c.viaSelector && !c.emptyIntent {
				services = append(services, c.svc)
			}
		}
	}
	for _, svc := range services {
		var pods []*corev1.Pod
		for _, pk := range e.selectedPods(svc) {
			if p := e.ix.pods[pk]; p != nil {
				pods = append(pods, p)
			}
		}
		if len(pods) == 0 {
			continue // selector_empty's question, not this one's
		}
		verdicts := judgeTargetPorts(svc, pods)
		for i, v := range verdicts {
			if f, ok := e.targetPortFinding(svc, v, othersRoute(verdicts, i)); ok {
				e.add(f)
			}
		}
	}
}

// routesEverywhere reports whether a port carries traffic to every
// selected pod: a numeric target always does (the controller uses the
// number whether or not a container declares it), a named one when it
// resolves on all of them.
func (v targetPortVerdict) routesEverywhere() bool {
	return v.target.Type == intstr.Int || v.resolved == v.pods
}

// othersRoute reports whether some port of the same Service other than
// verdicts[i] routes to every selected pod. Then the Service still
// serves, and a port that resolves nowhere is a broken side door (a
// metrics port, say), not a Service that routes nowhere.
func othersRoute(verdicts []targetPortVerdict, i int) bool {
	for j, v := range verdicts {
		if j != i && v.routesEverywhere() {
			return true
		}
	}
	return false
}

// targetPortFinding renders one verdict, or reports false when it is
// healthy (or, for a numeric target, not worth a line in this mode).
// othersRoute: another port of the Service routes to every selected
// pod, which caps an unresolved port at a warning.
func (e *edgeScan) targetPortFinding(svc *corev1.Service, v targetPortVerdict, othersRoute bool) (emit.Finding, bool) {
	named := v.target.Type == intstr.String
	var sev, reason, msg string
	ports := capList(v.exposed, maxContainerPorts)
	exposed := "no container declares a port"
	if ports != "" {
		exposed = "containers expose " + ports
	}
	head := fmt.Sprintf("targetPort %s (port %s)", v.target.String(), servicePortLabel(v.port))
	switch {
	case named && v.resolved == v.pods:
		return emit.Finding{}, false
	case named && v.resolved == 0 && othersRoute:
		sev, reason = emit.SeverityWarning, reasonTargetPortNotFound
		msg = fmt.Sprintf("%s: resolves on 0/%d pods (%s) — this port reaches no pod; the Service's other ports resolve", head, v.pods, exposed)
	case named && v.resolved == 0:
		sev, reason = emit.SeverityCritical, reasonTargetPortNotFound
		msg = fmt.Sprintf("%s: resolves on 0/%d pods (%s) — no traffic reaches them on this port", head, v.pods, exposed)
	case named:
		sev, reason = emit.SeverityWarning, reasonTargetPortPartial
		msg = fmt.Sprintf("%s: resolves on %d/%d pods (%s)", head, v.resolved, v.pods, exposed)
	case e.sweep || v.resolved > 0 || v.declaring == 0:
		// A numeric target: silent in the sweep, where some pod
		// declares it, or where no pod declares any port (optional).
		return emit.Finding{}, false
	default:
		sev, reason = emit.SeverityInfo, reasonTargetPortUndeclared
		msg = fmt.Sprintf("%s: no selected pod declares it (%s) — a hint, not proof: declaring container ports is optional", head, exposed)
	}
	portRef := v.port.Name
	if portRef == "" {
		portRef = strconv.Itoa(int(v.port.Port))
	}
	details := append(e.workloadDetail(),
		emit.Field{Key: "port", Value: portRef},
		emit.Field{Key: "target_port", Value: v.target.String()},
		emit.Field{Key: "selected", Value: strconv.Itoa(v.pods)})
	if named {
		details = append(details, emit.Field{Key: "resolved", Value: strconv.Itoa(v.resolved)})
	}
	if named && v.resolved == 0 && othersRoute {
		details = append(details, emit.Field{Key: "other_ports", Value: "resolved"})
	}
	if ports != "" {
		details = append(details, emit.Field{Key: "container_ports", Value: ports})
	}
	return emit.Finding{
		Kind:         kindTargetPortUnresolved,
		Severity:     sev,
		Namespace:    svc.Namespace,
		KindOfObject: "Service",
		Name:         svc.Name,
		Reason:       reason,
		Message:      msg,
		Details:      details,
	}, true
}

// ServiceObject returns the Service this List pass read, or nil. The
// bundle renders it in its spec section when the target was resolved
// from it (#900); read-only by convention, like WorkloadObject.
func (c *Cluster) ServiceObject(namespace, name string) *corev1.Service {
	return c.ix.services[key(namespace, name)]
}
