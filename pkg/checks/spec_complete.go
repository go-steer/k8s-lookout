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

package checks

import (
	"strings"

	"github.com/go-steer/k8s-lookout/pkg/emit"
)

// The complete spec (#918). The dedicated renderers pick fields; a
// field none of them picks used to be invisible, and a model reading
// the bundle took a missing field as an unset one (a rollout that
// added dnsPolicy: Default, a 512m memory limit, a Job's
// backoffLimitPerIndex). So every kind with a dedicated renderer also
// carries spec=: the sanitized object, everything but metadata and
// status, flattened to path=value pairs like the generic fallback,
// with the API server's defaults left out. The dedicated details stay
// beside it: they are what lookout derives, spec= is what is set.
//
// Leaving defaults out is what keeps spec= short, and the one place it
// could hide something, so the rule is one-directional: a value is
// dropped only when it equals the default the API server would have
// written, and a field this file does not know is always rendered. A
// default the table misses costs a few bytes; it never hides a value
// someone set. A few defaults stay even when they hold the default
// value, because they explain behavior on their own: a StatefulSet's
// podManagementPolicy (OrderedReady holds pods 1..n until pod 0 is
// Ready), a Job's backoffLimit, parallelism and completions, a
// workload's replicas. They are simply not in the table.

// completeSpecKinds are the kinds whose spec= drops defaults. Every
// other kind keeps the generic fallback's spec= as it was: the whole
// sanitized spec, nothing dropped.
var completeSpecKinds = map[string]bool{
	"Pod": true, "Deployment": true, "ReplicaSet": true, "StatefulSet": true,
	"DaemonSet": true, "Job": true, "CronJob": true, "Service": true,
}

// completeSpecDetail is spec= for a kind with a dedicated renderer, or
// false when the object sets nothing past its defaults.
func completeSpecDetail(kind string, u map[string]any) (emit.Field, bool) {
	c := specCopy(u)
	elideDefaults(kind, c, ownedByDaemonSet(u))
	if flat := flattenSpec(c); flat != "" {
		return emit.Field{Key: "spec", Value: flat}, true
	}
	return emit.Field{}, false
}

// completeStatusDetail is status=, the object's status flattened to
// path=value pairs the way spec= flattens its spec: everything the
// controller or kubelet reports — every condition with its reason and
// message, healthy ones included, each container's state, last state,
// restart count and ready flag — so nothing the dedicated details
// leave out reads as absent. Left out as pure noise: a container
// status's volumeMounts (the spec's, repeated) and user (the process
// uid/gid), and the plural hostIPs/podIPs beside their singular
// forms. The sanitizer already dropped observedGeneration, image and
// container IDs, and probe timestamps.
func completeStatusDetail(u map[string]any) (emit.Field, bool) {
	st, ok := deepCopy(u["status"]).(map[string]any)
	if !ok || len(st) == 0 {
		return emit.Field{}, false
	}
	for _, k := range []string{"containerStatuses", "initContainerStatuses", "ephemeralContainerStatuses"} {
		list, _ := st[k].([]any)
		for _, e := range list {
			if cs, ok := e.(map[string]any); ok {
				delete(cs, "volumeMounts")
				delete(cs, "user")
			}
		}
	}
	if _, ok := st["hostIP"]; ok {
		delete(st, "hostIPs")
	}
	if _, ok := st["podIP"]; ok {
		delete(st, "podIPs")
	}
	var pairs []string
	flattenValue("status", st, &pairs)
	if len(pairs) == 0 {
		return emit.Field{}, false
	}
	return emit.Field{Key: "status", Value: cutFlat(strings.Join(pairs, " "))}, true
}

// specCopy deep-copies the fields flattenSpec renders, so eliding
// defaults never touches the object the dedicated renderers read.
func specCopy(u map[string]any) map[string]any {
	out := map[string]any{}
	for k, v := range u {
		switch k {
		case "kind", "apiVersion", "metadata", "status":
			continue
		}
		out[k] = deepCopy(v)
	}
	return out
}

func deepCopy(v any) any {
	switch val := v.(type) {
	case map[string]any:
		m := make(map[string]any, len(val))
		for k, e := range val {
			m[k] = deepCopy(e)
		}
		return m
	case []any:
		s := make([]any, len(val))
		for i, e := range val {
			s[i] = deepCopy(e)
		}
		return s
	default:
		return v
	}
}

// ownedByDaemonSet reports whether a DaemonSet controls the object:
// its pods carry the controller's node.kubernetes.io/* tolerations.
func ownedByDaemonSet(u map[string]any) bool {
	for _, o := range subSlice(subMap(u, "metadata"), "ownerReferences") {
		m, _ := o.(map[string]any)
		if str(m, "kind") == "DaemonSet" && m["controller"] == true {
			return true
		}
	}
	return false
}

// elideDefaults drops, in place, the API server's defaults from one
// object's spec-bearing fields (a specCopy). daemonSetPod marks a Pod
// a DaemonSet controls.
func elideDefaults(kind string, u map[string]any, daemonSetPod bool) {
	spec := subMap(u, "spec")
	if spec == nil {
		return
	}
	switch kind {
	case "Pod":
		elidePodSpec(spec, true, daemonSetPod)
	case "Deployment":
		dropIf(spec, "revisionHistoryLimit", 10)
		dropIf(spec, "progressDeadlineSeconds", 600)
		dropDefaultStrategy(spec, "strategy", map[string]any{"maxSurge": "25%", "maxUnavailable": "25%"})
		elideTemplate(spec)
	case "ReplicaSet":
		elideTemplate(spec)
	case "StatefulSet":
		dropIf(spec, "revisionHistoryLimit", 10)
		dropDefaultStrategy(spec, "updateStrategy", map[string]any{"partition": float64(0)})
		if p := subMap(spec, "persistentVolumeClaimRetentionPolicy"); str(p, "whenDeleted") == "Retain" && str(p, "whenScaled") == "Retain" && len(p) == 2 {
			delete(spec, "persistentVolumeClaimRetentionPolicy")
		}
		for _, t := range subSlice(spec, "volumeClaimTemplates") {
			if m, ok := t.(map[string]any); ok {
				delete(m, "status")
				dropIf(subMap(m, "spec"), "volumeMode", "Filesystem")
				dropEmpty(m, "metadata")
			}
		}
		elideTemplate(spec)
	case "DaemonSet":
		dropIf(spec, "revisionHistoryLimit", 10)
		dropDefaultStrategy(spec, "updateStrategy", map[string]any{"maxSurge": float64(0), "maxUnavailable": float64(1)})
		elideTemplate(spec)
	case "Job":
		elideJobSpec(spec)
	case "CronJob":
		dropIf(spec, "concurrencyPolicy", "Allow")
		dropIf(spec, "suspend", false)
		dropIf(spec, "successfulJobsHistoryLimit", 3)
		dropIf(spec, "failedJobsHistoryLimit", 1)
		if jt := subMap(spec, "jobTemplate"); jt != nil {
			if js := subMap(jt, "spec"); js != nil {
				elideJobSpec(js)
			}
			dropEmpty(jt, "metadata")
		}
	case "Service":
		elideServiceSpec(spec)
	}
}

// elideTemplate elides a workload's pod template.
func elideTemplate(spec map[string]any) {
	tpl := subMap(spec, "template")
	if tpl == nil {
		return
	}
	if ps := subMap(tpl, "spec"); ps != nil {
		elidePodSpec(ps, false, false)
	}
	dropEmpty(tpl, "metadata")
}

// jobControllerLabels are the labels the Job controller stamps on the
// selector and the pod template: a per-Job UID and the Job's own name,
// noise on every read.
var jobControllerLabels = []string{
	"batch.kubernetes.io/controller-uid", "controller-uid",
	"batch.kubernetes.io/job-name", "job-name",
}

func elideJobSpec(spec map[string]any) {
	dropIf(spec, "completionMode", "NonIndexed")
	dropIf(spec, "suspend", false)
	dropIf(spec, "manualSelector", false)
	if _, ok := spec["podFailurePolicy"]; !ok {
		dropIf(spec, "podReplacementPolicy", "TerminatingOrFailed")
	}
	if sel := subMap(spec, "selector"); sel != nil {
		ml := subMap(sel, "matchLabels")
		for _, l := range jobControllerLabels {
			delete(ml, l)
		}
		dropEmpty(sel, "matchLabels")
		dropEmpty(spec, "selector")
	}
	if tpl := subMap(spec, "template"); tpl != nil {
		labels := subMap(subMap(tpl, "metadata"), "labels")
		for _, l := range jobControllerLabels {
			delete(labels, l)
		}
		dropEmpty(subMap(tpl, "metadata"), "labels")
	}
	elideTemplate(spec)
}

// elidePodSpec drops a pod spec's defaults. pod is true for a Pod's
// own spec, which also carries what admission adds to every pod: the
// projected ServiceAccount token volume and the 300s not-ready /
// unreachable tolerations.
func elidePodSpec(ps map[string]any, pod, daemonSetPod bool) {
	dropIf(ps, "dnsPolicy", "ClusterFirst")
	dropIf(ps, "restartPolicy", "Always")
	dropIf(ps, "schedulerName", "default-scheduler")
	dropIf(ps, "terminationGracePeriodSeconds", 30)
	dropIf(ps, "enableServiceLinks", true)
	dropIf(ps, "preemptionPolicy", "PreemptLowerPriority")
	if _, ok := ps["priorityClassName"]; !ok {
		dropIf(ps, "priority", 0)
	}
	// serviceAccount is the deprecated mirror of serviceAccountName.
	if str(ps, "serviceAccount") == str(ps, "serviceAccountName") {
		delete(ps, "serviceAccount")
	}
	var tokenVolumes map[string]bool
	if pod {
		tokenVolumes = dropTokenVolumes(ps)
		dropPlatformTolerations(ps, daemonSetPod)
	}
	for _, v := range subSlice(ps, "volumes") {
		elideVolume(v)
	}
	for _, key := range []string{"initContainers", "containers", "ephemeralContainers"} {
		for _, c := range subSlice(ps, key) {
			if m, ok := c.(map[string]any); ok {
				elideContainer(m, tokenVolumes)
			}
		}
	}
	dropEmpty(ps, "securityContext")
}

// dropTokenVolumes removes the projected ServiceAccount token volume
// (kube-api-access-<hash>) the admission controller adds to every pod
// and returns its names, so the containers' mounts of it go too.
func dropTokenVolumes(ps map[string]any) map[string]bool {
	names := map[string]bool{}
	var keep []any
	for _, v := range subSlice(ps, "volumes") {
		m, _ := v.(map[string]any)
		if name := str(m, "name"); strings.HasPrefix(name, "kube-api-access-") && m["projected"] != nil {
			names[name] = true
			continue
		}
		keep = append(keep, v)
	}
	setOrDrop(ps, "volumes", keep)
	return names
}

// dropPlatformTolerations removes the tolerations Kubernetes adds to
// every pod (the 300s not-ready/unreachable NoExecute pair) and the
// node.kubernetes.io/* set the DaemonSet controller adds to its pods,
// as the dedicated tolerations= detail does.
func dropPlatformTolerations(ps map[string]any, daemonSetPod bool) {
	var keep []any
	for _, t := range subSlice(ps, "tolerations") {
		m, _ := t.(map[string]any)
		if platformTolerationMap(m, daemonSetPod) {
			continue
		}
		keep = append(keep, t)
	}
	setOrDrop(ps, "tolerations", keep)
}

// platformTolerationMap is placement.go's platformToleration over an
// unstructured toleration.
func platformTolerationMap(t map[string]any, daemonSetPod bool) bool {
	key := str(t, "key")
	if str(t, "operator") != "Exists" || !strings.HasPrefix(key, "node.kubernetes.io/") {
		return false
	}
	if daemonSetPod {
		return true
	}
	return (key == "node.kubernetes.io/not-ready" || key == "node.kubernetes.io/unreachable") &&
		str(t, "effect") == "NoExecute" && numEquals(t["tolerationSeconds"], 300)
}

func elideContainer(c map[string]any, tokenVolumes map[string]bool) {
	dropIf(c, "terminationMessagePath", "/dev/termination-log")
	dropIf(c, "terminationMessagePolicy", "File")
	if img, ok := c["imagePullPolicy"].(string); ok && img == defaultPullPolicy(str(c, "image")) {
		delete(c, "imagePullPolicy")
	}
	for _, p := range subSlice(c, "ports") {
		if m, ok := p.(map[string]any); ok {
			dropIf(m, "protocol", "TCP")
		}
	}
	for _, key := range []string{"livenessProbe", "readinessProbe", "startupProbe"} {
		if p := subMap(c, key); p != nil {
			dropIf(p, "timeoutSeconds", 1)
			dropIf(p, "periodSeconds", 10)
			dropIf(p, "successThreshold", 1)
			dropIf(p, "failureThreshold", 3)
			dropIf(subMap(p, "httpGet"), "scheme", "HTTP")
		}
	}
	for _, key := range []string{"postStart", "preStop"} {
		dropIf(subMap(subMap(subMap(c, "lifecycle"), key), "httpGet"), "scheme", "HTTP")
	}
	for _, e := range subSlice(c, "env") {
		m, _ := e.(map[string]any)
		dropIf(subMap(subMap(m, "valueFrom"), "fieldRef"), "apiVersion", "v1")
	}
	if len(tokenVolumes) > 0 {
		var keep []any
		for _, m := range subSlice(c, "volumeMounts") {
			mm, _ := m.(map[string]any)
			if tokenVolumes[str(mm, "name")] {
				continue
			}
			keep = append(keep, m)
		}
		setOrDrop(c, "volumeMounts", keep)
	}
	dropEmpty(c, "resources")
	dropEmpty(c, "securityContext")
}

// defaultPullPolicy is the imagePullPolicy the API server writes for
// an image reference: Always for :latest or no tag, IfNotPresent for
// any other tag or a digest.
func defaultPullPolicy(image string) string {
	if strings.Contains(image, "@") {
		return "IfNotPresent"
	}
	// The tag is after the last ':' of the last path segment, so a
	// registry port (host:5000/app) is not mistaken for one.
	last := image[strings.LastIndex(image, "/")+1:]
	i := strings.LastIndex(last, ":")
	if i < 0 || last[i+1:] == "latest" {
		return "Always"
	}
	return "IfNotPresent"
}

func elideVolume(v any) {
	m, ok := v.(map[string]any)
	if !ok {
		return
	}
	for _, src := range []string{"configMap", "secret", "projected", "downwardAPI"} {
		dropIf(subMap(m, src), "defaultMode", 420)
	}
	dropIf(subMap(m, "hostPath"), "type", "")
	for _, item := range subSlice(subMap(m, "downwardAPI"), "items") {
		im, _ := item.(map[string]any)
		dropIf(subMap(im, "fieldRef"), "apiVersion", "v1")
	}
	for _, s := range subSlice(subMap(m, "projected"), "sources") {
		sm, _ := s.(map[string]any)
		for _, item := range subSlice(subMap(sm, "downwardAPI"), "items") {
			im, _ := item.(map[string]any)
			dropIf(subMap(im, "fieldRef"), "apiVersion", "v1")
		}
	}
}

func elideServiceSpec(spec map[string]any) {
	dropIf(spec, "type", "ClusterIP")
	dropIf(spec, "sessionAffinity", "None")
	dropIf(spec, "internalTrafficPolicy", "Cluster")
	dropIf(spec, "externalTrafficPolicy", "Cluster")
	dropIf(spec, "ipFamilyPolicy", "SingleStack")
	dropIf(spec, "allocateLoadBalancerNodePorts", true)
	if fams := subSlice(spec, "ipFamilies"); len(fams) == 1 && fams[0] == "IPv4" {
		delete(spec, "ipFamilies")
	}
	if ips := subSlice(spec, "clusterIPs"); len(ips) == 1 && ips[0] == spec["clusterIP"] {
		delete(spec, "clusterIPs")
	}
	for _, p := range subSlice(spec, "ports") {
		m, ok := p.(map[string]any)
		if !ok {
			continue
		}
		dropIf(m, "protocol", "TCP")
		if t, ok := m["targetPort"]; ok && numEquals(t, m["port"]) {
			delete(m, "targetPort")
		}
	}
}

// dropDefaultStrategy removes a rollout strategy that is the default:
// type RollingUpdate with exactly the default rollingUpdate knobs.
func dropDefaultStrategy(spec map[string]any, key string, knobs map[string]any) {
	s := subMap(spec, key)
	if s == nil || str(s, "type") != "RollingUpdate" {
		return
	}
	ru := subMap(s, "rollingUpdate")
	if len(ru) != len(knobs) {
		return
	}
	for k, want := range knobs {
		if !scalarEquals(ru[k], want) {
			return
		}
	}
	delete(spec, key)
}

// dropIf deletes m[key] when it holds want (a string, bool or number).
func dropIf(m map[string]any, key string, want any) {
	if m == nil {
		return
	}
	if v, ok := m[key]; ok && scalarEquals(v, want) {
		delete(m, key)
	}
}

// dropEmpty deletes m[key] when it is an empty map or list.
func dropEmpty(m map[string]any, key string) {
	if m == nil {
		return
	}
	switch v := m[key].(type) {
	case map[string]any:
		if len(v) == 0 {
			delete(m, key)
		}
	case []any:
		if len(v) == 0 {
			delete(m, key)
		}
	}
}

func setOrDrop(m map[string]any, key string, list []any) {
	if len(list) == 0 {
		delete(m, key)
		return
	}
	m[key] = list
}

func scalarEquals(v, want any) bool {
	switch w := want.(type) {
	case string:
		s, ok := v.(string)
		return ok && s == w
	case bool:
		b, ok := v.(bool)
		return ok && b == w
	default:
		return numEquals(v, want)
	}
}

// numEquals compares two JSON-ish numbers (float64 from a JSON round
// trip, int64 from the dynamic client, int from a literal).
func numEquals(a, b any) bool {
	x, ok1 := asFloat(a)
	y, ok2 := asFloat(b)
	return ok1 && ok2 && x == y
}

func asFloat(v any) (float64, bool) {
	switch n := v.(type) {
	case float64:
		return n, true
	case int64:
		return float64(n), true
	case int:
		return float64(n), true
	case int32:
		return float64(n), true
	}
	return 0, false
}

// CompleteSpec is the object spec= renders, before flattening: the
// sanitized object minus metadata and status, with the API server's
// defaults left out for the kinds that have a dedicated renderer. The
// bundle's rollout history diffs two ReplicaSets' templates on it, so
// changed= can name any field that differs, not only the ones the
// dedicated renderers pick.
func CompleteSpec(kind string, obj any) (map[string]any, error) {
	u, err := toUnstructured(obj)
	if err != nil {
		return nil, err
	}
	u["kind"] = kind
	u = emit.SanitizeUnstructured(u)
	c := specCopy(u)
	if completeSpecKinds[kind] {
		elideDefaults(kind, c, ownedByDaemonSet(u))
	}
	return c, nil
}

// WithoutCompleteSpec drops spec= and status= from the findings of the kinds that
// carry it since #918, leaving everything else as rendered. The watch
// path's enrichment uses it: its bundle has a fixed byte budget sized
// for the agent's per-inject ceiling (--enrich-cap), cut at section
// boundaries in a fixed order with spec first, so a larger spec section
// would push the delta section, the failure itself, out of the payload.
// Until that ceiling rises, the incident payload keeps its pre-#918
// spec section, and the agent reads the complete spec with
// `lookout triage spec`.
func WithoutCompleteSpec(fs []emit.Finding) []emit.Finding {
	out := make([]emit.Finding, len(fs))
	for i, f := range fs {
		if f.Kind == "spec.resource" && completeSpecKinds[f.KindOfObject] {
			var keep []emit.Field
			for _, d := range f.Details {
				if d.Key != "spec" && d.Key != "status" {
					keep = append(keep, d)
				}
			}
			f.Details = keep
		}
		out[i] = f
	}
	return out
}
