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

package bundle

// Callees: what the target calls (#941), the other side of callers.go.
// A client's bundle shows its env URL as a string inside spec=; the
// service behind it, whether that service is up, and whether the
// client's pods started while it was down, are one hop away for an
// agent that follows the URL by hand, and invisible to one that reads
// the bundle as the whole story.
//
// A callee is a Service that exists and that a container env value of
// the target's pods names as a host: <svc>.<ns>, with or without .svc
// and a cluster domain, in any namespace, or a bare <svc> in the
// target's own namespace. The host must start the value or follow
// "//", "@", a comma, a semicolon or whitespace, so a key=value list
// like "ctr=0.6" is not read as a host. envFrom sources and config
// files are not read, as for callers.

import (
	"context"
	"regexp"
	"slices"
	"strconv"
	"strings"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/client-go/kubernetes"

	"github.com/go-steer/k8s-lookout/pkg/checks/state"
	"github.com/go-steer/k8s-lookout/pkg/emit"
)

// skippedCallees is the head's skipped= name for a refused callee read
// (a Service or pod List in a named namespace).
const skippedCallees = "callees"

// maxCallees bounds the callee lines, and maxCalleeNamespaces the
// namespaces read to find them.
const (
	maxCallees          = 10
	maxCalleeNamespaces = 10
)

var (
	// calleeHost finds hosts in an env value: a DNS label, optionally
	// followed by more labels, at a host position.
	calleeHost = regexp.MustCompile(`(?i)(?:^|//|@|[,;\s])([a-z0-9](?:[-a-z0-9]*[a-z0-9])?(?:\.[a-z0-9](?:[-a-z0-9]*[a-z0-9])?)*)\.?(?:$|[:/,;\s])`)
	dnsLabel   = regexp.MustCompile(`^[a-z0-9]([-a-z0-9]*[a-z0-9])?$`)
)

// calleeRef is one Service a container env names.
type calleeRef struct{ namespace, name string }

// hostRefs reads the Service references in one env value: a.b[.svc…]
// as Service a in namespace b, and a bare a as Service a in ns.
func hostRefs(ns, value string) []calleeRef {
	var out []calleeRef
	for _, m := range calleeHost.FindAllStringSubmatch(value, -1) {
		labels := strings.Split(strings.ToLower(m[1]), ".")
		if labels[0][0] < 'a' || labels[0][0] > 'z' {
			continue // a Service name starts with a letter (DNS-1035): "0.6" is no host
		}
		switch {
		case len(labels) == 1:
			out = append(out, calleeRef{ns, labels[0]})
		case len(labels) == 2, labels[2] == "svc":
			if dnsLabel.MatchString(labels[1]) {
				out = append(out, calleeRef{labels[1], labels[0]})
			}
		}
	}
	return out
}

// serviceCallees returns the radius.neighbor relation=callee lines for
// the target's pods: one per Service their env names that exists. A
// refused read is returned as the error, for the head's skipped= note.
// No env reference means no read.
//
// Services and pods in the target's namespace come from the List pass;
// another namespace costs one Service List and one pod List, bounded
// by allowed when non-nil (the sentinel's watched namespaces) and by
// maxCalleeNamespaces.
func serviceCallees(ctx context.Context, client kubernetes.Interface, cluster *state.Cluster, wl emit.WorkloadRef, pods []*corev1.Pod, allowed []string) ([]emit.Finding, error) {
	vars := map[calleeRef]map[string]bool{}
	var order []calleeRef
	for _, p := range pods {
		for _, c := range slices.Concat(p.Spec.InitContainers, p.Spec.Containers) {
			for _, e := range c.Env {
				if e.Value == "" {
					continue
				}
				for _, r := range hostRefs(p.Namespace, e.Value) {
					if vars[r] == nil {
						vars[r] = map[string]bool{}
						order = append(order, r)
					}
					vars[r][e.Name] = true
				}
			}
		}
	}
	if len(order) == 0 {
		return nil, nil
	}

	// The Services and pods of each namespace named, the target's own
	// from the List pass.
	type nsObjs struct {
		svcs     map[string]*corev1.Service
		pods     []*corev1.Pod
		podsRead bool
	}
	byNS := map[string]*nsObjs{}
	own := &nsObjs{svcs: map[string]*corev1.Service{}, pods: listedPods(cluster), podsRead: !podsSkipped(cluster)}
	for _, o := range cluster.Objects() {
		if svc, ok := o.(*corev1.Service); ok && svc.Namespace == wl.Namespace {
			own.svcs[svc.Name] = svc
		}
	}
	byNS[wl.Namespace] = own
	var namespaces []string
	for _, r := range order {
		if _, ok := byNS[r.namespace]; ok || slices.Contains(namespaces, r.namespace) {
			continue
		}
		if allowed != nil && !slices.Contains(allowed, r.namespace) {
			continue
		}
		namespaces = append(namespaces, r.namespace)
	}
	slices.Sort(namespaces)
	if len(namespaces) > maxCalleeNamespaces {
		namespaces = namespaces[:maxCalleeNamespaces]
	}
	var readErr error
	for _, ns := range namespaces {
		sl, err := client.CoreV1().Services(ns).List(ctx, metav1.ListOptions{})
		if err != nil {
			readErr = err
			continue
		}
		if len(sl.Items) == 0 {
			continue // no such namespace, or nothing in it: no pod List
		}
		objs := &nsObjs{svcs: map[string]*corev1.Service{}}
		for i := range sl.Items {
			objs.svcs[sl.Items[i].Name] = &sl.Items[i]
		}
		pl, err := client.CoreV1().Pods(ns).List(ctx, metav1.ListOptions{})
		if err != nil {
			readErr = err
		} else {
			objs.podsRead = true
			for i := range pl.Items {
				objs.pods = append(objs.pods, &pl.Items[i])
			}
		}
		byNS[ns] = objs
	}

	type line struct {
		key string
		f   emit.Finding
	}
	var lines []line
	for _, r := range order {
		objs := byNS[r.namespace]
		if objs == nil {
			continue
		}
		svc := objs.svcs[r.name]
		if svc == nil {
			continue
		}
		obj := emit.WorkloadRef{Kind: "Service", Namespace: svc.Namespace, Name: svc.Name}
		var backing []*corev1.Pod
		if len(svc.Spec.Selector) > 0 {
			sel := labels.SelectorFromSet(svc.Spec.Selector)
			for _, p := range objs.pods {
				if p.Namespace == svc.Namespace && sel.Matches(labels.Set(p.Labels)) {
					backing = append(backing, p)
				}
			}
		}
		if wlKey := backingWorkload(backing); wlKey != nil {
			obj = *wlKey
		}
		if obj == wl {
			continue // the target calling its own Service
		}
		d := []emit.Field{
			{Key: "relation", Value: "callee"},
			{Key: "hop", Value: "1"},
			{Key: "via", Value: "env"},
			{Key: "service", Value: "Service/" + svc.Namespace + "/" + svc.Name},
			{Key: "env_vars", Value: strings.Join(sortedKeys(vars[r]), ",")},
		}
		if len(svc.Spec.Selector) > 0 && objs.podsRead {
			ready, total := readyCount(backing)
			d = append(d, emit.Field{Key: "ready", Value: strconv.Itoa(ready) + "/" + strconv.Itoa(total)})
			if from, to, ok := unreadyWindow(backing); ok && serviceOutlives(svc.CreationTimestamp.Time, from) {
				if names := startedInWindow(pods, from, to); names != "" {
					d = append(d, emit.Field{Key: "target_started_before_ready", Value: names})
				}
			}
		}
		lines = append(lines, line{
			key: obj.String() + " " + svc.Namespace + "/" + svc.Name,
			f: emit.Finding{
				Kind:         KindRadiusNeighbor,
				Severity:     emit.SeverityInfo,
				Namespace:    obj.Namespace,
				KindOfObject: obj.Kind,
				Name:         obj.Name,
				Details:      d,
			},
		})
	}
	slices.SortFunc(lines, func(a, b line) int { return strings.Compare(a.key, b.key) })
	out := make([]emit.Finding, 0, min(len(lines), maxCallees))
	for i, l := range lines {
		if i == maxCallees {
			out[len(out)-1].Details = append(out[len(out)-1].Details,
				emit.Field{Key: "more_callees", Value: strconv.Itoa(len(lines) - maxCallees)})
			break
		}
		out = append(out, l.f)
	}
	return out, readErr
}

// backingWorkload is the workload the Service's pods belong to, the
// first by name when they belong to more than one; nil without pods.
func backingWorkload(pods []*corev1.Pod) *emit.WorkloadRef {
	var best *emit.WorkloadRef
	for _, p := range pods {
		w := podController(p)
		if best == nil || w.String() < best.String() {
			best = &w
		}
	}
	return best
}
