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

// Callers: who breaks next when the target does. The radius walks the
// graph's edges (owners, selectors, mounts, the node), and none of
// them points from a client to the Service it calls: that link lives
// in the client's environment, as a DNS name. When a store's Service
// loses its endpoints, the bundle about the store should name the
// workloads that call it, in whatever namespace, or an agent reading
// it concludes "the store blipped and recovered" and stops one hop
// short of the pod that never did.
//
// A caller is a pod outside the target whose container env sets a
// value naming one of the target's Services: <svc>.<ns>, with or
// without .svc and a cluster domain, from any namespace; a bare <svc>
// as a host (svc, svc:port, scheme://svc) only from the Service's own
// namespace, where it resolves. Pods fold into their top controller.
// envFrom sources and config files are not read: a reference there is
// a known blind spot, and the absence of callers is not a claim.

import (
	"context"
	"fmt"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/client-go/kubernetes"

	"github.com/go-steer/k8s-lookout/pkg/checks/state"
	"github.com/go-steer/k8s-lookout/pkg/emit"
)

// skippedCallers is the head's skipped= name for a refused caller
// search (the cross-namespace pod List).
const skippedCallers = "callers"

// maxCallers bounds the caller lines; the last one says how many more.
const maxCallers = 10

// serviceRef is one Service of the target and the patterns that find
// it in an env value.
type serviceRef struct {
	namespace, name string
	qualified       *regexp.Regexp // <svc>.<ns>[.svc[.domain]] from anywhere
	bare            *regexp.Regexp // <svc> as a host, same namespace only
}

func newServiceRef(namespace, name string) serviceRef {
	n, ns := regexp.QuoteMeta(name), regexp.QuoteMeta(namespace)
	return serviceRef{
		namespace: namespace,
		name:      name,
		qualified: regexp.MustCompile(`(?i)(?:^|[^a-z0-9.-])` + n + `\.` + ns + `(?:\.svc(?:\.[a-z0-9-]+)*)?\.?(?:$|[^a-z0-9.-])`),
		bare:      regexp.MustCompile(`(?i)(?:^|//|@)` + n + `(?:$|[:/])`),
	}
}

func (s serviceRef) matches(podNamespace, value string) bool {
	if s.qualified.MatchString(value) {
		return true
	}
	return podNamespace == s.namespace && s.bare.MatchString(value)
}

// targetServices are the Services in wl's namespace whose selector
// selects one of the target's pods, plus a Service entry the bundle
// was resolved from.
func targetServices(cluster *state.Cluster, wl emit.WorkloadRef, pods []*corev1.Pod, entry emit.WorkloadRef) []serviceRef {
	seen := map[string]bool{}
	var out []serviceRef
	add := func(ns, name string) {
		if !seen[ns+"/"+name] {
			seen[ns+"/"+name] = true
			out = append(out, newServiceRef(ns, name))
		}
	}
	if entry.Kind == "Service" {
		add(entry.Namespace, entry.Name)
	}
	for _, o := range cluster.Objects() {
		svc, ok := o.(*corev1.Service)
		if !ok || svc.Namespace != wl.Namespace || len(svc.Spec.Selector) == 0 {
			continue
		}
		sel := labels.SelectorFromSet(svc.Spec.Selector)
		for _, p := range pods {
			if sel.Matches(labels.Set(p.Labels)) {
				add(svc.Namespace, svc.Name)
				break
			}
		}
	}
	slices.SortFunc(out, func(a, b serviceRef) int { return strings.Compare(a.namespace+"/"+a.name, b.namespace+"/"+b.name) })
	return out
}

// serviceCallers returns the radius.neighbor relation=caller lines for
// wl: one per calling workload, naming the Service it calls and the
// env variables that name it. A refused pod List is returned as the
// error, for the head's skipped= note; no Services means no read.
//
// The pods come from, in order: opts.CallerPods; the List pass, when it
// read every namespace and its pods; one List per opts.CallerNamespaces;
// else clusterPods, the cluster-wide List Build shares with the
// host-port check.
func serviceCallers(ctx context.Context, client kubernetes.Interface, cluster *state.Cluster, wl emit.WorkloadRef, pods []*corev1.Pod, opts BuildOptions, clusterPods func(context.Context) ([]corev1.Pod, error)) ([]emit.Finding, error) {
	svcs := targetServices(cluster, wl, pods, opts.Entry)
	if len(svcs) == 0 {
		return nil, nil
	}
	list := opts.CallerPods
	switch {
	case list != nil:
	case opts.ListNamespace == metav1.NamespaceAll && !podsSkipped(cluster):
		list = func(context.Context) ([]corev1.Pod, error) {
			var out []corev1.Pod
			for _, p := range listedPods(cluster) {
				out = append(out, *p)
			}
			return out, nil
		}
	case len(opts.CallerNamespaces) > 0:
		list = func(ctx context.Context) ([]corev1.Pod, error) { return listPods(ctx, client, opts.CallerNamespaces) }
	default:
		list = clusterPods
	}
	all, err := list(ctx)
	if err != nil {
		return nil, err
	}
	own := map[string]bool{}
	for _, p := range pods {
		own[p.Namespace+"/"+p.Name] = true
	}
	type caller struct {
		ref  emit.WorkloadRef
		svcs map[string]bool
		vars map[string]bool
		pods map[string]*corev1.Pod
	}
	callers := map[string]*caller{}
	for i := range all {
		p := &all[i]
		if own[p.Namespace+"/"+p.Name] {
			continue
		}
		for _, c := range slices.Concat(p.Spec.InitContainers, p.Spec.Containers) {
			for _, e := range c.Env {
				if e.Value == "" {
					continue
				}
				for _, s := range svcs {
					if !s.matches(p.Namespace, e.Value) {
						continue
					}
					ref := podController(p)
					k := ref.String()
					if callers[k] == nil {
						callers[k] = &caller{ref: ref, svcs: map[string]bool{}, vars: map[string]bool{}, pods: map[string]*corev1.Pod{}}
					}
					callers[k].pods[p.Name] = p
					callers[k].svcs["Service/"+s.namespace+"/"+s.name] = true
					callers[k].vars[e.Name] = true
				}
			}
		}
	}
	keys := make([]string, 0, len(callers))
	for k := range callers {
		keys = append(keys, k)
	}
	slices.Sort(keys)
	// When none of the target's current pods was Ready yet (#940), if
	// its Service was running before that.
	from, to, haveWindow := unreadyWindow(pods)
	haveWindow = haveWindow && serviceOutlives(oldestService(cluster, svcs), from)
	var out []emit.Finding
	for i, k := range keys {
		if i == maxCallers {
			out[len(out)-1].Details = append(out[len(out)-1].Details,
				emit.Field{Key: "more_callers", Value: fmt.Sprint(len(keys) - maxCallers)})
			break
		}
		c := callers[k]
		out = append(out, emit.Finding{
			Kind:         KindRadiusNeighbor,
			Severity:     emit.SeverityInfo,
			Namespace:    c.ref.Namespace,
			KindOfObject: c.ref.Kind,
			Name:         c.ref.Name,
			Details: []emit.Field{
				{Key: "relation", Value: "caller"},
				{Key: "hop", Value: "1"},
				{Key: "via", Value: "env"},
				{Key: "calls", Value: strings.Join(sortedKeys(c.svcs), ",")},
				{Key: "env_vars", Value: strings.Join(sortedKeys(c.vars), ",")},
				{Key: "pods", Value: strconv.Itoa(len(c.pods))},
			},
		})
		if haveWindow {
			cps := make([]*corev1.Pod, 0, len(c.pods))
			for _, p := range c.pods {
				cps = append(cps, p)
			}
			if names := startedInWindow(cps, from, to); names != "" {
				f := &out[len(out)-1]
				f.Details = append(f.Details, emit.Field{Key: "started_before_target_ready", Value: names})
			}
		}
	}
	return out, nil
}

func podsSkipped(cluster *state.Cluster) bool {
	for _, r := range cluster.Skipped() {
		if r.Group == "" && r.Resource == "pods" {
			return true
		}
	}
	return false
}

func sortedKeys(m map[string]bool) []string {
	out := make([]string, 0, len(m))
	for k := range m {
		out = append(out, k)
	}
	slices.Sort(out)
	return out
}

// listPods lists the pods the caller search reads: one List across all
// namespaces, or one per namespace when the search is bounded.
func listPods(ctx context.Context, client kubernetes.Interface, namespaces []string) ([]corev1.Pod, error) {
	if len(namespaces) == 0 {
		namespaces = []string{metav1.NamespaceAll}
	}
	var out []corev1.Pod
	for _, ns := range namespaces {
		l, err := client.CoreV1().Pods(ns).List(ctx, metav1.ListOptions{})
		if err != nil {
			return nil, err
		}
		out = append(out, l.Items...)
	}
	return out, nil
}

// podController names the workload a pod belongs to, from its owner
// references alone: a ReplicaSet with a pod-template-hash folds into
// its Deployment, a Job keeps its own name (its CronJob, if any, is
// one more read away), and a bare pod is itself.
func podController(p *corev1.Pod) emit.WorkloadRef {
	for _, o := range p.OwnerReferences {
		if o.Controller == nil || !*o.Controller {
			continue
		}
		if o.Kind == "ReplicaSet" {
			if h := p.Labels["pod-template-hash"]; h != "" && strings.HasSuffix(o.Name, "-"+h) {
				return emit.WorkloadRef{Kind: "Deployment", Namespace: p.Namespace, Name: strings.TrimSuffix(o.Name, "-"+h)}
			}
		}
		return emit.WorkloadRef{Kind: o.Kind, Namespace: p.Namespace, Name: o.Name}
	}
	return emit.WorkloadRef{Kind: "Pod", Namespace: p.Namespace, Name: p.Name}
}

// oldestService is the earliest creation among the target's Services
// the List pass read; zero when it read none of them.
func oldestService(cluster *state.Cluster, svcs []serviceRef) time.Time {
	var oldest time.Time
	for _, o := range cluster.Objects() {
		svc, ok := o.(*corev1.Service)
		if !ok {
			continue
		}
		for _, r := range svcs {
			if svc.Namespace == r.namespace && svc.Name == r.name {
				if c := svc.CreationTimestamp.Time; !c.IsZero() && (oldest.IsZero() || c.Before(oldest)) {
					oldest = c
				}
			}
		}
	}
	return oldest
}
