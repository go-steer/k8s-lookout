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

// Package state implements the `lookout state` command group
// (DESIGN.md §5): dependency and configuration verification. Its
// first command, `state edges`, is the first pkg/graph consumer —
// traversal comes from the topology index (§6.4), per-edge *validity*
// checks live here.
package state

import (
	"context"
	"fmt"
	"sort"
	"strings"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	discoveryv1 "k8s.io/api/discovery/v1"
	netv1 "k8s.io/api/networking/v1"
	rbacv1 "k8s.io/api/rbac/v1"
	storagev1 "k8s.io/api/storage/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/dynamic"
	"k8s.io/client-go/kubernetes"

	"github.com/go-steer/k8s-lookout/pkg/checks"
	"github.com/go-steer/k8s-lookout/pkg/checks/crd"
	"github.com/go-steer/k8s-lookout/pkg/emit"
	"github.com/go-steer/k8s-lookout/pkg/graph"
	"github.com/go-steer/k8s-lookout/pkg/kube"
)

// Deps are the injectable dependencies of the state commands. The
// zero value gives production behavior; tests inject a fake clientset
// and a fixed clock.
type Deps struct {
	// Client builds the Kubernetes client. Nil means kube.BuildClient
	// with default resolution (in-cluster autodetect, then
	// $KUBECONFIG / ~/.kube/config).
	Client func(ctx context.Context) (kubernetes.Interface, error)
	// Now is the clock used for TLS expiry math. Nil means time.Now.
	Now func() time.Time
	// Dynamic builds the dynamic client the CRD-gated checks read
	// through (`state gateway`). Nil means kube.BuildDynamicClient.
	// Only those checks call it, so a cluster with no optional API
	// groups installed never builds one.
	Dynamic func(ctx context.Context) (dynamic.Interface, error)
	// CRD answers which optional API groups the cluster serves. Nil
	// means one fresh resolver per invocation over the client's own
	// discovery interface; a composition passes its own so several
	// CRD-gated checks share one discovery round trip per group.
	CRD *crd.Resolver
}

func (d Deps) client(ctx context.Context) (kubernetes.Interface, error) {
	if d.Client != nil {
		c, err := d.Client(ctx)
		if err != nil {
			return nil, err
		}
		return kube.WrapClient(ctx, c), nil
	}
	return kube.DefaultSource()(ctx)
}

func (d Deps) now() time.Time {
	if d.Now != nil {
		return d.Now()
	}
	return time.Now()
}

func (d Deps) dynamic(ctx context.Context) (dynamic.Interface, error) {
	if d.Dynamic != nil {
		return d.Dynamic(ctx)
	}
	return kube.BuildDynamicClient(kube.OptionsFrom(ctx))
}

func (d Deps) resolver(client kubernetes.Interface) *crd.Resolver {
	if d.CRD != nil {
		return d.CRD
	}
	return crd.NewResolver(client.Discovery())
}

func init() {
	checks.Register(EdgesCommand(Deps{}))
}

// ingressClassDefaultAnnotation marks the IngressClass an Ingress with
// no ingressClassName falls back to. It is still an annotation in
// networking/v1 — there is no field for it — so the string is the API.
const ingressClassDefaultAnnotation = "ingressclass.kubernetes.io/is-default-class"

// workloadKinds are the --workload kinds `state edges` accepts: the
// pod-owning workload kinds plus Pod itself.
var workloadKinds = map[string]graph.NodeKind{
	"Pod":         graph.KindPod,
	"Deployment":  graph.KindDeployment,
	"ReplicaSet":  graph.KindReplicaSet,
	"StatefulSet": graph.KindStatefulSet,
	"DaemonSet":   graph.KindDaemonSet,
	"Job":         graph.KindJob,
	"CronJob":     graph.KindCronJob,
}

// serviceKind is the extra entry kind `state edges` accepts on
// --workload (#233). It is deliberately NOT in workloadKinds: that map
// is what `WorkloadNode`, `TopWorkload` and `state wi` mean by a
// workload, and a Service is not one — it is the other end of the edge
// this command validates.
const serviceKind = "Service"

func workloadKindNames() string {
	names := make([]string, 0, len(workloadKinds))
	for k := range workloadKinds {
		names = append(names, k)
	}
	sort.Strings(names)
	return strings.Join(names, "|")
}

// EdgesCommand builds the `lookout state edges` command (§5 tool
// matrix row: absorbs v2's edge-tracer + endpoint-resolver, adds TLS
// expiry). One-shot: paged Lists build a pkg/graph snapshot, the
// graph answers "what does this workload depend on" (§6.4), and every
// edge is then validity-checked against the listed objects. Healthy
// edges emit nothing.
func EdgesCommand(deps Deps) checks.Command {
	return checks.Command{
		Name:        "state edges",
		MCPName:     "k8s_state_edges",
		MCPProfiles: []string{"triage"},
		Summary:     "Verify every dependency edge of one workload — ConfigMap/Secret keys, imagePullSecrets, Service selectors, endpoints and targetPorts, Ingress backends and class, StatefulSet governing Service and volume classes, ServiceAccount/RBAC references, TLS expiry — reporting only the broken ones. With --namespace or -A and no --workload it sweeps the whole scope instead, including every kubernetes.io/tls Secret for certificate expiry whether or not anything mounts it (a cert an external load balancer serves), saying what references each one. --workload also accepts Service/<namespace>/<name> to enter from the service side, which is the direction the evidence arrives from when a service has no endpoints: it reports that service's selector, endpoints, targetPorts, ingresses and certificates, and names the workload the selector was probably meant for. Under a role that may not list Secrets or RBAC objects (the built-in view), those edges come back as read.unavailable with the reason and every other edge is still verified.",
		Flags: []emit.FlagSpec{
			{Name: "cert-warn", Type: emit.FlagDuration, Default: "720h",
				Help: "report TLS certificates expiring within this window"},
		},
		Kinds: append(EdgeKinds(), UnreadKind()),
		Output: append([]checks.OutputField{
			{Name: "workload", Doc: "the target the edges were traced from as <Kind>/<namespace>/<name>, stamped on every finding — a workload, or the Service itself when entered from the service side"},
			{Name: "likely_workload", Doc: "on a Service-entry edge.selector_empty: the workload in that namespace whose pod labels best fit the broken selector, i.e. the one it was probably meant to select. Absent when two workloads fit equally well, because then naming one would be a guess"},
			{Name: "scaled_to_zero", Doc: "on an info edge.selector_empty (reason BackendScaledToZero): the Deployments or StatefulSets the selector matches, as <Kind>/<name>, every one of them asking for zero replicas. The Service routes nowhere until one scales up, but nothing is misconfigured"},
			{Name: "pods", Doc: "how many of the workload's pods carry the broken reference"},
			{Name: "container", Doc: "container declaring the broken env/envFrom reference"},
			{Name: "env", Doc: "environment variable whose valueFrom reference is broken"},
			{Name: "volume", Doc: "pod volume, or StatefulSet volumeClaimTemplate, whose reference is broken"},
			{Name: "key", Doc: "the referenced key that is missing from the ConfigMap/Secret"},
			{Name: "selector", Doc: "the Service label selector under scrutiny"},
			{Name: "selected", Doc: "pods the Service selector currently selects"},
			{Name: "ready", Doc: "ready count (selected pods or serving endpoints, per finding kind)"},
			{Name: "endpoints", Doc: "total endpoints across the Service's EndpointSlices"},
			{Name: "slices", Doc: "how many EndpointSlices back the Service"},
			{Name: "service", Doc: "the Service a slice, Ingress backend, or StatefulSet serviceName refers to"},
			{Name: "pod", Doc: "pod named by an orphaned endpoint targetRef"},
			{Name: "subject", Doc: "TLS certificate subject (CN when set); never key material"},
			{Name: "sans", Doc: "TLS certificate subject alternative names (DNS, then IP, URI, email), comma-separated, the first 5 then +N more; omitted when the certificate has none"},
			{Name: "referenced_by", Doc: "on a certificate finding from the target-free TLS Secret sweep: what in the Secret's namespace references it, as <Kind>/<name> — workloads by pod template, pods no workload owns, Ingresses by tls — the first 5 then +N more. none = no pod volume, projected volume, env, envFrom or Ingress tls names it (its consumer is outside the cluster, or a Gateway listener, which this pass does not read); unknown = a List those references come from was refused"},
			{Name: "not_after", Doc: "TLS certificate NotAfter, RFC 3339"},
			{Name: "days_left", Doc: "whole days until NotAfter (negative = expired)"},
			{Name: "via", Doc: "how the broken reference is reached from the workload: mount, ingress, or imagePullSecret; absent on the TLS Secret sweep's findings, which carry referenced_by instead"},
			{Name: "ingress", Doc: "Ingress referencing the TLS secret, or the unserved Ingress itself"},
			{Name: "host", Doc: "Ingress rule host of the broken backend (empty for the default backend)"},
			{Name: "path", Doc: "Ingress rule path of the broken backend"},
			{Name: "port", Doc: "Service port (name or number) the Ingress backend asks for; on edge.target_port_unresolved, the Service port whose targetPort does not resolve"},
			{Name: "target_port", Doc: "on edge.target_port_unresolved: the Service port's targetPort, a container port name or a number (the port number itself when the Service leaves it unset)"},
			{Name: "resolved", Doc: "on edge.target_port_unresolved with a named targetPort: how many of the selected pods have a container (or sidecar) port of that name and the Service port's protocol — the pods that receive this port's traffic; omitted for a numeric targetPort, which always routes"},
			{Name: "other_ports", Doc: "on edge.target_port_unresolved: resolved when this port reaches no pod but another port of the same Service routes to every selected pod — the Service still serves, so the finding is a warning rather than critical; omitted otherwise"},
			{Name: "container_ports", Doc: "on edge.target_port_unresolved: the distinct ports the selected pods' containers and sidecars declare, as name:number (bare number when unnamed, /UDP or /SCTP when not TCP), the first 5 then +N more; omitted when they declare none"},
			{Name: "service_account", Doc: "ServiceAccount the RBAC finding is about (on edge.rbac_subject_missing, the one the binding names and that does not exist), or the one contributing an imagePullSecret"},
			{Name: "role_ref", Doc: "on edge.rbac_dangling, the dangling roleRef as <Kind>/<name>; on edge.rbac_subject_missing, the role the binding grants"},
			{Name: "subject_namespace", Doc: "on edge.rbac_subject_missing from a ClusterRoleBinding: the namespace of the missing ServiceAccount (a RoleBinding finding's own namespace is the subject's)"},
			{Name: "likely_service_account", Doc: "on a warning edge.rbac_subject_missing: the ServiceAccount(s) in the subject's namespace that a running workload uses and no RoleBinding or ClusterRoleBinding names directly — the binding probably meant one of them; first 3 then +N more"},
			{Name: "used_by", Doc: "on a target-free warning edge.rbac_subject_missing: the workloads running as likely_service_account, as <Kind>/<name>; first 3 then +N more"},
		}, UnreadFields()...),
		Examples: []string{
			"lookout state edges --workload=Deployment/prod/api",
			"lookout state edges --workload=Pod/prod/api-6d5f8c-x2v9k --format=json",
			"lookout state edges --workload=StatefulSet/db/postgres --cert-warn=336h",
			"lookout state edges --workload=Service/prod/api",
			"lookout state edges -A --cert-warn=336h",
		},
		Run: func(ctx context.Context, inv emit.Invocation) (int, error) {
			return runEdges(ctx, deps, inv)
		},
	}
}

func runEdges(ctx context.Context, deps Deps, inv emit.Invocation) (int, error) {
	wl := inv.Scope.Workload
	if wl.IsZero() && inv.Scope.Namespace == "" && !inv.Scope.AllNamespaces {
		return 0, emit.UsageErrorf("state edges requires --workload=<Kind>/<namespace>/<name> (a single pod works too: --workload=Pod/<ns>/<name>), or --namespace=<ns> / -A for a target-free sweep")
	}
	var isWorkload bool
	if !wl.IsZero() {
		// Service is an entry kind, not a workload kind: the evidence for a
		// broken selector arrives on the Service side, and requiring the
		// workload behind it asks the caller for the answer (#233).
		_, isWorkload = workloadKinds[wl.Kind]
		if !isWorkload && wl.Kind != serviceKind {
			return 0, emit.UsageErrorf("unsupported target kind %q (want %s, or %s to enter from the service side)",
				wl.Kind, workloadKindNames(), serviceKind)
		}
		if inv.Scope.Namespace != "" && inv.Scope.Namespace != wl.Namespace {
			return 0, emit.UsageErrorf("--namespace=%s contradicts --workload namespace %s", inv.Scope.Namespace, wl.Namespace)
		}
	}

	client, err := deps.client(ctx)
	if err != nil {
		return 0, err
	}
	listNS := inv.Scope.Namespace
	if !wl.IsZero() {
		listNS = wl.Namespace
	}
	if inv.Scope.AllNamespaces {
		listNS = metav1.NamespaceAll
	}
	// One List pass + one-shot graph build (§6.3 initial-sync path),
	// via the same Cluster seam `bundle` composes over. Tolerant
	// (#546): under a role that may not list Secrets or RBAC objects
	// (the built-in `view`), the edges that need them are reported as
	// read.unavailable and every other edge is still verified — the
	// checks themselves stay silent on an unread kind (#149), so the
	// record is what keeps that silence from reading as healthy.
	cluster, err := LoadCluster(ctx, client, listNS, Tolerate())
	if err != nil {
		return 0, err
	}
	certWarn := inv.Flags.Duration("cert-warn")
	now := deps.now()
	if wl.IsZero() {
		findings := append(cluster.UnreadFindings(sweepEdgeUnverified), sweepAllEdges(cluster, certWarn, now)...)
		for _, f := range findings {
			if err := inv.Out.Emit(f); err != nil {
				return 0, err
			}
		}
		return cluster.Scanned(), nil
	}
	var verified []emit.Finding
	affects := edgeUnverified
	if isWorkload {
		verified, err = cluster.EdgeFindings(wl, certWarn, now)
	} else {
		affects = serviceEdgeUnverified
		verified, err = cluster.ServiceEdgeFindings(wl, certWarn, now)
	}
	if err != nil {
		return 0, err
	}
	// The gaps lead: a reader should know what was not verified before
	// reading what was.
	findings := append(cluster.UnreadFindings(affects, emit.Field{Key: "workload", Value: wl.String()}), verified...)
	for _, f := range findings {
		if err := inv.Out.Emit(f); err != nil {
			return 0, err
		}
	}
	return cluster.Scanned(), nil
}

// sweepAllEdges runs the target-free broken-edge sweep across every
// top-level workload in the loaded Cluster plus the orphan-edge sweep
// (EdgeSweepFindings), deduplicating shared broken references,
// attributed selector_empty findings, and certificates the workload
// pass already reported (CertSubjectKey).
func sweepAllEdges(cluster *Cluster, certWarn time.Duration, now time.Time) []emit.Finding {
	targets := allTopWorkloads(cluster)
	var out []emit.Finding
	seen := map[string]bool{}
	claimed := map[string]bool{}
	certs := map[string]bool{}
	dedupKey := func(f emit.Finding) string {
		return strings.Join([]string{f.Kind, f.Namespace, f.KindOfObject, f.Name, f.Reason, f.Message}, "\x00")
	}
	subjectKey := func(f emit.Finding) string {
		return strings.Join([]string{f.Kind, f.Namespace, f.KindOfObject, f.Name}, "\x00")
	}
	for _, wl := range targets {
		fs, err := cluster.EdgeFindings(wl, certWarn, now)
		if err != nil {
			continue
		}
		for _, f := range fs {
			dk := dedupKey(f)
			if seen[dk] || f.Kind == kindRBACSubjectMissing {
				continue
			}
			seen[dk] = true
			if f.Kind == "edge.selector_empty" {
				claimed[subjectKey(f)] = true
			}
			if k, ok := CertSubjectKey(f); ok {
				certs[k] = true
			}
			out = append(out, f)
		}
	}
	for _, f := range cluster.EdgeSweepFindings(certWarn, now) {
		dk := dedupKey(f)
		if seen[dk] {
			continue
		}
		if f.Kind == "edge.selector_empty" && claimed[subjectKey(f)] {
			continue
		}
		if k, ok := CertSubjectKey(f); ok && certs[k] {
			continue
		}
		seen[dk] = true
		out = append(out, f)
	}
	// Dangling binding subjects come from their own namespace-wide pass
	// (#901), not from the per-workload one, which is symptom-led and
	// would repeat a subject once per workload running unbound.
	return append(out, cluster.BindingSubjectFindings()...)
}

func allTopWorkloads(cluster *Cluster) []emit.WorkloadRef {
	seen := map[emit.WorkloadRef]bool{}
	var out []emit.WorkloadRef
	add := func(kind, ns, name string) {
		top, ok := cluster.TopWorkload(kind, ns, name)
		if !ok || seen[top] {
			return
		}
		seen[top] = true
		out = append(out, top)
	}
	for _, tk := range sortedKeys(cluster.ix.templates) {
		kind, rest, ok := strings.Cut(tk, "/")
		if !ok {
			continue
		}
		ns, name, ok := strings.Cut(rest, "/")
		if !ok {
			continue
		}
		add(kind, ns, name)
	}
	for _, pk := range sortedKeys(cluster.ix.pods) {
		p := cluster.ix.pods[pk]
		add("Pod", p.Namespace, p.Name)
	}
	sort.Slice(out, func(i, j int) bool {
		return out[i].String() < out[j].String()
	})
	return out
}

// index holds the typed objects from the List pass. The graph stores
// identities and edges only (it never keeps specs, §6.5), but the
// per-edge validity checks need the live objects: key-level
// ConfigMap/Secret checks, pod readiness, endpoint conditions,
// service ports, cert bytes, RBAC references.
type index struct {
	graphObjs []any // everything pkg/graph ingests, in list order
	scanned   int   // all listed objects, including RBAC kinds
	// listNS is the namespace the namespaced Lists read ("" = every
	// namespace). A ClusterRoleBinding subject naming a ServiceAccount
	// outside it is not judged: that namespace's ServiceAccounts were
	// never listed (#901).
	listNS string

	// skipped are the (group, resource) pairs the List pass did not
	// read this run — under a tolerant load (LoadCluster with
	// Tolerate/Preflight/Lists), a per-resource Forbidden/NotFound or a
	// deselected list drops the step instead of aborting the pass, and
	// the topology is a documented partial. Empty on a full pass.
	skipped []ListRequirement
	// skipWhy says, per skipped requirement, why it was not read — the
	// raw material of the explicit read.unavailable record (#546).
	skipWhy map[ListRequirement]skipCause
	// skipErr records transient/API read errors per skipped requirement
	// when TolerateTransient is active.
	skipErr map[ListRequirement]error

	pods            map[string]*corev1.Pod       // ns/name
	configMaps      map[string]*corev1.ConfigMap // ns/name
	secrets         map[string]*corev1.Secret    // ns/name
	services        map[string]*corev1.Service   // ns/name
	slicesByService map[string][]*discoveryv1.EndpointSlice
	ingresses       []*netv1.Ingress
	statefulSets    map[string]*appsv1.StatefulSet // ns/name

	// ingressClasses and storageClasses are cluster-scoped name sets:
	// the checks only ask "does this class exist", never read a spec.
	// defaultIngressClasses names those annotated as the cluster
	// default — more than one is itself the misconfiguration, so the
	// count is kept rather than a bool.
	ingressClasses        map[string]bool
	defaultIngressClasses []string
	storageClasses        map[string]bool

	// serviceAccounts keeps the objects, not just their names: the
	// imagePullSecrets a pod inherits from its ServiceAccount are only
	// readable there (the kubelet merges them into the pod at pull
	// time, so the pod spec never shows them).
	serviceAccounts     map[string]*corev1.ServiceAccount // ns/name
	roles               map[string]bool                   // ns/name
	clusterRoles        map[string]bool                   // name
	roleBindings        []*rbacv1.RoleBinding
	clusterRoleBindings []*rbacv1.ClusterRoleBinding

	// templates carries pod-template labels + serviceAccountName per
	// workload ("Kind/ns/name") for scale-to-zero targets, where no
	// pod exists to read them from — and the Secrets the template
	// references, so the TLS Secret sweep can tell a cert a CronJob
	// mounts between runs from one nothing uses (#882).
	templates map[string]podTemplate
}

type podTemplate struct {
	labels           map[string]string
	serviceAccount   string
	imagePullSecrets []string
	// secrets names every Secret the template references through env,
	// envFrom or a (projected) volume, sorted and deduplicated; names
	// only, never data.
	secrets []string
	// scaledToZero: a Deployment or StatefulSet whose spec asks for
	// zero replicas, so a Service selecting it has no pods on purpose
	// (#715). Never set for the kinds without a replica count.
	scaledToZero bool
}

func key(ns, name string) string { return ns + "/" + name }

// listPages drives one paged List to exhaustion via kube.ListPages so
// 410 Gone continue-token expiry transparently restarts from page 1.
func listPages[T any](what string, list func(metav1.ListOptions) ([]T, string, error), each func(*T)) error {
	return listPagesTrim(what, list, nil, each)
}

// listPagesTrim drives one paged List to exhaustion via kube.ListAllPagesTrim,
// applying trim to each item as soon as its page arrives before delivering the
// complete slice to each.
func listPagesTrim[T any](what string, list func(metav1.ListOptions) ([]T, string, error), trim func(*T), each func(*T)) error {
	items, err := kube.ListAllPagesTrim(context.Background(), func(_ context.Context, opts metav1.ListOptions) ([]T, string, error) {
		return list(opts)
	}, trim)
	if err != nil {
		return fmt.Errorf("listing %s: %w", what, err)
	}
	for i := range items {
		each(&items[i])
	}
	return nil
}

// trimEdgeConfigMap drops ConfigMap payload values while preserving every key
// in Data and BinaryData so key-existence checks in edges_checks.go see the
// exact same key set without retaining large ConfigMap bodies across pages.
func trimEdgeConfigMap(cm *corev1.ConfigMap) {
	cm.ManagedFields = nil
	if len(cm.Data) > 0 {
		keys := make(map[string]string, len(cm.Data))
		for k := range cm.Data {
			keys[k] = ""
		}
		cm.Data = keys
	}
	if len(cm.BinaryData) > 0 {
		keys := make(map[string][]byte, len(cm.BinaryData))
		for k := range cm.BinaryData {
			keys[k] = nil
		}
		cm.BinaryData = keys
	}
}

// trimEdgeSecret drops Secret payload values while preserving every key name
// and, for kubernetes.io/tls secrets, the tls.crt certificate bytes needed by
// TLS expiry checks. Non-cert values (private keys, credentials, Helm release
// blobs) are never read by edge checks and are discarded per page.
func trimEdgeSecret(s *corev1.Secret) {
	s.ManagedFields = nil
	if len(s.Data) > 0 {
		keys := make(map[string][]byte, len(s.Data))
		for k, v := range s.Data {
			if s.Type == corev1.SecretTypeTLS && k == corev1.TLSCertKey {
				keys[k] = v
			} else {
				keys[k] = nil
			}
		}
		s.Data = keys
	}
	if len(s.StringData) > 0 {
		keys := make(map[string]string, len(s.StringData))
		for k := range s.StringData {
			keys[k] = ""
		}
		s.StringData = keys
	}
}

// listCluster runs the paged Lists over the pod-nexus kinds in ns
// (NamespaceAll with -A) plus the RBAC kinds the reference-integrity
// checks need. RBAC objects are not graph kinds and are indexed only.
//
// opts controls partial loads (§7.6 least-privilege): a resource may
// be dropped up front (Lists deselection, or an SSAR preflight denial)
// or reactively (a per-step Forbidden/NotFound under Tolerate). Every
// dropped (group, resource) lands in ix.skipped so consumers can be
// honest about the gap. A default (zero-value) opts reproduces the
// original all-or-nothing pass: nothing is deselected, tolerate is
// off, so the first error aborts.
func listCluster(ctx context.Context, client kubernetes.Interface, ns string, opts loadOptions) (*index, error) {
	client = kube.WrapClient(ctx, client)
	ix := &index{
		pods:            map[string]*corev1.Pod{},
		configMaps:      map[string]*corev1.ConfigMap{},
		secrets:         map[string]*corev1.Secret{},
		services:        map[string]*corev1.Service{},
		slicesByService: map[string][]*discoveryv1.EndpointSlice{},
		statefulSets:    map[string]*appsv1.StatefulSet{},
		ingressClasses:  map[string]bool{},
		storageClasses:  map[string]bool{},
		serviceAccounts: map[string]*corev1.ServiceAccount{},
		roles:           map[string]bool{},
		clusterRoles:    map[string]bool{},
		templates:       map[string]podTemplate{},
		listNS:          ns,
	}
	graphObj := func(o any) {
		ix.graphObjs = append(ix.graphObjs, o)
		ix.scanned++
	}
	template := func(kind string, obj metav1.Object, tpl corev1.PodTemplateSpec, replicas *int32) {
		pull := make([]string, 0, len(tpl.Spec.ImagePullSecrets))
		for _, r := range tpl.Spec.ImagePullSecrets {
			pull = append(pull, r.Name)
		}
		ix.templates[kind+"/"+key(obj.GetNamespace(), obj.GetName())] = podTemplate{
			labels:           tpl.Labels,
			serviceAccount:   tpl.Spec.ServiceAccountName,
			imagePullSecrets: pull,
			secrets:          templateSecrets(tpl.Spec),
			scaledToZero:     replicas != nil && *replicas == 0,
		}
	}

	steps := []func() error{
		func() error { return ix.loadPods(ctx, client, ns) },
		func() error {
			// Nodes are cluster-scoped and ingested for the graph
			// only: they resolve pods' RunsOn edges so blast-radius
			// consumers (`bundle`) see placement neighbors as
			// observed nodes, not dangling references.
			return listPagesTrim("nodes", func(o metav1.ListOptions) ([]corev1.Node, string, error) {
				l, err := client.CoreV1().Nodes().List(ctx, o)
				if err != nil {
					return nil, "", err
				}
				return l.Items, l.Continue, nil
			}, kube.TrimReadNode, func(n *corev1.Node) { graphObj(n) })
		},
		func() error {
			return listPages("deployments", func(o metav1.ListOptions) ([]appsv1.Deployment, string, error) {
				l, err := client.AppsV1().Deployments(ns).List(ctx, o)
				if err != nil {
					return nil, "", err
				}
				return l.Items, l.Continue, nil
			}, func(d *appsv1.Deployment) { template("Deployment", d, d.Spec.Template, d.Spec.Replicas); graphObj(d) })
		},
		func() error {
			return listPages("replicasets", func(o metav1.ListOptions) ([]appsv1.ReplicaSet, string, error) {
				l, err := client.AppsV1().ReplicaSets(ns).List(ctx, o)
				if err != nil {
					return nil, "", err
				}
				return l.Items, l.Continue, nil
			}, func(r *appsv1.ReplicaSet) { template("ReplicaSet", r, r.Spec.Template, nil); graphObj(r) })
		},
		func() error {
			return listPages("statefulsets", func(o metav1.ListOptions) ([]appsv1.StatefulSet, string, error) {
				l, err := client.AppsV1().StatefulSets(ns).List(ctx, o)
				if err != nil {
					return nil, "", err
				}
				return l.Items, l.Continue, nil
			}, func(s *appsv1.StatefulSet) {
				template("StatefulSet", s, s.Spec.Template, s.Spec.Replicas)
				// Kept whole, unlike the other workload kinds: the
				// governing-Service and volumeClaimTemplates checks read
				// spec fields no pod carries.
				ix.statefulSets[key(s.Namespace, s.Name)] = s
				graphObj(s)
			})
		},
		func() error {
			return listPages("daemonsets", func(o metav1.ListOptions) ([]appsv1.DaemonSet, string, error) {
				l, err := client.AppsV1().DaemonSets(ns).List(ctx, o)
				if err != nil {
					return nil, "", err
				}
				return l.Items, l.Continue, nil
			}, func(d *appsv1.DaemonSet) { template("DaemonSet", d, d.Spec.Template, nil); graphObj(d) })
		},
		func() error {
			return listPages("jobs", func(o metav1.ListOptions) ([]batchv1.Job, string, error) {
				l, err := client.BatchV1().Jobs(ns).List(ctx, o)
				if err != nil {
					return nil, "", err
				}
				return l.Items, l.Continue, nil
			}, func(j *batchv1.Job) { template("Job", j, j.Spec.Template, nil); graphObj(j) })
		},
		func() error {
			return listPages("cronjobs", func(o metav1.ListOptions) ([]batchv1.CronJob, string, error) {
				l, err := client.BatchV1().CronJobs(ns).List(ctx, o)
				if err != nil {
					return nil, "", err
				}
				return l.Items, l.Continue, nil
			}, func(c *batchv1.CronJob) {
				template("CronJob", c, c.Spec.JobTemplate.Spec.Template, nil)
				graphObj(c)
			})
		},
		func() error {
			return listPages("services", func(o metav1.ListOptions) ([]corev1.Service, string, error) {
				l, err := client.CoreV1().Services(ns).List(ctx, o)
				if err != nil {
					return nil, "", err
				}
				return l.Items, l.Continue, nil
			}, func(s *corev1.Service) { ix.services[key(s.Namespace, s.Name)] = s; graphObj(s) })
		},
		func() error {
			return listPages("endpointslices", func(o metav1.ListOptions) ([]discoveryv1.EndpointSlice, string, error) {
				l, err := client.DiscoveryV1().EndpointSlices(ns).List(ctx, o)
				if err != nil {
					return nil, "", err
				}
				return l.Items, l.Continue, nil
			}, func(s *discoveryv1.EndpointSlice) {
				if svc := s.Labels[discoveryv1.LabelServiceName]; svc != "" {
					k := key(s.Namespace, svc)
					ix.slicesByService[k] = append(ix.slicesByService[k], s)
				}
				graphObj(s)
			})
		},
		func() error {
			return listPages("ingresses", func(o metav1.ListOptions) ([]netv1.Ingress, string, error) {
				l, err := client.NetworkingV1().Ingresses(ns).List(ctx, o)
				if err != nil {
					return nil, "", err
				}
				return l.Items, l.Continue, nil
			}, func(i *netv1.Ingress) { ix.ingresses = append(ix.ingresses, i); graphObj(i) })
		},
		func() error {
			// IngressClasses are cluster-scoped and not a graph kind:
			// they answer "is anything configured to serve this
			// Ingress", which needs the name set and the default
			// annotation, nothing else.
			return listPages("ingressclasses", func(o metav1.ListOptions) ([]netv1.IngressClass, string, error) {
				l, err := client.NetworkingV1().IngressClasses().List(ctx, o)
				if err != nil {
					return nil, "", err
				}
				return l.Items, l.Continue, nil
			}, func(c *netv1.IngressClass) {
				ix.ingressClasses[c.Name] = true
				if c.Annotations[ingressClassDefaultAnnotation] == "true" {
					ix.defaultIngressClasses = append(ix.defaultIngressClasses, c.Name)
				}
				ix.scanned++
			})
		},
		func() error {
			return listPagesTrim("configmaps", func(o metav1.ListOptions) ([]corev1.ConfigMap, string, error) {
				l, err := client.CoreV1().ConfigMaps(ns).List(ctx, o)
				if err != nil {
					return nil, "", err
				}
				return l.Items, l.Continue, nil
			}, trimEdgeConfigMap, func(c *corev1.ConfigMap) { ix.configMaps[key(c.Namespace, c.Name)] = c; graphObj(c) })
		},
		func() error {
			// Secrets are indexed for key-name and tls.crt checks
			// only; the graph ingests ObjectMeta alone (§6.5) and no
			// value ever reaches a finding. Trimming non-cert values
			// per page avoids retaining large Helm release Secrets or
			// key material across pages.
			return listPagesTrim("secrets", func(o metav1.ListOptions) ([]corev1.Secret, string, error) {
				l, err := client.CoreV1().Secrets(ns).List(ctx, o)
				if err != nil {
					return nil, "", err
				}
				return l.Items, l.Continue, nil
			}, trimEdgeSecret, func(s *corev1.Secret) { ix.secrets[key(s.Namespace, s.Name)] = s; graphObj(s) })
		},
		func() error {
			return listPages("serviceaccounts", func(o metav1.ListOptions) ([]corev1.ServiceAccount, string, error) {
				l, err := client.CoreV1().ServiceAccounts(ns).List(ctx, o)
				if err != nil {
					return nil, "", err
				}
				return l.Items, l.Continue, nil
			}, func(s *corev1.ServiceAccount) { ix.serviceAccounts[key(s.Namespace, s.Name)] = s; ix.scanned++ })
		},
		func() error {
			return ListRoleBindings(ctx, client, ns, func(r *rbacv1.RoleBinding) { ix.roleBindings = append(ix.roleBindings, r); ix.scanned++ })
		},
		func() error {
			return ListRoles(ctx, client, ns, func(r *rbacv1.Role) { ix.roles[key(r.Namespace, r.Name)] = true; ix.scanned++ })
		},
		func() error {
			return ListClusterRoleBindings(ctx, client, func(r *rbacv1.ClusterRoleBinding) {
				ix.clusterRoleBindings = append(ix.clusterRoleBindings, r)
				ix.scanned++
			})
		},
		func() error {
			return ListClusterRoles(ctx, client, func(r *rbacv1.ClusterRole) { ix.clusterRoles[r.Name] = true; ix.scanned++ })
		},
		func() error {
			// StorageClasses, likewise name-only: a StatefulSet's
			// volumeClaimTemplates naming a class that does not exist
			// is a dangling reference like any other. Binding hygiene
			// across the whole cluster is `state storage`'s job, not
			// this workload-scoped pass.
			return listPages("storageclasses", func(o metav1.ListOptions) ([]storagev1.StorageClass, string, error) {
				l, err := client.StorageV1().StorageClasses().List(ctx, o)
				if err != nil {
					return nil, "", err
				}
				return l.Items, l.Continue, nil
			}, func(s *storagev1.StorageClass) { ix.storageClasses[s.Name] = true; ix.scanned++ })
		},
	}
	// steps run in lockstep with LoadClusterListRequirements() so each
	// closure is attributable to its (group, resource) for skip
	// accounting; the two lists must stay the same length and order.
	reqs := LoadClusterListRequirements()
	if len(reqs) != len(steps) {
		return nil, fmt.Errorf("listCluster: %d steps but %d requirements — keep listCluster and LoadClusterListRequirements in lockstep", len(steps), len(reqs))
	}

	// Preflight (§7.6 optional): one SelfSubjectAccessReview per
	// still-selected list, so known-denied resources are dropped
	// without a 403 in the logs. If SSAR itself is not permitted (or
	// otherwise errors) we abandon the preflight and lean on the
	// reactive Forbidden-skip below — "could not check" must not
	// silently drop a resource the caller can actually read.
	deniedUpFront := make([]bool, len(reqs))
	if opts.preflight {
		for i, req := range reqs {
			if !opts.selects(req) {
				continue // deselected below; no point reviewing it
			}
			allowed, err := canList(ctx, client, req)
			if err != nil {
				break // fall back to reactive skipping
			}
			if !allowed {
				deniedUpFront[i] = true
			}
		}
	}

	skip := func(req ListRequirement, why skipCause) {
		ix.skipped = append(ix.skipped, req)
		if ix.skipWhy == nil {
			ix.skipWhy = map[ListRequirement]skipCause{}
		}
		ix.skipWhy[req] = why
	}
	for i, step := range steps {
		req := reqs[i]
		if !opts.selects(req) {
			// Deselected via Lists() — never attempted, recorded as a
			// documented gap.
			skip(req, skipNotRequested)
			continue
		}
		if deniedUpFront[i] {
			skip(req, skipForbidden)
			continue
		}
		if err := step(); err != nil {
			if opts.tolerate && (apierrors.IsForbidden(err) || apierrors.IsNotFound(err)) {
				// Least-privilege posture: the caller may list the other
				// resources but not this one. Drop it, record it, carry
				// on — the returned topology is a partial bundle.
				why := skipForbidden
				if apierrors.IsNotFound(err) {
					why = skipNotServed
				}
				skip(req, why)
				continue
			}
			if opts.tolerateTransient && ctx.Err() == nil {
				if ix.skipErr == nil {
					ix.skipErr = map[ListRequirement]error{}
				}
				ix.skipErr[req] = err
				skip(req, skipNotRequested)
				continue
			}
			return nil, err
		}
	}
	ix.sortLists()
	return ix, nil
}

func (ix *index) loadPods(ctx context.Context, client kubernetes.Interface, ns string) error {
	items, err := kube.ListClusterPodsTrim(ctx, client, ns)
	if err != nil {
		return fmt.Errorf("listing pods: %w", err)
	}
	if len(items) > 0 {
		ix.pods = make(map[string]*corev1.Pod, len(items))
		ix.graphObjs = make([]any, 0, len(items)+1024)
	}
	for i := range items {
		p := &items[i]
		ix.pods[key(p.Namespace, p.Name)] = p
		ix.graphObjs = append(ix.graphObjs, p)
		ix.scanned++
	}
	return nil
}

func (ix *index) sortLists() {
	sort.Slice(ix.ingresses, func(i, j int) bool {
		return key(ix.ingresses[i].Namespace, ix.ingresses[i].Name) < key(ix.ingresses[j].Namespace, ix.ingresses[j].Name)
	})
	sort.Slice(ix.roleBindings, func(i, j int) bool {
		return key(ix.roleBindings[i].Namespace, ix.roleBindings[i].Name) < key(ix.roleBindings[j].Namespace, ix.roleBindings[j].Name)
	})
	sort.Slice(ix.clusterRoleBindings, func(i, j int) bool {
		return ix.clusterRoleBindings[i].Name < ix.clusterRoleBindings[j].Name
	})
	for _, s := range ix.slicesByService {
		sort.Slice(s, func(i, j int) bool { return s[i].Name < s[j].Name })
	}
}
