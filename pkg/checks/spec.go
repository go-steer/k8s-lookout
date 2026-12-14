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

// `triage spec` (DESIGN.md §5): the sanitized, token-dense spec for
// ONE resource — "kubectl describe, but for agents". The fetched
// object passes the §6.5 spec sanitizer (emit.SanitizeUnstructured)
// and is then flattened into the §4.2 finding model: one finding for
// the metadata + kind highlights, one per container, one per
// ABNORMAL status condition (healthy conditions are elided — zero
// nominal state). Raw YAML is never dumped.
//
// Fetching: the §6.1 pod-nexus kinds go through the typed client-go
// clients (specKinds table below); anything else resolves its
// group/version/resource via discovery and reads through the dynamic
// client. `--diff` against the previous graph-history revision is
// deliberately a registered-but-unavailable surface until the
// store-backed diff is implemented (§6.6).

import (
	"context"
	"encoding/json"
	"fmt"
	"sort"
	"strings"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/dynamic"
	"k8s.io/client-go/kubernetes"

	"github.com/go-steer/k8s-lookout/pkg/emit"
	"github.com/go-steer/k8s-lookout/pkg/kube"
)

func init() {
	Register(SpecCommand(SpecDeps{
		Typed: kube.DefaultSource(),
		Dynamic: func(ctx context.Context) (dynamic.Interface, error) {
			return kube.BuildDynamicClient(kube.OptionsFrom(ctx))
		},
	}))
}

// SpecDeps supplies the Kubernetes clients `triage spec` reads
// through. Production wiring (init above) resolves the kubeconfig
// lazily on first use so `--help` and usage errors never touch
// cluster credentials; tests inject fakes (§13). The typed client
// also serves discovery for the dynamic fallback.
type SpecDeps struct {
	Typed   func(ctx context.Context) (kubernetes.Interface, error)
	Dynamic func(ctx context.Context) (dynamic.Interface, error)
	// Now is the clock deleting_for= is measured on. Nil means
	// time.Now.
	Now func() time.Time
}

// specKind is one kind `triage spec` fetches through a typed client,
// with its accepted short names. Lowercased full kind names always
// resolve too (pod, deployment, …); kinds outside this table go
// through discovery + the dynamic client.
type specKind struct {
	kind       string
	aliases    []string
	namespaced bool
	// nominalPhases are the status.phase values elided as healthy
	// (zero nominal state); any other phase is rendered.
	nominalPhases []string
	fetch         func(ctx context.Context, c kubernetes.Interface, ns, name string) (any, error)
}

// specKinds is the §6.1 pod-nexus fetch table. Keep the alias set
// small and kubectl-familiar; it is documented verbatim in --help.
var specKinds = []specKind{
	{kind: "Pod", aliases: []string{"po"}, namespaced: true, nominalPhases: []string{"Running", "Succeeded"},
		fetch: func(ctx context.Context, c kubernetes.Interface, ns, name string) (any, error) {
			return c.CoreV1().Pods(ns).Get(ctx, name, metav1.GetOptions{})
		}},
	{kind: "Deployment", aliases: []string{"deploy"}, namespaced: true,
		fetch: func(ctx context.Context, c kubernetes.Interface, ns, name string) (any, error) {
			return c.AppsV1().Deployments(ns).Get(ctx, name, metav1.GetOptions{})
		}},
	{kind: "ReplicaSet", aliases: []string{"rs"}, namespaced: true,
		fetch: func(ctx context.Context, c kubernetes.Interface, ns, name string) (any, error) {
			return c.AppsV1().ReplicaSets(ns).Get(ctx, name, metav1.GetOptions{})
		}},
	{kind: "StatefulSet", aliases: []string{"sts"}, namespaced: true,
		fetch: func(ctx context.Context, c kubernetes.Interface, ns, name string) (any, error) {
			return c.AppsV1().StatefulSets(ns).Get(ctx, name, metav1.GetOptions{})
		}},
	{kind: "DaemonSet", aliases: []string{"ds"}, namespaced: true,
		fetch: func(ctx context.Context, c kubernetes.Interface, ns, name string) (any, error) {
			return c.AppsV1().DaemonSets(ns).Get(ctx, name, metav1.GetOptions{})
		}},
	{kind: "Service", aliases: []string{"svc"}, namespaced: true,
		fetch: func(ctx context.Context, c kubernetes.Interface, ns, name string) (any, error) {
			return c.CoreV1().Services(ns).Get(ctx, name, metav1.GetOptions{})
		}},
	{kind: "ConfigMap", aliases: []string{"cm"}, namespaced: true,
		fetch: func(ctx context.Context, c kubernetes.Interface, ns, name string) (any, error) {
			return c.CoreV1().ConfigMaps(ns).Get(ctx, name, metav1.GetOptions{})
		}},
	{kind: "Secret", namespaced: true,
		fetch: func(ctx context.Context, c kubernetes.Interface, ns, name string) (any, error) {
			return c.CoreV1().Secrets(ns).Get(ctx, name, metav1.GetOptions{})
		}},
	{kind: "PersistentVolumeClaim", aliases: []string{"pvc"}, namespaced: true, nominalPhases: []string{"Bound"},
		fetch: func(ctx context.Context, c kubernetes.Interface, ns, name string) (any, error) {
			return c.CoreV1().PersistentVolumeClaims(ns).Get(ctx, name, metav1.GetOptions{})
		}},
	{kind: "Ingress", aliases: []string{"ing"}, namespaced: true,
		fetch: func(ctx context.Context, c kubernetes.Interface, ns, name string) (any, error) {
			return c.NetworkingV1().Ingresses(ns).Get(ctx, name, metav1.GetOptions{})
		}},
	{kind: "NetworkPolicy", aliases: []string{"netpol"}, namespaced: true,
		fetch: func(ctx context.Context, c kubernetes.Interface, ns, name string) (any, error) {
			return c.NetworkingV1().NetworkPolicies(ns).Get(ctx, name, metav1.GetOptions{})
		}},
	{kind: "EndpointSlice", namespaced: true,
		fetch: func(ctx context.Context, c kubernetes.Interface, ns, name string) (any, error) {
			return c.DiscoveryV1().EndpointSlices(ns).Get(ctx, name, metav1.GetOptions{})
		}},
	{kind: "Node", aliases: []string{"no"}, namespaced: false,
		fetch: func(ctx context.Context, c kubernetes.Interface, _, name string) (any, error) {
			return c.CoreV1().Nodes().Get(ctx, name, metav1.GetOptions{})
		}},
}

// lookupSpecKind resolves a kind token (any case; alias or full
// name) against the typed table. nil means "not typed — try the
// dynamic path".
func lookupSpecKind(token string) *specKind {
	lower := strings.ToLower(token)
	for i := range specKinds {
		k := &specKinds[i]
		if strings.ToLower(k.kind) == lower {
			return k
		}
		for _, a := range k.aliases {
			if a == lower {
				return k
			}
		}
	}
	return nil
}

// specAliasDoc renders the alias table for --help ("po=Pod, …"),
// generated from specKinds so the doc cannot drift from the code.
func specAliasDoc() string {
	var parts []string
	for _, k := range specKinds {
		for _, a := range k.aliases {
			parts = append(parts, a+"="+k.kind)
		}
	}
	return strings.Join(parts, ", ")
}

// SpecCommand builds the `triage spec` declaration around the given
// clients. The default registry gets the production wiring; tests
// build their own with fakes.
func SpecCommand(deps SpecDeps) Command {
	return Command{
		Name:                    "triage spec",
		MCPName:                 "k8s_resource_spec",
		InapplicableCommonFlags: []string{"A"},
		// The triage profile's long-tail fallback (#898): the bundle
		// joins what a workload incident usually needs, and this reads
		// the one object it does not — a Node, a PVC, a StorageClass, a
		// custom resource — in one call. The view says so, so an agent
		// does not open with it, and hides --diff, which is not
		// implemented and only ever answers with a usage error.
		MCPProfiles: []string{"triage"},
		MCPProfileViews: map[string]MCPProfileView{
			"triage": {
				Hide:    []string{"diff"},
				Summary: "Read ONE object's complete spec, any kind (CRDs included), secret-safe — the fallback AFTER k8s_triage_workload, for an object the bundle names but does not join: a Node, a PersistentVolumeClaim or StorageClass, a NetworkPolicy, a custom resource. A workload's own complete spec (spec=) and the values of the ConfigMaps it uses (spec.config_data) are already in the bundle's spec section.",
			},
		},
		Summary: "Read ONE resource's complete spec, secret-safe: spec= carries every field the object sets (API-server defaults left out), beside the derived details lookout reads from it; a ConfigMap's values render one key per spec.config_data line (a Secret's never do); healthy conditions are omitted.",
		Positional: &Positional{
			Meta: "<Kind>/[<namespace>/]<name>",
			Doc: "the resource to read; Kind is case-insensitive, accepts the aliases " + specAliasDoc() +
				", and unlisted kinds (CRDs) resolve via API discovery (qualify as <Kind>.<group> if ambiguous). " +
				"Omit <namespace> for cluster-scoped kinds, or to use --namespace (falling back to \"default\"). " +
				"--workload=<Kind>/<ns>/<name> is the flag-shaped alternative.",
		},
		Flags: []emit.FlagSpec{
			{Name: "diff", Type: emit.FlagBool, Default: "false",
				Help: "diff against the previous graph-history revision — requires a sentinel store; not yet implemented (§6.6)"},
		},
		Kinds: []KindField{
			Kind("spec.resource", "the object itself: metadata, owner, the kind-specific details lookout derives, and spec=, the complete spec (one per target)", emit.SeverityInfo),
			Kind("spec.pod_template", "a workload controller's pod template, pod-level: ServiceAccount, imagePullSecrets, volumes with the ConfigMap/Secret/PVC each names, and the placement constraints that are set (nodeSelector, node affinity, tolerations, topology spread, pod affinity and anti-affinity) — references only; omitted when the template sets none", emit.SeverityInfo),
			Kind("spec.container", "one container of the target: image, command and args, resources, ports, probes, env, mounts (one per container)", emit.SeverityInfo),
			Kind(KindConfigData, "a ConfigMap target: one data key with its value, sorted by key — credentials masked (a credential-named key's value, password/token lines inside a config file, DSN passwords); binaryData stays size-only in keys=, and a Secret's values are never rendered", emit.SeverityInfo),
			Kind("spec.condition", "a status condition of the target that is not in its nominal state", emit.SeverityWarning),
			UnreadKind(),
		},
		Output: append([]OutputField{
			{Name: "labels", Doc: "resource labels as sorted k=v pairs"},
			{Name: "owner", Doc: "controlling owner as Kind/name"},
			{Name: "phase", Doc: "status.phase, only when abnormal for the kind (zero nominal state)"},
			{Name: DetailDeletingFor, Doc: "on an object being deleted (metadata.deletionTimestamp set): how long ago the deletion took effect — for a Pod the timestamp is the end of its grace period, so this is how long past it the pod has outlived, 0s while still inside it; omitted when the object is not being deleted"},
			{Name: DetailFinalizers, Doc: "beside deleting_for=: the metadata.finalizers still on the object, raw names comma-joined (first 5 then +N more) — the object stays until each is removed by the controller that owns it, which a force delete does not do; omitted when none remain. A terminating Namespace's remaining content is in its NamespaceContentRemaining and NamespaceFinalizersRemaining spec.condition lines"},
			{Name: "node", Doc: "node the pod is scheduled on"},
			{Name: "service_account", Doc: "pod's service account (a Pod's spec.resource, a controller's spec.pod_template)"},
			{Name: "volumes", Doc: "pod volumes as name:source (source names its referent, never its payload) — on a Pod's spec.resource and a controller's spec.pod_template"},
			{Name: "image_pull_secrets", Doc: "the pod spec's imagePullSecrets as Secret names, comma-separated — the ones inherited from the ServiceAccount are not in any spec (state edges checks those)"},
			{Name: "node_selector", Doc: "the pod spec's nodeSelector as sorted k=v pairs (a Pod's spec.resource, a controller's spec.pod_template); omitted when unset"},
			{Name: "node_affinity", Doc: "node affinity in label-selector syntax (key in (a,b), key notin (a), key for Exists, !key, key>n): `required <term> | <term>` — alternatives, any one must hold, each term's requirements comma-joined and all required — then `preferred(<weight>) <term>` per preference, \"; \"-joined; omitted when unset"},
			{Name: "tolerations", Doc: "tolerations as key=value:Effect (Equal), key:Effect (Exists), * (Exists with no key: tolerates every taint), no :Effect when it matches every effect, (Ns) for tolerationSeconds; on a Pod the platform's defaults (the 300s not-ready/unreachable pair; a DaemonSet pod's node.kubernetes.io/* set) are left out; omitted when none"},
			{Name: "topology_spread", Doc: "topologySpreadConstraints as `<topologyKey> skew=<maxSkew> <whenUnsatisfiable>[ min_domains=n] <selector>`, \"; \"-joined; DoNotSchedule ones can keep a pod Pending; omitted when unset"},
			{Name: "pod_affinity", Doc: "pod affinity terms as `required <topologyKey> <selector>[ ns=…]` and `preferred(<weight>) <topologyKey> <selector>`, \"; \"-joined; omitted when unset"},
			{Name: "pod_anti_affinity", Doc: "pod anti-affinity terms, rendered like pod_affinity; a required term on kubernetes.io/hostname allows one such pod per node; omitted when unset"},
			{Name: "container", Doc: "container name (one spec.container finding per container)"},
			{Name: "init", Doc: "\"true\" when the container is an init container"},
			{Name: "image", Doc: "container image reference"},
			{Name: "command", Doc: "the container's command (entrypoint override), space-joined with an element quoted when it holds spaces or quotes; sanitized like env (credential flags and secret-shaped elements are [REDACTED]) and cut at 240 bytes with …; omitted when the image's own entrypoint runs"},
			{Name: "args", Doc: "the container's args, rendered and sanitized like command"},
			{Name: "mounts", Doc: "the container's volumeMounts as volume[/subPath]:mountPath[:ro]; the volume's source is in volumes"},
			{Name: "requests", Doc: "resource requests as sorted k=v pairs"},
			{Name: "limits", Doc: "resource limits as sorted k=v pairs"},
			{Name: "ports", Doc: "container or service ports, compact: a Service port as [name:]port[->target][/proto][@nodePort], a container port as [name:]port[/proto][@hostPort:[hostIP:]port], the hostPort shown only when set"},
			{Name: "liveness", Doc: "liveness probe one-liner (kind, target, non-default timings)"},
			{Name: "readiness", Doc: "readiness probe one-liner"},
			{Name: "env", Doc: "env vars; literal credential values are [REDACTED], valueFrom entries render as named references"},
			{Name: "env_from", Doc: "envFrom sources as kind:name"},
			{Name: "env_shadows", Doc: "variables the container sets more than once, as NAME(<winner> over <hidden>) — names only, never values; the kubelet applies envFrom sources in order, then env entries in order, each over everything before it. Here, from the object alone: duplicate env entries, NAME(env over earlier env), the last one wins; the bundle adds envFrom ConfigMap/Secret keys (prefix applied) — it reads those objects, this does not. First 8, then +N more; omitted when every variable is set once"},
			{Name: "replicas", Doc: "desired replica count"},
			{Name: "strategy", Doc: "rollout strategy summary (type + non-default knobs)"},
			{Name: "selector", Doc: "workload/service selector as sorted k=v pairs"},
			{Name: "type", Doc: "Service or Secret type, only when non-default"},
			{Name: "external_name", Doc: "ExternalName service target"},
			{Name: "session_affinity", Doc: "service session affinity, only when not None"},
			{Name: "keys", Doc: "ConfigMap/Secret data KEYS with byte sizes; a ConfigMap's values follow on spec.config_data lines, a Secret's are never rendered"},
			{Name: "data_key", Doc: "spec.config_data: the ConfigMap data key"},
			{Name: "data_value", Doc: "spec.config_data: the key's value, whole (a config file keeps its newlines, escaped in the text format), masked as described under spec.config_data; cut at a line past 64 KiB with …(truncated, NB more)"},
			{Name: "condition", Doc: "abnormal status condition as Type=Status (for a type naming a problem — Pressure, Unavailable, Failure, Remaining — True is the abnormal state)"},
			{Name: "since", Doc: "the condition's lastTransitionTime"},
			{Name: "spec", Doc: "the complete spec: every field of the sanitized object but metadata and status, flattened to path=value pairs (list items by index) — secrets masked as everywhere else. On a Pod, Deployment, ReplicaSet, StatefulSet, DaemonSet, Job, CronJob or Service, the values the API server writes by default are left out (a field holding its default behaves as if unset), except a few that explain behavior on their own, kept even at their default: a StatefulSet's podManagementPolicy, a Job's backoffLimit, parallelism and completions, replicas; so a field absent from spec= is at its default, never hidden. Every other kind renders whole. The dedicated details beside it are derived from the same object. Cut past 64 KiB with …(truncated)"},
			{Name: "status", Doc: "beside spec=, on the same kinds: the complete status, flattened the same way — every condition with its reason and message (healthy ones too), each container's state, last state, restart count and readiness, a Job's completed and failed indexes, a rollout's replica counts. Left out: a container status's volumeMounts and user, the plural hostIPs/podIPs; secrets masked. Cut past 64 KiB with …(truncated)"},
			{Name: "quantity_notes", Doc: "on spec.container: a request or limit whose unit almost certainly is not what was meant, with what the kubelet enforces — memory=512m is 0.512 bytes (m is milli; MiB is Mi), memory with no unit under 1 MiB is bytes, cpu with no unit at 64 or more is whole cores; comma-joined, omitted when every quantity is ordinary"},
			{Name: "kubelet", Doc: "Node: kubelet version"},
			{Name: "runtime", Doc: "Node: container runtime version"},
			{Name: "allocatable", Doc: "Node: allocatable cpu, memory and pods as name:quantity pairs"},
			{Name: "capacity", Doc: "Node: capacity cpu, memory and pods as name:quantity pairs"},
		}, UnreadFields()...),
		Examples: []string{
			"lookout triage spec Deployment/prod/api",
			"lookout triage spec po/payments-api-7d9c4b-x2n8p --namespace=prod",
			"lookout triage spec Node/gke-prod-pool-1-8f2a",
			"lookout triage spec Certificate/prod/api-tls --format=json",
			"lookout triage spec --workload=Deployment/prod/api",
		},
		Run: func(ctx context.Context, inv emit.Invocation) (int, error) {
			return runSpec(ctx, deps, inv)
		},
	}
}

// SpecFindings renders one already-fetched object into the `triage
// spec` finding stream: sanitize (§6.5), then flatten — no API
// calls. It is the seam `bundle` (§5) composes its spec section
// over. kind must be the canonical kind name (it keys the
// sanitizer's Secret masking); obj is a typed API object or an
// unstructured map.
func SpecFindings(kind, namespace, name string, obj any) ([]emit.Finding, error) {
	return SpecFindingsAt(time.Now(), kind, namespace, name, obj)
}

// SpecFindingsAt is SpecFindings on a given clock: an object being
// deleted carries deleting_for= measured from now (#908).
func SpecFindingsAt(now time.Time, kind, namespace, name string, obj any) ([]emit.Finding, error) {
	u, err := toUnstructured(obj)
	if err != nil {
		return nil, err
	}
	u["kind"] = kind
	t := specTarget{kindToken: kind, typed: lookupSpecKind(kind), namespace: namespace, name: name, now: now}
	return specFindings(kind, t, emit.SanitizeUnstructured(u)), nil
}

// specTarget is the resolved resource reference.
type specTarget struct {
	kindToken string    // as given (dynamic resolution needs it)
	typed     *specKind // nil → dynamic fallback
	namespace string    // empty for cluster-scoped
	name      string
	// hasNamespace records whether the reference carried an
	// explicit namespace segment (Kind/ns/name form).
	hasNamespace bool
	// now is the clock deleting_for= is measured on; zero means
	// time.Now.
	now time.Time
}

func runSpec(ctx context.Context, deps SpecDeps, inv emit.Invocation) (int, error) {
	if inv.Flags.Bool("diff") {
		return 0, emit.UsageErrorf("--diff is not yet implemented (§6.6)")
	}
	target, err := resolveSpecTarget(inv)
	if err != nil {
		return 0, err
	}
	kind, u, err := fetchSpecObject(ctx, deps, &target)
	if err != nil {
		// The one object IS the answer: a refused get is one
		// read.unavailable record, not a failed command (#546) —
		// under the built-in `view` role, any Node or Secret.
		if ok, emitErr := RefusedAnswer(inv.Out, err, "the spec of "+target.kindToken+" "+target.qualifiedName()+" was not read"); ok {
			return 0, emitErr
		}
		return 0, err
	}
	if deps.Now != nil {
		target.now = deps.Now()
	}
	sanitized := emit.SanitizeUnstructured(u)
	if err := renderSpec(inv.Out, kind, target, sanitized); err != nil {
		return 0, err
	}
	return 1, nil
}

// resolveSpecTarget merges the positional reference and --workload
// into one target, applying the namespace-defaulting rules.
func resolveSpecTarget(inv emit.Invocation) (specTarget, error) {
	var t specTarget
	w := inv.Scope.Workload
	switch {
	case len(inv.Args) == 1 && !w.IsZero():
		return t, emit.UsageErrorf("give the target either as an argument or via --workload, not both")
	case len(inv.Args) == 1:
		parts := strings.Split(inv.Args[0], "/")
		for _, p := range parts {
			if p == "" {
				return t, emit.UsageErrorf("invalid resource reference %q (want <Kind>/[<namespace>/]<name>)", inv.Args[0])
			}
		}
		switch len(parts) {
		case 2:
			t = specTarget{kindToken: parts[0], name: parts[1]}
		case 3:
			t = specTarget{kindToken: parts[0], namespace: parts[1], name: parts[2], hasNamespace: true}
		default:
			return t, emit.UsageErrorf("invalid resource reference %q (want <Kind>/[<namespace>/]<name>)", inv.Args[0])
		}
	case !w.IsZero():
		t = specTarget{kindToken: w.Kind, namespace: w.Namespace, name: w.Name, hasNamespace: true}
	default:
		return t, emit.UsageErrorf("no target: pass <Kind>/[<namespace>/]<name> or --workload=<Kind>/<ns>/<name>")
	}
	if inv.Scope.AllNamespaces {
		return t, emit.UsageErrorf("-A does not apply: triage spec reads exactly one resource")
	}

	t.typed = lookupSpecKind(t.kindToken)
	if t.typed != nil {
		if !t.typed.namespaced {
			if t.hasNamespace {
				return t, emit.UsageErrorf("%s is cluster-scoped; use %s/<name>", t.typed.kind, t.typed.kind)
			}
			t.namespace = ""
		} else if !t.hasNamespace {
			t.namespace = defaultNamespace(inv.Scope)
		}
	} else if !t.hasNamespace {
		// Dynamic kinds: namespaced-ness is known only after
		// discovery; record the fallback for fetchSpecObject.
		t.namespace = defaultNamespace(inv.Scope)
	}
	return t, nil
}

func defaultNamespace(s emit.Scope) string {
	if s.Namespace != "" {
		return s.Namespace
	}
	return "default"
}

// fetchSpecObject reads the target and returns its canonical kind
// plus the object as an unstructured map, ready for the sanitizer.
func fetchSpecObject(ctx context.Context, deps SpecDeps, t *specTarget) (string, map[string]any, error) {
	if t.typed != nil {
		c, err := deps.Typed(ctx)
		if err != nil {
			return "", nil, err
		}
		obj, err := t.typed.fetch(ctx, c, t.namespace, t.name)
		if err != nil {
			return "", nil, fmt.Errorf("fetching %s %s: %w", t.typed.kind, t.qualifiedName(), err)
		}
		u, err := toUnstructured(obj)
		if err != nil {
			return "", nil, err
		}
		// Typed Gets return empty TypeMeta; the sanitizer's
		// Secret masking keys off u["kind"], so it MUST be set
		// before sanitizing.
		u["kind"] = t.typed.kind
		return t.typed.kind, u, nil
	}
	return fetchDynamic(ctx, deps, t)
}

func (t specTarget) qualifiedName() string {
	if t.namespace == "" {
		return t.name
	}
	return t.namespace + "/" + t.name
}

// fetchDynamic resolves an unlisted kind through API discovery and
// reads it with the dynamic client. A "Kind.group" token pins the
// group when the bare kind is served by more than one.
func fetchDynamic(ctx context.Context, deps SpecDeps, t *specTarget) (string, map[string]any, error) {
	c, err := deps.Typed(ctx)
	if err != nil {
		return "", nil, err
	}
	kindToken, group := t.kindToken, ""
	if i := strings.IndexByte(kindToken, '.'); i > 0 {
		kindToken, group = kindToken[:i], kindToken[i+1:]
	}
	gvr, kind, namespaced, err := discoverKind(c, kindToken, group)
	if err != nil {
		return "", nil, err
	}
	if !namespaced {
		if t.hasNamespace {
			return "", nil, emit.UsageErrorf("%s is cluster-scoped; use %s/<name>", kind, kind)
		}
		t.namespace = ""
	}
	dyn, err := deps.Dynamic(ctx)
	if err != nil {
		return "", nil, err
	}
	var ri dynamic.ResourceInterface = dyn.Resource(gvr)
	if namespaced {
		ri = dyn.Resource(gvr).Namespace(t.namespace)
	}
	obj, err := ri.Get(ctx, t.name, metav1.GetOptions{})
	if err != nil {
		return "", nil, fmt.Errorf("fetching %s %s: %w", kind, t.qualifiedName(), err)
	}
	return kind, obj.Object, nil
}

// discoverKind maps a kind name (case-insensitive, optionally pinned
// to a group) to its preferred-version GVR via discovery.
func discoverKind(c kubernetes.Interface, kindToken, group string) (schema.GroupVersionResource, string, bool, error) {
	var zero schema.GroupVersionResource
	groups, lists, err := c.Discovery().ServerGroupsAndResources()
	if err != nil && len(lists) == 0 {
		return zero, "", false, fmt.Errorf("discovering API resources: %w", err)
	}
	preferred := map[string]string{}
	for _, g := range groups {
		preferred[g.Name] = g.PreferredVersion.GroupVersion
	}
	type match struct {
		gvr        schema.GroupVersionResource
		kind       string
		namespaced bool
	}
	matches := map[string]match{} // by group, preferred version wins
	for _, list := range lists {
		gv, err := schema.ParseGroupVersion(list.GroupVersion)
		if err != nil {
			continue
		}
		if group != "" && gv.Group != group {
			continue
		}
		// Within a group, only the preferred version's resource
		// list is considered (or any version when discovery did
		// not report one, e.g. partial results).
		if pv := preferred[gv.Group]; pv != "" && pv != list.GroupVersion {
			continue
		}
		for _, r := range list.APIResources {
			if strings.Contains(r.Name, "/") { // subresource
				continue
			}
			if !strings.EqualFold(r.Kind, kindToken) {
				continue
			}
			matches[gv.Group] = match{
				gvr:        gv.WithResource(r.Name),
				kind:       r.Kind,
				namespaced: r.Namespaced,
			}
		}
	}
	switch len(matches) {
	case 0:
		if group != "" {
			return zero, "", false, fmt.Errorf("kind %q not served by group %q on this cluster", kindToken, group)
		}
		return zero, "", false, fmt.Errorf("unknown kind %q: not a known alias and not served by this cluster", kindToken)
	case 1:
		for _, m := range matches {
			return m.gvr, m.kind, m.namespaced, nil
		}
	}
	names := make([]string, 0, len(matches))
	for g := range matches {
		names = append(names, g)
	}
	sort.Strings(names)
	return zero, "", false, emit.UsageErrorf("kind %q is served by multiple groups (%s); qualify as <Kind>.<group>",
		kindToken, strings.Join(names, ", "))
}

// toUnstructured round-trips a typed object through JSON, yielding
// the wire-named map form the sanitizer and renderers work on.
func toUnstructured(obj any) (map[string]any, error) {
	raw, err := json.Marshal(obj)
	if err != nil {
		return nil, fmt.Errorf("encoding object: %w", err)
	}
	var u map[string]any
	if err := json.Unmarshal(raw, &u); err != nil {
		return nil, fmt.Errorf("object is not a JSON object: %w", err)
	}
	return u, nil
}
