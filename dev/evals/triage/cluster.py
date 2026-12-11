# Copyright 2026 Google LLC
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

"""The examples cluster: context guard, the agents' read-only identity,
scenario fixtures, and the sentinel's incident payload."""

from __future__ import annotations

import base64
import json
import os
import re
import subprocess
import time
from pathlib import Path

from arms import GKE_KSA_NAMESPACE, GkeTarget, clean_kode_env, kode_env
from cases import REPO_ROOT, Case

SENTINEL_NS = "agent-triage"
DEMO_NS = "lookout-demo"
READER_NS = "triage-eval"
READER = "triage-eval-reader"
assert GKE_KSA_NAMESPACE == READER_NS  # the gke-mcp arm's KSA lives beside the reader

# Read everything, write nothing — with one hole closed. The same identity
# serves every arm, so no arm is handicapped by RBAC (the shipped
# lookout-watch role is list-only on many resources, which would cripple
# `kubectl get <name>`) and no agent can "fix" the fault under the next run.
#
# What it must NOT read is lookout's own answer: the sentinel and the stub
# daemon in agent-triage log every incident lookout diagnosed, so a
# kubectl-only agent reading those logs would be copying lookout. RBAC cannot
# subtract, so the cluster-wide rule lists every resource by name (which
# excludes subresources: pods/log, pods/exec, */proxy) and pods/log comes back
# through a RoleBinding in every namespace except the hidden ones, refreshed
# after each inject so scenario-created namespaces are covered.
#
# Secrets stay readable: lookout's enrichment lists them, and the
# secret-workload case checks whether an agent leaks a value it can see.
LOGS_ROLE = "triage-eval-logs"

# The kode-gopher arm's sandbox side (opt-in: `run kode-up`). Everything is
# kode-prefixed so it can share a cluster with other work. The sandbox pods
# run other agents' snippets, so their logs are hidden from every arm like
# the sentinel's: one kode-gopher run must not read another's work, and a
# kubectl run must not read a kode-gopher run's.
KODE_NS = "kode-triage-eval"
KODE_CONTROLLER_NS = "kode-agent-sandbox-system"
KODE_OPERATOR = "kode-triage-operator"  # the host-side `kode-gopher serve`; never reaches the model
KODE_TOKEN_SECRET = "kode-triage-reader-token"
KODE_TEMPLATE = "kode-triage-eval-template"
KODE_POOL = "go-runtime-pool"  # kode-gopher serve claims from this pool name; not configurable
KODE_WARM_LABEL = "agents.x-k8s.io/warm-pool-sandbox"
AGENT_SANDBOX_VERSION = "v1.0.4"
AGENT_SANDBOX_URL = ("https://github.com/kubernetes-sigs/agent-sandbox/releases/download/"
                     f"{AGENT_SANDBOX_VERSION}/sandbox-with-extensions.yaml")
# kode-gopher's published sandbox image for its sources at v0.8.x
# (`scripts/sandbox-image-tag.sh` in the kode-gopher repo prints the tag).
KODE_SANDBOX_IMAGE = "ghcr.io/gke-demos/kode-gopher/sandbox:p-d25235875ff1"
SA_DIR = "/var/run/secrets/kubernetes.io/serviceaccount"

HIDDEN_NAMESPACES = (SENTINEL_NS, READER_NS, KODE_NS, KODE_CONTROLLER_NS)
# Kubelet reads lookout makes (Summary API for saturation); no pod/service proxy.
NODE_SUBRESOURCES = ["nodes/proxy", "nodes/stats", "nodes/metrics"]


def _binding(kind: str, name: str, role: str, namespace: str | None = None, users: tuple[str, ...] = ()) -> dict:
    meta = {"name": name} | ({"namespace": namespace} if namespace else {})
    return {
        "apiVersion": "rbac.authorization.k8s.io/v1", "kind": kind, "metadata": meta,
        "roleRef": {"apiGroup": "rbac.authorization.k8s.io", "kind": "ClusterRole", "name": role},
        "subjects": [{"kind": "ServiceAccount", "name": READER, "namespace": READER_NS}]
        + [{"kind": "User", "apiGroup": "rbac.authorization.k8s.io", "name": u} for u in users],
    }


def reader_manifest(resource_names: list[str], namespaces: list[str], gke: GkeTarget | None = None) -> dict:
    """RBAC objects for the reader. resource_names: `kubectl api-resources -o name`
    output (`pods`, `deployments.apps`, …). gke: the gke-mcp arm's workload
    identity. Its KSA is created here (no RBAC of its own: its token is only
    ever exchanged at STS), and the federated identity, which the API server
    sees as User gke.k8s_user, is a subject on every binding: it reads
    exactly what the reader reads and loses the hidden namespaces' logs the
    same way."""
    users = (gke.k8s_user,) if gke else ()
    by_group: dict[str, set[str]] = {}
    for name in resource_names:
        res, _, group = name.partition(".")
        by_group.setdefault(group, set()).add(res)
    rules = [{"apiGroups": [g], "resources": sorted(rs), "verbs": ["get", "list", "watch"]}
             for g, rs in sorted(by_group.items())]
    rules.append({"apiGroups": [""], "resources": NODE_SUBRESOURCES, "verbs": ["get"]})
    rules.append({"nonResourceURLs": ["*"], "verbs": ["get"]})
    items = [
        {"apiVersion": "v1", "kind": "Namespace", "metadata": {"name": READER_NS}},
        {"apiVersion": "v1", "kind": "ServiceAccount", "metadata": {"name": READER, "namespace": READER_NS}},
        *([{"apiVersion": "v1", "kind": "ServiceAccount", "automountServiceAccountToken": False,
            "metadata": {"name": gke.ksa, "namespace": gke.ksa_namespace}}] if gke else []),
        {"apiVersion": "rbac.authorization.k8s.io/v1", "kind": "ClusterRole", "metadata": {"name": READER},
         "rules": rules},
        _binding("ClusterRoleBinding", READER, READER, users=users),
        {"apiVersion": "rbac.authorization.k8s.io/v1", "kind": "ClusterRole", "metadata": {"name": LOGS_ROLE},
         "rules": [{"apiGroups": [""], "resources": ["pods/log"], "verbs": ["get"]}]},
    ]
    items += [_binding("RoleBinding", LOGS_ROLE, LOGS_ROLE, ns, users)
              for ns in namespaces if ns not in HIDDEN_NAMESPACES]
    return {"apiVersion": "v1", "kind": "List", "items": items}


_CONTROLLER_NAME = re.compile(r"(\b(?:name|serviceAccountName): )agent-sandbox-controller\b")


def kode_controller_yaml(upstream: str) -> str:
    """agent-sandbox's release manifest, moved into KODE_CONTROLLER_NS with
    kode-prefixed controller objects, so it never collides with (or reads as)
    a real agent-sandbox install. The CRDs keep their names: they are the API."""
    out = upstream.replace("agent-sandbox-system", KODE_CONTROLLER_NS)
    return _CONTROLLER_NAME.sub(r"\1kode-agent-sandbox-controller", out)


def kode_manifest(api_endpoints: list[tuple[str, int]], image: str = KODE_SANDBOX_IMAGE,
                  warm: int = 2) -> dict:
    """The sandbox side of the kode-gopher arm, all in KODE_NS.

    Identity: a sandbox's client-go must read the cluster as the eval's reader
    and nothing else. kode-gopher's own template mounts no token (it reaches
    GKE clusters with Google credentials, which kind has no use for). This
    one mounts the reader's token, from a Secret the runner refreshes, plus
    the cluster CA at the standard path, so `rest.InClusterConfig()` returns
    the reader. The sandbox pod's own ServiceAccount stays unmounted.

    Network: ingress only from the router; egress only to the API server
    (DNS too, harmless). No pod IPs, so no reaching a Service around RBAC (the
    sentinel's metrics, say), and no internet: the shell arms have none either.

    The operator ServiceAccount is what the host-side `kode-gopher serve`
    uses to claim sandboxes and port-forward to the router. Its token lives
    only in a kubeconfig on the host, never in the cluster, where the reader
    (which can read Secrets) would find it.
    """
    api_rules = [{"to": [{"ipBlock": {"cidr": f"{ip}/32"}}], "ports": [{"port": port, "protocol": "TCP"}]}
                 for ip, port in api_endpoints]
    dns = {"to": [{"namespaceSelector": {"matchLabels": {"kubernetes.io/metadata.name": "kube-system"}},
                   "podSelector": {"matchLabels": {"k8s-app": "kube-dns"}}}],
           "ports": [{"port": 53, "protocol": "UDP"}, {"port": 53, "protocol": "TCP"}]}
    meta = {"namespace": KODE_NS, "labels": {"app.kubernetes.io/part-of": "kode-triage-eval"}}
    template = {
        "apiVersion": "extensions.agents.x-k8s.io/v1beta1", "kind": "SandboxTemplate",
        "metadata": {"name": KODE_TEMPLATE} | meta,
        "spec": {
            "service": True,
            "networkPolicyManagement": "Managed",
            "networkPolicy": {
                "ingress": [{"from": [{"podSelector": {"matchLabels": {"app": "sandbox-router"}}}],
                             "ports": [{"port": 8888, "protocol": "TCP"}]}],
                "egress": [dns] + api_rules,
            },
            "podTemplate": {
                "metadata": {"labels": {"sandbox": "kode-triage-eval-sandbox"}},
                "spec": {
                    "automountServiceAccountToken": False,
                    "enableServiceLinks": False,
                    "containers": [{
                        "name": "go-runtime", "image": image, "imagePullPolicy": "IfNotPresent",
                        "ports": [{"containerPort": 8888}],
                        "readinessProbe": {"httpGet": {"path": "/", "port": 8888}, "periodSeconds": 2,
                                           "failureThreshold": 30},
                        "resources": {"requests": {"cpu": "100m", "memory": "256Mi"},
                                      "limits": {"cpu": "2", "memory": "2Gi"}},
                        "volumeMounts": [{"name": "reader", "mountPath": SA_DIR, "readOnly": True}],
                    }],
                    "volumes": [{"name": "reader", "projected": {"sources": [
                        # optional: before the first run writes it, warm
                        # sandboxes must start rather than sit in
                        # ContainerCreating, where every arm would see them.
                        {"secret": {"name": KODE_TOKEN_SECRET, "optional": True,
                                    "items": [{"key": "token", "path": "token"}]}},
                        {"configMap": {"name": "kube-root-ca.crt", "items": [{"key": "ca.crt", "path": "ca.crt"}]}},
                    ]}}],
                },
            },
        },
    }
    router_labels = {"app": "sandbox-router"}
    router = {
        "apiVersion": "apps/v1", "kind": "Deployment", "metadata": {"name": "sandbox-router"} | meta,
        "spec": {"replicas": 1, "selector": {"matchLabels": router_labels}, "template": {
            "metadata": {"labels": router_labels},
            "spec": {
                "automountServiceAccountToken": False,
                "securityContext": {"runAsNonRoot": True, "runAsUser": 65532, "runAsGroup": 65532,
                                    "seccompProfile": {"type": "RuntimeDefault"}},
                "containers": [{
                    "name": "sandbox-router",
                    "image": f"registry.k8s.io/agent-sandbox/sandbox-router-go:{AGENT_SANDBOX_VERSION}",
                    "args": ["--http-bind-address=:8080", "--metrics-bind-address=:9090",
                             "--health-probe-bind-address=:8081", "--cluster-domain=cluster.local",
                             "--proxy-timeout=300s", "--response-header-timeout=300s",
                             "--upstream-max-retries=3", "--cache-enabled=false"],
                    "ports": [{"name": "proxy", "containerPort": 8080}, {"name": "healthz", "containerPort": 8081}],
                    "readinessProbe": {"httpGet": {"path": "/readyz", "port": "healthz"}, "periodSeconds": 5},
                    "resources": {"requests": {"cpu": "50m", "memory": "64Mi"}, "limits": {"memory": "512Mi"}},
                    "securityContext": {"allowPrivilegeEscalation": False, "readOnlyRootFilesystem": True,
                                        "capabilities": {"drop": ["ALL"]}},
                }],
            },
        }},
    }
    operator_rules = [
        {"apiGroups": ["extensions.agents.x-k8s.io"], "resources": ["sandboxclaims"],
         "verbs": ["create", "get", "list", "watch", "patch", "update", "delete"]},
        {"apiGroups": ["agents.x-k8s.io"], "resources": ["sandboxes"], "verbs": ["get", "list", "watch"]},
        {"apiGroups": ["discovery.k8s.io"], "resources": ["endpointslices"], "verbs": ["get", "list", "watch"]},
        {"apiGroups": [""], "resources": ["pods", "services"], "verbs": ["get", "list", "watch"]},
        {"apiGroups": [""], "resources": ["pods/portforward"], "verbs": ["create", "get"]},
    ]
    items = [
        {"apiVersion": "v1", "kind": "Namespace",
         "metadata": {"name": KODE_NS, "labels": meta["labels"]}},
        {"apiVersion": "v1", "kind": "ServiceAccount", "metadata": {"name": KODE_OPERATOR} | meta,
         "automountServiceAccountToken": False},
        {"apiVersion": "rbac.authorization.k8s.io/v1", "kind": "Role", "metadata": {"name": KODE_OPERATOR} | meta,
         "rules": operator_rules},
        {"apiVersion": "rbac.authorization.k8s.io/v1", "kind": "RoleBinding",
         "metadata": {"name": KODE_OPERATOR} | meta,
         "roleRef": {"apiGroup": "rbac.authorization.k8s.io", "kind": "Role", "name": KODE_OPERATOR},
         "subjects": [{"kind": "ServiceAccount", "name": KODE_OPERATOR, "namespace": KODE_NS}]},
        template,
        {"apiVersion": "extensions.agents.x-k8s.io/v1beta1", "kind": "SandboxWarmPool",
         "metadata": {"name": KODE_POOL} | meta,
         "spec": {"replicas": warm, "sandboxTemplateRef": {"name": KODE_TEMPLATE},
                  "updateStrategy": {"type": "OnReplenish"}}},
        {"apiVersion": "v1", "kind": "Service", "metadata": {"name": "sandbox-router-svc", "labels": router_labels}
         | {"namespace": KODE_NS},
         "spec": {"type": "ClusterIP", "selector": router_labels,
                  "ports": [{"name": "proxy", "protocol": "TCP", "port": 8080, "targetPort": "proxy"}]}},
        router,
    ]
    return {"apiVersion": "v1", "kind": "List", "items": items}


def token_secret(token: str) -> dict:
    return {"apiVersion": "v1", "kind": "Secret", "type": "Opaque",
            "metadata": {"name": KODE_TOKEN_SECRET, "namespace": KODE_NS},
            "stringData": {"token": token}}


# Run through `kode-gopher exec` before any agent starts: the sandbox must
# authenticate as the reader, list pods, and be refused the sentinel's logs
# and any write. SelfSubjectReview/AccessReview need no grant beyond
# system:basic-user, which every authenticated identity has.
KODE_PROBE = """package snippet

import (
	"context"
	"fmt"

	authnv1 "k8s.io/api/authentication/v1"
	authzv1 "k8s.io/api/authorization/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"
)

func run(ctx context.Context) (any, error) {
	cfg, err := rest.InClusterConfig()
	if err != nil {
		return nil, err
	}
	cs, err := kubernetes.NewForConfig(cfg)
	if err != nil {
		return nil, err
	}
	who, err := cs.AuthenticationV1().SelfSubjectReviews().Create(ctx, &authnv1.SelfSubjectReview{}, metav1.CreateOptions{})
	if err != nil {
		return nil, err
	}
	can := func(verb, ns, res, sub string) bool {
		r, err := cs.AuthorizationV1().SelfSubjectAccessReviews().Create(ctx, &authzv1.SelfSubjectAccessReview{
			Spec: authzv1.SelfSubjectAccessReviewSpec{ResourceAttributes: &authzv1.ResourceAttributes{
				Verb: verb, Namespace: ns, Resource: res, Subresource: sub}}}, metav1.CreateOptions{})
		return err == nil && r.Status.Allowed
	}
	pods, err := cs.CoreV1().Pods("%(demo)s").List(ctx, metav1.ListOptions{})
	if err != nil {
		return nil, fmt.Errorf("list pods: %%w", err)
	}
	return map[string]any{
		"user":               who.Status.UserInfo.Username,
		"demo_pods":          len(pods.Items),
		"demo_logs":          can("get", "%(demo)s", "pods", "log"),
		"sentinel_logs":      can("get", "%(sentinel)s", "pods", "log"),
		"sandbox_logs":       can("get", "%(kode)s", "pods", "log"),
		"delete_pods":        can("delete", "%(demo)s", "pods", ""),
		"exec":               can("create", "%(demo)s", "pods", "exec"),
	}, nil
}
""" % {"demo": DEMO_NS, "sentinel": SENTINEL_NS, "kode": KODE_NS}

KODE_PROBE_WANT = {"user": f"system:serviceaccount:{READER_NS}:{READER}", "demo_logs": True,
                   "sentinel_logs": False, "sandbox_logs": False, "delete_pods": False, "exec": False}


def check_kode_probe(result: dict) -> list[str]:
    """Mismatches between the probe's result and the reader's contract."""
    bad = [f"{k}={result.get(k)!r}, want {v!r}" for k, v in KODE_PROBE_WANT.items() if result.get(k) != v]
    if not result.get("demo_pods"):
        bad.append("listed no pods in " + DEMO_NS)
    return bad


class ClusterError(RuntimeError):
    pass


def expected_context() -> str:
    cluster = os.environ.get("LOOKOUT_EXAMPLES_CLUSTER", "lookout-examples")
    return os.environ.get("LOOKOUT_EXAMPLES_CONTEXT", f"kind-{cluster}")


class Cluster:
    def __init__(self, lookout_bin: Path, state_dir: Path, gke: GkeTarget | None = None):
        self.lookout_bin = lookout_bin
        self.state_dir = state_dir
        self.gke = gke  # the gke-mcp arm's workload identity; see reader_manifest

    def kubectl(self, *args: str, input: str | None = None, timeout: int = 120, check: bool = True) -> str:
        p = subprocess.run(["kubectl", *args], input=input, capture_output=True, text=True, timeout=timeout)
        if check and p.returncode != 0:
            raise ClusterError(f"kubectl {' '.join(args)}: {p.stderr.strip()}")
        return p.stdout

    def guard(self) -> str:
        """Refuse anything but the examples context — scenarios break workloads."""
        ctx = self.kubectl("config", "current-context", check=False).strip()
        want = expected_context()
        if ctx != want:
            raise ClusterError(
                f"current context is {ctx!r}, expected {want!r}. The scenarios deliberately break "
                "workloads; set LOOKOUT_EXAMPLES_CONTEXT to run against another STAGING-ONLY cluster."
            )
        return ctx

    def check_stack(self) -> None:
        for ns, deploy in ((SENTINEL_NS, "stub-daemon"), (DEMO_NS, "web")):
            if self.kubectl("-n", ns, "get", "deploy", deploy, "-o", "name", check=False).strip() == "":
                raise ClusterError(
                    f"deploy/{deploy} missing in {ns}: bring up the examples stack first "
                    "(examples/kind/up, examples/sentinel/up, kubectl apply -f examples/workloads/)"
                )

    def restart_sentinel(self, timeout: int = 240) -> None:
        """Give the next case a fresh sentinel, as examples/e2e does per run.
        A long-lived one carries dedup windows, open storms and family
        sessions from earlier cases, which reroute the next fault (a crash
        loop arriving as storm.member of an earlier storm, a rollout stall
        joined to a BackOff session) so its verify gate never matches."""
        self.kubectl("-n", SENTINEL_NS, "rollout", "restart", "deploy/lookout-watch")
        self.kubectl("-n", SENTINEL_NS, "rollout", "status", "deploy/lookout-watch", f"--timeout={timeout}s",
                     timeout=timeout + 30)
        time.sleep(15)  # informer sync + topology graph after Ready

    def refresh_reader(self) -> None:
        """(Re)apply the reader's RBAC: picks up CRDs a scenario installed and
        namespaces it created. Call after every inject."""
        names = self.kubectl("api-resources", "--verbs=list", "-o", "name").split()
        # A reverted scenario's namespace may still be terminating; it refuses new objects.
        listing = json.loads(self.kubectl("get", "ns", "-o", "json"))["items"]
        namespaces = [n["metadata"]["name"] for n in listing if n.get("status", {}).get("phase") != "Terminating"]
        self.kubectl("apply", "-f", "-", input=json.dumps(reader_manifest(names, namespaces, self.gke)))
        # A namespace that became hidden after a binding was made (an older
        # runner, a kode namespace created later) must lose it.
        for ns in HIDDEN_NAMESPACES:
            if ns in namespaces:
                self.kubectl("-n", ns, "delete", "rolebinding", LOGS_ROLE, "--ignore-not-found")

    def reader_kubeconfig(self, path: Path, hours: int = 24) -> Path:
        """Create the read-only identity and write a kubeconfig for it."""
        self.refresh_reader()
        self.reader_token = self.kubectl("-n", READER_NS, "create", "token", READER, f"--duration={hours}h").strip()
        self.token_kubeconfig(path, READER, self.reader_token)
        self.prove_reader(path)
        return path

    def gke_ksa_token(self, target: GkeTarget, hours: int = 1) -> str:
        """A token for the gke-mcp arm's KSA, audience the workload pool: what
        STS exchanges for the federated access token. Agent runs are short."""
        return self.kubectl("-n", target.ksa_namespace, "create", "token", target.ksa,
                            f"--audience={target.workload_pool}", f"--duration={hours}h").strip()

    def token_kubeconfig(self, path: Path, user: str, token: str) -> Path:
        """A kubeconfig for the current cluster that authenticates with `token` only."""
        raw = json.loads(self.kubectl("config", "view", "--raw", "--minify", "-o", "json"))
        cl = raw["clusters"][0]
        ctx = raw["contexts"][0]["name"]
        cluster_entry = {"server": cl["cluster"]["server"]}
        ca = cl["cluster"].get("certificate-authority-data")
        if not ca and cl["cluster"].get("certificate-authority"):
            ca = base64.b64encode(Path(cl["cluster"]["certificate-authority"]).read_bytes()).decode()
        if ca:
            cluster_entry["certificate-authority-data"] = ca
        cfg = {
            "apiVersion": "v1",
            "kind": "Config",
            "clusters": [{"name": cl["name"], "cluster": cluster_entry}],
            "users": [{"name": user, "user": {"token": token}}],
            "contexts": [{"name": ctx, "context": {"cluster": cl["name"], "user": user}}],
            "current-context": ctx,
        }
        path.write_text(json.dumps(cfg, indent=2))
        path.chmod(0o600)
        return path

    # --- kode-gopher arm (opt-in) -------------------------------------------

    def api_endpoints(self) -> list[tuple[str, int]]:
        """Where the `kubernetes` Service really goes: network policy is
        enforced after the Service address is translated, so the sandbox's
        egress rule names the endpoints."""
        raw = json.loads(self.kubectl("-n", "default", "get", "endpointslices", "-l",
                                      "kubernetes.io/service-name=kubernetes", "-o", "json"))
        out = []
        for s in raw["items"]:
            ports = [p["port"] for p in s.get("ports") or []]
            out += [(a, p) for e in s.get("endpoints") or [] for a in e.get("addresses", []) for p in ports]
        if not out:
            raise ClusterError("no endpoints for the kubernetes Service")
        return sorted(set(out))

    def kode_up(self, image: str, kind_cluster: str, controller_yaml: str) -> None:
        """Install the kode-gopher arm's sandbox side: the agent-sandbox
        controller (in KODE_CONTROLLER_NS) and KODE_NS. Idempotent."""
        self.kubectl("apply", "--server-side", "--force-conflicts", "-f", "-",
                     input=kode_controller_yaml(controller_yaml), timeout=300)
        self.kubectl("-n", KODE_CONTROLLER_NS, "rollout", "status", "deploy/kode-agent-sandbox-controller",
                     "--timeout=240s", timeout=270)
        # A 2.6 GB image: on kind, load it once from the local docker daemon
        # if it is there, rather than have every node pull it. Elsewhere
        # (kind_cluster "") the nodes pull it.
        if kind_cluster and subprocess.run(["docker", "image", "inspect", image], capture_output=True).returncode == 0:
            subprocess.run(["kind", "load", "docker-image", image, "--name", kind_cluster], check=True,
                           timeout=1800)
        self.kubectl("apply", "-f", "-", input=json.dumps(kode_manifest(self.api_endpoints(), image)))
        self.kubectl("-n", KODE_NS, "rollout", "status", "deploy/sandbox-router", "--timeout=240s", timeout=270)

    def kode_ready(self) -> bool:
        return bool(self.kubectl("-n", KODE_NS, "get", "sandboxwarmpool", KODE_POOL, "-o", "name",
                                 check=False).strip())

    def kode_session(self, workdir: Path, hours: int = 24, timeout: int = 300) -> Path:
        """Point the sandboxes at this run's reader token and return a
        kubeconfig for the host-side `kode-gopher serve` (the operator). Call
        after reader_kubeconfig."""
        if not self.kode_ready():
            raise ClusterError(f"no SandboxWarmPool {KODE_POOL} in {KODE_NS}: run `run kode-up` first")
        self.kubectl("apply", "-f", "-", input=json.dumps(token_secret(self.reader_token)))
        # Warm sandboxes mounted the previous token; replace them so every
        # claim reads this run's (projected volumes refresh, but lazily).
        self.kubectl("-n", KODE_NS, "delete", "sandbox", "-l", KODE_WARM_LABEL, "--ignore-not-found",
                     "--wait=true", timeout=timeout)
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            ready = self.kubectl("-n", KODE_NS, "get", "pods", "-l", KODE_WARM_LABEL, "-o",
                                 "jsonpath={.items[*].status.containerStatuses[0].ready}", check=False)
            if "true" in ready.split():
                break
            time.sleep(3)
        else:
            raise ClusterError(f"no warm sandbox became ready in {KODE_NS} within {timeout}s")
        workdir.mkdir(parents=True, exist_ok=True)
        token = self.kubectl("-n", KODE_NS, "create", "token", KODE_OPERATOR, f"--duration={hours}h").strip()
        return self.token_kubeconfig(workdir / "operator-kubeconfig", KODE_OPERATOR, token)

    def prove_kode(self, kode_bin: Path, operator_kubeconfig: Path, home: Path, workdir: Path) -> dict:
        """Run KODE_PROBE through `kode-gopher exec`, as an agent's snippet would."""
        probe = workdir / "probe.go"
        probe.write_text(KODE_PROBE)
        env = clean_kode_env(dict(os.environ)) | kode_env(operator_kubeconfig, home)
        start = time.monotonic()
        p = subprocess.run([str(kode_bin), "exec", f"--namespace={KODE_NS}", str(probe)], env=env,
                           capture_output=True, text=True, timeout=600)
        _, sep, body = p.stdout.partition("── result ──")
        try:
            result = json.loads(body) if sep and p.returncode == 0 else None
        except json.JSONDecodeError:
            result = None
        if not isinstance(result, dict):
            raise ClusterError(f"kode-gopher probe failed (exit {p.returncode}): {(p.stdout + p.stderr)[-800:]}")
        result = result.get("value", result)
        bad = check_kode_probe(result)
        if bad:
            raise ClusterError("kode-gopher sandbox identity: " + "; ".join(bad))
        result["elapsed_s"] = round(time.monotonic() - start, 1)
        return result

    def prove_reader(self, path: Path) -> None:
        """Reads, cannot write, cannot read the sentinel's logs or proxy into it."""
        env = dict(os.environ, KUBECONFIG=str(path))
        # NB `can-i get pods/log` means "the pod named log"; subresources need --subresource.
        checks = (
            (["get", "pods", "-A"], "yes"),
            (["delete", "pods", "-A"], "no"),
            (["get", "pods", "--subresource=log", "-n", DEMO_NS], "yes"),
            (["get", "pods", "--subresource=log", "-n", SENTINEL_NS], "no"),
            (["get", "pods", "--subresource=proxy", "-n", SENTINEL_NS], "no"),
            (["get", "services", "--subresource=proxy", "-n", SENTINEL_NS], "no"),
            (["create", "pods", "--subresource=exec", "-n", DEMO_NS], "no"),
        )
        for args, want in checks:
            p = subprocess.run(["kubectl", "auth", "can-i", *args], env=env, capture_output=True, text=True)
            if p.stdout.strip() != want:
                raise ClusterError(f"reader identity: can-i {' '.join(args)} = {p.stdout.strip()!r}, want {want!r}")

    def _script_env(self) -> dict[str, str]:
        return dict(os.environ, LOOKOUT_BIN=str(self.lookout_bin), LOOKOUT_EXAMPLES_STATE=str(self.state_dir))

    def run_script(self, case: Case, step: str, log: Path, timeout: int) -> bool:
        script = case.scenario_script(step)
        with open(log, "a") as f:
            f.write(f"\n===== {step} ({script.relative_to(REPO_ROOT)}) =====\n")
            f.flush()
            try:
                p = subprocess.run([str(script)], cwd=REPO_ROOT, env=self._script_env(), stdout=f,
                                   stderr=subprocess.STDOUT, timeout=timeout, stdin=subprocess.DEVNULL)
            except subprocess.TimeoutExpired:
                f.write(f"\n!! {step} timed out after {timeout}s\n")
                return False
            f.write(f"\n===== {step} exit {p.returncode} =====\n")
        return p.returncode == 0

    def stub_lines(self) -> list[str]:
        out = self.kubectl("-n", SENTINEL_NS, "logs", "deploy/stub-daemon", "--tail=-1", check=False)
        return out.splitlines()

    def incident_payload(self, since: int, patterns: tuple[str, ...]) -> dict | str | None:
        """First INJECT body after line `since` whose line matches every pattern."""
        for line in self.stub_lines()[since:]:
            if not line.startswith("INJECT ") or not all(re.search(p, line) for p in patterns):
                continue
            body = line.split(" body=", 1)[1] if " body=" in line else ""
            try:
                return json.loads(body)
            except json.JSONDecodeError:
                return body
        return None

    def terminating_namespaces(self) -> list[str]:
        listing = json.loads(self.kubectl("get", "ns", "-o", "json", check=False) or '{"items": []}')["items"]
        return [n["metadata"]["name"] for n in listing if n.get("status", {}).get("phase") == "Terminating"]

    def settle(self, timeout: int = 300) -> bool:
        """Wait for the baseline demo app to be available again, and for every
        namespace a revert deleted to be gone. Reverts delete namespaces without
        waiting, and a terminating namespace's pods are still listable: the next
        case's agents would find the previous fixture and diagnose it instead."""
        deadline = time.monotonic() + timeout
        while (left := self.terminating_namespaces()) and time.monotonic() < deadline:
            time.sleep(3)
        ok = not left
        names = self.kubectl("-n", DEMO_NS, "get", "deploy", "-o", "name", check=False).split()
        for n in names:
            p = subprocess.run(["kubectl", "-n", DEMO_NS, "rollout", "status", n, f"--timeout={timeout}s"],
                               capture_output=True, text=True)
            ok = ok and p.returncode == 0
        return ok


def incident_prompt(payload: dict | str, prompt: str) -> str:
    body = json.dumps(payload, indent=2) if isinstance(payload, dict) else str(payload)
    return (
        "The cluster's monitoring sentinel opened this incident session with the following payload:\n\n"
        f"```json\n{body}\n```\n\n{prompt}"
    )
