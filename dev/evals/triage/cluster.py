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

from cases import REPO_ROOT, Case

SENTINEL_NS = "agent-triage"
DEMO_NS = "lookout-demo"
READER_NS = "triage-eval"
READER = "triage-eval-reader"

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
HIDDEN_NAMESPACES = (SENTINEL_NS, READER_NS)
LOGS_ROLE = "triage-eval-logs"
# Kubelet reads lookout makes (Summary API for saturation); no pod/service proxy.
NODE_SUBRESOURCES = ["nodes/proxy", "nodes/stats", "nodes/metrics"]


def _binding(kind: str, name: str, role: str, namespace: str | None = None) -> dict:
    meta = {"name": name} | ({"namespace": namespace} if namespace else {})
    return {
        "apiVersion": "rbac.authorization.k8s.io/v1", "kind": kind, "metadata": meta,
        "roleRef": {"apiGroup": "rbac.authorization.k8s.io", "kind": "ClusterRole", "name": role},
        "subjects": [{"kind": "ServiceAccount", "name": READER, "namespace": READER_NS}],
    }


def reader_manifest(resource_names: list[str], namespaces: list[str]) -> dict:
    """RBAC objects for the reader. resource_names: `kubectl api-resources -o name`
    output (`pods`, `deployments.apps`, …)."""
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
        {"apiVersion": "rbac.authorization.k8s.io/v1", "kind": "ClusterRole", "metadata": {"name": READER},
         "rules": rules},
        _binding("ClusterRoleBinding", READER, READER),
        {"apiVersion": "rbac.authorization.k8s.io/v1", "kind": "ClusterRole", "metadata": {"name": LOGS_ROLE},
         "rules": [{"apiGroups": [""], "resources": ["pods/log"], "verbs": ["get"]}]},
    ]
    items += [_binding("RoleBinding", LOGS_ROLE, LOGS_ROLE, ns) for ns in namespaces if ns not in HIDDEN_NAMESPACES]
    return {"apiVersion": "v1", "kind": "List", "items": items}


class ClusterError(RuntimeError):
    pass


def expected_context() -> str:
    cluster = os.environ.get("LOOKOUT_EXAMPLES_CLUSTER", "lookout-examples")
    return os.environ.get("LOOKOUT_EXAMPLES_CONTEXT", f"kind-{cluster}")


class Cluster:
    def __init__(self, lookout_bin: Path, state_dir: Path):
        self.lookout_bin = lookout_bin
        self.state_dir = state_dir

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
        self.kubectl("apply", "-f", "-", input=json.dumps(reader_manifest(names, namespaces)))

    def reader_kubeconfig(self, path: Path, hours: int = 24) -> Path:
        """Create the read-only identity and write a kubeconfig for it."""
        self.refresh_reader()
        token = self.kubectl("-n", READER_NS, "create", "token", READER, f"--duration={hours}h").strip()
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
            "users": [{"name": READER, "user": {"token": token}}],
            "contexts": [{"name": ctx, "context": {"cluster": cl["name"], "user": READER}}],
            "current-context": ctx,
        }
        path.write_text(json.dumps(cfg, indent=2))
        path.chmod(0o600)
        self.prove_reader(path)
        return path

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
