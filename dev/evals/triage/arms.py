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

"""Arms: which tool surfaces an agent gets. Harness-neutral — each harness
adapter translates an Arm into its own flags and config."""

from __future__ import annotations

import json
import re
import sys
from dataclasses import dataclass
from pathlib import Path


@dataclass(frozen=True)
class Arm:
    name: str
    description: str
    kubectl: bool = True  # shell tool restricted to `kubectl ...`
    lookout_cli: bool = False  # shell tool may also run `lookout ...`
    lookout_mcp: bool = False  # `lookout mcp` registered as a stdio MCP server
    skills: bool = False  # skills/ installed where the harness discovers them
    mcp_profile: str = ""  # `lookout mcp --profile=<p>`; "" = every tool
    # A stdio proxy (script in proxies/) wrapped around `lookout mcp`, to
    # measure a candidate change to lookout's tool surface before making it.
    mcp_proxy: str = ""
    # kode-gopher's MCP server (`kode-gopher serve`): the model writes Go
    # against client-go, run in a sandbox pod that reads the cluster as the
    # eval's reader identity (cluster.kode_manifest).
    kode_gopher: bool = False
    # The hosted GKE MCP server (gke_server_entry), reached over HTTP with
    # Google credentials that impersonate GKE_GSA. core-agent harness only.
    gke_mcp: bool = False

    @property
    def shell(self) -> bool:
        return self.kubectl or self.lookout_cli


ARMS: dict[str, Arm] = {
    a.name: a
    for a in (
        Arm("kubectl", "kubectl only — the baseline"),
        Arm("cli", "kubectl + lookout CLI", lookout_cli=True),
        Arm("mcp", "kubectl + every lookout MCP tool", lookout_mcp=True),
        Arm("mcp-triage", "kubectl + the lookout MCP triage profile", lookout_mcp=True, mcp_profile="triage"),
        Arm("cli-skills", "kubectl + lookout CLI + skills/", lookout_cli=True, skills=True),
        Arm("mcp-only", "every lookout MCP tool, no shell", kubectl=False, lookout_mcp=True),
        Arm("mcp-only-triage", "the lookout MCP triage profile, no shell — the shell-less agent shape",
            kubectl=False, lookout_mcp=True, mcp_profile="triage"),
        Arm("mcp-only-triage-lean", "mcp-only-triage with the output-field glossary moved out of tool "
            "descriptions into an on-demand k8s_explain_fields tool (proxy)",
            kubectl=False, lookout_mcp=True, mcp_profile="triage", mcp_proxy="lean_descriptions.py"),
        Arm("kode-gopher", "kode-gopher's MCP tools only (Go + client-go in a sandbox pod), no shell, "
            "no lookout — code mode", kubectl=False, kode_gopher=True),
        Arm("gke-mcp", "the hosted GKE MCP server's read-only tools only (core-agent harness), no shell, "
            "no lookout", kubectl=False, gke_mcp=True),
    )
}

PROXIES_DIR = Path(__file__).resolve().parent / "proxies"

# kubectl is the baseline; mcp-only-triage is the shell-less production shape
# (an agent with lookout tools and nothing else); cli and mcp-triage measure
# what lookout adds when the agent keeps kubectl.
DEFAULT_ARMS = ["kubectl", "cli", "mcp-triage", "mcp-only-triage"]


def mcp_args(arm: Arm) -> list[str]:
    return ["mcp"] + ([f"--profile={arm.mcp_profile}"] if arm.mcp_profile else [])


def mcp_command(arm: Arm, lookout_bin: Path) -> tuple[str, list[str]]:
    """The stdio MCP server an arm registers: `lookout mcp …`, or a proxy around it."""
    if arm.mcp_proxy:
        return sys.executable, [str(PROXIES_DIR / arm.mcp_proxy), str(lookout_bin), *mcp_args(arm)]
    return str(lookout_bin), mcp_args(arm)


# The MCP server name the kode-gopher arm registers: Claude Code sees
# mcp__kodegopher__<tool>, core-agent kodegopher_<tool>.
KODE_SERVER = "kodegopher"
# Host env a kode-gopher server must not inherit: by default it forwards
# local Google credentials (ADC under $HOME, the project) into the sandbox,
# which no other arm has.
_KODE_DROP_ENV = ("GOOGLE_APPLICATION_CREDENTIALS", "GOOGLE_CLOUD_PROJECT", "GOOGLE_CLOUD_QUOTA_PROJECT",
                  "CLOUDSDK_CONFIG", "KUBECONFIG")


def kode_command(kode_bin: Path, namespace: str) -> tuple[str, list[str]]:
    """`kode-gopher serve` over stdio, claiming sandboxes in the eval's namespace."""
    return str(kode_bin), ["serve", f"--namespace={namespace}", "--claim-lease=10m"]


def kode_env(operator_kubeconfig: Path, home: Path) -> dict[str, str]:
    """Env for the host-side kode-gopher process: the operator kubeconfig
    (claims sandboxes; the model never sees it) and an empty HOME, so there
    is no ADC to forward. Empty values override anything inherited."""
    return {"KUBECONFIG": str(operator_kubeconfig), "HOME": str(home),
            **{k: "" for k in _KODE_DROP_ENV if k != "KUBECONFIG"}}


def clean_kode_env(base: dict[str, str]) -> dict[str, str]:
    return {k: v for k, v in base.items() if k not in _KODE_DROP_ENV}


# The hosted GKE MCP server, registered as core-agent's examples/gke-deploy
# ships it (.agents/mcp.json there, copied verbatim, tool_notes included):
# that is the production configuration, so it is the fair one. core-agent
# prefixes its tools gke_<tool>.
GKE_SERVER = "gke"
GKE_MCP_URL = "https://container.googleapis.com/mcp/read-only"
GKE_MCP_SCOPES = ("https://www.googleapis.com/auth/container.read-only",)
GKE_TOOL_NOTES = {
    "get_k8s_resource": "outputFormat selects FIDELITY, not rendering. TABLE, WIDE, NAME and CUSTOM_COLUMNS return "
    "columns only — names, counts, ages, status — and carry NOTHING under spec: no resource limits, no probes, no "
    "image tags, no annotations. Only YAML and JSON return the whole object. Pick the format from the question "
    "before you call: \"which objects exist\" is a table read, \"how is this configured\" is a YAML one. A table "
    "read aimed at a field returns nothing you asked for, so it is not a cheaper opening move — it is a call you "
    "have to make twice. Going back to an object you already listed because you now need a field off its spec is a "
    "different read, not a repeated one.",
}
# The Google service account the gke-mcp arm's core-agent authenticates as.
# IAM grants it roles/mcp.toolUser and roles/container.clusterViewer only;
# what it reads in the cluster comes from the reader's RBAC
# (cluster.reader_manifest adds it as a subject), never from IAM.
GKE_GSA = "triage-eval-gke-reader"
# Host env the gke-mcp arm's core-agent must not inherit: it authenticates
# from the impersonation ADC file alone, never from the operator's gcloud.
_GKE_DROP_ENV = ("GOOGLE_CLOUD_PROJECT", "GOOGLE_CLOUD_QUOTA_PROJECT", "CLOUDSDK_CONFIG")


def gke_server_entry() -> dict:
    """core-agent's mcp.json entry for the hosted GKE MCP server."""
    return {"transport": "http", "url": GKE_MCP_URL, "read_only": True,
            "auth": {"google_oauth": {"scopes": list(GKE_MCP_SCOPES)}},
            "tool_notes": dict(GKE_TOOL_NOTES)}


@dataclass(frozen=True)
class GkeTarget:
    """The cluster the gke-mcp arm's tools address: they take cluster
    coordinates (`parent`), not a kubeconfig."""
    project: str
    location: str
    cluster: str

    @property
    def parent(self) -> str:
        return f"projects/{self.project}/locations/{self.location}/clusters/{self.cluster}"

    @property
    def service_account(self) -> str:
        return f"{GKE_GSA}@{self.project}.iam.gserviceaccount.com"

    @property
    def kube_context(self) -> str:
        """The context name `gcloud container clusters get-credentials` writes."""
        return f"gke_{self.project}_{self.location}_{self.cluster}"

    def to_json(self) -> dict:
        return {"project": self.project, "location": self.location, "cluster": self.cluster,
                "service_account": self.service_account}


def impersonation_adc(source: dict, service_account: str) -> dict:
    """An ADC file of type impersonated_service_account: the operator's ADC
    (source) mints tokens for service_account through IAM Credentials, so a
    process holding only this file acts as service_account. The operator
    needs roles/iam.serviceAccountTokenCreator on it."""
    return {
        "type": "impersonated_service_account",
        "service_account_impersonation_url": "https://iamcredentials.googleapis.com/v1/projects/-/serviceAccounts/"
                                             f"{service_account}:generateAccessToken",
        "source_credentials": source,
        "delegates": [],
    }


def gke_env(base: dict[str, str], adc: Path) -> dict[str, str]:
    """Env for the gke-mcp arm's core-agent: Google credentials from adc only
    (its HOME is already empty), the operator's gcloud config and project
    blanked. GOOGLE_CLOUD_PROJECT also names the Vertex project when nothing
    more specific does, so it moves to ANTHROPIC_VERTEX_PROJECT_ID first."""
    env = dict(base)
    if env.get("GOOGLE_CLOUD_PROJECT") and not env.get("ANTHROPIC_VERTEX_PROJECT_ID"):
        env["ANTHROPIC_VERTEX_PROJECT_ID"] = env["GOOGLE_CLOUD_PROJECT"]
    env.update({k: "" for k in _GKE_DROP_ENV})
    env["GOOGLE_APPLICATION_CREDENTIALS"] = str(adc)
    return env


_GKE_PATH = re.compile(r"projects/([^/\s\"']+)(?:/locations/([^/\s\"']+)(?:/clusters/([^/\s\"']+))?)?")


def gke_call_text(inp: dict) -> str:
    """A gke tool call's arguments without the cluster coordinates, which
    name the eval's own project and cluster (a cluster called
    `triage-eval-gke`, say), not anything in it."""
    return _GKE_PATH.sub("", json.dumps(inp))


def gke_foreign_targets(inp: dict, target: GkeTarget) -> list[str]:
    """Resource paths in a gke tool call's arguments that name another project
    or another cluster than target. A project-level path (list_clusters'
    `projects/p/locations/-`) names no cluster, so only its project counts."""
    bad = []
    for m in _GKE_PATH.finditer(json.dumps(inp)):
        project, location, cluster = m.groups()
        if project != target.project or (cluster and (location, cluster) != (target.location, target.cluster)):
            bad.append(m.group(0))
    return bad


def parse_arm_spec(spec: str, default_harness: str) -> tuple[str, str, str, str]:
    """`[harness:]arm[@model]` -> (label, harness, arm, model). The label is the
    spec as written; model is "" when the spec doesn't pin one (use --model)."""
    rest, _, model = spec.partition("@")
    harness, sep, arm = rest.partition(":")
    if not sep:
        harness, arm = default_harness, rest
    return spec, harness, arm, model

BASE_SYSTEM = """\
You are an SRE investigating a Kubernetes cluster. {access}, and your access is \
read-only: investigate and report, do not try to change anything. End with a \
concise final answer to the question: what is wrong (or that nothing is), the \
evidence for it, and what you would do about it."""
KUBECONFIG_ACCESS = "Your kubeconfig's current context is the cluster in question"
# kode-gopher's shipped template gives sandboxes no in-cluster access (its
# skill says so); this arm's template mounts the reader's token, so the model
# must be told how to reach the cluster, as the other arms are told their
# kubeconfig points at it.
KODE_ACCESS = ("The cluster in question is the one kode-gopher's sandbox runs in: in a Go program there, "
               "`rest.InClusterConfig()` (k8s.io/client-go/rest) authenticates as you. There are no Google "
               "Cloud credentials")
# The gke tools take cluster coordinates where the other arms get a
# kubeconfig, so the model must be told which cluster is in question.
GKE_ACCESS = ("The cluster in question is the GKE cluster {t.cluster} in project {t.project}, location "
              "{t.location}; the gke MCP tools are your only way to reach it")


def system_prompt(arm: Arm, gke: GkeTarget | None = None) -> str:
    """The arm-specific half of the system prompt: what tools exist, nothing
    about how to use them (that is what skills are for). gke: the cluster the
    gke-mcp arm reaches."""
    progs = [p for p, on in (("kubectl", arm.kubectl), ("lookout", arm.lookout_cli)) if on]
    access = KODE_ACCESS if arm.kode_gopher else KUBECONFIG_ACCESS
    if arm.gke_mcp:
        if gke is None:
            raise ValueError(f"arm {arm.name} needs the GKE cluster's coordinates")
        access = GKE_ACCESS.format(t=gke)
    lines = [BASE_SYSTEM.format(access=access), ""]
    if progs:
        names = " and ".join(f"`{p}`" for p in progs)
        lines.append(
            f"Through the shell tool you can run {names}. Other programs, file access and redirects "
            "are denied (simple text filters on a pipe may or may not be allowed)."
        )
    if arm.lookout_cli:
        lines.append("`lookout` is a read-only cluster diagnostics CLI; `lookout --help` lists its commands.")
    if arm.lookout_mcp:
        lines.append("The lookout MCP tools are read-only cluster diagnostics.")
    if arm.kode_gopher:
        lines.append("The kode-gopher MCP tools build and run Go programs you write, in a sandbox pod; they are "
                     "your only way to reach the cluster.")
    if arm.gke_mcp:
        lines.append("The gke MCP tools are Google's hosted, read-only GKE MCP server.")
    if not progs and not arm.lookout_mcp and not arm.kode_gopher and not arm.gke_mcp:
        raise ValueError(f"arm {arm.name} has no tools")
    return "\n".join(lines)
