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


def system_prompt(arm: Arm) -> str:
    """The arm-specific half of the system prompt: what tools exist, nothing
    about how to use them (that is what skills are for)."""
    progs = [p for p, on in (("kubectl", arm.kubectl), ("lookout", arm.lookout_cli)) if on]
    access = KODE_ACCESS if arm.kode_gopher else KUBECONFIG_ACCESS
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
    if not progs and not arm.lookout_mcp and not arm.kode_gopher:
        raise ValueError(f"arm {arm.name} has no tools")
    return "\n".join(lines)
