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


def parse_arm_spec(spec: str, default_harness: str) -> tuple[str, str, str, str]:
    """`[harness:]arm[@model]` -> (label, harness, arm, model). The label is the
    spec as written; model is "" when the spec doesn't pin one (use --model)."""
    rest, _, model = spec.partition("@")
    harness, sep, arm = rest.partition(":")
    if not sep:
        harness, arm = default_harness, rest
    return spec, harness, arm, model

BASE_SYSTEM = """\
You are an SRE investigating a Kubernetes cluster. Your kubeconfig's current \
context is the cluster in question, and your access is read-only: investigate \
and report, do not try to change anything. End with a concise final answer to \
the question: what is wrong (or that nothing is), the evidence for it, and what \
you would do about it."""


def system_prompt(arm: Arm) -> str:
    """The arm-specific half of the system prompt: what tools exist, nothing
    about how to use them (that is what skills are for)."""
    progs = [p for p, on in (("kubectl", arm.kubectl), ("lookout", arm.lookout_cli)) if on]
    lines = [BASE_SYSTEM, ""]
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
    if not progs and not arm.lookout_mcp:
        raise ValueError(f"arm {arm.name} has no tools")
    return "\n".join(lines)
