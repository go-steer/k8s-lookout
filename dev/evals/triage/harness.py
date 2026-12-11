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

"""Harness adapters: drive one headless agent run and normalize what it did.

An adapter takes a RunSpec (prompt, arm, model, environment) and returns a
RunResult (final answer, tool calls, usage, cost). Everything above this
module — cases, cluster fixtures, grading, reporting — is harness-neutral.
"""

from __future__ import annotations

import json
import os
import shutil
import subprocess
import time
from dataclasses import asdict, dataclass, field
from pathlib import Path

from arms import (GKE_SERVER, KODE_SERVER, Arm, GkeTarget, gke_env, gke_server_entry, kode_command, kode_env,
                  mcp_command)

# Environment variables of an enclosing Claude Code session. A nested
# headless run must not inherit them (session ids, messaging sockets, effort
# overrides); provider selection (CLAUDE_CODE_USE_VERTEX etc.) is kept.
_KEEP_CLAUDE_ENV = ("CLAUDE_CODE_USE_", "CLAUDE_CODE_SKIP_")


@dataclass
class KodeEnv:
    """What the kode-gopher arm's MCP server needs (run: kode_setup)."""
    binary: Path
    kubeconfig: Path  # the operator: claims sandboxes; the model never sees it
    namespace: str
    home: Path  # empty: no local Google credentials to forward


@dataclass
class GkeEnv:
    """What the gke-mcp arm's core-agent needs (run: gke_setup)."""
    target: GkeTarget
    adc: Path  # external_account ADC file (gkemcp.write_wif_adc), per agent run; 0600, beside the workdir


@dataclass
class RunSpec:
    prompt: str
    system: str
    arm: Arm
    model: str
    workdir: Path  # empty per-run directory; the agent's cwd
    kubeconfig: Path  # the read-only identity
    lookout_bin: Path
    skills_dir: Path
    timeout_s: int
    budget_usd: float
    kode: KodeEnv | None = None  # set for kode-gopher arms
    gke: GkeEnv | None = None  # set for gke-mcp arms


def mcp_servers(spec: RunSpec) -> dict[str, dict]:
    """The MCP servers an arm registers: name -> {command, args, env} for a
    stdio server, or a core-agent http entry ({"transport": "http", …})."""
    servers = {}
    if spec.arm.lookout_mcp:
        cmd, args = mcp_command(spec.arm, spec.lookout_bin)
        servers["lookout"] = {"command": cmd, "args": args, "env": {"KUBECONFIG": str(spec.kubeconfig)}}
    if spec.arm.kode_gopher:
        if spec.kode is None:
            raise RuntimeError(f"arm {spec.arm.name} needs a kode-gopher environment (run kode-up / --kode-gopher-bin)")
        cmd, args = kode_command(spec.kode.binary, spec.kode.namespace)
        servers[KODE_SERVER] = {"command": cmd, "args": args, "env": kode_env(spec.kode.kubeconfig, spec.kode.home)}
    if spec.arm.gke_mcp:
        if spec.gke is None:
            raise RuntimeError(f"arm {spec.arm.name} needs a GKE environment (--gke-project/--gke-location/--gke-cluster)")
        servers[GKE_SERVER] = gke_server_entry()
    return servers


@dataclass
class ToolCall:
    name: str
    input: dict
    kind: str  # kubectl | lookout-cli | lookout-mcp | kode-exec | kode-other | gke-mcp | skill | other
    ok: bool | None = None  # None: no result seen (run cut off)
    denied: bool = False
    output_chars: int = 0


@dataclass
class RunResult:
    answer: str = ""
    status: str = "ok"  # ok | error | timeout
    error: str = ""
    model: str = ""
    harness: str = ""
    harness_version: str = ""
    turns: int = 0
    duration_s: float = 0.0
    cost_usd: float = 0.0
    input_tokens: int = 0
    output_tokens: int = 0
    cache_read_tokens: int = 0
    cache_write_tokens: int = 0
    tool_calls: list[ToolCall] = field(default_factory=list)

    def to_json(self) -> dict:
        return asdict(self)

    @classmethod
    def from_json(cls, d: dict) -> "RunResult":
        d = dict(d)
        d["tool_calls"] = [ToolCall(**t) for t in d.get("tool_calls", [])]
        return cls(**d)


def classify_kode(tool: str) -> str:
    """execute_go_code runs cluster reads; lookup_package_docs and
    gcp_auth_status only read godoc or report credentials."""
    return "kode-exec" if tool == "execute_go_code" else "kode-other"


def classify(name: str, inp: dict) -> str:
    if name.startswith("mcp__lookout__"):
        return "lookout-mcp"
    if name.startswith(f"mcp__{KODE_SERVER}__"):
        return classify_kode(name.removeprefix(f"mcp__{KODE_SERVER}__"))
    if name == "Skill":
        return "skill"
    if name == "Bash":
        first = str(inp.get("command", "")).strip().split(maxsplit=1)
        prog = os.path.basename(first[0]) if first else ""
        if prog == "kubectl":
            return "kubectl"
        if prog == "lookout":
            return "lookout-cli"
    return "other"


def clean_env(base: dict[str, str]) -> dict[str, str]:
    return {
        k: v
        for k, v in base.items()
        if not (k.startswith("CLAUDE") and not k.startswith(_KEEP_CLAUDE_ENV))
    }


def agent_path(workdir: Path, arm: Arm, lookout_bin: Path, base_path: str) -> str:
    """PATH for the agent: a private bin dir holding kubectl (and lookout when
    the arm has the CLI), then the inherited PATH minus any directory that
    carries some other lookout binary — the kubectl arm must not find one."""
    bindir = workdir / "bin"
    bindir.mkdir(exist_ok=True)
    kubectl = shutil.which("kubectl")
    if not kubectl:
        raise RuntimeError("kubectl not found on PATH")
    (bindir / "kubectl").symlink_to(kubectl)
    if arm.lookout_cli:
        (bindir / "lookout").symlink_to(lookout_bin)
    rest = [d for d in base_path.split(os.pathsep) if d and not (Path(d) / "lookout").exists()]
    return os.pathsep.join([str(bindir)] + rest)


def install_skills(dest: Path, skills_dir: Path) -> None:
    """Copy every skill (and the shared playbooks/ they link into) side by side."""
    dest.mkdir(parents=True, exist_ok=True)
    for d in sorted(skills_dir.iterdir()):
        if d.is_dir():
            shutil.copytree(d, dest / d.name)


class Harness:
    name = "base"

    def version(self) -> str:
        return ""

    def run(self, spec: RunSpec, transcript: Path) -> RunResult:
        raise NotImplementedError


class ClaudeCodeHarness(Harness):
    """`claude -p` in an empty cwd with an empty CLAUDE_CONFIG_DIR: no user
    settings, memory, hooks, plugins or CLAUDE.md. Permission mode dontAsk
    denies every tool use the allowlist does not name."""

    name = "claude-code"

    def __init__(self, binary: str | None = None):
        self.binary = binary or shutil.which("claude") or "claude"
        self._version = None

    def version(self) -> str:
        if self._version is None:
            try:
                self._version = subprocess.run([self.binary, "--version"], capture_output=True, text=True,
                                               timeout=30).stdout.strip()
            except (OSError, subprocess.SubprocessError):
                self._version = ""
        return self._version

    def command(self, spec: RunSpec, mcp_config: Path | None) -> list[str]:
        arm = spec.arm
        tools, allowed = [], []
        if arm.shell:
            tools.append("Bash")
            # Models separate batched reads with `echo`; denying it rejects
            # the whole compound call, and a weak model then gives up.
            allowed.append("Bash(echo:*)")
        if arm.kubectl:
            allowed.append("Bash(kubectl:*)")
        if arm.lookout_cli:
            allowed.append("Bash(lookout:*)")
        if arm.lookout_mcp:
            allowed.append("mcp__lookout")
        if arm.kode_gopher:
            allowed.append(f"mcp__{KODE_SERVER}")
        if arm.skills:
            tools.append("Skill")
            allowed.append("Skill")
        cmd = [
            self.binary, "-p", spec.prompt,
            "--model", spec.model,
            "--append-system-prompt", spec.system,
            "--tools", ",".join(tools),
            "--allowedTools", *allowed,
            "--permission-mode", "dontAsk",
            "--setting-sources", "project",
            "--strict-mcp-config",
            "--no-session-persistence",
            "--max-budget-usd", f"{spec.budget_usd:.2f}",
            "--output-format", "stream-json", "--verbose",
        ]
        if mcp_config:
            cmd += ["--mcp-config", str(mcp_config)]
        return cmd

    def run(self, spec: RunSpec, transcript: Path) -> RunResult:
        if spec.arm.gke_mcp:
            # Claude Code has no Google OAuth for HTTP MCP servers.
            raise RuntimeError(f"arm {spec.arm.name} runs on the core-agent harness only")
        wd = spec.workdir
        cfg = wd.parent / (wd.name + ".claude-config")
        cfg.mkdir(parents=True, exist_ok=True)
        env = clean_env(dict(os.environ))
        env["CLAUDE_CONFIG_DIR"] = str(cfg)
        env["KUBECONFIG"] = str(spec.kubeconfig)
        env["PATH"] = agent_path(wd, spec.arm, spec.lookout_bin, env.get("PATH", ""))
        mcp_config = None
        servers = mcp_servers(spec)
        if servers:
            mcp_config = wd.parent / (wd.name + ".mcp.json")
            mcp_config.write_text(json.dumps({"mcpServers": servers}))
        if spec.arm.skills:
            install_skills(wd / ".claude" / "skills", spec.skills_dir)

        cmd = self.command(spec, mcp_config)
        start = time.monotonic()
        status, error = "ok", ""
        with open(transcript, "w") as out:
            p = subprocess.Popen(cmd, cwd=wd, env=env, stdout=out, stderr=subprocess.PIPE, text=True,
                                 stdin=subprocess.DEVNULL)
            try:
                _, stderr = p.communicate(timeout=spec.timeout_s)
            except subprocess.TimeoutExpired:
                p.kill()
                _, stderr = p.communicate()
                status, error = "timeout", f"killed after {spec.timeout_s}s"
        res = parse_claude_stream(transcript.read_text().splitlines())
        res.harness, res.harness_version = self.name, self.version()
        res.duration_s = round(time.monotonic() - start, 1)
        if status != "ok":
            res.status, res.error = status, error
        elif p.returncode != 0 and res.status == "ok" and not res.answer:
            res.status, res.error = "error", f"exit {p.returncode}: {stderr.strip()[-500:]}"
        return res


def parse_claude_stream(lines: list[str]) -> RunResult:
    """Normalize a Claude Code `--output-format stream-json --verbose` transcript."""
    res = RunResult()
    calls: dict[str, ToolCall] = {}
    order: list[str] = []
    last_text = ""
    final = None
    for line in lines:
        line = line.strip()
        if not line:
            continue
        try:
            e = json.loads(line)
        except json.JSONDecodeError:
            continue
        t = e.get("type")
        if t == "system" and e.get("subtype") == "init":
            res.model = e.get("model", "")
        elif t == "assistant":
            for c in e.get("message", {}).get("content", []):
                if c.get("type") == "tool_use":
                    inp = c.get("input") or {}
                    calls[c["id"]] = ToolCall(c["name"], inp, classify(c["name"], inp))
                    order.append(c["id"])
                elif c.get("type") == "text" and c.get("text", "").strip():
                    last_text = c["text"]
        elif t == "user":
            content = e.get("message", {}).get("content", [])
            if isinstance(content, list):
                for c in content:
                    if isinstance(c, dict) and c.get("type") == "tool_result" and c.get("tool_use_id") in calls:
                        tc = calls[c["tool_use_id"]]
                        tc.ok = not c.get("is_error", False)
                        body = c.get("content")
                        tc.output_chars = len(body if isinstance(body, str) else json.dumps(body))
        elif t == "result":
            final = e
    if final is not None:
        res.answer = final.get("result") or ""
        res.turns = final.get("num_turns", 0)
        res.cost_usd = final.get("total_cost_usd", 0.0) or 0.0
        u = final.get("usage") or {}
        res.input_tokens = u.get("input_tokens", 0)
        res.output_tokens = u.get("output_tokens", 0)
        res.cache_read_tokens = u.get("cache_read_input_tokens", 0)
        res.cache_write_tokens = u.get("cache_creation_input_tokens", 0)
        for d in final.get("permission_denials") or []:
            if d.get("tool_use_id") in calls:
                calls[d["tool_use_id"]].denied = True
        if final.get("is_error") or final.get("subtype") != "success":
            res.status = "error"
            res.error = str(final.get("subtype") or "") + (": " + res.answer[:300] if res.answer else "")
    else:
        res.status, res.error = "error", "no result event"
        res.answer = last_text
    res.tool_calls = [calls[i] for i in order]
    return res


_CORE_AGENT_OTHER_TOOLS = [
    "read_file", "read_many_files", "view_file_outline", "write_file", "edit_file", "delete_file", "stat",
    "list_dir", "glob", "grep", "json_query", "fetch_url", "alert", "wait_and_verify", "todo", "record_plan",
    "sciontool_status",
]
_CORE_AGENT_DROP_ENV = ("ANTHROPIC_API_KEY", "GOOGLE_API_KEY", "GEMINI_API_KEY", "CORE_AGENT_AGENT_ENGINE")
_CORE_AGENT_DROP_PREFIX = ("CORE_AGENT_MEMORY_", "OTEL_")


class CoreAgentHarness(Harness):
    """`core-agent -p` with HOME pointed at an empty dir and a per-run agents
    dir (`-c`): no operator AGENTS.md, skills, mcp.json, memory or trust store.
    Permission mode `allow` rejects every tool call the allowlist does not
    name, without prompting. Everything that would make the comparison with
    other harnesses unfair is off: MCP response digesting, agentic file
    tools, background agents, the watchdog, session titles.

    Env: CORE_AGENT_BIN (default: core-agent on PATH), CORE_AGENT_PROVIDER
    (default: from the model, see provider_for; project/region from
    ANTHROPIC_VERTEX_PROJECT_ID and CLOUD_ML_REGION, which also default
    GOOGLE_CLOUD_PROJECT/GOOGLE_CLOUD_LOCATION for Gemini on vertex).
    """

    name = "core-agent"

    def __init__(self, binary: str | None = None, provider: str | None = None):
        self.binary = binary or os.environ.get("CORE_AGENT_BIN") or shutil.which("core-agent") or "core-agent"
        self.provider = provider or os.environ.get("CORE_AGENT_PROVIDER", "")
        self._version = None

    def provider_for(self, model: str) -> str:
        """The pinned provider, else Gemini models on vertex and everything
        else (Claude) on anthropic-vertex, so one run can mix the two."""
        if self.provider:
            return self.provider
        return "vertex" if model.startswith("gemini") else "anthropic-vertex"

    def version(self) -> str:
        if self._version is None:
            try:
                self._version = subprocess.run([self.binary, "--version"], capture_output=True, text=True,
                                               timeout=30).stdout.strip()
            except (OSError, subprocess.SubprocessError):
                self._version = ""
        return self._version

    def config(self, spec: RunSpec) -> dict:
        arm = spec.arm
        allow = ["bash:echo *"] if arm.shell else []  # see ClaudeCodeHarness.command
        if arm.kubectl:
            allow.append("bash:kubectl *")
        if arm.lookout_cli:
            allow.append("bash:lookout *")
        if arm.lookout_mcp:
            allow.append("mcp:lookout_*")
        if arm.kode_gopher:
            allow.append(f"mcp:{KODE_SERVER}_*")
        if arm.gke_mcp:
            allow.append(f"mcp:{GKE_SERVER}_*")
        if arm.skills:
            allow.append("skill:*")
        disable = list(_CORE_AGENT_OTHER_TOOLS) + ([] if arm.shell else ["bash"])
        return {
            "version": 1,
            "model": {"provider": self.provider_for(spec.model), "name": spec.model, "builtin_tools": {"web_search": False}},
            "permissions": {"mode": "allow", "use_builtin_allow": False, "allow": allow},
            "tools": {"disable": disable},
            "agent": {"session_title": False, "max_wallclock_seconds": spec.timeout_s},
        }

    def command(self, spec: RunSpec, config_path: Path) -> list[str]:
        return [
            self.binary, "-p", spec.prompt, "-c", str(config_path),
            "--provider", self.provider_for(spec.model), "--model", spec.model,
            "--append-system-prompt", spec.system,
            "--permission-mode", "allow",
            "--no-mcp-digest", "--agentic-tools=false", "--no-background-agents",
            "--checkpoint=off", "--watchdog=off", "--no-pricing-refresh",
            f"--max-session-cost-usd={spec.budget_usd:.2f}",
            "--output-format", "stream-json", "-q", "--color", "never",
        ]

    def run(self, spec: RunSpec, transcript: Path) -> RunResult:
        wd = spec.workdir
        root = wd.parent / (wd.name + ".core-agent")
        home, agents = root / "home", root / "agents"
        home.mkdir(parents=True)
        agents.mkdir(parents=True)
        (agents / "config.json").write_text(json.dumps(self.config(spec), indent=2))
        servers = mcp_servers(spec)
        if servers:
            (agents / "mcp.json").write_text(json.dumps(core_agent_mcp(servers), indent=2))
        if spec.arm.skills:
            install_skills(agents / "skills", spec.skills_dir)

        real_home = Path.home()
        env = {k: v for k, v in clean_env(dict(os.environ)).items()
               if k not in _CORE_AGENT_DROP_ENV and not k.startswith(_CORE_AGENT_DROP_PREFIX)}
        env["HOME"] = str(home)
        env["KUBECONFIG"] = str(spec.kubeconfig)
        env["PATH"] = agent_path(wd, spec.arm, spec.lookout_bin, env.get("PATH", ""))
        adc = real_home / ".config" / "gcloud" / "application_default_credentials.json"
        if "GOOGLE_APPLICATION_CREDENTIALS" not in env and adc.exists():
            env["GOOGLE_APPLICATION_CREDENTIALS"] = str(adc)
        env.setdefault("CLOUDSDK_CONFIG", str(real_home / ".config" / "gcloud"))
        if "ANTHROPIC_VERTEX_PROJECT_ID" in env:
            env.setdefault("GOOGLE_CLOUD_PROJECT", env["ANTHROPIC_VERTEX_PROJECT_ID"])
        # Gemini 4 models are served from the global endpoint only.
        env.setdefault("GOOGLE_CLOUD_LOCATION", env.get("CLOUD_ML_REGION", "global"))
        if spec.gke:  # mcp_servers refused a gke-mcp arm without one
            # One ADC per process: model calls on anthropic-vertex use it too.
            env = gke_env(env, spec.gke.adc)
            if self.provider_for(spec.model) == "vertex":
                # gke_env blanks GOOGLE_CLOUD_PROJECT, which is how vertex
                # finds its project; give it the model project back.
                env["GOOGLE_CLOUD_PROJECT"] = env.get("ANTHROPIC_VERTEX_PROJECT_ID", "")

        start = time.monotonic()
        status, error = "ok", ""
        with open(transcript, "w") as out:
            p = subprocess.Popen(self.command(spec, agents / "config.json"), cwd=wd, env=env, stdout=out,
                                 stderr=subprocess.PIPE, text=True, stdin=subprocess.DEVNULL)
            try:
                _, stderr = p.communicate(timeout=spec.timeout_s + 60)
            except subprocess.TimeoutExpired:
                p.kill()
                _, stderr = p.communicate()
                status, error = "timeout", f"killed after {spec.timeout_s + 60}s"
        res = parse_core_agent_stream(transcript.read_text().splitlines())
        res.harness, res.harness_version = self.name, self.version()
        res.duration_s = round(time.monotonic() - start, 1)
        if status != "ok":
            res.status, res.error = status, error
        elif p.returncode != 0 and (res.status == "ok" or res.error == "no result event"):
            res.status, res.error = "error", f"exit {p.returncode}: {stderr.strip()[-500:]}"
        return res


def core_agent_mcp(servers: dict[str, dict]) -> dict:
    """core-agent's .agents/mcp.json for mcp_servers' entries: stdio unless
    an entry names its own transport (gke-mcp: http), never digested."""
    return {"version": 1, "agentic_wrap": False, "servers": {
        name: {"transport": "stdio", **s, "agentic_never": True} for name, s in servers.items()}}


def classify_core_agent(name: str, args: dict) -> str:
    if name.startswith("lookout_"):
        return "lookout-mcp"
    if name.startswith(f"{KODE_SERVER}_"):
        return classify_kode(name.removeprefix(f"{KODE_SERVER}_"))
    if name.startswith(f"{GKE_SERVER}_"):
        return "gke-mcp"
    if name in ("list_skills", "load_skill", "load_skill_resource"):
        return "skill"
    if name == "bash":
        return classify("Bash", args)
    return "other"


def parse_core_agent_stream(lines: list[str]) -> RunResult:
    """Normalize a `core-agent -p --output-format stream-json` transcript.

    core-agent emits no tool-call ids, so results pair with calls FIFO per
    tool name. Its result `text` joins every text delta of the turn
    (narration between tool calls included); the final answer is the text
    after the last tool result.
    """
    res = RunResult()
    calls: list[ToolCall] = []
    pending: dict[str, list[int]] = {}
    tail: list[str] = []
    final = None
    for line in lines:
        try:
            e = json.loads(line)
        except json.JSONDecodeError:
            continue
        t = e.get("type")
        if t == "text_delta":
            tail.append(e.get("text", ""))
        elif t == "tool_call":
            name, args = e.get("name", ""), e.get("args") or {}
            pending.setdefault(name, []).append(len(calls))
            # Normalize the shell tool's name so transcript checks see one shape.
            calls.append(ToolCall("Bash" if name == "bash" else name, args, classify_core_agent(name, args)))
        elif t == "tool_result":
            q = pending.get(e.get("name", ""))
            if q:
                tc = calls[q.pop(0)]
                resp = e.get("response")
                body = json.dumps(resp) if not isinstance(resp, str) else resp
                tc.output_chars = len(body)
                err = resp.get("error") if isinstance(resp, dict) else None
                tc.denied = bool(err) and "requires an allowlist entry" in str(err)
                exit_code = resp.get("exit_code") if isinstance(resp, dict) else None
                tc.ok = not err and exit_code in (None, 0)
            tail = []
        elif t == "result":
            final = e
    res.tool_calls = calls
    tail_text = "".join(tail).strip()
    if final is None:
        res.status, res.error, res.answer = "error", "no result event", tail_text
        return res
    res.answer = tail_text or (final.get("text") or "")
    res.model = final.get("model", "")
    u = final.get("usage") or {}
    res.turns = u.get("turns", 0)
    res.cost_usd = final.get("cost_usd", u.get("cost_usd", 0.0)) or 0.0
    res.input_tokens = u.get("uncached_input_tokens", 0)
    res.cache_read_tokens = u.get("cached_input_tokens", 0)
    res.cache_write_tokens = u.get("cache_creation_input_tokens", 0)
    res.output_tokens = u.get("output_tokens", 0)
    if final.get("stop_reason") == "error" or final.get("error"):
        res.status, res.error = "error", str(final.get("error") or "stop_reason=error")[:500]
    return res


HARNESSES = {h.name: h for h in (ClaudeCodeHarness, CoreAgentHarness)}
