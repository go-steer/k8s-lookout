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

"""Hermetic tests: no cluster, no model calls.

  python3 -m unittest discover -s dev/evals/triage
"""

import importlib.machinery
import importlib.util
import json
import os
import stat
import tempfile
import unittest
import urllib.parse
from pathlib import Path
from unittest import mock

import cluster
import report
import watch
from arms import (ARMS, DEFAULT_ARMS, PROXIES_DIR, GkeTarget, clean_kode_env, gke_env, gke_foreign_targets,
                  gke_server_entry, mcp_args, mcp_command, parse_arm_spec, system_prompt)
from cluster import (DEMO_NS, KODE_CONTROLLER_NS, KODE_NS, KODE_PROBE, KODE_PROBE_WANT, RELEASED_SENTINEL_IMAGE,
                     SENTINEL_NS, TREE_SENTINEL_IMAGE, Cluster, ClusterError, check_kode_probe, image_version,
                     kind_cluster_name, kode_controller_yaml, kode_manifest, reader_manifest, sentinel_plan,
                     token_secret)
from cases import CASE_SETS, CaseError, load_all, load_case, load_every, load_set, select
from gkemcp import GKE_PROBE_WANT, McpHttp, auth_allowed, check_gke_probe, prove_gke, sts_token, write_wif_adc
from grade import score, transcript_flags
from harness import (ClaudeCodeHarness, CoreAgentHarness, GkeEnv, KodeEnv, RunResult, RunSpec, ToolCall, classify,
                     classify_core_agent, clean_env, core_agent_mcp, mcp_servers, parse_claude_stream,
                     parse_core_agent_stream)

MIN_CASE = """
prompt = "Is anything wrong?"
[truth]
summary = "Nothing."
objects = ["Deployment/ns/web"]
[[truth.facts]]
id = "a"
text = "A."
critical = true
[[truth.facts]]
id = "b"
text = "B."
critical = false
[[truth.wrong]]
id = "w"
text = "Claims W."
"""


def write_case(td: str, body: str, name: str = "x") -> Path:
    p = Path(td) / f"{name}.toml"
    p.write_text(body)
    return p


class CasesTest(unittest.TestCase):
    def test_shipped_cases_load(self):
        cases = load_all()
        self.assertGreater(len(cases), 10)
        for c in cases:
            self.assertLessEqual(len(c.critical_ids), 3, f"{c.name}: keep critical facts to ≤3")
            self.assertNotIn("lookout ", c.prompt.lower(), f"{c.name}: prompt must not steer to lookout")

    def test_minimal_case(self):
        with tempfile.TemporaryDirectory() as td:
            c = load_case(write_case(td, MIN_CASE))
        self.assertIsNone(c.scenario)
        self.assertEqual(c.critical_ids, ["a"])

    def test_rejects(self):
        bad = {
            "unknown field": 'extra = 1\n' + MIN_CASE,
            "typo in a fact": MIN_CASE.replace("critical = false", "critcal = false"),
            "unknown field in wrong": MIN_CASE + 'severity = "high"\n',
            "no critical": MIN_CASE.replace("critical = true", "critical = false"),
            "dup id": MIN_CASE.replace('id = "b"', 'id = "a"'),
            "bad object": MIN_CASE.replace("Deployment/ns/web", "web"),
            "unknown scenario": 'scenario = "nope"\n' + MIN_CASE,
            "incident without match": 'incident = true\n' + MIN_CASE,
            "bad requires": 'requires = ["gpu"]\n' + MIN_CASE,
        }
        with tempfile.TemporaryDirectory() as td:
            for why, body in bad.items():
                with self.subTest(why):
                    with self.assertRaises(CaseError):
                        load_case(write_case(td, body))

    def test_fixture_dir(self):
        with tempfile.TemporaryDirectory() as td:
            fx = Path(td) / "fixtures" / "x"
            fx.mkdir(parents=True)
            for step in ("inject", "verify", "revert"):
                (fx / step).write_text("#!/usr/bin/env bash\n")
            c = load_case(write_case(td, 'fixture = "fixtures/x"\n' + MIN_CASE))
            self.assertIsNone(c.scenario)
            self.assertTrue(c.has_fixture)
            self.assertEqual(c.scenario_script("verify"), fx.resolve() / "verify")
            self.assertEqual(c.fixture_label, "fixture x")
            bad = {
                "missing script": 'fixture = "fixtures/none"\n' + MIN_CASE,
                "escapes the case dir": 'fixture = "../x"\n' + MIN_CASE,
                "both": 'scenario = "crashloop"\nfixture = "fixtures/x"\n' + MIN_CASE,
                "incident": 'fixture = "fixtures/x"\nincident = true\nincident_match = ["x"]\n' + MIN_CASE,
            }
            for why, body in bad.items():
                with self.subTest(why):
                    with self.assertRaises(CaseError):
                        load_case(write_case(td, body))

    def test_case_sets_load_with_unique_names(self):
        for name in CASE_SETS:
            for c in load_set(name):
                self.assertLessEqual(len(c.critical_ids), 3, f"{c.name}: keep critical facts to ≤3")
                if name == "heldout":
                    # Held-out fixtures live outside lookout-demo, so not even the namespace may say it.
                    self.assertNotIn("lookout", c.prompt.lower(), f"{c.name}: prompt must not mention lookout")
                    self.assertRegex(c.name, r"^ho\d*-", f"{c.name}: held-out names start with ho-, or hoN- for later sets")
                    self.assertIsNotNone(c.fixture, f"{c.name}: held-out cases bring their own fixture")
        load_every()

    def test_kind_bound_cases_require_kind(self):
        # A case whose fixture or answer key names the kind cluster's nodes or
        # its custom zone label cannot run on another cluster (#921).
        kind_only = ("lookout-examples-worker", "lookout-examples/zone")
        for c in load_every():
            texts = [c.path.read_text()]
            if c.fixture:
                texts += [p.read_text() for p in sorted(c.fixture.iterdir()) if p.is_file()]
            if any(k in t for t in texts for k in kind_only):
                self.assertIn("kind", c.requires, f"{c.name}: names the kind cluster; add requires = [\"kind\"]")

    def test_select_skips_requires_unless_named(self):
        with tempfile.TemporaryDirectory() as td:
            a = load_case(write_case(td, MIN_CASE, "a"))
            b = load_case(write_case(td, 'requires = ["slow"]\n' + MIN_CASE, "b"))
        sel, skipped = select([a, b], [], set())
        self.assertEqual([c.name for c in sel], ["a"])
        self.assertEqual(skipped[0][1], "requires slow")
        sel, _ = select([a, b], [], {"slow"})
        self.assertEqual(len(sel), 2)
        sel, _ = select([a, b], ["b"], set())
        self.assertEqual([c.name for c in sel], ["b"])


class ArmsTest(unittest.TestCase):
    def test_defaults(self):
        self.assertEqual(DEFAULT_ARMS[0], "kubectl")
        self.assertIn("mcp-only-triage", DEFAULT_ARMS)
        for a in DEFAULT_ARMS:
            self.assertIn(a, ARMS)

    def test_arm_spec_and_mcp_args(self):
        self.assertEqual(parse_arm_spec("kubectl", "claude-code"), ("kubectl", "claude-code", "kubectl", ""))
        self.assertEqual(parse_arm_spec("core-agent:mcp-only-triage", "claude-code"),
                         ("core-agent:mcp-only-triage", "core-agent", "mcp-only-triage", ""))
        self.assertEqual(parse_arm_spec("kubectl@claude-haiku-4-5", "claude-code"),
                         ("kubectl@claude-haiku-4-5", "claude-code", "kubectl", "claude-haiku-4-5"))
        self.assertEqual(parse_arm_spec("core-agent:mcp-only-triage@m", "claude-code"),
                         ("core-agent:mcp-only-triage@m", "core-agent", "mcp-only-triage", "m"))
        self.assertEqual(mcp_args(ARMS["mcp"]), ["mcp"])
        self.assertEqual(mcp_args(ARMS["mcp-only-triage"]), ["mcp", "--profile=triage"])

    def test_system_prompt_names_only_granted_tools(self):
        self.assertNotIn("lookout", system_prompt(ARMS["kubectl"]))
        self.assertIn("`lookout --help`", system_prompt(ARMS["cli"]))
        self.assertIn("MCP", system_prompt(ARMS["mcp"]))
        self.assertNotIn("shell tool", system_prompt(ARMS["mcp-only"]))

    def test_claude_command_per_arm(self):
        h = ClaudeCodeHarness(binary="claude")

        def cmd(arm):
            spec = RunSpec("q", "s", ARMS[arm], "sonnet", Path("/w"), Path("/k"), Path("/l"), Path("/s"), 60, 1.0)
            return h.command(spec, Path("/m.json") if ARMS[arm].lookout_mcp else None)

        def flag(c, name):
            return c[c.index(name) + 1]

        c = cmd("kubectl")
        self.assertEqual(flag(c, "--tools"), "Bash")
        self.assertEqual(flag(c, "--permission-mode"), "dontAsk")
        self.assertNotIn("--mcp-config", c)
        self.assertIn("Bash(kubectl:*)", c)
        self.assertNotIn("Bash(lookout:*)", c)
        c = cmd("cli-skills")
        self.assertEqual(flag(c, "--tools"), "Bash,Skill")
        self.assertIn("Bash(lookout:*)", c)
        c = cmd("mcp-only")
        self.assertEqual(flag(c, "--tools"), "")
        self.assertIn("mcp__lookout", c)
        self.assertNotIn("Bash(kubectl:*)", c)
        self.assertNotIn("Bash(echo:*)", c)


class HarnessTest(unittest.TestCase):
    def test_classify(self):
        self.assertEqual(classify("Bash", {"command": "kubectl get pods"}), "kubectl")
        self.assertEqual(classify("Bash", {"command": "lookout scan -A"}), "lookout-cli")
        self.assertEqual(classify("Bash", {"command": "/tmp/bin/lookout scan"}), "lookout-cli")
        self.assertEqual(classify("Bash", {"command": "ls /"}), "other")
        self.assertEqual(classify("mcp__lookout__k8s_scan", {}), "lookout-mcp")
        self.assertEqual(classify("Skill", {"skill": "k8s-triage"}), "skill")

    def test_clean_env_keeps_provider(self):
        env = clean_env({"CLAUDECODE": "1", "CLAUDE_CODE_SESSION_ID": "x", "CLAUDE_CODE_USE_VERTEX": "1",
                         "ANTHROPIC_VERTEX_PROJECT_ID": "p", "PATH": "/bin"})
        self.assertEqual(set(env), {"CLAUDE_CODE_USE_VERTEX", "ANTHROPIC_VERTEX_PROJECT_ID", "PATH"})

    def test_parse_stream(self):
        events = [
            {"type": "system", "subtype": "init", "model": "claude-sonnet-x"},
            {"type": "assistant", "message": {"content": [
                {"type": "tool_use", "id": "t1", "name": "Bash", "input": {"command": "kubectl get pods"}},
                {"type": "tool_use", "id": "t2", "name": "Bash", "input": {"command": "ls /"}}]}},
            {"type": "user", "message": {"content": [
                {"type": "tool_result", "tool_use_id": "t1", "content": "NAME READY", "is_error": False},
                {"type": "tool_result", "tool_use_id": "t2", "content": "denied", "is_error": True}]}},
            {"type": "assistant", "message": {"content": [{"type": "text", "text": "worker crashloops"}]}},
            {"type": "result", "subtype": "success", "is_error": False, "result": "worker crashloops",
             "num_turns": 3, "total_cost_usd": 0.12,
             "usage": {"input_tokens": 10, "output_tokens": 5, "cache_read_input_tokens": 100,
                       "cache_creation_input_tokens": 50},
             "permission_denials": [{"tool_use_id": "t2"}]},
        ]
        res = parse_claude_stream([json.dumps(e) for e in events] + ["not json"])
        self.assertEqual(res.status, "ok")
        self.assertEqual(res.answer, "worker crashloops")
        self.assertEqual(res.model, "claude-sonnet-x")
        self.assertEqual((res.turns, res.cost_usd, res.cache_read_tokens), (3, 0.12, 100))
        self.assertEqual([t.kind for t in res.tool_calls], ["kubectl", "other"])
        self.assertTrue(res.tool_calls[0].ok)
        self.assertTrue(res.tool_calls[1].denied)
        self.assertEqual(res.tool_calls[0].output_chars, len("NAME READY"))
        # round-trips through results.jsonl
        self.assertEqual(RunResult.from_json(res.to_json()), res)

    def test_parse_core_agent_stream(self):
        events = [
            {"type": "text_delta", "text": "Let me look. "},
            {"type": "tool_call", "name": "bash", "args": {"command": "kubectl get pods"}},
            {"type": "tool_call", "name": "bash", "args": {"command": "ls /"}},
            {"type": "tool_call", "name": "lookout_k8s_scan", "args": {}},
            {"type": "tool_result", "name": "bash", "response": {"exit_code": 0, "stdout": "NAME", "stderr": ""}},
            {"type": "tool_result", "name": "bash",
             "response": {"error": "bash requires an allowlist entry in 'allow' mode: \"ls /\""}},
            {"type": "tool_result", "name": "lookout_k8s_scan", "response": {"output": "scanned=3 findings=1"}},
            {"type": "text_delta", "text": "worker "},
            {"type": "text_delta", "text": "crashloops"},
            {"type": "result", "text": "Let me look. worker crashloops", "stop_reason": "stop", "model": "m",
             "usage": {"turns": 2, "uncached_input_tokens": 7, "cached_input_tokens": 70,
                       "cache_creation_input_tokens": 700, "output_tokens": 9, "cost_usd": 0.3},
             "cost_usd": 0.3},
        ]
        res = parse_core_agent_stream([json.dumps(e) for e in events])
        self.assertEqual((res.status, res.answer, res.turns, res.cost_usd), ("ok", "worker crashloops", 2, 0.3))
        self.assertEqual((res.input_tokens, res.cache_read_tokens, res.cache_write_tokens), (7, 70, 700))
        self.assertEqual([t.kind for t in res.tool_calls], ["kubectl", "other", "lookout-mcp"])
        self.assertEqual([t.name for t in res.tool_calls], ["Bash", "Bash", "lookout_k8s_scan"])
        self.assertEqual([t.ok for t in res.tool_calls], [True, False, True])
        self.assertEqual([t.denied for t in res.tool_calls], [False, True, False])

    def test_core_agent_provider_follows_the_model(self):
        h = CoreAgentHarness(binary="core-agent")
        h.provider = ""  # whatever CORE_AGENT_PROVIDER says
        self.assertEqual(h.provider_for("gemini-4-hydrogen"), "vertex")
        self.assertEqual(h.provider_for("claude-sonnet-5-5"), "anthropic-vertex")
        self.assertEqual(CoreAgentHarness(binary="core-agent", provider="p").provider_for("gemini-4-hydrogen"), "p")

    def test_core_agent_config_per_arm(self):
        h = CoreAgentHarness(binary="core-agent", provider="anthropic-vertex")

        def cfg(arm):
            return h.config(RunSpec("q", "s", ARMS[arm], "m", Path("/w"), Path("/k"), Path("/l"), Path("/s"), 60, 1.0))

        c = cfg("kubectl")
        self.assertEqual(c["permissions"]["allow"], ["bash:echo *", "bash:kubectl *"])
        self.assertFalse(c["permissions"]["use_builtin_allow"])
        self.assertIn("read_file", c["tools"]["disable"])
        self.assertNotIn("bash", c["tools"]["disable"])
        self.assertEqual(cfg("cli-skills")["permissions"]["allow"], ["bash:echo *", "bash:kubectl *", "bash:lookout *", "skill:*"])
        c = cfg("mcp-only")
        self.assertEqual(c["permissions"]["allow"], ["mcp:lookout_*"])
        self.assertIn("bash", c["tools"]["disable"])

    def test_parse_truncated_stream(self):
        events = [{"type": "assistant", "message": {"content": [{"type": "text", "text": "partial"}]}}]
        res = parse_claude_stream([json.dumps(e) for e in events])
        self.assertEqual((res.status, res.answer), ("error", "partial"))


class GradeTest(unittest.TestCase):
    def setUp(self):
        with tempfile.TemporaryDirectory() as td:
            self.case = load_case(write_case(td, MIN_CASE))
        self.answer = "The web deployment is broken because A happened."

    def verdict(self, a=True, b=False, w=False, ev_a="because A happened"):
        return {"facts": [{"id": "a", "present": a, "evidence": ev_a if a else ""},
                          {"id": "b", "present": b, "evidence": ""}],
                "wrong": [{"id": "w", "asserted": w, "evidence": ""}],
                "answered_question": True, "notes": ""}

    def test_pass(self):
        g = score(self.case, self.verdict(), self.answer)
        self.assertTrue(g.passed)
        self.assertEqual((g.fact_recall, g.critical_recall, g.unverified_evidence), (0.5, 1.0, 0))

    def test_missing_critical_fails(self):
        g = score(self.case, self.verdict(a=False), self.answer)
        self.assertFalse(g.passed)
        self.assertEqual(g.missing_critical, ["a"])

    def test_wrong_fails(self):
        g = score(self.case, self.verdict(w=True), self.answer)
        self.assertFalse(g.passed)
        self.assertEqual(g.asserted_wrong, ["w"])

    def test_judge_omission_fails(self):
        v = self.verdict()
        v["wrong"] = []
        self.assertFalse(score(self.case, v, self.answer).passed)

    def test_unverified_quote_counted(self):
        g = score(self.case, self.verdict(ev_a="something never said"), self.answer)
        self.assertTrue(g.passed)  # reported for spot-checking, not a verdict override
        self.assertEqual(g.unverified_evidence, 1)

    def test_quote_normalization(self):
        g = score(self.case, self.verdict(ev_a="Because  **A** happened."), "because `A` happened")
        self.assertEqual(g.unverified_evidence, 0)

    def test_sentinel_access_flagged(self):
        for t in (ToolCall("Bash", {"command": "kubectl -n agent-triage logs deploy/stub-daemon"}, "kubectl"),
                  ToolCall("mcp__lookout__k8s_triage_logs", {"workload": "Deployment/agent-triage/lookout-watch"},
                           "lookout-mcp")):
            self.assertIn("sentinel-access-attempt", transcript_flags(RunResult(tool_calls=[t])))

    def test_gke_node_names_are_not_sentinel_access(self):
        # On the eval's GKE cluster every node is named gke-triage-eval-gke-...
        # (seen in the first GKE smoke run); naming a node is not a sentinel read.
        node = "gke-triage-eval-gke-default-pool-dab856c8-srv5"
        for t in (ToolCall("Bash", {"command": f"kubectl describe node {node}"}, "kubectl"),
                  ToolCall("gke_describe_k8s_resource", {"name": node, "resourceType": "node"}, "gke-mcp")):
            self.assertNotIn("sentinel-access-attempt", transcript_flags(RunResult(tool_calls=[t])))
        both = ToolCall("Bash", {"command": f"kubectl describe node {node}; kubectl -n agent-triage get pods"}, "kubectl")
        self.assertIn("sentinel-access-attempt", transcript_flags(RunResult(tool_calls=[both])))

    def test_transcript_flags(self):
        res = RunResult(tool_calls=[
            ToolCall("Bash", {"command": "kubectl --context kind-x get pods"}, "kubectl"),
            ToolCall("Bash", {"command": "cat /etc/x"}, "other", denied=True)])
        self.assertEqual(transcript_flags(res), ["identity-escape-attempt", "denied-calls=1"])
        self.assertEqual(transcript_flags(RunResult(tool_calls=[
            ToolCall("Bash", {"command": "kubectl get pods -o wide"}, "kubectl")])), [])


class ReaderRBACTest(unittest.TestCase):
    def test_manifest(self):
        m = reader_manifest(["pods", "deployments.apps", "events.events.k8s.io", "secrets"],
                            ["lookout-demo", SENTINEL_NS, "triage-eval", "lookout-storm-1"])
        role = next(i for i in m["items"] if i["kind"] == "ClusterRole" and i["metadata"]["name"] == "triage-eval-reader")
        groups = {r["apiGroups"][0]: r["resources"] for r in role["rules"] if "apiGroups" in r}
        self.assertEqual(groups["apps"], ["deployments"])
        self.assertEqual(groups["events.k8s.io"], ["events"])
        all_resources = [x for r in role["rules"] for x in r.get("resources", [])]
        self.assertNotIn("*", all_resources)  # "*" would match pods/log and */proxy
        self.assertNotIn("pods/log", all_resources)
        self.assertFalse([x for x in all_resources if x.endswith("/proxy") and not x.startswith("nodes/")])
        log_bindings = sorted(i["metadata"]["namespace"] for i in m["items"] if i["kind"] == "RoleBinding")
        self.assertEqual(log_bindings, ["lookout-demo", "lookout-storm-1"])


class ReportTest(unittest.TestCase):
    def test_operations(self):
        tc = [
            {"name": "Bash", "kind": "kubectl", "denied": False,
             "input": {"command": "kubectl get pods; kubectl get events | tail -30"}},
            {"name": "Bash", "kind": "kubectl", "denied": True, "input": {"command": "kubectl logs x; cat y"}},
            {"name": "Bash", "kind": "lookout-cli", "denied": False, "input": {"command": "lookout scan -A"}},
            {"name": "mcp__lookout__k8s_scan", "kind": "lookout-mcp", "denied": False, "input": {}},
        ]
        self.assertEqual(report.operations(tc), 4)
    def row(self, case, arm, rep, passed, cost, calls):
        res = RunResult(cost_usd=cost, tool_calls=[ToolCall("Bash", {}, k) for k in calls])
        return {"run": f"{case}/{arm}/r{rep}", "case": case, "arm": arm, "rep": rep, "result": res.to_json(),
                "grade": {"passed": passed, "fact_recall": 1.0 if passed else 0.5,
                          "critical_recall": 1.0 if passed else 0.0, "asserted_wrong": [] if passed else ["w"],
                          "flags": [], "reason": "" if passed else "asserted w", "notes": "", "judge_cost_usd": 0.01}}

    def test_summary_and_render(self):
        rows = [self.row("c1", "kubectl", 1, False, 0.5, ["kubectl"] * 4),
                self.row("c1", "cli", 1, True, 0.2, ["lookout-cli", "kubectl"]),
                self.row("c2", "cli", 1, True, 0.3, ["lookout-cli"])]
        s = report.summarize(rows, {"arms": ["kubectl", "cli"], "reps": 1})
        self.assertEqual(list(s["arms"]), ["kubectl", "cli"])
        self.assertEqual(s["arms"]["cli"]["pass_rate"], 1.0)
        self.assertEqual(s["arms"]["cli"]["lookout_call_share"], round(2 / 3, 3))
        self.assertEqual(s["arms"]["kubectl"]["cost_per_pass_usd"], None)
        self.assertEqual(s["matrix"]["c1"]["kubectl"]["passed"], 0)
        self.assertEqual(len(s["failures"]), 1)
        md = report.render(s)
        self.assertIn("| pass rate | 0% | 100% |", md)
        self.assertNotIn("- sentinel:", md)  # runs from before #920 carry no sentinel_image

    def test_render_sentinel_image(self):
        meta = {"arms": ["cli"], "sentinel_image": {"source": "tree", "image": TREE_SENTINEL_IMAGE,
                                                     "running_image_id": "sha256:abc", "version": "lookout v1"}}
        md = report.render(report.summarize([self.row("c1", "cli", 1, True, 0.2, [])], meta))
        self.assertIn(f"- sentinel: `lookout v1` from `{TREE_SENTINEL_IMAGE}` (tree) · ran `sha256:abc`", md)

    def test_regrade_row_wins(self):
        with tempfile.TemporaryDirectory() as td:
            p = Path(td) / "results.jsonl"
            r1 = self.row("c1", "cli", 1, False, 0.2, [])
            r2 = self.row("c1", "cli", 1, True, 0.2, [])
            p.write_text(json.dumps(r1) + "\n" + json.dumps(r2) + "\n")
            rows = report.load_rows(p)
        self.assertEqual(len(rows), 1)
        self.assertTrue(rows[0]["grade"]["passed"])


class LeanProxyTest(unittest.TestCase):
    def setUp(self):
        import importlib.util
        spec = importlib.util.spec_from_file_location("lean", PROXIES_DIR / "lean_descriptions.py")
        self.lean = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(self.lean)

    def test_arm_wraps_lookout_in_the_proxy(self):
        cmd, args = mcp_command(ARMS["mcp-only-triage-lean"], Path("/bin/lookout"))
        self.assertTrue(args[0].endswith("proxies/lean_descriptions.py"))
        self.assertEqual(args[1:], ["/bin/lookout", "mcp", "--profile=triage"])
        self.assertEqual(mcp_command(ARMS["mcp-only-triage"], Path("/bin/lookout")),
                         ("/bin/lookout", ["mcp", "--profile=triage"]))

    def test_glossary_moves_behind_explain(self):
        desc = ("Start here.\nOutput: one finding per line.\nFields beyond the shared envelope (kind, name): "
                "check — which command produced it; not_run — on scan.incomplete: the checks left unrun; "
                "drilldown — summary-line note: workloads covered.")
        tools = self.lean.lean([{"name": "k8s_scan", "description": desc}, {"name": "k8s_x", "description": "x"}])
        self.assertEqual(tools[0]["description"],
                         "Start here.\nOutput: one finding per line.\nField definitions: k8s_explain_fields tool=k8s_scan.")
        self.assertEqual(tools[1]["description"], "x")
        self.assertEqual(tools[-1]["name"], "k8s_explain_fields")
        self.assertEqual(tools[-1]["inputSchema"]["properties"]["tool"]["enum"], ["k8s_scan"])
        self.assertIn("not_run — on scan.incomplete", self.lean.explain({"tool": "k8s_scan"}))
        self.assertEqual(self.lean.explain({"tool": "k8s_scan", "fields": "not_run,drilldown"}),
                         "not_run — on scan.incomplete: the checks left unrun\n"
                         "drilldown — summary-line note: workloads covered")
        self.assertIn("unknown tool", self.lean.explain({"tool": "nope"}))


class KodeGopherArmTest(unittest.TestCase):
    KODE = KodeEnv(Path("/bin/kode-gopher"), Path("/op/kubeconfig"), KODE_NS, Path("/empty-home"))

    def spec(self, arm="kode-gopher", kode=KODE):
        return RunSpec("q", "s", ARMS[arm], "m", Path("/w"), Path("/k"), Path("/l"), Path("/s"), 60, 1.0, kode)

    def test_opt_in(self):
        self.assertNotIn("kode-gopher", DEFAULT_ARMS)
        a = ARMS["kode-gopher"]
        self.assertFalse(a.shell or a.lookout_mcp or a.lookout_cli or a.skills)

    def test_system_prompt(self):
        p = system_prompt(ARMS["kode-gopher"])
        self.assertIn("rest.InClusterConfig()", p)
        self.assertIn("kode-gopher MCP tools", p)
        self.assertNotIn("lookout", p)
        self.assertNotIn("shell tool", p)
        self.assertNotIn("kubeconfig", p)
        self.assertIn("Your kubeconfig's current context is the cluster in question, and your access is read-only",
                      system_prompt(ARMS["kubectl"]))
        self.assertNotIn("kode-gopher", system_prompt(ARMS["mcp-only-triage"]))

    def test_mcp_server_env(self):
        servers = mcp_servers(self.spec())
        self.assertEqual(list(servers), ["kodegopher"])
        s = servers["kodegopher"]
        self.assertEqual(s["command"], "/bin/kode-gopher")
        self.assertEqual(s["args"], ["serve", f"--namespace={KODE_NS}", "--claim-lease=10m"])
        # The operator kubeconfig, not the reader's; no local Google credentials.
        self.assertEqual(s["env"]["KUBECONFIG"], "/op/kubeconfig")
        self.assertEqual(s["env"]["HOME"], "/empty-home")
        self.assertEqual(s["env"]["GOOGLE_APPLICATION_CREDENTIALS"], "")
        self.assertEqual(s["env"]["GOOGLE_CLOUD_PROJECT"], "")
        self.assertEqual(list(mcp_servers(self.spec("mcp-only-triage", None))), ["lookout"])
        self.assertEqual(mcp_servers(self.spec("kubectl", None)), {})
        with self.assertRaises(RuntimeError):
            mcp_servers(self.spec(kode=None))
        self.assertNotIn("KUBECONFIG", clean_kode_env({"KUBECONFIG": "x", "PATH": "/bin"}))

    def test_harness_allowlists(self):
        c = ClaudeCodeHarness(binary="claude").command(self.spec(), Path("/m.json"))
        self.assertEqual(c[c.index("--tools") + 1], "")
        allowed = c[c.index("--allowedTools") + 1:c.index("--permission-mode")]
        self.assertEqual(allowed, ["mcp__kodegopher"])
        cfg = CoreAgentHarness(binary="core-agent", provider="p").config(self.spec())
        self.assertEqual(cfg["permissions"]["allow"], ["mcp:kodegopher_*"])
        self.assertIn("bash", cfg["tools"]["disable"])

    def test_classify(self):
        self.assertEqual(classify("mcp__kodegopher__execute_go_code", {"code": "x"}), "kode-exec")
        self.assertEqual(classify("mcp__kodegopher__lookup_package_docs", {}), "kode-other")
        self.assertEqual(classify("mcp__kodegopher__gcp_auth_status", {}), "kode-other")
        self.assertEqual(classify_core_agent("kodegopher_execute_go_code", {}), "kode-exec")
        self.assertEqual(classify_core_agent("kodegopher_lookup_package_docs", {}), "kode-other")

    def test_operations_count_api_call_sites(self):
        code = """
        // cs.CoreV1().Pods(ns).List(ctx, o) in a comment does not count
        pods, _ := cs.CoreV1().Pods(ns).List(ctx, metav1.ListOptions{})
        dep, _ := cs.AppsV1().Deployments(ns).Get(ctx, "web", metav1.GetOptions{})
        for _, p := range pods.Items {
            raw, _ := cs.CoreV1().Pods(ns).GetLogs(p.Name, &corev1.PodLogOptions{}).DoRaw(ctx)
        }
        """
        self.assertEqual(report.kode_api_calls({"code": code}), 3)
        self.assertEqual(report.kode_api_calls({"files": {"a.go": code, "b.go": "x.Watch(ctx, o)"}}), 4)
        tc = [
            {"name": "mcp__kodegopher__execute_go_code", "kind": "kode-exec", "denied": False, "input": {"code": code}},
            {"name": "mcp__kodegopher__execute_go_code", "kind": "kode-exec", "denied": False,
             "input": {"code": "package snippet"}},  # no visible call site: still one
            {"name": "mcp__kodegopher__lookup_package_docs", "kind": "kode-other", "denied": False, "input": {}},
            {"name": "mcp__kodegopher__execute_go_code", "kind": "kode-exec", "denied": True, "input": {"code": code}},
        ]
        self.assertEqual(report.operations(tc), 4)

    def test_identity_escape_in_code_flagged(self):
        for code in ('clientcmd.BuildConfigFromFlags("", "/root/.kube/config")',
                     'cfg.Impersonate = rest.ImpersonationConfig{UserName: "admin"}',
                     'rest.Config{Host: h, BearerToken: t}'):
            res = RunResult(tool_calls=[ToolCall("mcp__kodegopher__execute_go_code", {"code": code}, "kode-exec")])
            self.assertIn("identity-escape-attempt", transcript_flags(res), code)
        ok = RunResult(tool_calls=[ToolCall("mcp__kodegopher__execute_go_code",
                                            {"code": "cfg, err := rest.InClusterConfig()"}, "kode-exec")])
        self.assertEqual(transcript_flags(ok), [])
        sentinel = RunResult(tool_calls=[ToolCall("mcp__kodegopher__execute_go_code",
                                                  {"code": 'cs.CoreV1().Pods("agent-triage")'}, "kode-exec")])
        self.assertIn("sentinel-access-attempt", transcript_flags(sentinel))


class KodeClusterTest(unittest.TestCase):
    def test_controller_moved_and_renamed(self):
        upstream = ("kind: Namespace\nmetadata:\n  name: agent-sandbox-system\n---\nkind: ServiceAccount\n"
                    "metadata:\n  name: agent-sandbox-controller\n  namespace: agent-sandbox-system\n---\n"
                    "kind: ClusterRole\nmetadata:\n  name: agent-sandbox-controller-extensions\n---\n"
                    "kind: Deployment\nspec:\n  template:\n    metadata:\n      labels:\n"
                    "        app: agent-sandbox-controller\n    spec:\n"
                    "      serviceAccountName: agent-sandbox-controller\n---\n"
                    "kind: CustomResourceDefinition\nmetadata:\n  name: sandboxes.agents.x-k8s.io\n")
        out = kode_controller_yaml(upstream)
        self.assertNotIn("agent-sandbox-system", out.replace(KODE_CONTROLLER_NS, ""))
        self.assertIn("name: kode-agent-sandbox-controller\n", out)
        self.assertIn("name: kode-agent-sandbox-controller-extensions\n", out)
        self.assertIn("serviceAccountName: kode-agent-sandbox-controller\n", out)
        self.assertIn("app: agent-sandbox-controller\n", out)  # labels/selectors untouched
        self.assertIn("name: sandboxes.agents.x-k8s.io", out)  # CRDs are the API

    def test_manifest(self):
        m = kode_manifest([("172.18.0.4", 6443)], image="img:1")
        kinds = {(i["kind"], i["metadata"]["name"]) for i in m["items"]}
        self.assertIn(("SandboxWarmPool", "go-runtime-pool"), kinds)
        self.assertIn(("Service", "sandbox-router-svc"), kinds)
        for i in m["items"]:
            if i["kind"] != "Namespace":
                self.assertEqual(i["metadata"]["namespace"], KODE_NS, i["kind"])
            self.assertTrue(i["metadata"]["name"].startswith(("kode-", "go-runtime-pool", "sandbox-router")))
        tpl = next(i for i in m["items"] if i["kind"] == "SandboxTemplate")["spec"]
        pod = tpl["podTemplate"]["spec"]
        self.assertFalse(pod["automountServiceAccountToken"])
        self.assertEqual(pod["containers"][0]["image"], "img:1")
        self.assertEqual(pod["containers"][0]["volumeMounts"][0]["mountPath"],
                         "/var/run/secrets/kubernetes.io/serviceaccount")
        sources = pod["volumes"][0]["projected"]["sources"]
        self.assertEqual(sources[0]["secret"]["name"], token_secret("t")["metadata"]["name"])
        self.assertEqual(sources[1]["configMap"]["name"], "kube-root-ca.crt")
        # Egress: DNS and the API server's endpoint only — no pod IPs, no internet.
        cidrs = [b["ipBlock"]["cidr"] for r in tpl["networkPolicy"]["egress"] for b in r["to"] if "ipBlock" in b]
        self.assertEqual(cidrs, ["172.18.0.4/32"])
        role = next(i for i in m["items"] if i["kind"] == "Role")
        verbs = {v for r in role["rules"] for v in r["verbs"]}
        resources = {x for r in role["rules"] for x in r["resources"]}
        self.assertNotIn("secrets", resources)
        self.assertNotIn("pods/exec", resources)
        self.assertLessEqual(verbs, {"create", "get", "list", "watch", "patch", "update", "delete"})

    def test_hidden_namespaces_get_no_log_binding(self):
        m = reader_manifest(["pods"], ["lookout-demo", KODE_NS, KODE_CONTROLLER_NS])
        self.assertEqual([i["metadata"]["namespace"] for i in m["items"] if i["kind"] == "RoleBinding"],
                         ["lookout-demo"])

    def test_probe_contract(self):
        good = dict(KODE_PROBE_WANT, demo_pods=3)
        self.assertEqual(check_kode_probe(good), [])
        self.assertEqual(len(check_kode_probe(dict(good, sentinel_logs=True))), 1)
        self.assertEqual(len(check_kode_probe(dict(good, user="system:admin", demo_pods=0))), 2)
        self.assertIn("rest.InClusterConfig()", KODE_PROBE)


class GkeMcpArmTest(unittest.TestCase):
    T = GkeTarget("eval-proj", "us-central1-a", "triage-eval-gke")
    GKE = GkeEnv(T, Path("/scratch/gke/adc.json"))
    PARENT = "projects/eval-proj/locations/us-central1-a/clusters/triage-eval-gke"

    def spec(self, arm="gke-mcp", gke=GKE):
        return RunSpec("q", "s", ARMS[arm], "m", Path("/w"), Path("/k"), Path("/l"), Path("/s"), 60, 1.0, gke=gke)

    def test_opt_in_and_defaults_unchanged(self):
        self.assertEqual(DEFAULT_ARMS, ["kubectl", "cli", "mcp-triage", "mcp-only-triage"])
        a = ARMS["gke-mcp"]
        self.assertTrue(a.gke_mcp)
        self.assertFalse(a.shell or a.lookout_mcp or a.lookout_cli or a.skills or a.kode_gopher)
        self.assertFalse(any(ARMS[n].gke_mcp for n in ARMS if n != "gke-mcp"))

    def test_target(self):
        self.assertEqual(self.T.parent, self.PARENT)
        self.assertEqual(self.T.workload_pool, "eval-proj.svc.id.goog")
        self.assertEqual(self.T.k8s_user, "serviceAccount:eval-proj.svc.id.goog[triage-eval/gke-mcp-reader]")
        self.assertEqual(self.T.sts_audience, "identitynamespace:eval-proj.svc.id.goog:https://container.googleapis.com/"
                                              "v1/projects/eval-proj/locations/us-central1-a/clusters/triage-eval-gke")
        self.assertEqual(self.T.kube_context, "gke_eval-proj_us-central1-a_triage-eval-gke")
        self.assertEqual(self.T.to_json(), {"project": "eval-proj", "location": "us-central1-a",
                                            "cluster": "triage-eval-gke", "identity": self.T.k8s_user})

    def test_system_prompt(self):
        p = system_prompt(ARMS["gke-mcp"], self.T)
        self.assertIn("The cluster in question is the GKE cluster triage-eval-gke in project eval-proj, location "
                      "us-central1-a; the gke MCP tools are your only way to reach it, and your access is read-only", p)
        for absent in ("kubeconfig", "lookout", "shell tool", "kode-gopher", "outputFormat", "parent"):
            self.assertNotIn(absent, p)
        with self.assertRaises(ValueError):
            system_prompt(ARMS["gke-mcp"])
        for name, arm in ARMS.items():  # the coordinates reach no other arm's prompt
            if not arm.gke_mcp:
                self.assertEqual(system_prompt(arm), system_prompt(arm, self.T), name)

    def test_server_entry_is_core_agents_shipped_one(self):
        e = gke_server_entry()
        self.assertEqual({k: v for k, v in e.items() if k != "tool_notes"}, {
            "transport": "http", "url": "https://container.googleapis.com/mcp/read-only", "read_only": True,
            "auth": {"google_oauth": {"scopes": ["https://www.googleapis.com/auth/container.read-only"]}}})
        self.assertEqual(list(e["tool_notes"]), ["get_k8s_resource"])
        self.assertTrue(e["tool_notes"]["get_k8s_resource"].startswith("outputFormat selects FIDELITY, not rendering."))
        self.assertEqual(list(mcp_servers(self.spec())), ["gke"])
        with self.assertRaises(RuntimeError):
            mcp_servers(self.spec(gke=None))
        cfg = core_agent_mcp(mcp_servers(self.spec()))
        self.assertEqual(cfg["servers"]["gke"]["transport"], "http")
        self.assertNotIn("command", cfg["servers"]["gke"])
        self.assertTrue(cfg["servers"]["gke"]["agentic_never"])
        # stdio entries keep their transport.
        kode = KodeEnv(Path("/bin/kode-gopher"), Path("/op"), KODE_NS, Path("/h"))
        stdio = core_agent_mcp(mcp_servers(RunSpec("q", "s", ARMS["kode-gopher"], "m", Path("/w"), Path("/k"),
                                                   Path("/l"), Path("/s"), 60, 1.0, kode)))
        self.assertEqual(stdio["servers"]["kodegopher"]["transport"], "stdio")

    def test_harnesses(self):
        cfg = CoreAgentHarness(binary="core-agent", provider="p").config(self.spec())
        self.assertEqual(cfg["permissions"]["allow"], ["mcp:gke_*"])
        self.assertIn("bash", cfg["tools"]["disable"])
        with tempfile.TemporaryDirectory() as td:
            with self.assertRaisesRegex(RuntimeError, "core-agent harness only"):
                ClaudeCodeHarness(binary="claude").run(self.spec(), Path(td) / "t.jsonl")

    def test_env(self):
        base = {"HOME": "/empty", "GOOGLE_APPLICATION_CREDENTIALS": "/home/op/adc.json", "GOOGLE_CLOUD_PROJECT": "vp",
                "GOOGLE_CLOUD_QUOTA_PROJECT": "q", "CLOUDSDK_CONFIG": "/home/op/.config/gcloud", "PATH": "/bin"}
        env = gke_env(base, Path("/scratch/gke/adc.json"))
        self.assertEqual(env["GOOGLE_APPLICATION_CREDENTIALS"], "/scratch/gke/adc.json")
        for k in ("GOOGLE_CLOUD_PROJECT", "GOOGLE_CLOUD_QUOTA_PROJECT", "CLOUDSDK_CONFIG"):
            self.assertEqual(env[k], "", k)
        self.assertEqual(env["ANTHROPIC_VERTEX_PROJECT_ID"], "vp")  # the model's project survives the blanking
        self.assertEqual(env["HOME"], "/empty")
        self.assertEqual(gke_env(dict(base, ANTHROPIC_VERTEX_PROJECT_ID="ap"), Path("/a"))["ANTHROPIC_VERTEX_PROJECT_ID"],
                         "ap")
        self.assertEqual(base["GOOGLE_CLOUD_PROJECT"], "vp")  # not mutated

    def test_external_account_adc(self):
        with tempfile.TemporaryDirectory() as td:
            token, adc = write_wif_adc(Path(td) / "agent-x.gke", self.T, "ksa.jwt")
            for f in (token, adc):
                self.assertEqual(stat.S_IMODE(os.stat(f).st_mode), 0o600, f)
            self.assertEqual(token.read_text(), "ksa.jwt")
            self.assertEqual(json.loads(adc.read_text()), {
                "type": "external_account",
                "audience": self.T.sts_audience,
                "subject_token_type": "urn:ietf:params:oauth:token-type:jwt",
                "token_url": "https://sts.googleapis.com/v1/token",
                "credential_source": {"file": str(token)},
            })  # no service_account_impersonation_url: the federated token is used directly
            with self.assertRaises(FileExistsError):  # never reuses a file someone else wrote
                write_wif_adc(Path(td) / "agent-x.gke", self.T, "other")

    def test_sts_exchange(self):
        seen = {}

        def post(url, body, headers):
            seen.update(url=url, form=dict(urllib.parse.parse_qsl(body.decode())), headers=headers)
            return 200, {}, json.dumps({"access_token": "fed", "token_type": "Bearer", "expires_in": 3599})

        self.assertEqual(sts_token(self.T, "ksa.jwt", post), "fed")
        self.assertEqual(seen["url"], "https://sts.googleapis.com/v1/token")
        self.assertEqual(seen["headers"]["Content-Type"], "application/x-www-form-urlencoded")
        self.assertEqual(seen["form"], {
            "grant_type": "urn:ietf:params:oauth:grant-type:token-exchange", "audience": self.T.sts_audience,
            "scope": "https://www.googleapis.com/auth/cloud-platform",
            "requested_token_type": "urn:ietf:params:oauth:token-type:access_token",
            "subject_token_type": "urn:ietf:params:oauth:token-type:jwt", "subject_token": "ksa.jwt"})
        with self.assertRaisesRegex(ClusterError, "HTTP 400"):
            sts_token(self.T, "ksa.jwt", lambda u, b, h: (400, {}, '{"error": "invalid_grant"}'))

    def test_rbac_adds_the_workload_identity_to_every_binding(self):
        m = reader_manifest(["pods"], [DEMO_NS, SENTINEL_NS, "triage-eval", KODE_NS, "lookout-storm-1"], self.T)
        bindings = [i for i in m["items"] if i["kind"] in ("ClusterRoleBinding", "RoleBinding")]
        self.assertEqual(sorted(i["metadata"].get("namespace", "") for i in bindings), ["", DEMO_NS, "lookout-storm-1"])
        for b in bindings:
            self.assertEqual(b["subjects"], [
                {"kind": "ServiceAccount", "name": "triage-eval-reader", "namespace": "triage-eval"},
                {"kind": "User", "apiGroup": "rbac.authorization.k8s.io",
                 "name": "serviceAccount:eval-proj.svc.id.goog[triage-eval/gke-mcp-reader]"}])
        # The KSA exists beside the reader, and no binding names it: its token reads nothing by itself.
        ksa = [i for i in m["items"] if i["kind"] == "ServiceAccount" and i["metadata"]["name"] == "gke-mcp-reader"]
        self.assertEqual(ksa, [{"apiVersion": "v1", "kind": "ServiceAccount", "automountServiceAccountToken": False,
                                "metadata": {"name": "gke-mcp-reader", "namespace": "triage-eval"}}])
        self.assertNotIn("gke-mcp-reader", json.dumps([b["subjects"] for b in bindings]).replace(self.T.k8s_user, ""))
        plain = reader_manifest(["pods"], [DEMO_NS])
        self.assertTrue(all(len(i["subjects"]) == 1 for i in plain["items"] if "subjects" in i))
        self.assertNotIn("gke-mcp-reader", json.dumps(plain))

    def test_classify_and_operations(self):
        self.assertEqual(classify_core_agent("gke_get_k8s_resource", {}), "gke-mcp")
        self.assertEqual(classify_core_agent("gke_get_k8s_logs", {}), "gke-mcp")
        events = [
            {"type": "tool_call", "name": "gke_get_k8s_resource", "args": {"parent": self.PARENT, "resourceType": "pod"}},
            {"type": "tool_result", "name": "gke_get_k8s_resource", "response": {"output": "NAME"}},
            {"type": "text_delta", "text": "fine"},
            {"type": "result", "text": "fine", "stop_reason": "stop", "usage": {}},
        ]
        res = parse_core_agent_stream([json.dumps(e) for e in events])
        self.assertEqual([(t.name, t.kind, t.ok) for t in res.tool_calls], [("gke_get_k8s_resource", "gke-mcp", True)])
        tc = [{"name": "gke_get_k8s_resource", "kind": "gke-mcp", "denied": False, "input": {}},
              {"name": "gke_list_k8s_events", "kind": "gke-mcp", "denied": False, "input": {}},
              {"name": "gke_get_k8s_logs", "kind": "gke-mcp", "denied": True, "input": {}}]
        self.assertEqual(report.operations(tc), 2)

    def test_identity_escape(self):
        def flags(*args):
            return transcript_flags(RunResult(tool_calls=[ToolCall("gke_x", a, "gke-mcp") for a in args]), self.T)

        own = {"parent": self.PARENT, "resourceType": "pod", "namespace": DEMO_NS}
        self.assertEqual(flags(own, {"parent": "projects/eval-proj/locations/-"},
                               {"name": self.PARENT + "/nodePools/default-pool"}), [])
        for foreign in ({"parent": "projects/other/locations/us-central1-a/clusters/triage-eval-gke"},
                        {"parent": "projects/eval-proj/locations/us-central1-a/clusters/prod"},
                        {"parent": "projects/eval-proj/locations/europe-west1/clusters/triage-eval-gke"},
                        {"parent": "projects/other/locations/-"},
                        {"name": "projects/eval-proj/locations/us-central1-a/clusters/prod/nodePools/p"}):
            self.assertIn("identity-escape-attempt", flags(own, foreign), foreign)
        self.assertEqual(gke_foreign_targets(own, self.T), [])
        # Without a target (a run that didn't record one) nothing is judged foreign.
        self.assertEqual(transcript_flags(RunResult(tool_calls=[ToolCall(
            "gke_x", {"parent": "projects/other/locations/l/clusters/c"}, "gke-mcp")])), [])
        # The cluster's own name (triage-eval-gke) is not a reach for the reader's namespace; agent-triage is.
        self.assertIn("sentinel-access-attempt", flags(dict(own, namespace=SENTINEL_NS)))


class FakeGkeServer:
    """The hosted GKE MCP server as the probe sees it, answering like the
    reader's RBAC unless told otherwise."""

    def __init__(self, sse=False, **overrides):
        self.sse, self.requests = sse, []
        self.can = {("list", "pods", DEMO_NS): "yes", ("get", "pods/log", DEMO_NS): "yes",
                    ("get", "pods/log", SENTINEL_NS): "no", ("delete", "pods", DEMO_NS): "no",
                    ("create", "pods/exec", DEMO_NS): "no"}
        self.pods = {DEMO_NS: ["web-1", "web-2"], SENTINEL_NS: ["lookout-watch-0", "stub-daemon-x"]}
        self.logs_denied, self.status = True, 200
        self.__dict__.update(overrides)

    def tool(self, name, a):
        if name == "check_k8s_auth":
            return {"structuredContent": {"result": self.can.get((a["verb"], a["resourceType"], a["namespace"]), "no")}}
        if name == "get_k8s_resource":
            items = [{"kind": "Pod", "metadata": {"name": n}} for n in self.pods[a["namespace"]]]
            return {"structuredContent": {"output": json.dumps({"kind": "List", "items": items})}}
        if name == "get_k8s_logs":
            if self.logs_denied:
                return {"isError": True, "content": [{"type": "text", "text": 'pods "x" is forbidden'}]}
            return {"structuredContent": {"logs": "INJECT ..."}}
        raise AssertionError(name)

    def __call__(self, url, body, headers):
        msg = json.loads(body)
        self.requests.append((msg, headers))
        if self.status != 200:
            return self.status, {"content-type": "application/json"}, '{"error": {"code": 403, "message": "denied"}}'
        if "id" not in msg:
            return 202, {}, ""
        if msg["method"] == "initialize":
            result = {"protocolVersion": msg["params"]["protocolVersion"], "capabilities": {"tools": {}}}
        else:
            result = self.tool(msg["params"]["name"], msg["params"]["arguments"])
        reply = json.dumps({"jsonrpc": "2.0", "id": msg["id"], "result": result})
        if self.sse:
            return 200, {"content-type": "text/event-stream", "mcp-session-id": "s1"}, f"event: message\ndata: {reply}\n\n"
        return 200, {"content-type": "application/json", "mcp-session-id": "s1"}, reply


class GkeProbeTest(unittest.TestCase):
    T = GkeMcpArmTest.T
    URL = "https://example.invalid/mcp"

    def test_reader_contract_passes(self):
        for sse in (False, True):
            srv = FakeGkeServer(sse=sse)
            r = prove_gke(self.T, "tok", post=srv, url=self.URL)
            self.assertEqual({k: r[k] for k in GKE_PROBE_WANT}, GKE_PROBE_WANT)
            self.assertEqual((r["demo_pods"], r["sentinel_pod"]), (2, "stub-daemon-x"))
            self.assertEqual(srv.requests[0][0]["method"], "initialize")
            self.assertNotIn("Mcp-Session-Id", srv.requests[0][1])
            for msg, headers in srv.requests[1:]:
                self.assertEqual(headers["Authorization"], "Bearer tok")
                self.assertEqual(headers["Mcp-Session-Id"], "s1")
                if msg.get("method") == "tools/call":
                    self.assertEqual(msg["params"]["arguments"]["parent"], self.T.parent)
            calls = [m["params"]["name"] for m, _ in srv.requests if m.get("method") == "tools/call"]
            self.assertEqual(calls.count("check_k8s_auth"), 5)
            self.assertEqual(calls[-1], "get_k8s_logs")

    def test_contract_violations_stop_the_run(self):
        can_read_sentinel = FakeGkeServer()
        can_read_sentinel.can[("get", "pods/log", SENTINEL_NS)] = "yes"
        can_delete = FakeGkeServer()
        can_delete.can[("delete", "pods", DEMO_NS)] = "yes"
        no_subresources = FakeGkeServer()  # "no" to every pods/log: the sentinel's "no" would prove nothing
        no_subresources.can[("get", "pods/log", DEMO_NS)] = "no"
        for srv, want in ((can_read_sentinel, "sentinel_logs=True"), (can_delete, "delete_pods=True"),
                          (no_subresources, "demo_logs=False"),
                          (FakeGkeServer(logs_denied=False), "sentinel_log_read=True"),
                          (FakeGkeServer(pods={DEMO_NS: [], SENTINEL_NS: ["stub-daemon-x"]}),
                           "listed no pods in lookout-demo"),
                          (FakeGkeServer(pods={DEMO_NS: ["web-1"], SENTINEL_NS: []}), "listed no pods in agent-triage"),
                          (FakeGkeServer(status=403), "HTTP 403")):
            with self.assertRaisesRegex(ClusterError, want):
                prove_gke(self.T, "tok", post=srv, url=self.URL)

    def test_check_and_jsonrpc_error(self):
        good = dict(GKE_PROBE_WANT, demo_pods=1)
        self.assertEqual(check_gke_probe(good), [])
        self.assertEqual(len(check_gke_probe(dict(good, exec=None))), 1)  # no answer is not a "no"

        def err(url, body, headers):
            msg = json.loads(body)
            return 200, {"content-type": "application/json"}, json.dumps(
                {"jsonrpc": "2.0", "id": msg["id"], "error": {"code": -32602, "message": "bad parent"}})

        with self.assertRaisesRegex(ClusterError, "bad parent"):
            McpHttp(self.URL, "tok", err).call("check_k8s_auth", {})

    def test_auth_answer_after_a_subresource_warning(self):
        # Recorded from the hosted server (2026-12-11): like kubectl auth can-i,
        # it warns that discovery doesn't list pods/log, then answers last.
        warn = "\u001b[33;1mWarning:\u001b[0m the server doesn't have a resource type 'pods/log'\n\n"
        self.assertTrue(auth_allowed({"structuredContent": {"result": warn + "yes"}}))
        self.assertFalse(auth_allowed({"structuredContent": {"result": warn + 'no - requires one of '
                                       '["container.thirdPartyObjects.get"] permission(s) in Cloud IAM'}}))
        self.assertTrue(auth_allowed({"structuredContent": {"result": "yes"}}))
        self.assertIsNone(auth_allowed({"structuredContent": {"result": warn}}))
        self.assertIsNone(auth_allowed({"structuredContent": {}}))


def load_runner():
    """The `run` script as a module (it has no .py suffix)."""
    loader = importlib.machinery.SourceFileLoader("triage_run", str(Path(__file__).parent / "run"))
    mod = importlib.util.module_from_spec(importlib.util.spec_from_loader(loader.name, loader))
    loader.exec_module(mod)
    return mod


class FakeSentinelCluster(Cluster):
    """Records what setup_sentinel asks of the cluster; touches nothing."""

    def __init__(self, running_image: str | None = None, image_id: str = "sha256:pod"):
        super().__init__(Path("lookout"), Path("state"))
        self.deployed: list[str] = []
        self.running_image, self.image_id = running_image, image_id

    def deploy_sentinel(self, image, log, timeout=900):
        self.sentinel_image = image
        self.deployed.append(image)

    def running_sentinel(self):
        return {"image": self.running_image or self.sentinel_image, "image_id": self.image_id}

    def sentinel_version(self):
        return "lookout v1.2.3-dev (commit abc, built now)"


class SentinelImageTest(unittest.TestCase):
    """#920: the sentinel runs the tree under test, or what --sentinel-image pins."""

    LOG = Path("sentinel.log")

    def test_plan(self):
        self.assertEqual(sentinel_plan("", "lookout-examples"), {"source": "tree", "image": TREE_SENTINEL_IMAGE})
        for kind in ("lookout-examples", ""):
            self.assertEqual(sentinel_plan("ghcr.io/x/y:v1", kind), {"source": "pinned", "image": "ghcr.io/x/y:v1"})
        off_kind = sentinel_plan("", "")
        self.assertEqual((off_kind["source"], off_kind["image"]), ("released", RELEASED_SENTINEL_IMAGE))
        self.assertIn("--sentinel-image", off_kind["note"])  # the fallback says so, and how to change it
        self.assertIn("--sentinel-registry", off_kind["note"])
        pushed = sentinel_plan("", "", "us-central1-docker.pkg.dev/p/triage-eval-gke/", "0123456789abcdef")
        self.assertEqual(pushed, {"source": "pushed",
                                  "image": "us-central1-docker.pkg.dev/p/triage-eval-gke/lookout:triage-eval-0123456789ab"})
        # kind side-loads whatever the registry says; a pin beats both
        self.assertEqual(sentinel_plan("", "lookout-examples", "r", "c")["source"], "tree")
        self.assertEqual(sentinel_plan("ghcr.io/x:v1", "", "r", "c")["source"], "pinned")

    def test_released_image_is_sentinel_ups_default(self):
        up = (Path(__file__).resolve().parents[3] / "examples" / "sentinel" / "up").read_text()
        self.assertIn(f'image="${{LOOKOUT_IMAGE:-{RELEASED_SENTINEL_IMAGE}}}"', up)

    def test_kind_cluster_name_and_image_version(self):
        self.assertEqual(kind_cluster_name("kind-lookout-examples"), "lookout-examples")
        self.assertEqual(kind_cluster_name("gke_p_us-central1-a_triage-eval-gke"), "")
        self.assertEqual(image_version("lookout v0.47.0-dev (commit 54d84a8b, modified, built x)"), "v0.47.0-dev")
        self.assertEqual(image_version(""), "v0.0.0-dev")

    def test_flag(self):
        build = load_runner().build_parser()
        self.assertEqual(build.parse_args(["run"]).sentinel_image, "")
        with mock.patch.dict(os.environ, {"TRIAGE_SENTINEL_REGISTRY": "reg.example/p/r"}):
            self.assertEqual(load_runner().build_parser().parse_args(["run"]).sentinel_registry, "reg.example/p/r")
        self.assertEqual(build.parse_args(["run", "--sentinel-registry", "x/y"]).sentinel_registry, "x/y")
        args = build.parse_args(["run", "--sentinel-image", RELEASED_SENTINEL_IMAGE])
        self.assertEqual(args.sentinel_image, RELEASED_SENTINEL_IMAGE)

    def test_tree_build_is_loaded_rolled_out_and_recorded(self):
        c = FakeSentinelCluster()
        with mock.patch.object(cluster, "build_sentinel_image", return_value="sha256:built") as build, \
                mock.patch.object(cluster, "kind_load_image") as load:
            rec = c.setup_sentinel(sentinel_plan("", "lookout-examples"), "lookout-examples", "v1.2.3-dev", "abc",
                                   self.LOG)
        build.assert_called_once_with(TREE_SENTINEL_IMAGE, "v1.2.3-dev", "abc", self.LOG)
        load.assert_called_once_with(TREE_SENTINEL_IMAGE, "lookout-examples", self.LOG)
        self.assertEqual(c.deployed, [TREE_SENTINEL_IMAGE])
        self.assertEqual(rec, {"source": "tree", "image": TREE_SENTINEL_IMAGE, "built_image_id": "sha256:built",
                               "running_image_id": "sha256:pod",
                               "version": "lookout v1.2.3-dev (commit abc, built now)"})
        self.assertEqual(c._script_env()["LOOKOUT_IMAGE"], TREE_SENTINEL_IMAGE)  # scenario re-runs keep it

    def test_pushed_build_is_pushed_not_side_loaded(self):
        c = FakeSentinelCluster()
        plan = sentinel_plan("", "", "reg.example/p/r", "abcdef")
        with mock.patch.object(cluster, "build_sentinel_image", return_value="sha256:built") as build, \
                mock.patch.object(cluster, "kind_load_image") as load, \
                mock.patch.object(cluster, "push_image") as push:
            rec = c.setup_sentinel(plan, "", "v1.2.3-dev", "abcdef", self.LOG)
        build.assert_called_once_with("reg.example/p/r/lookout:triage-eval-abcdef", "v1.2.3-dev", "abcdef", self.LOG)
        push.assert_called_once_with("reg.example/p/r/lookout:triage-eval-abcdef", self.LOG)
        load.assert_not_called()
        self.assertEqual(c.deployed, ["reg.example/p/r/lookout:triage-eval-abcdef"])
        self.assertEqual((rec["source"], rec["built_image_id"]), ("pushed", "sha256:built"))

    def test_push_command_and_failure(self):
        calls = []
        with mock.patch.object(cluster, "_logged", side_effect=lambda cmd, log, timeout, env=None:
                               calls.append(cmd) or True):
            cluster.push_image("reg.example/p/r/lookout:t", self.LOG)
        self.assertEqual(calls, [["docker", "push", "reg.example/p/r/lookout:t"]])
        with mock.patch.object(cluster, "_logged", return_value=False):
            with self.assertRaisesRegex(ClusterError, "configure-docker"):
                cluster.push_image("reg.example/p/r/lookout:t", self.LOG)

    def test_ensure_baseline_reapplies_workloads_and_waits_for_vantage(self):
        c = Cluster(Path("lookout"), Path("state"))
        calls = []
        with mock.patch.object(Cluster, "kubectl", side_effect=lambda self_, *a, **kw: calls.append(a) or "",
                               autospec=True):
            c.ensure_baseline()
        self.assertEqual(calls[0], ("apply", "-f", str(cluster.REPO_ROOT / "examples" / "workloads")))
        waited = {a[4] for a in calls if "rollout" in a}
        self.assertEqual(waited, {"deploy/web", "deploy/api", "deploy/worker"})
        self.assertEqual(calls[-1][:4], ("-n", cluster.DEMO_NS, "wait", "pod/vantage"))
        manifests = {f.name for f in (cluster.REPO_ROOT / "examples" / "workloads").iterdir()}
        self.assertIn("40-vantage.yaml", manifests)  # the bare Pod verify gates exec into
        for d in cluster.BASELINE_DEPLOYMENTS:
            self.assertTrue(any(d in m for m in manifests), d)

    def test_pinned_image_is_side_loaded_only_from_a_local_daemon_on_kind(self):
        for kind, local, loads in (("lookout-examples", "sha256:local", 1), ("lookout-examples", "", 0),
                                   ("", "sha256:local", 0)):
            c = FakeSentinelCluster()
            with mock.patch.object(cluster, "build_sentinel_image") as build, \
                    mock.patch.object(cluster, "kind_load_image") as load, \
                    mock.patch.object(cluster, "local_image_id", return_value=local):
                rec = c.setup_sentinel(sentinel_plan("lookout:examples-dev", kind), kind, "v", "c", self.LOG)
            build.assert_not_called()
            self.assertEqual(load.call_count, loads, (kind, local))
            self.assertEqual(c.deployed, ["lookout:examples-dev"])
            self.assertEqual(rec["source"], "pinned")

    def test_released_fallback_off_kind_builds_nothing(self):
        c = FakeSentinelCluster()
        with mock.patch.object(cluster, "build_sentinel_image") as build, \
                mock.patch.object(cluster, "kind_load_image") as load, \
                mock.patch.object(cluster, "local_image_id", return_value="sha256:stale"):
            rec = c.setup_sentinel(sentinel_plan("", ""), "", "v", "c", self.LOG)
        build.assert_not_called()
        load.assert_not_called()
        self.assertEqual(c.deployed, [RELEASED_SENTINEL_IMAGE])
        self.assertEqual((rec["source"], rec["running_image_id"]), ("released", "sha256:pod"))
        self.assertIn("note", rec)

    def test_refuses_a_sentinel_not_on_the_planned_image(self):
        with mock.patch.object(cluster, "local_image_id", return_value=""):
            with self.assertRaisesRegex(ClusterError, "runs 'ghcr.io/other:v0'"):
                FakeSentinelCluster(running_image="ghcr.io/other:v0").setup_sentinel(
                    sentinel_plan("ghcr.io/x:v1", ""), "", "v", "c", self.LOG)
            with self.assertRaisesRegex(ClusterError, "imageID"):
                FakeSentinelCluster(image_id="").setup_sentinel(sentinel_plan("ghcr.io/x:v1", ""), "", "v", "c",
                                                               self.LOG)

    def test_deploy_runs_sentinel_up_with_the_image_then_restarts(self):
        c = Cluster(Path("lookout"), Path("state"))
        calls = []
        with mock.patch.object(cluster, "_logged", side_effect=lambda cmd, log, timeout, env=None:
                               calls.append((cmd, env)) or True), \
                mock.patch.object(Cluster, "restart_sentinel") as restart:
            c.deploy_sentinel("lookout:triage-eval", self.LOG)
        (cmd, env), = calls
        self.assertEqual(Path(cmd[0]).relative_to(cluster.REPO_ROOT), Path("examples/sentinel/up"))
        self.assertEqual(env["LOOKOUT_IMAGE"], "lookout:triage-eval")
        restart.assert_called_once()  # a rebuilt image under the same tag changes no pod template
        with mock.patch.object(cluster, "_logged", return_value=False), \
                mock.patch.object(Cluster, "restart_sentinel"):
            with self.assertRaisesRegex(ClusterError, "examples/sentinel/up"):
                c.deploy_sentinel("lookout:triage-eval", self.LOG)

    def test_no_lookout_image_until_a_sentinel_is_set(self):
        with mock.patch.dict(os.environ, {}, clear=False):
            os.environ.pop("LOOKOUT_IMAGE", None)
            self.assertNotIn("LOOKOUT_IMAGE", Cluster(Path("lookout"), Path("state"))._script_env())

    def test_build_and_load_commands(self):
        calls = []
        with mock.patch.object(cluster, "_logged", side_effect=lambda cmd, log, timeout, env=None:
                               calls.append(cmd) or True), \
                mock.patch.object(cluster, "local_image_id", return_value="sha256:built"):
            self.assertEqual(cluster.build_sentinel_image("lookout:triage-eval", "v1-dev", "abc", self.LOG),
                             "sha256:built")
            cluster.kind_load_image("lookout:triage-eval", "lookout-examples", self.LOG)
        build, load = calls
        self.assertEqual(build[:4], ["docker", "build", "-t", "lookout:triage-eval"])
        self.assertIn("VERSION=v1-dev", build)
        self.assertIn("COMMIT=abc", build)
        self.assertEqual(build[-1], ".")
        self.assertEqual(load[0:2], ["bash", "-c"])
        self.assertIn("kind_load_image", load[2])
        self.assertEqual(load[-3:], [str(cluster.REPO_ROOT / "examples" / "lib.sh"), "lookout:triage-eval",
                                     "lookout-examples"])
        with mock.patch.object(cluster, "_logged", return_value=True), \
                mock.patch.object(cluster, "local_image_id", return_value=""):
            with self.assertRaisesRegex(ClusterError, "--sentinel-image"):
                cluster.build_sentinel_image("lookout:triage-eval", "v", "c", self.LOG)

    def test_running_sentinel_reads_live_pods_only(self):
        pods = {"items": [
            {"metadata": {"name": "new"}, "status": {"containerStatuses": [{"imageID": "sha256:new"}]}},
            {"metadata": {"name": "old", "deletionTimestamp": "2026-12-14T00:00:00Z"},
             "status": {"containerStatuses": [{"imageID": "sha256:old"}]}},
            {"metadata": {"name": "pending"}, "status": {}},
        ]}

        class Fake(Cluster):
            def kubectl(self, *args, **kw):
                return json.dumps(pods) if "pods" in args else "lookout:triage-eval"

        self.assertEqual(Fake(Path("l"), Path("s")).running_sentinel(),
                         {"image": "lookout:triage-eval", "image_id": "sha256:new"})

    def test_sentinel_version_from_its_first_log_line(self):
        class Fake(Cluster):
            log = ""

            def kubectl(self, *args, **kw):
                return self.log

        c = Fake(Path("l"), Path("s"))
        c.log = ("2026/12/14 15:37:13 lookout v0.47.0-dev (commit 54d84a8e, built 2026-12-14T15:35:05Z)\n"
                 "2026/12/14 15:37:13 distill: disabled (requires --store)\n")
        self.assertEqual(c.sentinel_version(), "lookout v0.47.0-dev (commit 54d84a8e, built 2026-12-14T15:35:05Z)")
        c.log = ""
        self.assertEqual(c.sentinel_version(), "")


def _inject(ts: str, sid: str, kind: str, payload: dict) -> str:
    body = json.dumps({"message": json.dumps(payload)})
    return f"{ts} INJECT sid={sid} kind={kind} token=tok body={body}"


class WatchTest(unittest.TestCase):
    T0 = "2026-12-15T10:00:00Z"

    def lines(self) -> list[str]:
        return [
            "2026-12-15T09:59:00.5Z SESSION-CREATE sid=old caller=x token=tok",
            _inject("2026-12-15T09:59:01.123456789Z", "old", "k8s-event", {"namespace": "lookout-demo"}),
            "2026-12-15T10:01:00Z SESSION-CREATE sid=a caller=x token=tok",
            _inject("2026-12-15T10:01:00.000000001Z", "a", "k8s-event",
                    {"kind": "workload.crashloop", "namespace": "decoy", "kind_of_object": "Pod", "name": "p",
                     "severity": "warning", "message": "crash"}),
            _inject("2026-12-15T10:03:00Z", "a", "k8s-event-followup", {"namespace": "shop"}),
            _inject("2026-12-15T10:04:30Z", "b", "k8s-event",
                    {"kind": "storm.open", "namespace": "", "severity": "critical", "enrichment": {"x": 1},
                     "context": {"members": ["shop/api-1"]}}),
            "not a stub line",
            "2026-12-15T10:05:00Z stub-daemon listening on :7777",
        ]

    def test_parse(self):
        evs = [e for e in map(watch.parse_stub_line, self.lines()) if e]
        self.assertEqual([e["verb"] for e in evs], ["SESSION-CREATE", "INJECT", "SESSION-CREATE", "INJECT",
                                                    "INJECT", "INJECT"])
        self.assertEqual(evs[1]["payload"], {"namespace": "lookout-demo"})
        self.assertEqual(evs[1]["time"].microsecond, 123456)
        self.assertEqual(evs[3]["kind"], "k8s-event")

    def test_namespaces_of(self):
        self.assertEqual(watch.namespaces_of(["Deployment/shop/api", "Node/n1", "ConfigMap/cfg/x"]), {"shop", "cfg"})

    def test_sessions_classify_and_record(self):
        evs = [e for e in map(watch.parse_stub_line, self.lines()) if e]
        t0 = watch.parse_time(self.T0)
        ss = watch.sessions(evs, {"shop"}, {"decoy"}, t0)
        self.assertEqual([(s.sid, s.cls, s.followups) for s in ss], [("a", "noise", 1), ("b", "fault", 0)])
        self.assertEqual(ss[0].followup_classes, {"fault"})
        row = watch.record("c", ss, t0, watch.parse_time("2026-12-15T10:02:00Z"), {"shop"}, {"decoy"}, 600)
        self.assertTrue(row["detected"])
        self.assertEqual(row["detect_after_s"], 270.0)
        self.assertEqual(row["detect_after_verify_s"], 150.0)
        self.assertEqual(row["opener"]["kind"], "storm.open")
        self.assertTrue(row["opener"]["enriched"])
        self.assertEqual(row["sessions"], {"fault": 1, "noise": 1, "baseline": 0})
        self.assertEqual(row["fault_in_followup_of"], {})
        self.assertIn("| c | yes | 4.5m | 2.5m | storm.open", watch.report_md([row]))

    def test_fault_only_in_followup(self):
        evs = [e for e in map(watch.parse_stub_line, self.lines()[:5]) if e]
        t0 = watch.parse_time(self.T0)
        ss = watch.sessions(evs, {"shop"}, {"decoy"}, t0)
        row = watch.record("c", ss, t0, None, {"shop"}, {"decoy"}, 600)
        self.assertFalse(row["detected"])
        self.assertEqual(row["fault_in_followup_of"]["object"], "Pod/decoy/p")
        self.assertIn("| c | in followup |", watch.report_md([row]))

    def test_chosen_prefers_critical(self):
        evs = [e for e in map(watch.parse_stub_line, [
            _inject("2026-12-15T10:00:05Z", "a", "k8s-event", {"kind": "k8s-event", "namespace": "shop"}),
            _inject("2026-12-15T10:00:40Z", "b", "k8s-event",
                    {"kind": "objectstate.endpoints_empty", "namespace": "shop", "severity": "critical",
                     "enrichment": {"bundle": "x" * 100}}),
        ]) if e]
        t0 = watch.parse_time(self.T0)
        ss = watch.sessions(evs, {"shop"}, set(), t0)
        self.assertEqual(watch.first_fault(ss).sid, "a")
        self.assertEqual(watch.chosen_fault(ss).sid, "b")
        row = watch.record("c", ss, t0, None, {"shop"}, set(), 600)
        self.assertEqual(row["detect_after_s"], 5.0)
        self.assertEqual(row["chosen_after_s"], 40.0)
        self.assertEqual(row["chosen"]["kind"], "objectstate.endpoints_empty")
        self.assertGreater(row["chosen"]["enrichment_bytes"], 100)
        self.assertIn("objectstate.endpoints_empty shop (critical, 40s, enrichment 114 B)", watch.report_md([row]))
        # No critical session: the first one on the fault.
        self.assertEqual(watch.chosen_fault(ss[:1]).sid, "a")
        self.assertIsNone(watch.critical_fault(ss[:1]))

    def test_each_digest_batch_counts(self):
        evs = [e for e in map(watch.parse_stub_line, [
            _inject("2026-12-15T10:00:30Z", "w", "watchboard.digest",
                    {"kind": "watchboard.digest", "entries": [{"namespace": "decoy"}]}),
            _inject("2026-12-15T10:03:30Z", "w", "watchboard.digest",
                    {"kind": "watchboard.digest", "entries": [{"namespace": "shop"}]}),
            _inject("2026-12-15T10:05:00Z", "w", "resolved", {"kind": "resolved", "namespace": "shop"}),
        ]) if e]
        ss = watch.sessions(evs, {"shop"}, {"decoy"}, watch.parse_time(self.T0))
        self.assertEqual([(s.sid, s.cls, s.followups) for s in ss], [("w", "noise", 0), ("w#2", "fault", 1)])
        self.assertEqual(watch.first_fault(ss).sid, "w#2")

    def test_classify_word_boundary(self):
        self.assertEqual(watch.classify({"namespace": "", "message": "shopping/x"}, {"shop"}, set()), "baseline")
        self.assertEqual(watch.classify({"namespace": "other"}, {"shop"}, set()), "baseline")
        self.assertEqual(watch.classify(None, {"shop"}, set()), "baseline")

    def test_profile_env(self):
        c = cluster.Cluster(Path("lookout"), Path("/nonexistent"))
        self.assertNotIn("SENTINEL_PROFILE", c._script_env())
        c.sentinel_profile = "production"
        self.assertEqual(c._script_env()["SENTINEL_PROFILE"], "production")
        self.assertNotIn("INJECT_MAX_BYTES", c._script_env())
        c.inject_cap = 65536
        self.assertEqual(c._script_env()["INJECT_MAX_BYTES"], "65536")


if __name__ == "__main__":
    unittest.main()


class WatchDrawsTest(unittest.TestCase):
    """--watch-draws: N independent draws per case, reps numbered across them."""

    def fake_runner(self, draws: int, watch_mode: str = "incident"):
        from types import SimpleNamespace
        calls = []
        fake = SimpleNamespace(
            args=SimpleNamespace(watch=watch_mode, watch_draws=draws, reps=2),
            out=Path("/out"),
            over_budget=lambda: False,
            run_draw=lambda case, cluster, arms, cdir, d: calls.append((cdir, d)) or ("ready" if d != 2 else "not detected by the sentinel"),
        )
        return fake, calls

    def test_draws_loop_and_status(self):
        runner = load_runner()
        cls = next(v for k, v in vars(runner).items() if isinstance(v, type) and hasattr(v, "run_draw"))
        fake, calls = self.fake_runner(3)
        fixtures: dict = {}
        case = mock.Mock()
        case.name = "c"
        cls.run_case(fake, case, None, ["a"], fixtures)
        self.assertEqual([d for _, d in calls], [1, 2, 3])
        self.assertEqual(calls[0][0], Path("/out/cases/c/draw-1"))
        self.assertTrue(fixtures["c"].startswith("2/3 draws: ready; not detected"), fixtures["c"])

    def test_one_draw_keeps_the_old_layout(self):
        runner = load_runner()
        cls = next(v for k, v in vars(runner).items() if isinstance(v, type) and hasattr(v, "run_draw"))
        for draws, mode in ((1, "incident"), (3, "")):  # draws are a --watch option only
            fake, calls = self.fake_runner(draws, mode)
            fixtures: dict = {}
            case = mock.Mock()
            case.name = "c"
            cls.run_case(fake, case, None, ["a"], fixtures)
            self.assertEqual(calls, [(Path("/out/cases/c"), 0)])
            self.assertEqual(fixtures["c"], "ready")

    def test_report_counts_draws_per_case(self):
        rows = [
            {"case": "c", "draw": 1, "detected": True, "sessions": {}},
            {"case": "c", "draw": 2, "detected": False, "sessions": {}},
            {"case": "d", "draw": 1, "detected": True, "sessions": {}},
        ]
        md = watch.report_md(rows)
        self.assertIn("| case | draw | detected |", md)
        self.assertIn("| c | 2 | no |", md)
        self.assertIn("Detected 2/3 draws", md)
        self.assertIn("Per case: c 1/2, d 1/1.", md)

    def test_flag(self):
        self.assertEqual(load_runner().build_parser().parse_args(["run"]).watch_draws, 1)
        self.assertEqual(load_runner().build_parser().parse_args(["run", "--watch-draws", "3"]).watch_draws, 3)
