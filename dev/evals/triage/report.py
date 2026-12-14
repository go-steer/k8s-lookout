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

"""Aggregate results.jsonl rows into summary.json and report.md."""

from __future__ import annotations

import json
import re
import statistics
from collections import defaultdict
from pathlib import Path


def load_rows(path: Path) -> list[dict]:
    rows = {}
    for line in path.read_text().splitlines():
        if line.strip():
            r = json.loads(line)
            rows[r["run"]] = r  # a re-grade appends a newer row for the same run
    return list(rows.values())


def _mean(xs):
    xs = [x for x in xs if x is not None]
    return round(statistics.fmean(xs), 3) if xs else None


def _median(xs):
    xs = [x for x in xs if x is not None]
    return round(statistics.median(xs), 3) if xs else None


_SPLIT = re.compile(r"\|\||&&|;|\|")

# client-go calls that send a request: typed/dynamic List/Get/Watch, a raw
# request's Do/DoRaw/Stream (GetLogs only builds one), discovery.
_API_CALL = re.compile(r"\.(?:List|Get|Watch|Do|DoRaw|Stream|ServerVersion|ServerGroups|ServerGroupsAndResources|"
                       r"ServerPreferredResources|ServerResourcesForGroupVersion)\(")
_GO_COMMENT = re.compile(r"//[^\n]*")


def kode_api_calls(inp: dict) -> int:
    """API request call sites in an execute_go_code program: a static lower
    bound. One `GetLogs(...).DoRaw` inside a loop over ten pods is one."""
    files = inp.get("files") if isinstance(inp.get("files"), dict) else {}
    src = "\n".join([str(inp.get("code") or "")] + [str(v) for v in files.values()])
    return len(_API_CALL.findall(_GO_COMMENT.sub("", src)))


def operations(tool_calls: list[dict]) -> int:
    """Cluster reads actually executed. One shell tool call can chain several
    (`kubectl get pods; kubectl get events | tail`), so count each kubectl /
    lookout invocation in it; one kode-gopher program can make many, so count
    its client-go request call sites (at least one); a kode-gopher docs or
    auth lookup reads no cluster and is none; any other MCP call (a gke-mcp
    tool call included) or skill call is one; a denied call is none."""
    n = 0
    for t in tool_calls:
        if t["denied"] or t["kind"] == "kode-other":
            continue
        if t["kind"] == "kode-exec":
            n += kode_api_calls(t["input"]) or 1
        elif t["kind"] in ("kubectl", "lookout-cli") or t["name"] == "Bash":
            segs = [s.strip().split(maxsplit=1) for s in _SPLIT.split(str(t["input"].get("command", "")))]
            n += sum(1 for s in segs if s and s[0].rsplit("/", 1)[-1] in ("kubectl", "lookout")) or 1
        else:
            n += 1
    return n


def arm_stats(rows: list[dict]) -> dict:
    n = len(rows)
    passed = [r for r in rows if r["grade"]["passed"]]
    calls = [len(r["result"]["tool_calls"]) for r in rows]
    lookout_calls = sum(1 for r in rows for t in r["result"]["tool_calls"] if t["kind"].startswith("lookout"))
    all_calls = sum(calls)
    cost = [r["result"]["cost_usd"] for r in rows]
    return {
        "runs": n,
        "passed": len(passed),
        "pass_rate": round(len(passed) / n, 3) if n else None,
        "fact_recall": _mean([r["grade"]["fact_recall"] for r in rows]),
        "critical_recall": _mean([r["grade"]["critical_recall"] for r in rows]),
        "wrong_rate": round(sum(bool(r["grade"]["asserted_wrong"]) for r in rows) / n, 3) if n else None,
        "turns_mean": _mean([r["result"]["turns"] for r in rows]),
        "operations_mean": _mean([operations(r["result"]["tool_calls"]) for r in rows]),
        "tool_calls_mean": _mean(calls),
        "tool_calls_median": _median(calls),
        "tool_output_chars_mean": _mean([sum(t["output_chars"] for t in r["result"]["tool_calls"]) for r in rows]),
        "lookout_call_share": round(lookout_calls / all_calls, 3) if all_calls else 0.0,
        "denied_calls": sum(t["denied"] for r in rows for t in r["result"]["tool_calls"]),
        "input_tokens_mean": _mean([r["result"]["input_tokens"] + r["result"]["cache_read_tokens"]
                                    + r["result"]["cache_write_tokens"] for r in rows]),
        "output_tokens_mean": _mean([r["result"]["output_tokens"] for r in rows]),
        "cost_usd_mean": _mean(cost),
        "cost_usd_total": round(sum(cost), 4),
        "cost_per_pass_usd": round(sum(cost) / len(passed), 4) if passed else None,
        "duration_s_mean": _mean([r["result"]["duration_s"] for r in rows]),
        "flagged_runs": sum(1 for r in rows if r["grade"]["flags"]),
    }


def summarize(rows: list[dict], meta: dict) -> dict:
    by_arm = defaultdict(list)
    by_case_arm = defaultdict(list)
    for r in rows:
        by_arm[r["arm"]].append(r)
        by_case_arm[(r["case"], r["arm"])].append(r)
    arms = [a for a in meta.get("arms", []) if a in by_arm] + sorted(set(by_arm) - set(meta.get("arms", [])))
    cases = sorted({r["case"] for r in rows})
    matrix = {
        c: {a: {"passed": sum(r["grade"]["passed"] for r in by_case_arm[(c, a)]),
                "runs": len(by_case_arm[(c, a)]),
                "fact_recall": _mean([r["grade"]["fact_recall"] for r in by_case_arm[(c, a)]])}
            for a in arms if by_case_arm[(c, a)]}
        for c in cases
    }
    return {
        "meta": meta,
        "arms": {a: arm_stats(by_arm[a]) for a in arms},
        "matrix": matrix,
        "judge_cost_usd": round(sum(r["grade"].get("judge_cost_usd", 0.0) for r in rows), 4),
        "failures": [
            {"run": r["run"], "case": r["case"], "arm": r["arm"], "rep": r["rep"],
             "reason": r["grade"]["reason"] or ("flags: " + ",".join(r["grade"]["flags"])),
             "notes": r["grade"]["notes"]}
            for r in sorted(rows, key=lambda r: r["run"]) if not r["grade"]["passed"]
        ],
        "fixtures": meta.get("fixtures", {}),
    }


def _fmt(v, pct=False, money=False):
    if v is None:
        return "–"
    if pct:
        return f"{v * 100:.0f}%"
    if money:
        return f"${v:.3f}"
    if isinstance(v, float):
        return f"{v:,.0f}" if abs(v) >= 1000 else f"{v:.1f}".rstrip("0").rstrip(".")
    return f"{v:,}" if isinstance(v, int) and abs(v) >= 1000 else str(v)


def render(summary: dict) -> str:
    m = summary["meta"]
    arms = list(summary["arms"])
    sentinel = m.get("sentinel_image")  # absent in runs from before #920
    out = [
        f"# Triage eval — {m.get('run_id', '')}",
        "",
        f"- lookout: `{m.get('lookout_version', '?')}` @ `{m.get('git_sha', '?')}`"
        + (" (dirty)" if m.get("git_dirty") else ""),
        *([f"- sentinel: `{sentinel.get('version') or '?'}` from `{sentinel.get('image', '?')}`"
           f" ({sentinel.get('source', '?')}) · ran `{sentinel.get('running_image_id', '?')}`"] if sentinel else []),
        f"- harness: {m.get('harness', '?')} `{m.get('harness_version', '?')}` · model `{m.get('model_resolved') or m.get('model', '?')}`"
        f" · judge `{m.get('judge_model', '?')}`",
        f"- cases: {len(summary['matrix'])} · reps: {m.get('reps', '?')} · date: {m.get('started', '?')}",
        f"- agent spend ${sum(s['cost_usd_total'] for s in summary['arms'].values()):.2f}"
        f" · judge spend ${summary['judge_cost_usd']:.2f}",
        "",
        "A run passes when the judge finds every critical fact and no wrong conclusion in the final answer.",
        "Small n: treat differences of a run or two as noise.",
        "",
        "## By arm",
        "",
        "| metric | " + " | ".join(arms) + " |",
        "| --- | " + " | ".join("---" for _ in arms) + " |",
    ]
    rows = [
        ("pass rate", "pass_rate", dict(pct=True)),
        ("passed / runs", None, {}),
        ("fact recall", "fact_recall", dict(pct=True)),
        ("critical-fact recall", "critical_recall", dict(pct=True)),
        ("asserted a wrong conclusion", "wrong_rate", dict(pct=True)),
        ("model turns (mean)", "turns_mean", {}),
        ("cluster reads executed (mean)", "operations_mean", {}),
        ("tool calls (mean)", "tool_calls_mean", {}),
        ("tool output chars read (mean)", "tool_output_chars_mean", {}),
        ("lookout share of calls", "lookout_call_share", dict(pct=True)),
        ("denied calls (total)", "denied_calls", {}),
        ("input tokens (mean)", "input_tokens_mean", {}),
        ("output tokens (mean)", "output_tokens_mean", {}),
        ("cost / run", "cost_usd_mean", dict(money=True)),
        ("cost / pass", "cost_per_pass_usd", dict(money=True)),
        ("wall time s (mean)", "duration_s_mean", {}),
        ("flagged runs", "flagged_runs", {}),
    ]
    for label, key, fmt in rows:
        if key is None:
            cells = [f"{summary['arms'][a]['passed']}/{summary['arms'][a]['runs']}" for a in arms]
        else:
            cells = [_fmt(summary["arms"][a][key], **fmt) for a in arms]
        out.append(f"| {label} | " + " | ".join(cells) + " |")
    out += ["", "## By case (passed/runs · fact recall)", "",
            "| case | " + " | ".join(arms) + " |",
            "| --- | " + " | ".join("---" for _ in arms) + " |"]
    for c, cells in summary["matrix"].items():
        row = []
        for a in arms:
            x = cells.get(a)
            row.append("–" if not x else f"{x['passed']}/{x['runs']} · {_fmt(x['fact_recall'], pct=True)}")
        out.append(f"| {c} | " + " | ".join(row) + " |")
    if summary["fixtures"]:
        bad = {c: s for c, s in summary["fixtures"].items() if s != "ready"}
        if bad:
            out += ["", "## Fixtures that did not run", ""]
            out += [f"- **{c}**: {s}" for c, s in sorted(bad.items())]
    if summary["failures"]:
        out += ["", "## Failed runs", "", "| run | reason | judge notes |", "| --- | --- | --- |"]
        for f in summary["failures"]:
            notes = f["notes"].replace("|", "\\|").replace("\n", " ")
            out.append(f"| `{f['run']}` | {f['reason']} | {notes} |")
    return "\n".join(out) + "\n"


def write(out_dir: Path) -> dict:
    meta = json.loads((out_dir / "meta.json").read_text())
    rows = load_rows(out_dir / "results.jsonl") if (out_dir / "results.jsonl").exists() else []
    s = summarize(rows, meta)
    (out_dir / "summary.json").write_text(json.dumps(s, indent=2) + "\n")
    (out_dir / "report.md").write_text(render(s))
    return s
