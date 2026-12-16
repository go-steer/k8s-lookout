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
"""Watch-path scoring: what the sentinel opened while a case's fault was live.

The stub daemon logs every session the sentinel creates and every inject it
sends. Read with `kubectl logs --timestamps`, each line carries the time it
arrived. This module parses those lines, groups injects by session, and
classifies each session by the namespaces its payload names:

  fault     a namespace of the case's truth objects (the fault the prompt asks about)
  noise     a namespace the inject created that is not a truth namespace
            (ho4/ho5 plant unrelated failures on purpose)
  baseline  anything else (the demo app, the eval's own namespaces)
"""

from __future__ import annotations

import datetime as dt
import json
import re
from dataclasses import dataclass, field

WATCH_PROMPT = (
    "Investigate this incident. What is wrong, what is the root cause, and what evidence shows it? "
    "Say what you would change to fix it. If you find other problems in the cluster, say whether "
    "they are related."
)

_LINE = re.compile(r"^(\S+) (SESSION-CREATE|INJECT|REJECT|UNEXPECTED) (.*)$")
_FIELD = re.compile(r"(\w+)=(\S*)")


def parse_time(s: str) -> dt.datetime | None:
    """RFC3339 with up to nanoseconds (kubectl --timestamps) to an aware datetime."""
    m = re.match(r"^(\d{4}-\d\d-\d\dT\d\d:\d\d:\d\d)(?:\.(\d+))?(Z|[+-]\d\d:\d\d)$", s)
    if not m:
        return None
    frac = (m.group(2) or "0")[:6].ljust(6, "0")
    tz = "+00:00" if m.group(3) == "Z" else m.group(3)
    return dt.datetime.fromisoformat(f"{m.group(1)}.{frac}{tz}")


def parse_stub_line(line: str) -> dict | None:
    """One timestamped stub-daemon line to {time, verb, sid, kind, payload}.
    payload is the decoded inject message (a dict) or None."""
    m = _LINE.match(line.strip())
    if not m:
        return None
    t = parse_time(m.group(1))
    if t is None:
        return None
    verb, rest = m.group(2), m.group(3)
    head, _, body = rest.partition(" body=")
    fields = dict(_FIELD.findall(head))
    rec = {"time": t, "verb": verb, "sid": fields.get("sid", ""), "kind": fields.get("kind", ""), "payload": None}
    if verb == "INJECT" and body:
        try:
            outer = json.loads(body)
            msg = outer.get("message") if isinstance(outer, dict) else None
            rec["payload"] = json.loads(msg) if isinstance(msg, str) else outer
        except (json.JSONDecodeError, TypeError):
            rec["payload"] = None
    return rec


def namespaces_of(objects: tuple[str, ...] | list[str]) -> set[str]:
    """Namespaces named by Kind/namespace/name truth objects."""
    return {o.split("/")[1] for o in objects if o.count("/") == 2}


def classify(payload: dict | None, fault: set[str], noise: set[str]) -> str:
    """fault | noise | baseline, by the payload's namespace, then by any
    namespace its text mentions (storm and group payloads name members)."""
    if not payload:
        return "baseline"
    ns = payload.get("namespace") or ""
    if ns in fault:
        return "fault"
    if ns in noise:
        return "noise"
    if ns:
        return "baseline"
    text = json.dumps(payload)
    if any(re.search(rf"\b{re.escape(n)}\b", text) for n in fault):
        return "fault"
    if any(re.search(rf"\b{re.escape(n)}\b", text) for n in noise):
        return "noise"
    return "baseline"


@dataclass
class Session:
    sid: str
    opened: dt.datetime
    opener: dict | None = None
    cls: str = "baseline"
    followups: int = 0
    followup_classes: set[str] = field(default_factory=set)


def sessions(events: list[dict], fault: set[str], noise: set[str], since: dt.datetime) -> list[Session]:
    """Sessions whose first inject arrived at or after `since`, in order.
    A session's class is its opener's; followups that touch the fault are
    noted, since a fault can arrive inside a session another signal opened."""
    out: dict[str, Session] = {}
    digests: dict[str, int] = {}
    for e in events:
        if e["verb"] != "INJECT" or e["time"] < since:
            continue
        cls = classify(e["payload"], fault, noise)
        sid = e["sid"]
        if e["kind"] == "watchboard.digest":
            # The watchboard session takes a fresh batch of warnings every few
            # minutes; each batch is its own report, so it is its own entry.
            digests[sid] = digests.get(sid, 0) + 1
            if digests[sid] > 1:
                sid = f"{sid}#{digests[sid]}"
        elif digests.get(sid, 0) > 1:
            sid = f"{sid}#{digests[sid]}"  # a followup belongs to the latest batch
        s = out.get(sid)
        if s is None:
            out[sid] = Session(sid, e["time"], e["payload"], cls)
        else:
            s.followups += 1
            s.followup_classes.add(cls)
    return sorted(out.values(), key=lambda s: s.opened)


def first_fault(ss: list[Session]) -> Session | None:
    return next((s for s in ss if s.cls == "fault"), None)


def critical_fault(ss: list[Session]) -> Session | None:
    return next((s for s in ss if s.cls == "fault" and (s.opener or {}).get("severity") == "critical"), None)


def chosen_fault(ss: list[Session]) -> Session | None:
    """The session an incident run starts from: the first critical one on
    the fault, else the first on the fault. The first session is often a
    readiness blip from the fault's own rollout; a critical signal that
    follows it (endpoints empty, a storm, a capacity drop) is the page an
    on-call agent would pick up."""
    return critical_fault(ss) or first_fault(ss)


def fault_in_followup(ss: list[Session]) -> Session | None:
    return next((s for s in ss if s.cls != "fault" and "fault" in s.followup_classes), None)


def summarize_opener(p: dict | None) -> dict:
    if not p:
        return {}
    return {
        "kind": p.get("kind", ""), "reason": p.get("reason", ""), "severity": p.get("severity", ""),
        "object": "/".join(x for x in (p.get("kind_of_object", ""), p.get("namespace", ""), p.get("name", "")) if x),
        "message": (p.get("message") or "")[:240], "enriched": bool(p.get("enrichment")),
        "enrichment_bytes": len(json.dumps(p["enrichment"])) if p.get("enrichment") else 0,
        "payload_bytes": len(json.dumps(p)),
    }


def record(case: str, ss: list[Session], t_inject: dt.datetime, t_verified: dt.datetime | None,
           fault: set[str], noise: set[str], window_s: int) -> dict:
    """One watch.jsonl row."""
    def rel(t: dt.datetime | None) -> float | None:
        return None if t is None else round((t - t_inject).total_seconds(), 1)

    hit = first_fault(ss)
    chosen = chosen_fault(ss)
    joined = fault_in_followup(ss)
    return {
        "case": case,
        "fault_namespaces": sorted(fault), "noise_namespaces": sorted(noise),
        "inject_started": t_inject.isoformat(timespec="seconds"),
        "verified_after_s": rel(t_verified), "window_s": window_s,
        "detected": hit is not None,
        "detect_after_s": rel(hit.opened) if hit else None,
        "detect_after_verify_s": (round((hit.opened - t_verified).total_seconds(), 1)
                                  if hit and t_verified else None),
        "opener": summarize_opener(hit.opener) if hit else {},
        "chosen_after_s": rel(chosen.opened) if chosen else None,
        "chosen": summarize_opener(chosen.opener) if chosen else {},
        "fault_in_followup_of": summarize_opener(joined.opener) if joined and not hit else {},
        "sessions": {c: sum(1 for s in ss if s.cls == c) for c in ("fault", "noise", "baseline")},
        "timeline": [{"after_s": rel(s.opened), "class": s.cls, "followups": s.followups,
                      **summarize_opener(s.opener)} for s in ss],
    }


def report_md(rows: list[dict]) -> str:
    """A markdown table of the watch.jsonl rows."""
    draws = any(r.get("draw") for r in rows)
    lines = [
        "| case | " + ("draw | " if draws else "") + "detected | after inject | after verify | first opener | sev | handed to the arms | sessions f/n/b |",
        "|---|" + ("---|" if draws else "") + "---|---|---|---|---|---|---|",
    ]
    for r in rows:
        o = r.get("opener") or {}
        c = r.get("chosen") or {}
        handed = (f"{c.get('kind', '')} {c.get('object', '')} ({c.get('severity') or 'no severity'}, "
                  f"{_fmt_s(r.get('chosen_after_s'))}, enrichment {c.get('enrichment_bytes', 0)} B)") if c else ""
        sess = r.get("sessions", {})
        det = "yes" if r["detected"] else ("in followup" if r.get("fault_in_followup_of") else "no")
        lines.append(
            f"| {r['case']} | " + (f"{r.get('draw', '')} | " if draws else "") + f"{det} | {_fmt_s(r.get('detect_after_s'))} | {_fmt_s(r.get('detect_after_verify_s'))} "
            f"| {o.get('kind', '')} {o.get('object', '')} | {o.get('severity', '')} "
            f"| {handed} "
            f"| {sess.get('fault', 0)}/{sess.get('noise', 0)}/{sess.get('baseline', 0)} |")
    n = len(rows)
    d = sum(1 for r in rows if r["detected"])
    lines += ["", f"Detected {d}/{n}" + (" draws" if draws else "")
              + ". Sessions: f = fault namespaces, n = planted noise, b = everything else."]
    if draws:
        per: dict[str, list[bool]] = {}
        for r in rows:
            per.setdefault(r["case"], []).append(bool(r["detected"]))
        lines += ["", "Per case: " + ", ".join(f"{c} {sum(v)}/{len(v)}" for c, v in per.items()) + "."]
    return "\n".join(lines) + "\n"


def _fmt_s(v: float | None) -> str:
    if v is None:
        return ""
    return f"{v:.0f}s" if abs(v) < 120 else f"{v / 60:.1f}m"
