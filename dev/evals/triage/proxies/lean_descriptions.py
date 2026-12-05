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

"""stdio MCP proxy: `lookout mcp` with the output-field glossary moved out of
every tool description and behind an on-demand `k8s_explain_fields` tool.

Measures a candidate lookout change (DESIGN §4.4: a tool description is a
micro-skill, the glossary is progressive disclosure) without changing lookout.
Everything except tools/list and calls to the added tool is relayed verbatim.

usage: lean_descriptions.py <lookout bin> mcp [lookout mcp flags...]
"""

from __future__ import annotations

import json
import re
import subprocess
import sys
import threading

GLOSSARY = "\nFields beyond the shared envelope"
EXPLAIN = "k8s_explain_fields"
_ENTRY = re.compile(r"; (?=[a-z][a-z0-9_]* — )")

glossaries: dict[str, str] = {}
pending_lists: set = set()
out_lock = threading.Lock()


def emit(msg: dict) -> None:
    with out_lock:
        sys.stdout.write(json.dumps(msg) + "\n")
        sys.stdout.flush()


def lean(tools: list[dict]) -> list[dict]:
    for t in tools:
        desc = t.get("description", "")
        head, sep, gloss = desc.partition(GLOSSARY)
        if sep:
            glossaries[t["name"]] = (sep + gloss).strip()
            t["description"] = head + f"\nField definitions: {EXPLAIN} tool={t['name']}."
    if glossaries:
        tools.append({
            "name": EXPLAIN,
            "description": "Definitions of the output fields another lookout tool can emit. Only needed when a "
                           "field in a result is unclear; field names are usually self-explanatory.",
            "inputSchema": {"type": "object", "additionalProperties": False, "required": ["tool"], "properties": {
                "tool": {"type": "string", "enum": sorted(glossaries), "description": "the tool whose fields to explain"},
                "fields": {"type": "string", "description": "comma-separated field names; omit for all"},
            }},
        })
    return tools


def explain(args: dict) -> str:
    gloss = glossaries.get(args.get("tool", ""))
    if gloss is None:
        return f"unknown tool {args.get('tool')!r}; one of: {', '.join(sorted(glossaries))}"
    want = {f.strip() for f in str(args.get("fields", "")).split(",") if f.strip()}
    if not want:
        return gloss
    head, _, body = gloss.partition("): ")
    entries = [e for e in _ENTRY.split(body.rstrip(".")) if e.split(" — ", 1)[0] in want]
    return "\n".join(entries) or f"no such field(s) {sorted(want)} on {args['tool']}"


def pump_child(child: subprocess.Popen) -> None:
    for line in child.stdout:
        try:
            msg = json.loads(line)
        except json.JSONDecodeError:
            with out_lock:
                sys.stdout.write(line)
                sys.stdout.flush()
            continue
        if msg.get("id") in pending_lists and isinstance(msg.get("result"), dict):
            pending_lists.discard(msg["id"])
            msg["result"]["tools"] = lean(msg["result"].get("tools", []))
        emit(msg)


def main() -> int:
    child = subprocess.Popen(sys.argv[1:], stdin=subprocess.PIPE, stdout=subprocess.PIPE, text=True, bufsize=1)
    threading.Thread(target=pump_child, args=(child,), daemon=True).start()
    for line in sys.stdin:
        try:
            msg = json.loads(line)
        except json.JSONDecodeError:
            msg = None
        if isinstance(msg, dict) and msg.get("method") == "tools/list":
            pending_lists.add(msg.get("id"))
        elif isinstance(msg, dict) and msg.get("method") == "tools/call" and glossaries and \
                msg.get("params", {}).get("name") == EXPLAIN:
            # Only when the proxy added the tool: a lookout that serves it
            # natively (#878) has no inline glossary to capture, so the call
            # goes to lookout.
            text = explain(msg["params"].get("arguments") or {})
            emit({"jsonrpc": "2.0", "id": msg.get("id"),
                  "result": {"content": [{"type": "text", "text": text}], "isError": False}})
            continue
        child.stdin.write(line)
        child.stdin.flush()
    child.stdin.close()
    return child.wait()


if __name__ == "__main__":
    sys.exit(main())
