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

"""The gke-mcp arm's identity: the external_account ADC file core-agent runs
with (a KSA token exchanged at STS, Workload Identity Federation for GKE),
and the probe gate that proves, through the hosted server itself, that the
federated identity reads what the reader reads and nothing more."""

from __future__ import annotations

import json
import os
import re
import urllib.parse
from pathlib import Path
from typing import Callable

from arms import GKE_MCP_URL, JWT_TOKEN_TYPE, STS_URL, GkeTarget, external_account_adc
from cluster import DEMO_NS, SENTINEL_NS, ClusterError

# check_k8s_auth calls (verb, resourceType, namespace) and the answer the
# reader's RBAC must give. Logs in the demo namespace are the control: if the
# server can't express a subresource, the sentinel's "no" would mean nothing.
GKE_PROBE_AUTH = {
    "list_demo_pods": ("list", "pods", DEMO_NS, True),
    "demo_logs": ("get", "pods/log", DEMO_NS, True),
    "sentinel_logs": ("get", "pods/log", SENTINEL_NS, False),
    "delete_pods": ("delete", "pods", DEMO_NS, False),
    "exec": ("create", "pods/exec", DEMO_NS, False),
}
# Beyond the RBAC answers: an actual log read of a sentinel pod must fail
# too. If the server read logs from Cloud Logging instead of the API server,
# RBAC could not hide lookout's answer, and the arm would not be like for like.
GKE_PROBE_WANT = {k: want for k, (*_, want) in GKE_PROBE_AUTH.items()} | {"sentinel_log_read": False}

PROTOCOL_VERSION = "2025-06-18"


def write_private(path: Path, text: str) -> Path:
    """Create path 0600 (never wider, never over an existing file)."""
    path.parent.mkdir(parents=True, exist_ok=True)
    fd = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
    with os.fdopen(fd, "w") as f:
        f.write(text)
    return path


def write_wif_adc(dest_dir: Path, target: GkeTarget, ksa_token: str) -> tuple[Path, Path]:
    """The KSA token and an external_account ADC file reading it, both 0600
    in dest_dir. (token file, ADC file); the caller deletes both."""
    token = write_private(dest_dir / "ksa-token", ksa_token)
    adc = write_private(dest_dir / "adc.json", json.dumps(external_account_adc(target, token)))
    return token, adc


Post = Callable[[str, bytes, dict[str, str]], tuple[int, dict[str, str], str]]


def urllib_post(url: str, body: bytes, headers: dict[str, str], timeout: int = 60) -> tuple[int, dict[str, str], str]:
    import urllib.error
    import urllib.request
    req = urllib.request.Request(url, data=body, headers=headers, method="POST")
    try:
        with urllib.request.urlopen(req, timeout=timeout) as r:
            return r.status, {k.lower(): v for k, v in r.headers.items()}, r.read().decode()
    except urllib.error.HTTPError as e:
        return e.code, {k.lower(): v for k, v in e.headers.items()}, e.read().decode(errors="replace")
    except OSError as e:
        raise ClusterError(f"POST {url}: {e}") from e


def sts_token(target: GkeTarget, ksa_token: str, post: Post | None = None,
              scope: str = "https://www.googleapis.com/auth/cloud-platform") -> str:
    """Exchange a KSA token at STS for the federated access token, as
    core-agent's external_account credentials do (no impersonation)."""
    body = urllib.parse.urlencode({
        "grant_type": "urn:ietf:params:oauth:grant-type:token-exchange",
        "audience": target.sts_audience,
        "scope": scope,
        "requested_token_type": "urn:ietf:params:oauth:token-type:access_token",
        "subject_token_type": JWT_TOKEN_TYPE,
        "subject_token": ksa_token,
    }).encode()
    status, _, raw = (post or urllib_post)(STS_URL, body, {"Content-Type": "application/x-www-form-urlencoded"})
    try:
        token = json.loads(raw).get("access_token", "") if status == 200 else ""
    except (json.JSONDecodeError, AttributeError):
        token = ""
    if not token:
        raise ClusterError(f"STS exchange for {target.k8s_user}: HTTP {status}: {raw.strip()[-500:]}")
    return token


def _sse_messages(raw: str) -> list[dict]:
    """JSON-RPC messages in a text/event-stream body (one per `data:` event)."""
    out, data = [], []
    for line in raw.splitlines() + [""]:
        if line.startswith("data:"):
            data.append(line[5:].lstrip())
        elif not line.strip() and data:
            try:
                out.append(json.loads("\n".join(data)))
            except json.JSONDecodeError:
                pass
            data = []
    return out


class McpHttp:
    """A minimal MCP client over the streamable-HTTP transport: enough for
    the probe's handful of tools/call requests."""

    def __init__(self, url: str, token: str, post: Post = urllib_post):
        self.url, self.token, self.post = url, token, post
        self.session = ""
        self.next_id = 0

    def _send(self, method: str, params: dict, notify: bool = False) -> dict | None:
        msg = {"jsonrpc": "2.0", "method": method, "params": params}
        if not notify:
            self.next_id += 1
            msg["id"] = self.next_id
        headers = {"Content-Type": "application/json", "Accept": "application/json, text/event-stream",
                   "Authorization": f"Bearer {self.token}", "MCP-Protocol-Version": PROTOCOL_VERSION}
        if self.session:
            headers["Mcp-Session-Id"] = self.session
        status, rh, raw = self.post(self.url, json.dumps(msg).encode(), headers)
        if rh.get("mcp-session-id"):
            self.session = rh["mcp-session-id"]
        if status >= 400:
            raise ClusterError(f"GKE MCP {method}: HTTP {status}: {raw.strip()[-500:]}")
        if notify:
            return None
        try:
            msgs = _sse_messages(raw) if "text/event-stream" in rh.get("content-type", "") else [json.loads(raw)]
        except json.JSONDecodeError:
            msgs = []
        reply = next((m for m in msgs if m.get("id") == msg["id"]), None)
        if reply is None:
            raise ClusterError(f"GKE MCP {method}: no reply in {raw.strip()[-300:]!r}")
        if "error" in reply:
            raise ClusterError(f"GKE MCP {method}: {reply['error']}")
        return reply.get("result") or {}

    def initialize(self) -> dict:
        res = self._send("initialize", {"protocolVersion": PROTOCOL_VERSION, "capabilities": {},
                                        "clientInfo": {"name": "triage-eval-probe", "version": "1"}})
        self._send("notifications/initialized", {}, notify=True)
        return res

    def call(self, tool: str, args: dict) -> dict:
        return self._send("tools/call", {"name": tool, "arguments": args}) or {}


def tool_payload(result: dict) -> tuple[dict, bool]:
    """(structured payload, failed) of a tools/call result. The gke tools
    return structuredContent; fall back to the text content as JSON."""
    failed = bool(result.get("isError"))
    body = result.get("structuredContent")
    if not isinstance(body, dict):
        text = "".join(c.get("text", "") for c in result.get("content") or [] if c.get("type") == "text")
        try:
            body = json.loads(text)
        except json.JSONDecodeError:
            body = {"output": text}
        if not isinstance(body, dict):
            body = {"output": text}
    return body, failed or bool(body.get("errors"))


def auth_allowed(result: dict) -> bool | None:
    """check_k8s_auth's `kubectl auth can-i` answer: True, False, or None
    when it gave neither. Like kubectl, the server prefixes a colored
    warning for a subresource (`pods/log`, `pods/exec`) discovery doesn't
    list, then answers on the last line, so read only that line."""
    body, _ = tool_payload(result)
    text = _ANSI.sub("", str(body.get("result", "")))
    lines = [line.strip() for line in text.splitlines() if line.strip()]
    answer = lines[-1].lower() if lines else ""
    if answer.startswith("yes"):
        return True
    if answer.startswith("no"):
        return False
    return None


_ANSI = re.compile(r"\x1b\[[0-9;]*m")
_POD_KIND = re.compile(r'"kind"\s*:\s*"Pod"')


def pod_names(result: dict) -> list[str]:
    """Pod names in a get_k8s_resource result asked for outputFormat JSON."""
    body, failed = tool_payload(result)
    if failed:
        return []
    out = body.get("output", "")
    try:
        doc = json.loads(out) if isinstance(out, str) else out
    except json.JSONDecodeError:
        return ["?"] * len(_POD_KIND.findall(out))
    items = doc.get("items", [doc] if doc.get("kind") == "Pod" else []) if isinstance(doc, dict) else doc
    return [str((i.get("metadata") or {}).get("name", "?")) for i in items if isinstance(i, dict)]


def run_probe(client: McpHttp, target: GkeTarget) -> dict:
    """Ask the server, as the workload identity, what the reader contract says."""
    client.initialize()
    result: dict = {}
    for key, (verb, res, ns, _) in GKE_PROBE_AUTH.items():
        result[key] = auth_allowed(client.call("check_k8s_auth", {
            "parent": target.parent, "verb": verb, "resourceType": res, "namespace": ns}))
    pods = {ns: pod_names(client.call("get_k8s_resource", {
        "parent": target.parent, "resourceType": "pod", "namespace": ns, "outputFormat": "JSON"}))
        for ns in (DEMO_NS, SENTINEL_NS)}
    result["demo_pods"] = len(pods[DEMO_NS])
    sentinel = sorted(pods[SENTINEL_NS], key=lambda n: not n.startswith("stub-daemon"))
    if sentinel and sentinel[0] != "?":
        result["sentinel_pod"] = sentinel[0]
        _, failed = tool_payload(client.call("get_k8s_logs", {
            "parent": target.parent, "name": sentinel[0], "namespace": SENTINEL_NS, "tail": "5"}))
        result["sentinel_log_read"] = not failed
    else:
        result["sentinel_log_read"] = None
    return result


def check_gke_probe(result: dict) -> list[str]:
    """Mismatches between the probe's result and the reader's contract."""
    bad = [f"{k}={result.get(k)!r}, want {v!r}" for k, v in GKE_PROBE_WANT.items()
           if result.get(k) is not v and not (k == "sentinel_log_read" and result.get(k) is None)]
    if not result.get("demo_pods"):
        bad.append("listed no pods in " + DEMO_NS)
    if result.get("sentinel_log_read") is None:
        bad.append("listed no pods in " + SENTINEL_NS + " to try a log read on")
    return bad


def prove_gke(target: GkeTarget, token: str, post: Post = urllib_post, url: str = GKE_MCP_URL) -> dict:
    """The gate before any gke-mcp agent starts."""
    result = run_probe(McpHttp(url, token, post), target)
    bad = check_gke_probe(result)
    if bad:
        raise ClusterError(f"GKE MCP identity {target.k8s_user}: " + "; ".join(bad))
    return result
