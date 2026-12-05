#!/usr/bin/env bash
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

# Assertion helpers for the CLI UAT layer (docs/testing/cli-uat.md).
#
# examples/lib.sh is about *provoking* signals — break a workload, wait
# for the sentinel to notice. This file is about *reading*: run a
# read-path command, then make claims about its exit code, its stdout,
# and the shape of what it printed. The two are sourced together by
# examples/uat; nothing here duplicates a helper from there.
#
# The unit is a check, not a test binary: every uat_* assertion records
# a PASS or a FAIL and RETURNS, so one broken command reports one
# failure instead of aborting the run. That is deliberate — a UAT run
# that stops at the first failure tells you about one command, and the
# question this layer answers is "which of the 34 are wrong".

# ---- tiers ----------------------------------------------------------------

# The tier this run is allowed to reach (docs/testing/cli-uat.md §
# Environment tiers). A case tagged above it is SKIPPED and counted,
# never silently dropped — a kind run must be able to say what it did
# not cover.
UAT_TIER="${UAT_TIER:-T0}"

uat_tier_enabled() {
  local want="$1"
  [[ "${want#T}" -le "${UAT_TIER#T}" ]]
}

# ---- tallies --------------------------------------------------------------

UAT_PASS=0
UAT_FAIL=0
UAT_SKIP=0
UAT_FAILURES=()
UAT_SKIPS=()

# uat_ok <description> — record a passing check.
uat_ok() {
  UAT_PASS=$((UAT_PASS + 1))
  printf '  \033[32m✓\033[0m %s\n' "$1"
}

# uat_bad <description> [evidence...] — record a failing check. The
# evidence lines are printed indented under it AND kept for the final
# summary, so a 34-command run does not make you scroll back.
uat_bad() {
  local desc="$1"
  shift
  UAT_FAIL=$((UAT_FAIL + 1))
  UAT_FAILURES+=("$desc")
  printf '  \033[31m✗\033[0m %s\n' "$desc" >&2
  # Per LINE, not per argument. Evidence is routinely a multi-line blob
  # (a diff, a tail of stderr) passed as one argument, and capping the
  # argument threw away everything after the first 300 characters — in
  # #367 that was the entire right-hand side of the diff, leaving a
  # failure that named a difference and then declined to show it.
  local arg line
  for arg in "$@"; do
    while IFS= read -r line; do
      printf '      %s\n' "${line:0:300}" >&2
    done <<<"$arg"
  done
}

# uat_skipped <description> <why> — record a check this tier cannot run.
uat_skipped() {
  UAT_SKIP=$((UAT_SKIP + 1))
  UAT_SKIPS+=("$1 — $2")
  printf '  \033[33m∅\033[0m %s (%s)\n' "$1" "$2"
}

# uat_section <title> — visual grouping only.
uat_section() {
  printf '\n\033[1m── %s ──\033[0m\n' "$1"
}

# ---- running a command ----------------------------------------------------

# uat_run <lookout args...> — run a read-path command, capturing its
# three outputs into globals for the assertions below:
#
#   UAT_OUT  stdout, verbatim
#   UAT_ERR  stderr, verbatim
#   UAT_RC   exit status
#   UAT_CMD  the invocation, for failure messages
#
# stdout and stderr are captured SEPARATELY rather than merged, because
# half the contract (§4.2 stdout purity) is a claim about which stream a
# line went to. Merging them would make that claim untestable.
uat_run() {
  UAT_CMD="lookout $*"
  local err_file
  err_file="$(mktemp)"
  set +e
  UAT_OUT="$(run_lookout "$@" 2>"$err_file")"
  UAT_RC=$?
  set -e
  UAT_ERR="$(cat "$err_file")"
  rm -f "$err_file"
}

# ---- assertions on the last uat_run ---------------------------------------

# The §4.2 exit-code contract: 0 = data, 1 = runtime error, 2 = usage
# error. Note that "no findings" is exit 0 — an empty result is data.
uat_expect_exit() {
  local want="$1" desc="${2:-$UAT_CMD → exit $1}"
  if [[ "$UAT_RC" == "$want" ]]; then
    uat_ok "$desc"
    return 0
  fi
  uat_bad "$desc" "got exit $UAT_RC, want $want" "stdout: ${UAT_OUT:-<empty>}" "stderr: ${UAT_ERR:-<empty>}"
  return 1
}

# Every read command ends with `scanned=N findings=N elapsed=D`, and
# that line is on STDOUT (it is payload, not diagnostics). Extra keys
# after elapsed= are allowed and expected — exempt=, context=,
# unavailable=, skipped_no_subject= are all documented summary keys.
uat_expect_summary_line() {
  local desc="${1:-$UAT_CMD → summary line}"
  local last
  last="$(tail -n1 <<<"$UAT_OUT")"
  if [[ "$last" =~ ^scanned=[0-9]+\ findings=[0-9]+\ elapsed=[^\ ]+ ]]; then
    uat_ok "$desc"
    return 0
  fi
  uat_bad "$desc" "last stdout line: ${last:-<empty>}"
  return 1
}

# stdout purity: with stderr discarded, every stdout line is payload.
# A logfmt payload line starts with `kind=`; the final line is the
# summary. Anything else — a warning, a progress note, a stray print —
# is a contract violation, because stdout is what a pipeline consumes.
uat_expect_stdout_pure() {
  local desc="${1:-$UAT_CMD → stdout is payload only}"
  local bad=()
  local n=0 total
  total="$(wc -l <<<"$UAT_OUT")"
  while IFS= read -r line; do
    n=$((n + 1))
    [[ -z "$line" ]] && continue
    # The last line is the summary, checked separately.
    ((n == total)) && continue
    [[ "$line" == kind=* ]] && continue
    bad+=("line $n: $line")
  done <<<"$UAT_OUT"
  if ((${#bad[@]} == 0)); then
    uat_ok "$desc"
    return 0
  fi
  uat_bad "$desc" "${bad[@]}"
  return 1
}

# --format=json: every line parses as an object. The format is
# newline-delimited JSON (one record per line), NOT a JSON array —
# asserting `jq .` over the whole blob would pass on a single record
# and fail on two, which is the wrong test.
uat_expect_json() {
  local desc="${1:-$UAT_CMD → newline-delimited JSON}"
  local n=0 bad=()
  while IFS= read -r line; do
    n=$((n + 1))
    [[ -z "$line" ]] && continue
    if ! jq -e . >/dev/null 2>&1 <<<"$line"; then
      bad+=("line $n is not JSON: ${line:0:160}")
    fi
  done <<<"$UAT_OUT"
  if ((${#bad[@]} == 0)) && ((n > 0)); then
    uat_ok "$desc"
    return 0
  fi
  ((n == 0)) && bad+=("no output at all")
  uat_bad "$desc" "${bad[@]}"
  return 1
}

# uat_expect_stdout <extended-regexp> [description]
uat_expect_stdout() {
  local pattern="$1" desc="${2:-$UAT_CMD → /$1/}"
  if grep -Eq -- "$pattern" <<<"$UAT_OUT"; then
    uat_ok "$desc"
    return 0
  fi
  uat_bad "$desc" "stdout did not match /$pattern/" "${UAT_OUT:-<empty>}"
  return 1
}

# uat_refute_stdout <extended-regexp> [description] — the assertion
# that carries the secret-safety contract, so its failure message
# deliberately does NOT echo the matching line.
uat_refute_stdout() {
  local pattern="$1" desc="${2:-$UAT_CMD → NOT /$1/}"
  if grep -Eq -- "$pattern" <<<"$UAT_OUT"; then
    uat_bad "$desc" "stdout matched /$pattern/ (match withheld — it may be the secret)"
    return 1
  fi
  uat_ok "$desc"
  return 0
}

# uat_expect_stderr <extended-regexp> [description] — for the loud-skip
# and refusal messages, which are diagnostics and belong on stderr.
uat_expect_stderr() {
  local pattern="$1" desc="${2:-$UAT_CMD → stderr /$1/}"
  if grep -Eq -- "$pattern" <<<"$UAT_ERR"; then
    uat_ok "$desc"
    return 0
  fi
  uat_bad "$desc" "stderr did not match /$pattern/" "${UAT_ERR:-<empty>}"
  return 1
}

# ---- fixtures -------------------------------------------------------------

# Some commands have nothing to say about a healthy cluster: `state
# webhooks` on a stock kind cluster is a correct `findings=0`, and a
# check that only ever sees findings=0 is not testing the command. Those
# cases inject a fixture from examples/scenarios/ first.
#
# Every injected fixture is pushed onto a stack the DRIVER reverts on
# exit (examples/uat), not the case — a case that dies mid-way must not
# leave a dead admission webhook or a broken Deployment behind for the
# next run to trip over. Reverts run in reverse order, and a failing
# revert is loud but does not stop the others.
UAT_FIXTURES=()

# Fixtures whose inject FAILED. Kept separately from UAT_FIXTURES,
# which is the revert stack: a half-applied fixture still needs
# reverting, and a second caller still needs to be told no.
UAT_FIXTURES_FAILED=()

# uat_fixture <name> — inject examples/scenarios/<name> and register its
# revert. Returns non-zero if the inject failed, so a case can report
# one failure instead of asserting against a fixture that never landed.
uat_fixture() {
  local name="$1" dir already dir_log
  dir="$(examples_root)/scenarios/$name"
  if [[ ! -x "$dir/inject" ]]; then
    uat_bad "fixture $name → inject" "no executable $dir/inject"
    return 1
  fi
  # Idempotent within a run: two cases may need the same fixture, and
  # the second one's precondition is already satisfied. Re-injecting
  # would also push a second revert onto the stack and run it against
  # a namespace the first revert already deleted.
  #
  # The verdict is cached, not just the attempt. Caching only "we tried
  # this one" would make the SECOND caller of a fixture that failed to
  # inject proceed as though it had landed, and every assertion in that
  # section would then fail one at a time against an empty namespace —
  # a page of red that all means the same thing, with the actual cause
  # scrolled off the top.
  for already in ${UAT_FIXTURES[@]+"${UAT_FIXTURES[@]}"}; do
    [[ "$already" == "$name" ]] && return 0
  done
  for already in ${UAT_FIXTURES_FAILED[@]+"${UAT_FIXTURES_FAILED[@]}"}; do
    [[ "$already" == "$name" ]] && return 1
  done
  # Registered BEFORE running, not after: a half-applied inject still
  # has objects to clean up.
  UAT_FIXTURES+=("$name")
  dir_log="$(mktemp)"
  if ! "$dir/inject" >"$dir_log" 2>&1; then
    UAT_FIXTURES_FAILED+=("$name")
    uat_bad "fixture $name → inject" \
      "$dir/inject failed; last lines below, or re-run it by hand" \
      "$(tail -n 3 "$dir_log" | tr '\n' '|')"
    rm -f "$dir_log"
    return 1
  fi
  rm -f "$dir_log"
  return 0
}

# uat_fixtures_revert — called from the driver's EXIT trap.
uat_fixtures_revert() {
  local i name dir
  for ((i = ${#UAT_FIXTURES[@]} - 1; i >= 0; i--)); do
    name="${UAT_FIXTURES[$i]}"
    dir="$(examples_root)/scenarios/$name"
    printf '▸ reverting fixture: %s\n' "$name"
    "$dir/revert" >/dev/null 2>&1 ||
      printf '  ⚠ revert failed for %s — run %s by hand\n' "$name" "$dir/revert" >&2
  done
  UAT_FIXTURES=()
  UAT_FIXTURES_FAILED=()
}

# ---- the command registry -------------------------------------------------

# Ambient auth/fleet auto-scope env vars stripped from UAT `lookout mcp`
# invocations so a caller's shell (e.g. an Agent Substrate task or a
# workstation with LOOKOUT_CLUSTERS_FROM set) cannot flip single-cluster
# UAT checks into multi-cluster mode.
UAT_MCP_CLEAN_ENV=(
  -u LOOKOUT_GOOGLE_AUTH
  -u CORE_AGENT_GOOGLE_AUTH
  -u MAST_GOOGLE_AUTH
  -u CREDENTIAL_PROXY_URL
  -u LOOKOUT_CLUSTERS_FROM
)

# uat_mcp_clean <args...> — run `lookout mcp` in the foreground with
# ambient auth/fleet auto-scope env vars stripped. Background servers
# should exec `env "${UAT_MCP_CLEAN_ENV[@]}" "$bin" mcp ... &` directly
# so `$!` is the server PID rather than a wrapper subshell.
uat_mcp_clean() {
  env "${UAT_MCP_CLEAN_ENV[@]}" "$(lookout_bin)" mcp "$@"
}

# uat_run_mcp <args...> — uat_run for `lookout mcp` under uat_mcp_clean.
uat_run_mcp() {
  UAT_CMD="lookout mcp $*"
  local err_file
  err_file="$(mktemp)"
  set +e
  UAT_OUT="$(uat_mcp_clean "$@" 2>"$err_file")"
  UAT_RC=$?
  set -e
  UAT_ERR="$(cat "$err_file")"
  rm -f "$err_file"
}

# uat_read_commands — every read-path check, as its CLI command path,
# one per line ("state edges", "triage delta", …).
#
# Derived from `mcp --store=/dev/null --exemptions=/dev/null --list-tools`,
# which prints the full non-privileged tool registry: the same source the
# MCP server, the site Reference pages and `--help` are generated from.
# Bare `mcp --list-tools` omits server-flag-gated tools (`k8s_findings_diff`
# without `--store`, `k8s_audit_exemptions` without `--exemptions`; #867,
# docs/DESIGN.md §4.3); passing `/dev/null` enumerates every read-path CLI
# command without opening either file (`--list-tools` exits before serve).
# A hand-written list here would go stale the first time someone adds a
# command, and the whole point of this layer is to be the thing that notices.
# k8s_explain_fields is skipped: it is server-native (it serves the output
# glossaries, #878), not a CLI command.
uat_read_commands() {
  uat_mcp_clean --store=/dev/null --exemptions=/dev/null --list-tools 2>/dev/null |
    awk '$1 ~ /^k8s_/ && $1 != "k8s_explain_fields" { $1=""; $2=""; sub(/^ +/, ""); print }'
}

# uat_accepts_flag <command...> <flag> — does this command's --help
# advertise <flag>? Used to build a valid invocation per command
# without a hand-maintained table of who takes what.
uat_accepts_flag() {
  local flag="${*: -1}"
  local cmd=("${@:1:$#-1}")
  run_lookout "${cmd[@]}" --help 2>&1 | grep -Eq -- "(^|[[:space:]])${flag}(=|[[:space:]]|$)"
}

# uat_tool_names — the registry again, as "<tool_name> <cli path>" per
# line. The two are NOT a mechanical transform of each other: `bundle`
# is served as k8s_triage_workload and `state webhooks` as
# k8s_admission_webhooks, so anything pairing a CLI command with its
# tool has to read the mapping rather than derive it.
uat_tool_names() {
  uat_mcp_clean --store=/dev/null --exemptions=/dev/null --list-tools 2>/dev/null |
    awk '$1 ~ /^k8s_/ && $1 != "k8s_explain_fields" { name=$1; $1=""; $2=""; sub(/^ +/, ""); print name, $0 }'
}

# ---- an MCP client, in curl -------------------------------------------------

# The server speaks streamable HTTP: responses come back as SSE frames
# ("event: message" / "data: {...}"), and every request after the
# handshake must echo the session id the handshake handed out.
UAT_MCP_URL=""
UAT_MCP_SID=""
UAT_MCP_PID=""
UAT_MCP_LOG=""

# uat_mcp_start [extra flags...] — start a server on a free loopback
# port and complete the handshake. Returns non-zero if it never came
# up, so a case can report that once instead of failing every call.
uat_mcp_start() {
  local port bin
  port="$(uat_free_port)"
  bin="$(lookout_bin)"
  UAT_MCP_URL="http://127.0.0.1:$port"
  UAT_MCP_LOG="$UAT_WORKDIR/mcp-$port.log"

  env "${UAT_MCP_CLEAN_ENV[@]}" "$bin" mcp --listen="127.0.0.1:$port" "$@" >"$UAT_MCP_LOG" 2>&1 &
  UAT_MCP_PID=$!

  local i
  for i in $(seq 1 50); do
    UAT_MCP_SID="$(curl -sS -m 5 -X POST "$UAT_MCP_URL" \
      -H 'Content-Type: application/json' \
      -H 'Accept: application/json, text/event-stream' \
      -d '{"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":"2025-06-18","capabilities":{},"clientInfo":{"name":"lookout-uat","version":"0"}}}' \
      -D - -o /dev/null 2>/dev/null | grep -i '^Mcp-Session-Id:' | tr -d '\r' | awk '{print $2}')"
    [[ -n "$UAT_MCP_SID" ]] && break
    kill -0 "$UAT_MCP_PID" 2>/dev/null || break
    sleep 0.2
  done
  if [[ -z "$UAT_MCP_SID" ]]; then
    uat_mcp_stop || true
    return 1
  fi

  uat_mcp_raw '{"jsonrpc":"2.0","method":"notifications/initialized"}' >/dev/null
}

uat_mcp_stop() {
  [[ -n "$UAT_MCP_PID" ]] && kill "$UAT_MCP_PID" 2>/dev/null
  wait "$UAT_MCP_PID" 2>/dev/null
  UAT_MCP_PID=""
  UAT_MCP_SID=""
}

# uat_mcp_raw <json> — one JSON-RPC request, SSE unwrapped to the bare
# JSON response (or empty for a notification).
uat_mcp_raw() {
  curl -sS -m 120 -X POST "$UAT_MCP_URL" \
    -H 'Content-Type: application/json' \
    -H 'Accept: application/json, text/event-stream' \
    -H "Mcp-Session-Id: $UAT_MCP_SID" \
    -d "$1" 2>/dev/null | sed -n 's/^data: //p'
}

# uat_mcp_call <tool> <arguments-json> — a tools/call, leaving the
# result in UAT_MCP_RESULT (the full JSON-RPC response). Sets
# UAT_MCP_TEXT to the concatenated text content, which is where a
# command's payload arrives.
UAT_MCP_RESULT=""
UAT_MCP_TEXT=""
uat_mcp_call() {
  local tool="$1" args="${2:-\{\}}"
  UAT_MCP_RESULT="$(uat_mcp_raw "$(jq -cn --arg n "$tool" --argjson a "$args" \
    '{jsonrpc:"2.0",id:2,method:"tools/call",params:{name:$n,arguments:$a}}')")"
  UAT_MCP_TEXT="$(jq -r '(.result.content // []) | map(select(.type=="text") | .text) | join("")' <<<"$UAT_MCP_RESULT" 2>/dev/null)"
}

# uat_free_port — ask the kernel for an unused one rather than guessing
# a constant; parallel jobs on a CI runner do collide.
uat_free_port() {
  python3 -c 'import socket; s=socket.socket(); s.bind(("127.0.0.1",0)); print(s.getsockname()[1]); s.close()'
}

# uat_normalize_payload — strip what two invocations of the same
# command cannot agree on, so that everything else can be compared byte
# for byte.
#
# The normalizer is deliberately small and every entry has to earn its
# place, because each one is a field the parity check stops covering.
# Every one is an observation of something that moves on its own
# between two calls, not a value a command chooses:
#
#   elapsed=      how long this run took
#   first_seen=   \ the ends of a sliding log window: the log tail is a
#   last_seen=    / fixed size, so new lines push old ones out
#   sample=       an example line drawn from that window
#   window=       a lookback anchored to now (triage changes reports
#                 the span it approximated over)
#   age=          now minus creationTimestamp (or a condition's last
#                 transition), rendered to the second below 48h — so it
#                 ticks between two calls on any young object. A
#                 workstation cluster is days old and hides this
#                 entirely; a CI cluster is six minutes old and every
#                 inventory line drifts.
#   count=        ONLY on a line that also carries first_seen=: an
#                 aggregate over that same sliding window. The window is
#                 bounded, not full — until it saturates, every log line
#                 the workload writes and every repeat the kubelet
#                 records raises the count, so two calls a second apart
#                 legitimately disagree. #367: `web`'s readiness probe
#                 writes a GET line every 5s, and one parity check in 34
#                 landed either side of one.
#   scanned=      only when the payload contains such a window, because
#                 that is when the summary is counting window items
#                 rather than objects (bundle: scanned=307 = 294 log
#                 lines + 13 objects).
#
# Counters are NOT otherwise normalized: findings=, and count= on a line
# with no window behind it, are values the command chose, so a change in
# one is a real difference and should fail. Anything else differing
# between the CLI and the MCP tool is the regression this exists to
# catch.
uat_normalize_payload() {
  local text
  text="$(sed -E \
    -e 's/elapsed=[0-9.]+[a-zµ]*/elapsed=NORM/' \
    -e 's/(first_seen|last_seen|window)=[^ ]+/\1=NORM/g' \
    -e 's/sample="([^"\\]|\\.)*"/sample="NORM"/g' \
    -e 's/(^|[[:space:]])age=[^ ]*/\1age=NORM/g' \
    -e '/(first_seen|last_seen)=NORM/ s/(^|[[:space:]])count=[^ ]*/\1count=NORM/g')"

  # The summary is one line and the window lines are others, so this
  # needs the whole payload in hand rather than a per-line rule.
  if grep -Eq '(first_seen|last_seen)=NORM' <<<"$text"; then
    text="$(sed -E 's/(^|[[:space:]])scanned=[0-9]+/\1scanned=NORM/' <<<"$text")"
  fi

  sed -e 's/[[:space:]]*$//' -e '/^$/d' <<<"$text"
}
