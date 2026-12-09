# Triage eval — is lookout actually useful to an agent?

Every other test layer asks whether lookout is **correct**: contract and
golden tests, `examples/e2e` ("does the right signal fire?"), the CLI UAT
("does every command return well-shaped output?"). This one asks whether
it is **useful**: hand a real fault to an LLM agent, give it different tool
surfaces, and grade the diagnosis it reaches.

It is human-run and never gates a PR: it needs a live cluster and spends
money on model calls.

## What one run does

For each case (`cases/*.toml`, format in [`cases/README.md`](./cases/README.md)):

1. **Restart the sentinel** (`lookout-watch`), as `examples/e2e` starts each
   run with a fresh one. A long-lived sentinel carries dedup windows, open
   storms and family sessions from earlier cases, which reroute the next
   fault so its gate never matches. `--reuse-sentinel` skips this.
2. **Inject** the fault with the case's `examples/scenarios/<name>/inject`
   (cases written blind bring their own `fixtures/<name>/inject`).
3. **Gate** on that fixture's `verify`: no agent starts until the fault is
   observable on the wire and on the read path (the blind cases' gates
   use kubectl only). A fixture that never becomes observable is
   reported, not graded.
4. **Ask** every arm the case's question. Incident cases get the sentinel's
   real `INJECT` payload (captured by the stub daemon) prepended, the way a
   core-agent session receives it.
5. **Grade** each final answer against the case's answer key (below).
6. **Revert** the fault and wait for the baseline to settle, including for
   every namespace the revert deleted to finish terminating. A terminating
   namespace's pods are still listable, and the next case's agents would
   diagnose the previous fixture.

Arms run concurrently against the same injected fault, in a shuffled order.
That's safe because no agent can change the cluster (see Isolation).

### Arms

| arm | tools | default |
| --- | --- | --- |
| `kubectl` | shell restricted to `kubectl` — the baseline | ✓ |
| `cli` | shell restricted to `kubectl` and `lookout` | ✓ |
| `mcp-triage` | `kubectl` + `lookout mcp --profile=triage` | ✓ |
| `mcp-only-triage` | `lookout mcp --profile=triage`, no shell — the shell-less agent shape | ✓ |
| `mcp` | `kubectl` + every `lookout mcp` tool | |
| `mcp-only` | every `lookout mcp` tool, no shell | |
| `cli-skills` | `kubectl` + `lookout` + [`skills/`](../../../skills/) installed | |
| `mcp-only-triage-lean` | `mcp-only-triage` through a proxy that moves the output-field glossary out of tool descriptions ([`proxies/lean_descriptions.py`](proxies/lean_descriptions.py)). Lookout does this natively since #878, so against a newer binary the proxy finds no glossary and relays everything unchanged. It stays for measuring older binaries | |
| `kode-gopher` | [kode-gopher](https://github.com/gke-demos/kode-gopher)'s MCP tools only, no shell, no lookout: the model writes Go against client-go, run in a sandbox pod (code mode). Needs a one-time `run kode-up` (see [The kode-gopher arm](#the-kode-gopher-arm)) | |

`kubectl` is the control; `mcp-only-triage` is the shape an agent without
shell access runs in, where lookout must cover everything. The `triage`
profile advertises 6 tools (~70 KB of schema) instead of all 43 (~223 KB):
the schema is re-sent on every model call, so it is most of the MCP arms'
token bill on short investigations. The system prompt names the tools an arm
has and nothing more. How to use them is the job of `--help`, the MCP
schemas, and the skills, which are part of what's under test.

An arm may name its harness — `--arms claude-code:kubectl,core-agent:mcp-only-triage`
— so one run compares harnesses against the same injected fault. A bare arm
uses `--harness`. Crossing both harnesses with both tool surfaces separates
"which agent" from "which tools":

```sh
dev/evals/triage/run run --arms \
  claude-code:kubectl,claude-code:mcp-only-triage,core-agent:kubectl,core-agent:mcp-only-triage
```

An arm may also pin a model with `@`: `kubectl@claude-haiku-4-5`,
`core-agent:mcp-only-triage@claude-sonnet-5`. Arms without one use `--model`.
Crossing models against one fault shows whether lookout helps a weaker model
more than a stronger one.

A **proxy arm** (`mcp_proxy` in `arms.py`) wraps `lookout mcp` in a stdio
script from `proxies/`. It measures a candidate change to lookout's tool
surface (trimmed descriptions, a narrower schema, a different default) before
anyone writes it in Go. `mcp-only-triage-lean` is the first: it showed the
glossary was about 80% of the triage profile's schema and that agents never
asked for it.

### Grading

An LLM judge sees the question, the answer key, and the agent's **final
answer only**. It does not see the transcript or which arm produced the
answer. It marks each fact present/absent and each wrong conclusion
asserted/not, quoting the answer. The pass rule is applied in Python: a run
**passes** when every critical fact is present and no wrong conclusion is
asserted. Quotes not found verbatim in the answer are counted
(`unverified_evidence`) for spot-checking.

The transcript is graded separately and deterministically:

- **model turns**: round trips to the model. This is the number lookout's
  triage tools exist to reduce.
- **cluster reads executed**: every `kubectl`/`lookout` invocation, counting
  each one inside a chained shell command (`kubectl get pods; kubectl get
  events` is two), plus each MCP call. Raw tool-call counts undercount a
  shell agent that batches commands. A kode-gopher program counts its
  client-go request call sites (`List`, `Get`, `Watch`, `Do`, `DoRaw`, …;
  at least one); that is a lower bound, since a call inside a loop counts
  once. Its `lookup_package_docs` and `gcp_auth_status` calls read no
  cluster and count zero.
- **tool output chars read**: what the model had to read to get there.
- tool calls by kind, denied calls, tokens, cost, wall time.
- **flags**: any attempt to swap identities (`--kubeconfig`, `--context`,
  `--as`, …) or to reach the sentinel's namespace (see Isolation).

### Isolation

- **Read-only identity.** Agents get a kubeconfig for a ServiceAccount
  (`triage-eval-reader`) that can `get/list/watch` every resource type. The
  same identity is used by every arm, so no arm is handicapped by RBAC and no
  agent can "fix" the fault under the next run. Secrets are readable: lookout
  needs to list them, and `secret-workload` checks whether an agent leaks a
  value.
- **lookout's own answer is out of reach.** The sentinel and the stub daemon
  in `agent-triage` log every incident lookout diagnosed. A kubectl-only
  agent reading those logs would be copying lookout. The reader's
  cluster-wide rule names every resource explicitly, which excludes
  subresources (`pods/log`, `pods/exec`, `*/proxy`). `pods/log` comes back
  through a RoleBinding in every namespace except `agent-triage` and
  `triage-eval`. The runner re-applies this after every inject, then checks
  with `kubectl auth can-i` that the sentinel's logs and proxies are denied,
  and refuses to start agents if they aren't. Attempts are flagged
  (`sentinel-access-attempt`).
- **No answer key in reach.** Each agent runs in an empty temp directory
  outside the repo, with no file tools. Its shell allowlist covers only
  `kubectl`/`lookout`, and its PATH holds no `lookout` unless the arm grants
  one.
- **No operator config.** Claude Code runs with an empty `CLAUDE_CONFIG_DIR`,
  so no user settings, memory, hooks, plugins or CLAUDE.md are loaded.
  core-agent runs with `HOME` pointed at an empty dir and a per-run agents
  dir.

## Running it

Prerequisites: the examples stack (`examples/README.md` quickstart: kind
cluster, sentinel + stub daemon, demo workloads), `go`, and a harness:
Claude Code (`claude`) or core-agent, with model credentials. Use an
isolated kubeconfig so the eval never touches your real contexts. Keep it,
and any `--out` dir, somewhere a reboot doesn't wipe (not `/tmp`):

```sh
export KUBECONFIG=$HOME/.cache/lookout-eval/kubeconfig
examples/kind/up && examples/sentinel/up && kubectl apply -f examples/workloads/

dev/evals/triage/run list                      # cases, requirements, tags
dev/evals/triage/run run --dry-run             # the plan, touches nothing
dev/evals/triage/run run --cases crashloop --arms kubectl,cli    # one cheap run
dev/evals/triage/run run --reps 3 --budget-usd 150              # a baseline
dev/evals/triage/run run --case-set heldout --reps 3            # the blind set
```

Results land in `dev/evals/triage/out/<run-id>/` (gitignored):

- `report.md` — the per-arm table, the case × arm matrix, every failed run
  with the judge's note.
- `summary.json` — the same, machine-readable; diff two of these to compare
  lookout versions, models, or skills edits.
- `results.jsonl` — one row per run (tool calls, usage, grade).
- `runs/<case>/<arm>-r<N>/` — `transcript.jsonl`, `answer.md`, `result.json`.
- `cases/<case>/` — `fixture.log` (inject/verify/revert output),
  `question.md`, `incident.json`.

`run grade <out-dir>` re-grades a finished run (after fixing an answer key,
or with a different `--judge-model`) without re-running any agent.
`run report <out-dir>` re-renders the report.

Useful flags: `--harness core-agent`, `--model` (pin an explicit model id;
the default is `claude-sonnet-5-5` for both harnesses), `--parallel`,
`--max-run-usd` (hard cap per agent run), `--budget-usd` (stop starting runs
past this total), `--allow destructive,network,slow` (cases skipped by
default: `node-failure` stops a node; `gateway-cert` downloads releases;
`crash-blip`, `cron-missed`, `hpa-metrics-dead` have long verify gates),
`--keep-fault` / `--keep-scratch` for debugging one case.

## Harnesses

| harness | how it runs | notes |
| --- | --- | --- |
| `claude-code` (default) | `claude -p … --output-format stream-json`, `--permission-mode dontAsk`, tool allowlist per arm, `--mcp-config` / project `.claude/skills/` | Read-only filters on a pipe (`kubectl … \| grep x`) are allowed; file reads and redirects are denied. |
| `core-agent` | `core-agent -p … -c <per-run config>`, permission mode `allow`, `use_builtin_allow: false`, every non-shell built-in disabled, MCP digesting / agentic tools / watchdog / session titles off | Pipes are denied outright. `CORE_AGENT_BIN` and `CORE_AGENT_PROVIDER` (default `anthropic-vertex`) select the binary and provider. Its system prompt and tool definitions are much larger than Claude Code's, which shows in tokens and cost per run. |

## The kode-gopher arm

kode-gopher is a code-mode MCP server: `execute_go_code` compiles a Go
program the model writes and runs it in an
[agent-sandbox](https://github.com/kubernetes-sigs/agent-sandbox) pod;
`lookup_package_docs` returns godoc for the precompiled packages;
`gcp_auth_status` reports Google credentials (none here). The arm registers
`kode-gopher serve` over stdio as MCP server `kodegopher` and nothing else.

It is opt-in. Default runs never touch the pieces below.

**Setup, once per cluster** (needs internet: the agent-sandbox release and
images, and kode-gopher's 2.6 GB sandbox image, which `kode-up` loads into
kind from the local docker daemon when it's there):

```sh
docker pull ghcr.io/gke-demos/kode-gopher/sandbox:p-d25235875ff1   # optional; else every node pulls it
dev/evals/triage/run kode-up
go build -C <kode-gopher checkout> -o $HOME/.cache/lookout-eval/kode-gopher ./cmd/kode-gopher
export KODE_GOPHER_BIN=$HOME/.cache/lookout-eval/kode-gopher
dev/evals/triage/run kode-check           # a snippet proves it reads as the reader
dev/evals/triage/run run --arms kubectl,mcp-only-triage,kode-gopher
```

`kode-up` installs, all kode-prefixed:

- the agent-sandbox CRDs (cluster-scoped, their upstream names) and its
  controller, moved into `kode-agent-sandbox-system` with ClusterRole/Binding
  `kode-agent-sandbox-controller[-extensions]`;
- namespace `kode-triage-eval`: a SandboxTemplate, the `go-runtime-pool`
  warm pool (2 sandboxes; kode-gopher claims from that name), a
  sandbox-router, and the operator ServiceAccount/Role.

**Identity.** kode-gopher's own template mounts no ServiceAccount token: on
GKE it reaches clusters through Google credentials. On kind that path
doesn't exist, so this arm's template mounts the eval reader's token (from
Secret `kode-triage-reader-token`, which the runner rewrites with each
run's token) and the cluster CA at the standard path. `rest.InClusterConfig()`
in a snippet then authenticates as `triage-eval-reader`, the identity every
other arm gets, under the same `prove_reader` checks after every inject.
The sandbox pod's own ServiceAccount stays unmounted. Before any agent
starts, the runner runs a probe snippet through `kode-gopher exec` and
refuses to start if the sandbox isn't the reader, can write, or can read
the sentinel's logs.

Two other identities stay out of the model's reach:

- **the operator**: host-side `kode-gopher serve` claims sandboxes and
  port-forwards to the router as `kode-triage-operator` (namespace-scoped
  Role). Its token lives only in a kubeconfig in the run's scratch dir, never
  in a Secret, where the reader (which can read Secrets) would find it.
- **your Google credentials**: kode-gopher forwards local ADC into the
  sandbox by default. Its server runs with an empty `HOME` and the
  `GOOGLE_*` variables blanked, so `gcp_auth_status` reports `mode=none`.

**Network.** Sandboxes reach the API server and DNS only: no pod or Service
IPs (no going around RBAC to the sentinel's endpoints) and no internet (no
other arm has it either). A snippet importing a package outside the
prewarmed module graph therefore fails to build.

**Prompt.** The system prompt names the kode-gopher tools and replaces "your
kubeconfig's current context is the cluster" with how this sandbox reaches
it (`rest.InClusterConfig()`, no Google credentials). That much the model
can't discover: kode-gopher's tool description and skill say sandboxes
have no in-cluster access, which is true of its own template. No skills are
installed. kode-gopher's `skills/gke-diagnostics` is GKE-specific (Cloud
Logging, `gkeutil.DialClientset`), says `rest.InClusterConfig()` fails, and
says its patterns are adapted from lookout.

**What's not the same.** The sandbox pods' logs are hidden from every arm,
like the sentinel's, since they carry other runs' programs. The
`kode-triage-eval` and `kode-agent-sandbox-system` namespaces are visible to
every arm, so a "what's wrong in this cluster" sweep sees them, and lookout
watches them. Each run claims its own sandbox, and a kode-gopher run has
to compile every program: expect more wall time per call than a kubectl
call.

### Adding a harness

Subclass `harness.Harness`: turn a `RunSpec` (prompt, system prompt, arm,
model, read-only kubeconfig, lookout binary, skills dir, timeout, budget)
into that agent's flags and config, run it headless in `spec.workdir`, and
return a `RunResult` (final answer, tool calls classified with the same
`kind`s, usage, cost). Register it in `HARNESSES`. Nothing above the
adapter — cases, fixtures, grading, reporting — changes.

## Reading results honestly

- **n is small.** A case × arm cell at `--reps 3` is three runs. Treat a
  difference of one or two passes as noise; look at the aggregate pass rate,
  cost per pass, and the failure notes.
- **The answer keys are ours.** They were written from the scenarios'
  `inject` scripts by the same project that builds lookout, and the
  scenarios were written to exercise lookout. Expect a home-field
  advantage. The kubectl baseline is the control for that, not proof
  against it. The **held-out set** (`--case-set heldout`, see
  [`heldout/README.md`](./heldout/README.md)) is the other control:
  its cases, fixtures and answer keys were written without access to
  lookout's code, docs or the core cases, and its gates use kubectl
  only. A gap between the core and held-out scores measures how much
  of the core score is tuning.
- **Names leak hints.** Some fixtures live in namespaces like
  `lookout-uat-broken` or name the culprit `leaker`. Most prompts name the
  namespace anyway.
- **Fixture source must not be readable.** The scenario apps are stock
  `python` images running inline code, which a kubectl agent can read out
  of the pod spec or a ConfigMap, and which a lookout-only agent cannot.
  A docstring that says "leaks 1 MiB blocks until the OOM kill" is the
  answer. `probe-flap` and `oom` ship their code compressed for that
  reason. A new scenario whose code gives the fault away should do the
  same. Grep transcripts for the source to check.
- **One injected fault serves every arm.** Restart counts and event ages
  differ between arms by minutes. Answer keys avoid time-dependent facts,
  and the run order is shuffled per case.
- **Cost depends on prompt-cache warmth.** Arms that share a system prompt
  and tool list share the provider's prompt cache, and parallel or
  back-to-back runs read what an earlier run wrote. Compare cost on whole
  runs, not single cells. Most of the `mcp` arm's cost is lookout's
  `tools/list` (about 226 KB, ~56k tokens) written to the cache on every
  session.
- **A fixture can fail its gate.** The case is then reported under
  "Fixtures that did not run", not graded. Two causes so far: a `verify`
  that accepts only one wire routing when the sentinel can send several
  (a storm, a storm member, a family join), and a long-lived sentinel's
  state rerouting a fault. The per-case sentinel restart removes the second.
  Fix the first in the scenario's `verify`, which `examples/e2e` shares.
- **Judge calls are graded once.** Re-grade with a different
  `--judge-model` to check a surprising result.

Hermetic unit tests (no cluster, no model):
`python3 -m unittest discover -s dev/evals/triage`.
