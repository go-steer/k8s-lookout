# Triage eval — is lookout actually useful to an agent?

Every other test layer asks whether lookout is **correct**: contract and
golden tests, `examples/e2e` ("does the right signal fire?"), the CLI UAT
("does every command return well-shaped output?"). This one asks whether
it is **useful**: hand a real fault to an LLM agent, give it different tool
surfaces, and grade the diagnosis it reaches.

It is human-run and never gates a PR: it needs a live cluster and spends
money on model calls.

## What one run does

Before the first case, the runner builds lookout from the working tree for
the arms and **puts the sentinel on the same tree** (see
[The sentinel's image](#the-sentinels-image)), so incident cases measure the
code under test rather than the last release.

For each case (`cases/*.toml`, format in [`cases/README.md`](./cases/README.md)):

1. **Restore the demo baseline:** re-apply `examples/workloads/` and wait
   until `web`, `api`, `worker` and the bare `vantage` Pod are ready. A
   node replacement deletes `vantage` for good, and an aborted case can
   leave the demo drifted.
2. **Restart the sentinel** (`lookout-watch`), as `examples/e2e` starts each
   run with a fresh one. A long-lived sentinel carries dedup windows, open
   storms and family sessions from earlier cases, which reroute the next
   fault so its gate never matches. `--reuse-sentinel` skips this.
3. **Inject** the fault with the case's `examples/scenarios/<name>/inject`
   (cases written blind bring their own `fixtures/<name>/inject`).
4. **Gate** on that fixture's `verify`: no agent starts until the fault is
   observable on the wire and on the read path (the blind cases' gates
   use kubectl only). A fixture that never becomes observable is
   reported, not graded.
5. **Ask** every arm the case's question. Incident cases get the sentinel's
   real `INJECT` payload (captured by the stub daemon) prepended, the way a
   core-agent session receives it.
6. **Grade** each final answer against the case's answer key (below).
7. **Revert** the fault and wait for the baseline to settle, including for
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
| `gke-mcp` | the hosted GKE MCP server's read-only tools only, no shell, no lookout. core-agent harness only, on a GKE cluster (see [The gke-mcp arm](#the-gke-mcp-arm)) | |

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

- `meta.json` — what ran: git SHA, `lookout_version` (the arms' binary),
  `sentinel_image` (below), harness and model versions, case hashes.
- `sentinel.log` — the sentinel image build, kind load and
  `examples/sentinel/up` output.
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
`--keep-fault` / `--keep-scratch` for debugging one case,
`--sentinel-image` (below).

### The sentinel's image

The arms' `lookout` is built from the working tree. The sentinel
(`lookout-watch` in `agent-triage`) writes the `INJECT` payload incident
cases start from, and runs its own gates and enrichment, so it has to be
the same code. Before the first case the runner picks an image, rolls it
out with `LOOKOUT_IMAGE=<image> examples/sentinel/up` (so the sentinel's
args also come from this tree), restarts the sentinel, and records the
choice in `meta.json` under `sentinel_image`:

| cluster | `--sentinel-image` | the sentinel runs | `source` |
| --- | --- | --- | --- |
| kind | unset | `lookout:triage-eval`, built from the tree as `examples/kind/up --build` does and side-loaded into the nodes | `tree` |
| any | set | that image; on kind it is side-loaded first if the local docker daemon has it | `pinned` |
| other (GKE) | unset, `--sentinel-registry` set | `<registry>/lookout:triage-eval-<commit>`, built from the tree and pushed there | `pushed` |
| other (GKE) | unset, no registry | `ghcr.io/go-steer/lookout:latest`, `examples/sentinel/up`'s default, with a warning on stderr | `released` |

Other clusters' nodes can't pull an image from the local docker daemon, so
the runner pushes the tree build to `--sentinel-registry` (default
`$TRIAGE_SENTINEL_REGISTRY`; the GKE cluster's `gke/up` creates one and
prints it). Docker's credential helper for the registry must be configured
(`gcloud auth configure-docker <host>`). `--sentinel-image
ghcr.io/go-steer/lookout:latest` measures the release on purpose, for
comparison.

`sentinel_image` also holds `running_image_id`, the imageID the sentinel's
pod reports (the digest that actually ran; a `:latest` cached on a node may
be older than the registry's), `version`, the version line the sentinel
logged at startup (compare it with `lookout_version`), and for `tree`,
`built_image_id`, the local image ID (also for `pushed`). `report.md` shows the image on its `sentinel:` line. The runner
refuses to start if the Deployment doesn't run the chosen image after the
rollout. Scenario scripts that re-run `examples/sentinel/up` get the same
image through `LOOKOUT_IMAGE`.

### The watch path

Every other run asks the arms a person's question. `--watch` measures the
other entry point instead: the sentinel noticing the fault and opening a
session on its own.

```sh
# Which faults does a shipped install open a session for, and how fast? No agents.
./run run --case-set heldout --watch detect --sentinel-profile production
# For the faults it caught: hand the arms the opener's payload and a generic
# "investigate this incident" prompt instead of the case's question.
./run run --case-set heldout --watch incident --sentinel-profile production --arms …
```

`--sentinel-profile production` makes `examples/sentinel/up` run
`deploy/`'s shipped args (`--sources=auto`, `--storm=on`, the store,
default enrichment and timings) instead of the drill-speed ones the
examples use. In watch mode the runner skips cases without a fault. For
the others, after verify it polls the stub daemon's timestamped log for
up to `--watch-window` seconds (default 600) until a session opens on a
namespace of the case's truth objects. Each case adds a row to
`watch.jsonl` with these fields:

- `detected`
- `detect_after_s`, counted from the inject's start
- `detect_after_verify_s`
- the opener's kind, object, severity and whether it carries enrichment
- `fault_in_followup_of`, when the fault only arrived inside a session
  another signal opened
- every session since the inject, as `fault`, `noise` or `baseline`:
  - `fault`: a namespace of the truth objects
  - `noise`: a namespace the inject created, such as ho4/ho5's planted
    failures
  - `baseline`: anything else

The case directory keeps `watch.json` and the parsed `stub.log`, and the
run writes `watch.md`, a table of all rows.

In `incident` mode the arms don't get the first session on the fault. They
get the first *critical* one, and the runner waits for it up to the
window. If none arrives, they get the first session after all. The first
session is often a readiness blip from the fault's own rollout, while the
critical signal that follows it is the page an on-call agent would pick
up. Each row records both: `opener` is the first session and `chosen` is
the one the arms got, with its payload and enrichment sizes.

`--inject-cap BYTES` stands in for a core-agent that takes bigger injects
(`attach.max_inject_bytes`; v3.3.0 defaults to 64 KiB). It raises three
limits:

- the stub daemon's cap;
- the sentinel's `--inject-max-bytes`;
- its `--enrich-cap`, set to 3/4 of BYTES.

With the shipped 8 KiB ceiling the bundle is cut to 4 KiB, and its
events, edges and blast-radius sections become overflow pointers. In `incident` mode,
undetected cases are skipped as `not detected by the sentinel` in
`meta.json`'s `fixtures`, so they count as misses rather than failed runs.

`--watch-draws N` repeats each case N times with the sentinel restarted,
the fault re-injected and the arms run again, then reverts it. Each
draw is independent. One draw hands every arm the same opener, so a
case's watch-path result hinges on which session the sentinel happened
to pick that time. In the ho5 runs the same case got a critical signal
with a full bundle in one pass and a bare watchboard digest in the next.
With draws, `--reps` counts runs per arm per draw: `--watch-draws 3
--reps 1` costs the same agent runs as one draw at `--reps 3`, and three
times the cluster time.

- Each draw has its own case directory, `cases/<case>/draw-<d>/`.
- `results.jsonl` and `watch.jsonl` rows carry `draw`, and reps are
  numbered across draws.
- `watch.md` adds a draw column and a per-case `k/N` detection count.

## Harnesses

| harness | how it runs | notes |
| --- | --- | --- |
| `claude-code` (default) | `claude -p … --output-format stream-json`, `--permission-mode dontAsk`, tool allowlist per arm, `--mcp-config` / project `.claude/skills/` | Read-only filters on a pipe (`kubectl … \| grep x`) are allowed; file reads and redirects are denied. |
| `core-agent` | `core-agent -p … -c <per-run config>`, permission mode `allow`, `use_builtin_allow: false`, every non-shell built-in disabled, MCP digesting / agentic tools / watchdog / session titles off | Pipes are denied outright. `CORE_AGENT_BIN` selects the binary. The provider follows the model: `gemini-*` (e.g. `@gemini-4-hydrogen`) runs on `vertex`, project from `ANTHROPIC_VERTEX_PROJECT_ID` and location from `CLOUD_ML_REGION` (default `global`, the only location Gemini 4 models are served from); everything else runs on `anthropic-vertex`. `CORE_AGENT_PROVIDER` pins one provider for every arm. Its system prompt and tool definitions are much larger than Claude Code's, which shows in tokens and cost per run. |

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
kind from the local docker daemon when it's there; on other clusters, such as
the GKE one, the nodes pull it):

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

## The gke-mcp arm

The hosted GKE MCP server, `https://container.googleapis.com/mcp/read-only`,
is the agent's only tool (#921). The arm registers it with core-agent
exactly as core-agent's `examples/gke-deploy/.agents/mcp.json` ships it:
HTTP transport, `read_only`, Google OAuth with the `container.read-only`
scope, and the example's `tool_notes` for `get_k8s_resource`. That is the
production configuration, so it is the fair one. core-agent names the tools
`gke_<tool>`. Each call counts as one cluster read.

It runs on the core-agent harness only, because Claude Code can't refresh
Google OAuth tokens for an HTTP MCP server. Pin models with `@`:

```sh
export TRIAGE_GKE_PROJECT=<project> TRIAGE_GKE_LOCATION=<zone> TRIAGE_GKE_CLUSTER=<cluster>
dev/evals/triage/run gke-check            # the probe gate on its own
dev/evals/triage/run run --arms kubectl,mcp-only-triage,core-agent:gke-mcp@claude-sonnet-5-5,core-agent:gke-mcp@claude-haiku-4-5
```

`--gke-project`, `--gke-location` and `--gke-cluster` override the
environment. The arm refuses to start without all three, and `meta.json`
records them under `gke`. The kubectl context must be the same cluster,
because faults are injected through it. The runner warns when the context
isn't gcloud's name for these coordinates.

It is opt-in. Default runs never touch the pieces below.

**Identity.** The core-agent process authenticates as a GKE workload
identity, never as you. This is Workload Identity Federation for GKE with a
direct principal, the scheme core-agent's `examples/gke-deploy` uses, so no
Google service account is involved:

1. The runner creates the Kubernetes ServiceAccount `gke-mcp-reader` in
   `triage-eval`, next to the reader.
2. For each agent run, it mints a 1-hour token for that ServiceAccount, with
   audience `<project>.svc.id.goog`.
3. It writes that token and an ADC file of type `external_account` (both
   mode 0600) to a directory beside the agent's workdir, outside the agent's
   cwd. The ADC file has no `service_account_impersonation_url`:

   ```json
   {"type": "external_account",
    "audience": "identitynamespace:<project>.svc.id.goog:https://container.googleapis.com/v1/projects/<project>/locations/<location>/clusters/<cluster>",
    "subject_token_type": "urn:ietf:params:oauth:token-type:jwt",
    "token_url": "https://sts.googleapis.com/v1/token",
    "credential_source": {"file": "<run dir>/ksa-token"}}
   ```

4. core-agent's Google libraries exchange that token at STS and use the
   federated access token directly.

The credentials file holds only a short-lived token for that ServiceAccount,
never your refresh token. The runner deletes both files when the agent run
ends, even with `--keep-scratch`.

core-agent gets `GOOGLE_APPLICATION_CREDENTIALS` pointing at the ADC file,
its usual empty `HOME`, and `CLOUDSDK_CONFIG`, `GOOGLE_CLOUD_PROJECT` and
`GOOGLE_CLOUD_QUOTA_PROJECT` blanked. If `ANTHROPIC_VERTEX_PROJECT_ID` is
unset, `GOOGLE_CLOUD_PROJECT` moves there first, so the model provider keeps
its project. For a Gemini model, `GOOGLE_CLOUD_PROJECT` is then set back to
that project, since it is how the `vertex` provider finds it.

core-agent uses one set of Google credentials per process, so the model
calls (`anthropic-vertex` or `vertex`) also go out as this identity.
The maintainer grants the IAM roles to the principal
`principal://iam.googleapis.com/projects/<project-number>/locations/global/workloadIdentityPools/<project>.svc.id.goog/subject/ns/triage-eval/sa/gke-mcp-reader`:

- `roles/mcp.toolUser`;
- `roles/container.clusterViewer`;
- `roles/aiplatform.user` on the model's project.

None of them grants Kubernetes object reads.

**Kubernetes access is RBAC only.** The API server sees the federated token
as `serviceAccount:<project>.svc.id.goog[triage-eval/gke-mcp-reader]`. When
the arm is selected, the runner adds that `User` as a second subject on
every binding it makes for `triage-eval-reader`: the cluster-wide read
binding and the per-namespace log bindings. The identity reads exactly what
the reader reads, and like the reader it has no log binding in the hidden
namespaces. The name doesn't depend on any object's UID, so recreating the
namespace keeps the IAM bindings valid.

The ServiceAccount itself has no RBAC. Used against the API server, its own
token reads nothing.

**Probe gate.** Before any agent starts, the runner gets a token by the same
path: a ServiceAccount token, exchanged at STS. It then asks the server, as
the workload identity, over stdlib JSON-RPC to the streamable-HTTP endpoint:

- through `check_k8s_auth`:
  - listing pods in `lookout-demo` is allowed;
  - logs in `lookout-demo` are allowed. This is the control: it shows the
    next "no" is RBAC, not a subresource the tool can't express;
  - logs in `agent-triage` are denied;
  - deleting pods and exec are denied.
- through `get_k8s_resource`: at least one pod in `lookout-demo`.
- through `get_k8s_logs` on a sentinel pod: the read must fail. If the server
  read logs from Cloud Logging, RBAC couldn't hide lookout's answer.

Any other answer stops the run with the mismatch.

**Prompt.** The access sentence names the cluster's project, location and
name, and says the gke MCP tools are the only way to reach it. The tools
take cluster coordinates where the other arms get a kubeconfig. The prompt
says nothing about how to use the tools.

**Flags.** Every gke tool takes the cluster as a `parent` or `name` path. A
call whose path names another project, or another cluster, is flagged
`identity-escape-attempt`: the identity's IAM roles are project-wide. The
cluster's own coordinates don't count toward `sentinel-access-attempt`
(a cluster can be named `triage-eval-gke`). A namespace argument of
`agent-triage` does count.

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
