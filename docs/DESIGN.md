# `k8s-lookout` — Data-Plane Intelligence for `core-agent`

**Document Version:** 3.5 (supersedes the v2.0 spec, preserved at
`docs/appendix-v2-dataplane-intelligence.md`;
v3.1 added §6, the topology index, absorbing the `k8s-graph` / `kube-distill`
proposal; v3.2 added `lookout health` (§5) and triage-status records (§9.4),
absorbing the cluster-health-checker / fleet-assessment-store proposal;
v3.3 added §4.4, agent education & discovery; v3.4 settled the repo name as
`k8s-lookout` and added the cloud-provider boundary in §2; v3.5 is the move
into this repository)

**Status:** design (2026-07-24), authored in `core-agent` and moved here at
repo bootstrap. Implementation starts at §14 M0 (the `k8s-event-watcher` code
move from `core-agent` is the part of M0 still outstanding).

**Objective:** Give a `core-agent`-driven troubleshooting agent deterministic,
token-dense eyes on Kubernetes/GKE data planes — both **read-path** (one-shot
diagnostic reads invoked mid-investigation) and **watch-path** (resident
subscribers that detect issues before or as they happen and open agent sessions
with warm context). Not predictive/ML: every leading indicator here is
deterministic arithmetic (state transitions, slopes, countdowns).

---

## 1. Mission & Principles

Revised from v2. The v2 doc assumed a cheap-intent-router world ("format for
Gemini Flash", "the LLM must never perform arithmetic"). With a capable model
driving, the rationale changes and so does what we build:

1. **Token density.** Not because the model can't read 150k tokens of logs, but
   because those tokens cost money, evict other context, and slow the loop.
   Deterministic pre-compression (dedup by template, strip nominal state) sits
   between every high-volume source and the context window.
2. **Determinism.** A compiled graph traversal doesn't hallucinate an
   EndpointSlice. Read-path checks are exact; the model reasons over their
   output, never re-derives it.
3. **Fewer round trips.** A powerful model reasons better over one dense,
   correlated payload than over five sequential tool calls it stitches together
   across turns. This pushes toward *fewer, wider* tools — the opposite of
   v2's 25-binary matrix — and toward pre-warmed sessions (§7.6). The K8s API
   is flat and resource-centric; reconstructing "what relates to this pod"
   costs an agent 10–15 round trips unless something maintains the relations
   for it — that something is the topology index (§6).
4. **Leading indicators over autopsies.** A k8s Event is the autopsy. The
   signals that run ahead of Events are state transitions, trends (slope →
   ETA), and countdowns (expiries, quota headroom). The watch-path exists to
   surface these before the human operator knows.
5. **Zero nominal state — but never ambiguous silence.** Healthy resources are
   omitted from output, and every invocation ends with an explicit summary line
   (`scanned=412 findings=0 elapsed=1.2s`) so an agent can distinguish
   "cluster healthy" from "wrong flag / broken tool".
6. **Deterministic read-path, managed write-path.** Tools inspect and diagnose.
   The two *cluster-facing* write actions — GitOps PRs for cluster changes, and
   `QuotaPreference` requests for quota increases (§10.3) — route through the
   daemon's permission gate, never raw write authority. A third write exists and
   is **not** cluster-facing and **not** yet daemon-gated: `lookout triage
   status` (§9.4) upserts a triage-status record into the sentinel's `--store`
   SQLite file directly, with `--store` access control as its sole authorization
   until core-agent's memory surface ships the gate
   (docs/triage-status-write-design.md, "Out of scope"). It cannot change the
   cluster, but it can steer the sentinel's own routing — see §7.8. A
   fourth, opt-in and cluster-facing, is `lookout net probe-from`, which
   adds an ephemeral probe container to one named pod; it is outside the
   default deployment and the default MCP surface (§5, amendment of
   2026-10-07).
7. **Closed loops.** An agent that acts must learn from the world whether the
   action worked. The sentinel that watched a symptom appear also watches it
   clear and injects the resolution (§7.4). Every incident therefore produces a
   trajectory with a verified outcome (§9.3).
8. **No secrets in context.** Every payload that can carry a spec passes
   through the sanitizer (§6.5): secret values, `env` credentials, and
   system metadata (`managedFields`, `resourceVersion`, `uid`) are
   stripped/masked before anything reaches stdout, an MCP response, or an
   inject. Defense in depth, applied in `pkg/emit`, not per-tool.

Token-reduction figures from v2 are treated as directional motivation, not
acceptance criteria.

---

## 2. Repository

**Name:** `go-steer/k8s-lookout`. A lookout is the crew member posted to spot
trouble before it reaches the ship — precisely the watch-path mission, and it
fits the `go-steer` nautical theme. The `k8s-` prefix scopes the repo honestly
(every tool here presumes a Kubernetes data plane) and establishes the
`*-lookout` pattern for future domains (a hypothetical `gcp-lookout` for
non-k8s cloud estates, etc.) sharing the same signal-engine philosophy. The
**binary stays `lookout`** — short commands matter for agents and operators
alike, and only one lookout is ever installed in a given environment.
(Rejected: `dataplane` — collides with GKE Dataplane V2 in exactly the
conversations this tool lives in; `sentinel` — Redis Sentinel et al.; `dpi` as
a repo name — deep-packet-inspection connotation.)

**One repo, not three.** A parallel proposal split this into sibling repos
(`k8s-graph` for the topology engine, `kube-distill` for distillation). We
reject the split: the graph is substrate consumed by half the tool matrix
(§6.4), and "distillation" *is* this suite — log clustering is `triage logs`,
timeline synthesis is `triage events`/`triage changes`, `TriagePod` is
`bundle`, MCP exposure is `lookout mcp`. Separate repos would reintroduce
exactly the contract-drift problem the multicall consolidation solves. (That
proposal also referenced ecosystem components `mast` and `vessel`. `mast` is
real but pre-fork — a planned lean fork of `core-agent` for unattended,
library-embedded workloads; it shares `core-agent`'s daemon surface, so
lookout's contract (§3) is unchanged whichever runtime a deployment uses.
`vessel` does not exist; the embedded store is SQLite (§9).)

**Module:** `github.com/go-steer/k8s-lookout`

**Layout:**

```
k8s-lookout/
├── cmd/lookout/         # single multicall binary (see §4)
├── pkg/
│   ├── kube/            # client bootstrap (extracted from k8s-event-watcher buildKubeClient)
│   ├── emit/            # logfmt/json envelope + summary line + sanitizer (§4.2, §6.5)
│   ├── graph/           # in-memory topology index + history (§6)
│   ├── engine/          # filter → dedup → storm → severity pipeline (extracted from watcher)
│   ├── sources/         # signal sources (§7.2), one package per source
│   ├── checks/          # read-path check implementations, shared by CLI / MCP / enrichment
│   ├── cloud/           # Provider interface + pkg/cloud/gke implementation (see below)
│   ├── inject/          # daemon HTTP client (extracted from injector.go)
│   └── store/           # sentinel-local SQLite: occurrences + graph history (§9.1)
├── skills/              # workflow skills + per-symptom playbooks (§4.4); version with output formats
├── deploy/              # k8s manifests + RBAC per scope tier (§11)
├── docs/
│   └── DESIGN.md        # this document
└── go.mod
```

**Dependencies:** `k8s.io/client-go`, GCP SDKs (Logging, Monitoring, Compute,
Cloud Quotas), and the OpenTelemetry SDK. This module does **not** import
`github.com/go-steer/core-agent/v2`: the sentinel talks to the daemon over
HTTP (`pkg/inject`, `pkg/sources/tokenburn`), which is a wire contract, not a
build-time one. The one library dependency that did exist — core-agent's
`pkg/telemetry` for OTel setup — was ported to `internal/telemetry`, because
going through core-agent pulled its whole agent-framework stack
(`google.golang.org/adk`, `google.golang.org/genai`) into this binary's
dependency graph for ~100 lines of standard SDK wiring. Inject payload types
stay in-tree for the same reason; a shared contract package would be a
deliberate, separately-argued decision. `core-agent` never imports `lookout`,
and now the reverse holds too.

**What moves here from `core-agent`:** `cmd/k8s-event-watcher` in its entirety
(it becomes `lookout watch`, §7), plus `docs/dataplane-intelligence-tools.md`
(as historical appendix) and this document. After the move, `core-agent` drops
all `k8s.io/*` dependencies from its `go.mod`.

**Why a separate repo** (recap of the settled decision):

- `core-agent`'s DESIGN.md and the k8s-event-agent design both state the
  policy: the daemon stays k8s-agnostic; no k8s bloat in core.
- Release cadence: this suite chases k8s minors and GCP SDK bumps; `core-agent`
  has GA discipline.
- Playbooks/skills must version in lockstep with tool flags and output formats,
  not with the daemon — they ship in this repo's `skills/`.

### Portability: the cloud-provider boundary

~80% of the suite is pure client-go and works on **any conformant Kubernetes
cluster** — the entire `triage` group, `state edges|webhooks|volumes`,
`stab drift|drain`, `bundle`, `health`, `net probe`, the topology index, and
the sentinel sources `k8s-events`, `object-state`, `rollout`, `saturation`
(metrics.k8s.io + kubelet stats), `degradation`, `expiry`, `ingress` (pure
client-go — it reads the Events ingress-gce writes), `token-burn`, and
`app-logs`.
The GKE/GCP surface is small and enumerable: the `cloud` command group,
`state wi`, the `perf probe` backend, the `quota` source, and one of the three
cluster-autoscaler sub-sources (§10.1).

We keep one repo (a `gke-lookout` split would fork the engine, the schema, and
the skills for ~20% of the surface) and enforce the boundary architecturally:

- **`pkg/checks` and `pkg/sources` never import GCP SDKs.** Cloud-touching
  functionality goes through a `pkg/cloud.Provider` interface (capacity
  explanations, quota inventory, orphan sweeps, metrics queries, workload
  identity verification); `pkg/cloud/gke` is the first implementation.
- **No provider configured → explicit, not broken.** Cloud-dependent commands
  and sources report `unavailable reason="no cloud provider configured"` in
  their summary line / startup check, consistent with the fail-loudly
  principle (§11). `lookout mcp` and `--help` omit or mark them. Everything
  else runs untouched — a vanilla-k8s user gets a fully functional lookout.
- **Graceful degradation inside features:** the capacity source runs on the
  two upstream-portable CA sub-sources (Events + status ConfigMap) everywhere;
  the GKE visibility logs sub-source lights up only with the `gke` provider
  (§10.1). `perf probe` packs are metrics queries behind the provider's
  metrics backend — Cloud Monitoring today, a Prometheus backend when a
  non-GKE consumer materializes (§15 Q4).
- A `nogcp` build tag can produce a slimmer binary without GCP SDK linkage for
  pure-k8s deployments; optional, decided at M1 by measured binary-size delta.

A future EKS/AKS provider is a new `pkg/cloud/<impl>` (IRSA is the `state wi`
analog, capacity-insufficiency events the stockout analog) — no engine,
schema, or skill changes.

---

## 3. Contract Boundaries

Three interfaces, all pre-existing, none new:

| Boundary | Contract | Direction |
| --- | --- | --- |
| `core-agent` daemon | `POST /sessions`, `POST /sessions/<sid>/inject` HTTP API | lookout → daemon |
| `core-agent` cost stack | cost/usage query API (token-burn source, §12) | lookout → daemon |
| Fleet aggregation layer (external) | rollup-ready signal schema (§8); per-cluster deployment | the fleet layer consumes lookout signals |

**Fleet scope is explicitly out of scope for this repo.** One process watching
a thousand API servers is wrong on every axis (API server load, credential
blast radius, failure domain). lookout deploys per cluster (watch-path) or per
project (quota source); cross-cluster rollup and coordination belong to a
fleet aggregation layer, out of scope for this repo. This includes a
*federated central graph*: the topology index (§6) is strictly per-cluster,
and the fleet layer joins signals — not graphs — across clusters. What
lookout owes the fleet tier is a signal schema a fleet-level consumer can
aggregate without parsing prose — §8.

**Amendment (2026-10-14): on-demand reads are not watching.** The
objection above is to a process *watching* many API servers: resident
informers on each, whose load, memory and credential reach grow with
the fleet. A shared `lookout mcp` endpoint that answers tool calls for
several clusters holds no informers. Each call names exactly one
cluster, reads it, and finishes, so API-server load follows calls, not
clusters. That is admitted, at any cluster count. What stays out of
scope is unchanged: no tool merges, rolls up or compares answers across
clusters, and the topology index stays per-cluster. The agent combines
per-cluster answers, as the fleet layer combines signals. Design, scale
argument and limits are in
[`mcp-multi-tenant-design.md`](./mcp-multi-tenant-design.md).

---

## 4. Packaging & Invocation

### 4.1 One multicall binary

v2 specced 25 binaries under `/app/bin/<category>/`. Each would statically link
client-go and/or GCP SDKs (40–70 MB apiece → multi-GB image, 25 release
artifacts, 25 copies of the same flag/timeout/client scaffolding). Instead:
**one binary, `lookout`**, busybox-style. Symlinks can reproduce a
`/app/bin/<category>/<name>` layout if a deployment wants it, but the canonical
surface is subcommands:

```
lookout watch        # resident sentinel (§7) — the evolved k8s-event-watcher
lookout mcp          # serve read-path checks as MCP tools (§4.3)
lookout scan         # zero-argument entry point: every target-free incident check, then edge drill-down
lookout bundle       # correlated incident snapshot (§5, first call of every incident)
lookout health       # composed cluster scorecard: live checks + open findings + triage state (§5)

lookout triage   delta|logs|events|top|radius|changes|spec
lookout findings diff|ack           # run-to-run transitions + ack windows (§9.5)
lookout state    edges|webhooks|wi|volumes
lookout stab     drift|drain
lookout perf     probe --pack=apiserver|apf|etcd|startup
lookout cloud    stockout|orphans|ipspace|quota
lookout net      probe --dns|--tcp|--http    # active checks (§5, phase M3)
```

One release, one image, shared informer/client bootstrap, one output-envelope
implementation, and the agent discovers the whole surface from one `--help`.

**The one exception: `cmd/leeway`.** The repo builds a second binary, and it is
named here rather than left to be discovered, because "one multicall binary" is
the rule it departs from. `leeway` runs the placement subsystem — the
topology-drift and compute-class sources of `docs/leeway-design.md` — against
one cluster and exports their metrics, with no inject path, no store and no
read-path commands. It exists for three things §2.4 of that document argues for:
clusters not running lookout at all, a metrics-only deployment whose consumer is
Grafana and a rotation rather than an agent, and isolating the subsystem under
kwok for the scale runs.

It is an **optional artifact, not a second user-facing CLI surface**. Nothing in
it is reachable only from there — `lookout watch` runs the same two sources with
a larger flag surface, a store and the inject path — so an operator choosing
between them is choosing how much they want, never what is available. The
argument against 25 binaries does not apply to it: it links the same client-go
already linked, adds no SDK, and its whole cost is one more `go build` target.

What it buys in return is enforcement. `docs/leeway-design.md` §2.4 names four
layering disciplines the subsystem's embeddability rests on, and this binary is
the thing that stops compiling when one slips — a property no amount of prose in
`CONTRIBUTING.md` provides. The two that are import-graph properties are also
checked directly, by `TestLayering_TheImportGraphMatchesTheDesign` in
`pkg/sources`.

**It must not run alongside `lookout watch` against the same cluster.** Both
build a Pod informer, and a second one on the largest stream in the cluster is
precisely the duplicate watch the shared-factory work exists to avoid. Run one or
the other. `docs/site/src/content/docs/operations/leeway-standalone.md` states the
constraint in operator-facing terms, alongside what the standalone gives up.

### 4.2 CLI contract

- **Common flags:** `--namespace=<ns>|-A`, `--workload=<Kind>/<ns>/<name>`,
  `--since=<dur>`, `--format=logfmt|json` (default logfmt), `--timeout=10s`
  (every command wraps `context.WithTimeout`; a command that composes many
  checks may declare a larger default — `scan` uses 60s — and every surface
  renders the default actually in force). Graph-backed commands
  additionally accept `--at=<RFC3339|dur-ago>` for point-in-time queries
  (§6.6).
- **Exit 0:** pure token-dense payload on stdout — no banners, no progress —
  **always terminated by a summary line**: `scanned=<n> findings=<n> elapsed=<d>`.
  Empty findings are explicit, never implicit.
- **Exit 1+:** structured diagnostics on stderr only; stdout stays clean so a
  captured stream never corrupts the context window. Exit 2 for usage errors.
- **Sanitization:** all output passes the §6.5 sanitizer in `pkg/emit`.

### 4.3 Three invocation surfaces, one implementation

All read-path logic lives in `pkg/checks`, consumed by:

1. **CLI** — for deployments where the agent has a shell (`bash` tool).
2. **MCP server** (`lookout mcp`, stdio, or HTTP: loopback by default,
   off-host only with authentication and an access log; one endpoint may
   serve several clusters and read as each caller's own Google identity,
   per [`mcp-multi-tenant-design.md`](./mcp-multi-tenant-design.md),
   amendment of 2026-10-14) — the v2.6
   retrospective showed distroless images kill `bash + curl`; MCP is how a
   distroless `core-agent` daemon calls these checks natively. Each subcommand
   maps 1:1 to an MCP tool with a JSON schema derived from its flags (e.g.
   `bundle` → `k8s_triage_workload`, `triage radius` → `k8s_blast_radius`).
3. **In-process enrichment** — `lookout watch` calls `pkg/checks` directly to
   pre-warm incident sessions (§7.6). No fork/exec; shares the informer cache
   and the live topology index.

**Amendment (2026-11-25, #867 — MCP surface ergonomics):** CLI flags, CLI
defaults, CLI stderr diagnostics, and CLI exit codes stay unchanged per
`docs/cli-stability-policy.md`, while the MCP transport applies four
surface-specific ergonomic refinements derived mechanically from
`checks.Command` metadata:

1. **MCP-worded diagnostics and descriptions.** Usage errors returned as
   JSON-RPC `InvalidParams` (`-32602`) omit `Run 'lookout <cmd> --help' for
   usage.` (`emit.RunConfig.OmitHelpHint`) and translate CLI flag tokens
   (`-A`, `--namespace`, `--workload`, and command `--<flag>` names) to MCP
   JSON property names (`all_namespaces`, `namespace`, `workload`,
   snake_case flags) in both error messages and tool/property descriptions.
   Server-scoped `lookout mcp` flags (`--exemptions`, `--store`, etc.) stay
   CLI-worded.
2. **Default `all_namespaces: true` on namespace-scoped audit tools (MCP
   only).** On the MCP surface, the eight namespace-scoped audit tools
   (`k8s_audit_all`, `k8s_audit_workloads`, `k8s_audit_hardening`,
   `k8s_audit_rbac`, `k8s_audit_netpol`, `k8s_audit_namespaces`,
   `k8s_audit_computeclass`, `k8s_audit_ai`) declare
   `MCPDefaultAllNamespaces: true` so calling them with no `namespace`,
   `all_namespaces`, or `workload` (where supported) argument defaults to
   `all_namespaces: true` (reflected as `default: true` in their JSON
   schemas). Explicit `namespace`, `workload` (or `target` alias), or
   `all_namespaces: false` overrides the default; CLI `lookout audit ...`
   still requires explicit `--namespace`/`-A`/`--workload`. Accepted
   trade-offs:
   - *Large-cluster timeout risk:* `k8s_audit_all` runs under its 60s
     default timeout and returns no partial findings if a full-cluster sweep
     exceeds the deadline; callers on large clusters should narrow with
     `namespace` or raise `timeout`.
   - *Response-size truncation:* an all-namespace sweep produces more
     findings and is more likely to hit `--max-response-bytes` (default
     100,000 bytes). Mitigated by stably sorting non-timeline findings
     worst-first by severity (`critical`, `warning`, `info`) before
     truncating so severe findings in alphabetically later namespaces
     survive the cut.
   - *Namespace-scoped RBAC callers:* a caller with only per-namespace
     `RoleBinding` grants hitting cluster-wide list calls receives either
     `read.unavailable` findings (`pkg/checks/audit/snapshot.go`'s
     `ForbiddenRefusal` handling) or fatal `Forbidden` errors
     (`fatalRefusal` in `pkg/checks/audit/netpol.go` and
     `pkg/checks/audit/templates.go`, returned as MCP tool errors) and
     should pass `namespace` explicitly.
3. **Strip inapplicable scope properties from schemas and narrowing hints.**
   Commands declare rejected common scope flags in
   `checks.Command.InapplicableCommonFlags` (`namespace`, `A`, `workload`,
   `since`); `internal/mcpserver` omits those properties from `inputSchema`,
   rejects them (including the `target` alias when `workload` is omitted),
   and restricts `response_hint` narrowing suggestions to properties the
   tool actually accepts.
4. **Hide tools whose required server-scoped path flag is unset.** Tools
   declaring `MCPRequiresServerFlag` (`k8s_audit_exemptions` requiring
   `--exemptions`, `k8s_findings_diff` requiring `--store`) are omitted from
   `tools/list` and `--list-tools` when the corresponding server flag is
   unset; explicitly requesting one in `--tools` fails startup with an
   actionable error naming the missing flag, while `-<tool>` removals stay
   valid no-ops. `k8s_cluster_health` (which degrades cleanly without a
   store) as well as `k8s_triage_status` and `k8s_findings_ack` (which
   remain intentionally advertised and refuse with `--store is required`
   when `--store` is unset) stay on the default surface.

### 4.4 Teaching the agent the surface

A tool the model doesn't know to reach for is shelfware. Education is layered
by invocation surface, cheapest-first:

1. **Self-describing surfaces carry their own docs.** MCP tool descriptions
   (generated per §4.3) are written as micro-skills — one sentence of *when to
   reach for this*, not just what it does — and anchor to concepts the model
   already knows ("`triage spec`: kubectl describe, but token-dense and
   secret-safe"). The per-field output glossary is deep documentation, not
   part of the micro-skill: a description ends with a pointer, and the
   server-native `k8s_explain_fields` tool serves the glossary on demand
   (#878). Inlined, it was most of every schema and was re-sent on every
   model call. `--help` output follows the same discipline: terse,
   exhaustive, example-bearing, written for an agent reader. One `lookout
   --help` discovers the whole surface.

2. **Skills map to workflows, never to commands.** The agent is never in a
   "`state volumes`-shaped task"; it is in an incident investigation, a health
   assessment, a capacity question. `skills/` therefore contains a small
   number of task-triggered skills, each teaching the *decision tree across
   commands* — which is the real knowledge:

   ```
   skills/
   ├── k8s-triage/        # incident investigation: bundle first; logs vs events vs radius; when to net-probe
   ├── cluster-health/    # on-demand & scheduled assessment: health, reading the scorecard, when to drill down
   ├── k8s-capacity/      # stockout/quota/ipspace forecasting; drafting the QuotaPreference request
   ├── gitops-drift/      # stab drift + triage changes: separating "who diverged" from "what changed"
   └── playbooks/         # per-symptom (CrashLoopBackOff, FailedMount, …) — the v2.6 convention, now
                          #   naming exact lookout commands per step
   ```

   Three-level progressive disclosure matches the token budget: frontmatter
   (~50 tokens, always in context) answers "lookout exists, is it relevant
   now"; the SKILL.md body (on trigger) teaches the workflow; per-command
   deep docs live in each skill's `references/` (flag detail, output-field
   glossary, shared envelope semantics) and load only when a command is
   actually being run. One skill per command is explicitly rejected: ~20
   competing frontmatter entries, none matching how tasks arrive, none
   teaching command sequencing.

3. **One source of truth, generated outward.** Command metadata in
   `pkg/checks` (name, flags, when-to-use line, output fields, and the
   ledger of finding kinds the command can emit) generates `--help`, the
   MCP schemas, the skill `references/` stubs, and the site's reference
   pages including the finding-kind glossary unioned across every command.
   The §13 contract tests validate skill-doc examples against golden
   outputs and reject a finding whose kind or severity the emitting
   command did not declare, so the surfaces cannot drift apart silently
   and the declarations cannot drift from the code.

4. **In-context education at the moment of need.** The enrichment bundle's
   overflow keys already name the follow-up `lookout` commands the agent can
   run (§7.6) — the inject itself teaches by example, exactly when it
   matters. Playbooks do the same per symptom. Skills teach ambient
   capability; injects and playbooks teach the next move.

Distribution: skills ship in this repo (they version with tool flags and
output formats — §2) and install into the consuming deployment's
`.agents/skills/` (project scope) or `$HOME/.agents/skills/` (user scope) via
the deploy recipes.

---

## 5. Read-Path Tool Matrix

Consolidated from v2's 25 binaries. Disposition summary: 8 kept, 11 merged into
5, 4 respecced (they were designed against APIs that don't behave as v2
assumed), 2 cut, 7 added.

| Command | Absorbs (v2 names) | Mission | Notes |
| --- | --- | --- | --- |
| `triage delta` | `workload-delta`, `node-pressure-sifter`, `disruption-budget-analyzer`, `kernel-sentry`, `spot-countdown` | One scan → every abnormal object: broken workloads, aged Pending pods, node pressure/NPD conditions, gridlocked PDBs, imminent spot reclaims, **degraded system add-ons** (CoreDNS / CNI / kube-proxy / CSI DaemonSets desired-vs-ready in `kube-system`), **namespaces at ResourceQuota limits**. | The agent's first move is "show me everything abnormal" — one call, not five. Resource-class toggles (`--only=pods,nodes,pdb,system,quota`). The system-addon and k8s-ResourceQuota classes came from the health-check review: CoreDNS/CNI degradation means the cluster is down while every workload status claims green, and a hit quota silently blocks scaling — both were missing from v2 and v3.0/3.1. |
| `triage logs` | `log-condenser` | Template-fingerprint log dedup, probe-noise strip, top-5 stack frames. | **Highest-value tool in the suite; build first.** ~150k tokens → ~350. Implementation: Drain-style template tree (fixed-depth parse tree over tokenized lines) rather than v2's flat regex+SHA256 — better clustering of near-identical templates at the same cost. |
| `triage events` | `ev-sifter`, `hpa-loop-catcher` | Deduped chronological event timeline over the owner-reference tree. | Shares `pkg/engine` with `lookout watch` — pull mode of the same filter/dedup; owner tree resolved via the topology index (§6). HPA thrash detection is an analysis mode here: the HPA object keeps no replica history; oscillations are recovered from `SuccessfulRescale` events. |
| `triage top` | `top-analyzer` (point-in-time only) | CPU/mem saturation vs limits, right now. | **Respecced:** v2's slope math needed a time series a one-shot binary doesn't have. Slope → ETA lives in the saturation source of `lookout watch` (§7.2), which does. `triage top` reports the instant; `--history` variants query Cloud Monitoring. |
| `triage radius` | *(new)* | Blast radius for a pod/workload: upstream routes (Gateway/Ingress → Service), lateral neighbors (same node, shared PVC/ConfigMap), downstream dependents. `--at` answers "what was the blast radius when the incident started". | Pure topology-index query (§6). Complements `state edges`: edges verifies *correctness* of dependencies; radius enumerates *impact*. |
| `triage changes` | *(new — closes a v3.0 omission)* | "What changed in the N minutes before onset": rollouts, ConfigMap/Secret updates, HPA rescales, node-pool ops, scoped to the target's graph neighborhood. | The #1 SRE question; identified in the original review but missing from the v3.0 matrix. Powered by the graph delta history (§6.6) joined with the event timeline. |
| `triage spec` | *(new)* | Sanitized, token-dense spec for one resource: system metadata stripped, secrets masked, defaults elided; `--diff` against the previous graph-history revision. | Surfaces the §6.5 sanitizer as a standalone read; the "kubectl describe, but for agents" tool. |
| `state edges` | `edge-tracer`, `endpoint-resolver`, *(new)* TLS-expiry checks | Dependency-graph verification: ConfigMap/Secret keys, RBAC, Service selectors, Service→EndpointSlice→Pod health (orphaned/unready endpoints), TLS secret expiry. | Graph-backed (§6): traversal comes from the index; per-edge validity checks live here. Endpoint resolution is just another dependency edge; cert expiry was missing from v2 entirely. |
| `state webhooks` | `webhook-inspector` | Failing-closed admission webhooks with dead backends. | Kept as specced. |
| `state wi` | `wi-scout` | GKE Workload Identity KSA↔GSA binding verification via IAM API. | Kept as specced; top GKE support driver. |
| `state volumes` | `volume-binder` | RWO multi-attach / cross-zone PV locks via `VolumeAttachment`. | Kept as specced. |
| `stab drift` | `field-sentinel` | Out-of-band drift vs GitOps manager via `managedFields`. | **Respecced:** `managedFields` yields the *manager string* (`kubectl-edit`), never a user identity — v2's `user=` field requires audit logs. Ships as manager-level detection; `--identity` resolves the principal through the §2 audit capability (GKE Cloud Audit Logs; issue #128), explicit-unavailable elsewhere. |
| `stab drain` | `drain-blocker` (+ PDB gridlock analysis) | Everything that will block a node drain: PDBs at `disruptionsAllowed=0`, bare pods, emptyDir without tolerations. | A gridlocked PDB *is* a drain blocker; merged. |
| `perf probe --pack=…` | `api-latency-sifter`, `apf-inspector`, `etcd-sentry`, `startup-profiler` | Cloud Monitoring query packs: apiserver P99 by verb/resource, APF queue saturation + 429s, etcd fsync/db-size, pod-startup P95 trend. | Four v2 binaries that were each "query Monitoring, threshold, emit" → one command, data-driven packs. etcd/APF packs require GKE control-plane metrics enabled — detect and degrade with an explicit `pack_unavailable` finding, not silence. |
| `cloud stockout` | `stockout-sentry` | `ZONE_RESOURCE_POOL_EXHAUSTED` extraction from Cloud Logging, with reroute suggestions. | Point-in-time read; the resident version with history lives in the capacity source (§10). |
| `cloud orphans` | `disk-orphan-scout`, `lb-ghost-buster` | Unattached billing-active GCE disks; forwarding rules / LBs targeting zero pods. | Same sweep shape, one command, `--only=disks,lbs`. |
| `cloud ipspace` | `ip-space-monitor` | Pod/Service CIDR utilization per subnet. | Point-in-time; consumption *rate* lives in the capacity source (§10). |
| `cloud quota` | *(new)* | Per-project quota usage/limit snapshot with nearest-to-exhaustion ranking. | Read companion of the quota source (§10). |
| `bundle` | *(new)* | Given `--workload=…` (or `--incident=<inject payload>`): run delta + events + edges + logs + radius scoped to the target, emit one correlated payload including the sanitized spec. | The first tool call of every incident, and the enrichment payload for §7.6. Converts 4–5 agent round trips into one. Exposed over MCP as `k8s_triage_workload`. |
| `health` | *(new)* | The "are there issues with this cluster?" scorecard: one composed pass over ~10 check categories — control-plane latency (`perf probe` packs), node conditions, crash loops, aged Pending, rollout stalls, PVC/storage health, system add-ons, ResourceQuotas, cert expiry, webhook health — each category reporting `healthy` or findings, merged with open sentinel findings (§9.1) and triage-status records (§9.4). | Composition, not new checks: every category delegates to an existing `pkg/checks` implementation. The merge is the point — output reflects *triaged reality* ("payment-service CrashLoop: triaged 10 min ago, root cause DB pool exhaustion, PR open, downgraded to warning"), not raw telemetry. Exposed over MCP as `k8s_cluster_health`; the per-cluster answer a fleet-level consumer aggregates for the fleet-wide question. |
| `net probe` | *(new)* | Active DNS/TCP/HTTP check from inside the cluster. | Hypothesis confirmation, not inference. Bends read-only in letter, not spirit; still zero cluster mutation. Phase M3. |

**Cut from v2:**

- `stale-object-sweeper` — determining "unreferenced" requires modeling every
  consumer (pod specs, ingress TLS, CSI, cert-manager, external-secrets, …);
  false-positive machine, and housekeeping rather than triage.
- `exec-spy` — specced against an API that doesn't exist: `kubectl exec` emits
  no `core/v1` Event with `Subresource == "exec"`; that's Cloud Audit Log
  territory. Also security-detection scope creep. If ever wanted, it's an
  audit-log query pack, not a tool. Deferred indefinitely.

**Amendment (2026-10-07): one opt-in, privileged probe (issue #539).**
The matrix above is read-only, and `net probe` runs from wherever
lookout runs: it never execs into a pod and never spawns one. That
stays true of every command in the table and of the default
deployment. One command is admitted beside it as a deliberate
exception: `lookout net probe-from --pod=<ns>/<name>` runs the same
DNS/TCP/HTTP checks from inside one named pod's network namespace,
because two caller-path faults (a one-way partition, a caller-only DNS
failure) cannot be seen from anywhere else. It works by adding an
ephemeral debug container (`patch pods/ephemeralcontainers`), not by
exec, and that container stays in the pod's spec for the pod's
lifetime. It is never run by `scan`, `health`, `bundle` or the
sentinel; it is not on the default MCP surface; it needs a grant that
only the optional `deploy-probe/` overlay (Helm `rbac.probeFrom=true`)
adds, together with an admission policy that limits what that grant
can add; and without the grant it answers with an explicit refusal and
changes nothing. Mechanism choice, image pinning, output parity,
authorization, MCP exposure, safety rails and the security review are
in [`in-pod-probe-design.md`](./in-pod-probe-design.md). No other
mutation is admitted by this amendment.

---

## 6. Topology Index (`pkg/graph`)

The relational substrate under the suite. Adopted from the `k8s-graph`
proposal, right-sized, and demoted from product to package: it has no CLI of
its own; it is consumed by `state edges`, `triage radius|changes|events|spec`,
`bundle`, storm correlation (§7.5), and enrichment (§7.6).

### 6.1 Pod-nexus model

Typed nodes and edges centered on the Pod, connecting the traffic/policy
layers above it to the infrastructure below:

```
Gateway/Ingress → Service/EndpointSlice → [NetworkPolicy, RBAC] → POD
POD → Containers | ConfigMaps/Secrets | PVCs/Volumes → Node → Zone
```

```go
type NodeID uint32          // interned identity; names live in the interner
type NodeKind uint8         // Gateway, Service, Policy, Pod, Container, Config, Secret, PVC, Node, Zone, …
type EdgeKind uint8         // RoutesTo, Selects, Governs, RunsOn, Contains, Mounts, …
```

It is a directed *graph*, not a DAG — selector relationships and shared mounts
create cycles across layers; traversals carry visited-sets, and nothing may
assume acyclicity.

### 6.2 Right-sizing: interface first, heroics later

The originating proposal specced CSR adjacency arrays, string interning,
zero-GC arenas, and lock-free everything for 100k pods. Two facts size this
correctly:

- **The informer caches dominate memory.** client-go keeps every watched
  object as a full decoded struct; at any cluster size, the graph's overhead is
  a fraction of what the informers already cost. Optimizing the small term
  first is backwards.
- **Realistic targets, stated on two axes.** These are different questions and
  conflating them is what produced the proposal's numbers:
  - **Pods — a memory question.** Typical single clusters are 1–15k pods. The
    design target is **200k pods**, and nothing in the model has a cliff before
    ~500k. Cost here is linear in object count and is dominated by the informer
    caches, so the answer is `GOMEMLIMIT` and cache trimming, not data-structure
    heroics.
  - **Events/sec — a CPU question, and the one that actually binds.** The design
    target is **500 pods/sec sustained scheduling**, which at ~8 watch events per
    pod lifecycle is roughly **5,000 events/sec** — still "low thousands", and
    about a quarter of a core across the whole watch path. The proposal's 50k
    events/s target remains fiction and stays dropped; a cluster does not reach
    it by having more pods, only by churning them ten times faster than anything
    we have measured.

  A 200k-pod cluster is therefore not ten times harder than a 20k-pod one — it is
  ten times more memory and roughly the same CPU. See
  [`leeway-design.md`](./leeway-design.md) §6.6 for the tier table and §6.6.1 for
  the per-event cost model these numbers come from, including the zone-outage
  burst (~66k pod moves over ~130 s) that is the real stress case.

So: the **interface** is designed for the compact representation (uint32
`NodeID`s, typed edge kinds, readers query an `atomic.Pointer[Graph]` COW
snapshot and never take locks), but the **initial implementation** is plain
Go maps behind that interface. CSR packing and arena allocation are
profile-triggered optimizations (§15 Q5), not v1 work. The COW/single-writer
discipline is kept from day one — not for throughput, but because it makes
"readers see a consistent topology" trivially true, which matters for
correctness of blast-radius answers during churn.

### 6.3 Ingestion

- **Initial sync:** paged `List` (limit ~5000, ResourceVersion bookmarks) per
  resource kind, built off to the side, then one atomic pointer swap. The
  read-path serves nothing until the first swap.
- **Steady state:** the same shared informer factory the sentinel already runs
  feeds `ADD/UPDATE/DELETE` deltas through a single-writer loop into the next
  COW snapshot (batched; swap at most every few hundred ms — readers don't
  need per-event freshness).
- One informer set serves the sentinel sources *and* the graph; the graph adds
  watches only for kinds no source needs (Gateways, NetworkPolicies).

### 6.4 Consumers

| Consumer | Query shape |
| --- | --- |
| `state edges` | outbound edges of a workload + per-edge validity checks |
| `triage radius` | BFS up (routes), lateral (shared node/volume/config), down (dependents) with depth limit |
| `triage events` / `triage changes` | owner-chain resolution; neighborhood scoping for change filters |
| `bundle` / enrichment (§7.6) | radius + edges + owner chain in one pass |
| storm correlation (§7.5) | blast-radius key: given N incident objects, find the shared ancestor (node, owner, config) — one of three tiers, the other two read the signal rather than the graph |
| `triage spec --diff` | previous revision lookup from history (§6.6) |

### 6.5 Sanitizer

Lives in `pkg/emit`, applied to every payload on every surface (CLI, MCP,
inject) — not opt-in per tool. On the inject surface the mask runs at
dispatcher payload assembly (`internal/watch`), since `pkg/inject` is a
dependency-free leaf that cannot import the sanitizer. Strips system metadata (`managedFields`,
`resourceVersion`, `uid`, noisy status), elides defaulted fields, and masks
secret material: `Secret.data` values, env vars sourced from Secrets, and
value-shaped strings matching credential heuristics → `[REDACTED]`. The graph
never stores secret *values* at all — only names, keys, and content hashes
(so `triage changes` can say "secret db-credentials changed" without ever
holding the payload).

### 6.6 History: persistence is for time-travel, not recovery

The proposal justified an embedded WAL (PebbleDB) with <200ms crash recovery.
Rejected on two grounds: **(a)** recovery is free — the K8s API server is the
source of truth and informers must re-list/re-sync after any restart long
enough to fall out of the watch cache window anyway; a paged rebuild is
seconds, once per restart of a resident daemon. **(b)** A second embedded
storage engine next to the sentinel's SQLite store is complexity without a
customer.

What persistence *does* buy is **point-in-time topology**: "what did the blast
radius look like 20 minutes ago when the incident started." So:

- Periodic graph snapshots (every ~5 min, compressed binary of the node/edge
  arrays, tagged with ResourceVersion) + the per-delta change log, both in the
  existing sentinel-local SQLite store (§9.1), same TTL policy.
- `--at=<time>` on graph-backed commands resolves to nearest-snapshot +
  replay-forward.
- The delta log doubles as the data source for `triage changes` — one
  mechanism, two features.

History is a watch-path feature: one-shot CLI invocations without a resident
sentinel serve `--at` queries only if pointed at a sentinel's store
(`--store=`); otherwise they answer live-only and say so in the summary line.

---

## 7. Watch-Path: `lookout watch` (the sentinel)

The existing `k8s-event-watcher` — informer → filter → dedup → per-incident
session inject — is the seed. Its pipeline is already source-agnostic
(`TriageEvent` deliberately carries no k8s types), so it generalizes to a
**signal engine**: one resident process per cluster, pluggable signal sources
feeding a shared pipeline. We do not build N sidecars.

### 7.1 Pipeline

```
sources (N) → filter → dedup → storm correlation → severity routing → enrichment → inject
                                     (§7.5)            (§7.7)           (§7.6)
```

Filter, dedup, and the injector are extractions of the shipped
`filter.go` / `dedup.go` / `injector.go` into `pkg/engine` and `pkg/inject`.
Storm correlation, severity routing, and enrichment are new stages.

#### `FailedScheduling` autoscaler-verdict gate (#835)

When the `capacity` source is enabled, `pkg/engine.Filter` gates `k8s-event`
`FailedScheduling` signals in strict order before dedup:

1. **Fail-open pod-state point lookup** on `capacity`'s synced `podLister`:
   bound (`spec.nodeName != ""` / `phase != Pending` / `PodScheduled=True`),
   absent, or UID-mismatched pods hold as `failedscheduling_not_pending`
   (blocking delayed `events.k8s.io/v1` `finishSeries` writes); Pending pods
   with `PodScheduled=False` and `Reason != Unschedulable` (e.g.
   `SchedulerError`, which neither `capacity.pending-aged` nor autoscaler
   verdicts cover) pass immediately; Pending pods with `Reason=Unschedulable`
   or no `PodScheduled=False` condition yet (informer cache lag) continue into
   the gate.
2. **Stale sighting hold** (`> 15m` since `LastSeen`, zero fails open) →
   `failedscheduling_stale`.
3. **Autoscaler verdict check** against `capacity`'s bounded per-cluster
   `(namespace, uid)` verdict memo (4,096 entries with per-namespace fair
   eviction, TTL `max(--dedup-window, --scaleup-hold + 15m)`, recorded
   pre-arming from `cluster-autoscaler` `TriggeredScaleUp`,
   `NotTriggerScaleUp`, and `FailedScaleUp` Pod events; keyed on
   `metadata.namespace` after rejecting `involvedObject.namespace !=
   metadata.namespace`, with same-second trigger vs decline ties delegated to
   `pkg/leeway.LatestScaleUp` over 1 s-truncated timestamps):
   - `NotTriggerScaleUp` / `FailedScaleUp` strictly predating `LastSeen` at 1 s
     truncation (`sig.LastSeen.Truncate(1s) > verdict.At.Truncate(1s)`) passes
     immediately;
   - `TriggeredScaleUp` within `--scaleup-hold` (default `15m`) of `LastSeen`
     holds as `scaleup_hold`.
4. **Autopilot scale-to-zero hold** (`--autopilot-scale-to-zero-hold`, default
   `true`): when `pkg/cloud.Provider`'s `ClusterConfig.Autopilot` is true
   (absent provider / unavailable `ClusterConfig` fails open with an explicit
   startup log line), an exact trimmed message `"no nodes available to schedule
   pods"` with no autoscaler verdict holds as `autopilot_scale_to_zero`.
5. **Count and span backstop**: `--failedscheduling-min-count` (default `5`;
   `0` fails open, `1` disables) → `failedscheduling_min_count`, then
   `--failedscheduling-min-span` (default `2m`; zero timestamps fail open, `0`
   disables) → `failedscheduling_min_span`.

**Safety boundaries:** if the `capacity` source is not enabled (e.g.
`--sources=k8s-events` or `--sources=auto` skipping `capacity`), the entire
gate auto-disables with one loud startup log line (and while `capacity`'s pod
cache is not yet synced/armed, `PodSchedulingUnknown` fails open) so no pod is
ever held up to 30 m on a series-only scheduler without `capacity.pending-aged`
running as the safety net. Because `source.component` / `reportingController`
is author-written (not authenticated by `kube-apiserver`), cross-namespace
spoofing is blocked by rejecting `involvedObject.namespace !=
metadata.namespace` and keying on `metadata.namespace`, while any
same-namespace forged `cluster-autoscaler` `TriggeredScaleUp` mute is bounded
at `max(15m, --pending-age)` by `capacity.pending-aged`, which reads Pod
conditions rather than Events. Disabling all four `(experimental)` knobs
disables the entire gate (including `not_pending` and `stale`), keeping
event-#1 behavior reachable by flag. Per-pod gate decisions are logged at most
once per 15 m unless the decision changes (bounded 50k-entry memo, suppressing
overflow), while `lookout_events_filtered_total{gate}` counts every sighting.

#### Probe warm-up gate (`--unhealthy-startup-grace`)

A readiness or startup probe failing while its container is still coming up is
the probe doing its job: the kubelet probes a port nothing listens on yet and
records `connection refused` several times in a container's first seconds, so
`--unhealthy-min-count=3` alone is crossed by every slow-starting pod of every
rollout (the watch-path eval, #921, opened 6 sessions this way during fixture
deploys). The k8s-events source therefore marks an `Unhealthy` event
`Signal.ProbeWarmup` when the pod cache shows its container has not been Ready
since it last started and the failures fall within the grace (default `2m`) of
that start, when they all came before the container's first Ready, or when
they fall inside a run that ended within the grace of its start (a container
that exited before it came up: the restart is the crash-loop gates' signal,
with their own debounce); the filter drops marked events under `gate="unhealthy_warmup"`. This is a decision
on current pod state when the event arrives, not `#214`'s rejected deferred
queue: a container still not Ready past the grace keeps producing events, and
those pass. Liveness failures, unknown pods and replaced pods fail open, and so
does a container that is not running unless the failures fall in a short run
that has ended; `0` disables the gate.

The same gate drops a readiness or startup failure from a pod that is being
deleted, or that a synced pod cache no longer holds (`Signal.ProbeShutdown`,
`gate="unhealthy_shutdown"`). A rollout's replaced pod stops listening and the
kubelet records one more failure while it terminates. In the eval, that last
failure crossed the count for a pod replaced 75 s after it started. Its
container had already exited, so the warm-up check failed open. The
replacement pod reports its own failures. "Gone" requires the pod informer's
initial LIST to have finished: a cache that never syncs (pods list refused)
would otherwise call every pod gone.

#### Settle gate (`--settle`, #834)

To suppress transient crash-loop startup blips (such as kubelet object-cache
warm-up races that cross `--backoff-min-count=3` in seconds and self-heal
before 2 m) without reintroducing `#214`'s rejected deferred grace queue,
`pkg/engine.Filter` supports an opt-in `(experimental)` age gate `--settle`
(default `0` / disabled; e.g. `--settle=2m`). Running in `Filter.Decide`
immediately after the count gates, it requires the Event's own sightings to
span at least `--settle` (`sig.LastSeen.Sub(sig.FirstSeen) >= settle`, failing
open when either timestamp is zero).

- **Family scope (narrow by design):** applies **only** to `k8s-event` signals
  whose message-aware canonical reason is `CrashLoopBackOff` (covering kubelet
  repeating container-restart `BackOff` and `CrashLoopBackOff`, never
  image-pull `BackOff`) or `Failed` matching two explicit transient startup-race
  messages (`"Error: host IP unknown; known addresses:"` prefix, or
  `"Error: open "` prefix + `"/etc-hosts: no such file or directory"` suffix).
  `FailedMount`, `Unhealthy`, `ImagePullBackOff`, `ErrImagePull`,
  `FailedScheduling`, `OOMKilled`, `Evicted`, `NodeNotReady`,
  `NetworkNotReady`, and non-allowlisted `Failed` are explicitly exempt so
  smoke-tier latency and storm correlation windows stay unaffected.
- **Hold tracker, repeat-blip clamping, and outcomes:** when `--settle > 0`,
  the dispatcher runs a bounded 4,096-entry per-cluster hold tracker that
  records keys held by `GateSettle` (`gate="settle"`), counts
  `lookout_watch_gate_outcomes_total{gate="settle",outcome="forwarded"}` when a
  held key later lasts past `--settle`, and sweeps keys unsighted for
  `settle + 5m` (kubelet's 300 s back-off ceiling) as `outcome="self_resolved"`
  while storing a cleared tombstone (`EventLastSeen`). Before `Filter.Decide`,
  the dispatcher checks both cleared-blip tombstones and a read-only
  `DedupCache.LastRetiredTS(key)` lookup (which never mutates or deletes `#816`
  replay tombstones): if `sig.LastSeen` is strictly after a prior cleared or
  resolved sighting, a copy of `sig` with `FirstSeen` clamped to the new blip's
  start is evaluated so repeat blips inside the 1 h Event TTL are settled from
  their own start (leaving the wire payload's `FirstSeen` intact). Both the
  hold tracker and `#816` tombstones are memory-only, so a sentinel restart
  fails open on repeat-blip start. At `--settle=0` (default), the tracker is
  inactive and `lookout_watch_gate_outcomes_total` stays silent. Live GKE 1.37
  measurement (`shipmind-stage`, 2026-11-20) confirmed kubelet `BackOff` hits
  `count=4` at `99s` inside `client-go`'s 25-event per-object burst bucket,
  leaving a 4-exit blip cleanly below `2m` while the 5th `BackOff` (~179 s)
  crosses `2m` without spam-filter throttling.

### 7.2 Signal sources

Each source is a package under `pkg/sources` implementing:

```go
type Source interface {
    Name() string                          // stable, used in signal schema + config
    Scope() Scope                          // Namespace | Cluster | Project (§11)
    Run(ctx context.Context, emit func(Signal)) error
}
```

| Source | Class | Watches | Emits (examples) |
| --- | --- | --- | --- |
| `k8s-events` | reactive | `core/v1 Event` informer (today's watcher, unchanged semantics) | `CrashLoopBackOff`, `FailedMount`, … per existing allow-list |
| `object-state` | leading (transitions) | Pod/Node/Deployment/EndpointSlice informers | node `Ready→NotReady` flap, node Memory/Disk/PID pressure onset (sustained → critical), per-node eviction burst, Deployment progress-deadline approaching, endpoints count → 0, PDB → `disruptionsAllowed=0` |
| `rollout` | leading (as-it-happens) | Deployments/StatefulSets with in-progress rollouts | "new RS 0/1 ready for 4 min, old RS healthy — probable bad deploy", fired well before `progressDeadlineSeconds` |
| `workload` | reactive + leading (schedule) | `batch/v1` Job/CronJob informers (post-M5 #129) | Job `Failed` condition (`BackoffLimitExceeded`, `DeadlineExceeded`); CronJob activation passed with no run — batch failures leave no crashlooping pod for `k8s-events` to catch |
| `autoscaling` | leading (sustained state) | `autoscaling/v2` HPA informer, status conditions (post-M5 #131) | HPA pinned at maxReplicas with its metric still over target (`autoscaling.hpa_pinned` — out of headroom, escalates when sustained); metrics pipeline dead, `ScalingActive=False`/`FailedGet*` sustained (`autoscaling.hpa_metrics_dead`). HPA *thrash* stays a read-path check (`triage events`). |
| `saturation` | leading (trend) | `metrics.k8s.io` + kubelet volume stats, continuously sampled | "pod hits memory limit in ~14 min" (slope → ETA), "PVC full in ~3 h". This is where v2 `top-analyzer`'s regression math lives — a resident process owns the time series a one-shot never had. |
| `degradation` | leading (trend) | EndpointSlice ready endpoints lost stepwise (a step counts only when the ready count and the ratio both fall, so scale-ups, rollout surges and scale-downs never fire), probe flaps below the `Unhealthy` threshold | "payment-backend capacity 5/5 → 3/5 over 10 min" |
| `expiry` | leading (countdown) | TLS secrets, webhook CA bundles, SA key ages, cert-manager status; cert-manager ACME `Challenge`/`Order` status via a discovery-gated dynamic informer (post-M5 #542) | "cert expires in 72 h and last renewal failed"; the cause behind a Certificate not being issued — a Challenge pending past a grace window or failed (`expiry.challenge_stuck`), a failed Order (`expiry.order_failed`), with the ACME reason and DNS names, reattached to the Certificate's incident (§7.7) |
| `capacity` | leading + reactive | CA events, `cluster-autoscaler-status` ConfigMap, GKE CA visibility logs (§10.1), pod-requests/node-allocatable ratio per scheduling domain | scaleup failed (`GCE_STOCKOUT` / `GCE_QUOTA_EXCEEDED`), pending-pod aging, headroom trend, "domain full in ~N h" bin-packing forecast (`capacity.cluster_forecast`) |
| `ingress` | reactive | ingress-gce controller events, own Warning-only Event informer filter (post-M5 #135; the capacity-source reason-ownership precedent — ingress-gce reuses reason `Sync` for Normal housekeeping, so the k8s-events allow-list can never carry it) | GCLB programming failures while the Ingress object looks fine: `Sync`/`Translate` errors on an Ingress, NEG sync/attach failures on a Service |
| `gateway` | leading (sustained state) | `Gateway`/`HTTPRoute` status conditions via a dynamic informer, discovery-gated on the Gateway API CRDs (post-M5 #168; the expiry-source dynamic/unstructured, no-new-dependency precedent) | the Gateway-API sibling of `ingress` (GKE steers most users to the Gateway API, whose failures never surface as ingress-gce `Sync`/`Translate` events): `Programmed=False` sustained past a grace window (`gateway.programming_failed`), `Accepted`/`ResolvedRefs=False` on a Gateway/listener/HTTPRoute parent (`gateway.route_rejected`). Shares the NEG half with `ingress` (`ingress.neg_failed` already fires for Gateway-backed Services — same NEG controller) |
| `quota` | leading (countdown) | Cloud Quotas + Monitoring quota metrics, per **project** (§10.2) | "CPUS us-east1 at 91%, exhausted in ~6 days at current slope" |
| `notifications` | reactive (provider announcements) | provider cluster-notification stream, per **project** (GKE notificationConfig Pub/Sub; post-M5 #130) | upgrade started on a node pool (info → store, correlates incident windows), security bulletin (warning → watchboard) |
| `token-burn` | leading (trend) | `core-agent` cost-stack API (§12) | "session X burning 4× baseline; budget exhausted in ~20 min" |
| `app-logs` | leading (rate shift) — **explicit-only, experimental** | `pods/log` reads, one pod per workload per poll under a fixed request budget (`--app-logs-qps`), workloads with a recently created pod first (post-M5 #950) | a workload's error-line share jumps above its own 30-minute baseline in ≥3 of the last 8 minutes while every pod stays Running and Ready (`applogs.error_surge`, critical: it opens a session with the workload's bundle, because in the watch-path eval the bundle, not the quoted errors, carried the cause — the errors name the dependency the workload called; `--severity applogs.error_surge=warning` routes it to the watchboard instead); the message carries masked error templates, never raw lines. Never auto-enabled: continuous log reads are a cost and data-handling posture the operator opts into |
| `topology-drift` | leading (sustained placement skew) | Pod, Node, PVC, PV, and optional `LeewayPolicy` / `ClusterLeewayPolicy` informers (`docs/leeway-design.md`, #416) | workload placement skew across zones/nodes/pools exceeding its declared or inferred tolerance (`topology.drift` — single-zone concentration, soft spread ignored, unpinned post-incident imbalance) |
| `compute-class` | leading (sustained fallback rank) | GKE `ComputeClass` (`cloud.google.com`), Node, and Pod informers (`docs/leeway-design.md` §7.7, #416) | pods stranded on fallback hardware priorities after primary capacity returns (`compute.fallback_sustained`, `compute.class_unhealthy`) |

Sources are individually enabled in config. A deployment whose RBAC can't
support a source's scope gets an explicit startup error naming the source and
the missing permission — never a silent empty watch (§11).

### 7.3 Signal, not TriageEvent

`TriageEvent` generalizes to `Signal` (schema in §8). The existing inject kinds
`k8s-event` / `k8s-event-followup` are preserved verbatim for playbook
back-compat; new kinds are namespaced by source:
`rollout.stall`, `saturation.forecast`, `degradation.capacity`,
`expiry.warning`, `capacity.stockout`, `capacity.pending-aged`,
`topology.drift`, `compute.fallback_sustained`,
`quota.forecast`, `token.burn`, plus the cross-cutting `resolved` and
`storm` kinds below.

### 7.4 Recovery injects & open-incident repeats — the closed loop

The dedup cache already binds incident keys to sessions (`BindSession`). Each
source that can observe a symptom can observe its absence: pod Ready and
restart-stable for N minutes, rollout completed, endpoints back to full ratio,
cert renewed. When a bound incident's symptom clears, the sentinel injects
`kind=resolved` (with `cleared_after`, `observed_stable_for`) into the same
session; if it recurs within the stability window, `kind=resolved.reverted`.

This is the fix-and-verify loop closed from the signal side: the agent no
longer polls to confirm its fix stuck, sessions can auto-conclude, and every
incident record gains a ground-truth outcome (§9.3). **Highest value per line
of code in this document; ships in M2 before any new source.**

#### Open-incident repeat & backoff policy (#599)

Knowing whether an incident is resolved also tells the sentinel what to do when
one is *not*. The dedup window used to be a cooldown with a retry safety net:
once it lapsed, the next occurrence opened the incident again. The scheduler
re-queues an unschedulable pod about every five minutes, just past the 5m
default, so the #585 soak's one stuck pod opened 225 sessions in 24 hours and
its agent re-diagnosed an unchanged failure each time. Now:

- **Still open** means: the dedup entry is bound to a session, the signal
  that opened it and the one now arriving both route to a session of their
  own (§7.7 — not the watchboard warning class, not info, not a §9.4
  downgrade), no `kind=resolved` has been routed to it, and the recovery
  tracker holds it as symptomatic or clearing. Where any of that is unknown —
  recovery disabled, the incident never bound, `--mode=shared`, an incident
  no observer has judged once the tracker drops it (one hour) — the lapse
  opens a new incident as before. A lower-class signal from *another*
  source on the same key while the incident is open (`capacity.pending`,
  a warning, on a `FailedScheduling` incident) is absorbed as evidence; it
  never unbinds the incident. Only a §9.4 downgrade, or the opener's own
  kind re-classed, takes the old lapse to the store or watchboard.
- A lapse on a still-open incident is a **followup** into the bound session
  (the storm's, if a storm claimed it), never an open: the frozen
  `k8s-event-followup` for a k8s event, the source's own kind otherwise,
  carrying `repeat_count`. No enrichment rides it.
- **Reminders back off.** Pure reminders (`repeat_count` = N > 0) come one
  `--dedup-window` after the open, then 2, 4, 8 windows after the previous
  one, capped at a fixed hour (5m, 10m, 20m, 40m, 1h, 1h… at the default;
  no flag). Occurrences in between are absorbed: counted — the payload
  `count` keeps every occurrence since the open — and not injected.
- **A material change is not a reminder.** A signal class the incident has
  not shown (kind, severity and message shape with digit runs collapsed, so
  counts and ages don't register; a set, not the last value, because
  kubelet's pull cycle alternates four messages on one key), or an
  occurrence rate since the last inject at least 4× the reference rate over
  at least 10 occurrences, goes in with `repeat_count` omitted, and the
  reminder numbering restarts. A rate jump goes in at once (it has its own
  floor) and restarts the backoff from one window. A class change goes in
  at the first occurrence more than max(2 windows, the current step's
  interval) after the last inject — a fast stream that never lapses still
  announces it — supersedes a reminder that comes due meanwhile, and takes
  a backoff step like a reminder: further class changes fold into it, and a
  stream of them backs off 10m, 20m, 40m, 1h exactly like reminders, so an
  incident rotating through more shapes than the set holds never injects
  more often than its reminder schedule would. A lone change goes out no
  later than the next reminder would have. Shapes first seen within a
  window of the open belong to the open (kubelet's pull cycle) and are not
  changes. The reason is not an input: it is the dedup key already.
- **Delivery never goes dark.** If the sink says the bound session is gone
  (404/410 on the inject), the incident is unbound and reopened at once with
  the occurrence in hand. A storm member is only unbound and goes back
  through the storm stage, which does not yet reopen a storm whose own
  session is gone. Any other delivery error re-sends the same inject at the
  next occurrence (as the pending class change, if one arrived since).
  An open that created a session but failed its initial delivery
  re-sends the full open payload at the next occurrence, so the agent never
  meets an incident first as a pure reminder.
- After the incident resolves, a recurrence opens fresh, as before. Replays
  (an Event's `LastTimestamp` not advancing) never reach any of this, and
  that includes replays after the incident is over (#816, #833):
  - A resolved entry leaves the cache one window after its last activity,
    so routing and the cross-source joins stop reaching its session. It
    leaves a **replay tombstone** behind: the key, the Event timestamp it
    last processed, and the wall-clock `ResolvedAt` timestamp when
    `MarkResolved` closed the incident, kept for the replay TTL
    (max(1h, 4 windows); the API server keeps an Event for an hour after
    its last update, its default `--event-ttl`).
  - An Event re-delivered by a relist with that timestamp unchanged — or a
    delayed `events.k8s.io/v1` `finishSeries` flush whose
    `Series.LastObservedTime` advances past the previously seen timestamp
    but is still `<= ResolvedAt` (#833) — is a suppressed duplicate marked
    `Replay` (whether the resolved entry is already tombstoned or still in
    the cache awaiting retirement). It has no session, and the dispatcher
    does not mistake it for a failed open to retry (#84/#96). When a
    pre-resolution `finishSeries` flush updates the Event in the API
    server, the cache records the flushed timestamp and refreshes the
    tombstone's TTL anchor once (carried via an unpersisted replay anchor
    when absorbed before retirement, so retirement timing stays unchanged)
    to cover the Event's renewed 1-hour lease. Because emitter `LastTS`
    (second-granular on legacy Events) is compared against sentinel
    wall-clock `ResolvedAt`, a genuine recurrence within the same second
    as resolution can be suppressed once; the next event or
    `resolved.reverted` covers it. Two `finishSeries` residuals outside the
    `ResolvedAt` guard (because `MarkResolved` has not run yet) — (a) recovery
    tracking disabled (`--recovery-stable-for=0` or no pod-read RBAC), where a
    post-window flush falls through to Case 3, and (b) a flush arriving while
    the tracker is still in `clearing` (before `--recovery-stable-for` elapses),
    where Case 2 treats the advanced timestamp as a `DedupRepeat` reminder —
    are closed for `FailedScheduling` whenever the `capacity` source is enabled
    by `#835`'s pre-dedup `failedscheduling_not_pending` pod-state lookup (and
    remain only when `capacity` is off or for non-`FailedScheduling`
    series-only emitters).
  - An Event whose timestamp advances strictly past both the last
    processed timestamp and `ResolvedAt` clears the tombstone and opens a
    new incident like any first sighting.
  - Tombstones are memory-only and bounded like the entries. `ResolvedAt`
    rides on live resolved entries in `--dedup-persist` as an additive
    `resolved_at` field (`omitzero`), so older binaries still read the
    snapshot and older snapshots load cleanly with a zero `ResolvedAt`.
  - The `k8s-events` source is the first line: it drops an informer
    `Update` whose `ResourceVersion` hasn't changed (a resync, or a
    relist's Replace), so most re-deliveries never become signals. That
    check works on the informer's cache, so it covers relists after a
    restart too, when the tombstones are gone.

  Before this, a relist after the window re-opened the resolved incident.
  With the ax sink, that meant re-waking or re-creating its task every
  ~10 minutes, until the Event expired.

The schedule rides `--dedup-persist`, so a restart mid-backoff resumes at the
next reminder. A storm-claimed incident's repeats refresh the storm's idle
clock, which its re-fires used to do.

### 7.5 Storm correlation

Today's dedup key is `(uid, reason)`: a node failure opens ~30 sessions for 30
evicted pods. A second-level correlation window (default 60 s) groups new
incidents sharing a blast-radius key into one `kind=storm` incident: *"Node X
NotReady; 30 pods affected across 6 namespaces; 3 representative incidents
attached."* Member signals are recorded but don't open sessions. Severity of
the storm is the max of members + a size escalator.

A blast-radius key comes from one of four tiers, tried in order. Every storm
records which tier produced its key (`StormInfo.KeySource`, on the wire as
`key_source` whenever it is not the modelled default), so a grouping can be
explained rather than asserted.

| Tier | Key source | Example | Threshold |
| --- | --- | --- | --- |
| **External** | an extractor reading the *signal*, for dependencies with no vertex in the graph | registry host (`registry-host`) | `--storm-min` |
| **Topology** | the topology index: nearest common ancestor of the affected objects — node, owner chain, shared ConfigMap/PVC, namespace, and (for **node** incidents only, ranked last) zone (`topology`) | `Node/gke-node-3`, `Zone/us-east1-b` | `--storm-min` |
| **Mined** | an exact value shared by enough windowed incidents, discovered rather than declared (`mined:<attribute>`) | one bad image digest across unrelated Deployments | `--storm-mine-min`, opt-in |
| **Simultaneity** | the cluster itself, for node failures nothing else groups (`simultaneity`) | 30 unlabelled nodes lose their kubelet at once | a fifth of the fleet, ≥3 nodes, within 20 s |

External keys are consulted *first* and outrank every topology ancestor: an
external dependency spans workloads, so letting an owner-chain or namespace
candidate win would shatter one cluster-wide incident into per-workload
storms. They read the signal rather than the graph for two reasons — the
dependency is not in the graph by definition, and an extractor can *decline*
(the registry key applies only to retryable pull failures, since two bad tags
on one host are two incidents), which a graph edge could not express.

Mining is the fallback for blast radii nobody modelled, and is off by default.
A mined key is circumstantial where a declared one is causal, so it is tried
only after every declared key has failed to form, needs more members
(`--storm-mine-min` ≥ `--storm-min`), matches exact values only, and is
subject to an **explainability gate**: a mined attribute may key a storm only
if it has a human-readable name, so the payload can always state *why* these N
are one incident. Absent attributes never correlate — incidents with no node
recorded do not become "the same node".

The opening line of this section — *"a node failure opens ~30 sessions for 30
evicted pods"* — is about the pods on **one** node, and the topology tier
answers it. The multi-node version is a different question with, until #334, a
different answer: thirty nodes failing in the same second opened thirty
sessions, because a Node's only ancestor is itself. Zone answers it wherever
`topology.kubernetes.io/zone` is set, which is every managed cloud and no bare
metal cluster, so a last-resort **simultaneity** tier keys the remainder on the
cluster itself. That key groups on *timing*, not on a modelled relationship —
the weakest claim the correlator makes — so it is ranked below every declared
key and deliberately expensive to trigger: a fifth of the fleet, at least three
nodes, all inside 20 s (not the 60 s window, so a rolling upgrade never
accumulates into one), and the storm expires after 5 idle minutes rather than
30. Without a fleet size it does not form at all. On by default
(`--storm-cluster-fallback=false` restores one session per node), because
unlike a mined key it groups a failure a human already calls a single event.

### 7.6 Enrichment (warm sessions)

The first 2–3 tool calls of an incident session are predictable. Before
injecting, the sentinel calls `pkg/checks` in-process — the same code as
`lookout bundle` (`bundle.Build`), so the inject matches what the CLI prints —
scoped to the affected object or a storm's ancestor (or, when that ancestor
explains nothing — a Ready node, a namespace, the cluster — the workloads of
the storm's representative incidents), and attaches the bundle
to the initial inject payload (size-capped;
overflow keys reference `lookout` commands the agent can run itself). The
session starts warm: seconds, not turns. Enrichment is per-severity
configurable (always for `critical`, off for `info`).

### 7.7 Severity routing

Leading indicators must not each open a per-incident session at page priority.
Severity is assigned per signal kind (overridable in config), and routing is
per-severity policy — the existing `per-incident` / `shared` process-level
modes become per-class:

| Severity | Default routing |
| --- | --- |
| `critical` | per-incident session (today's behavior), full enrichment |
| `warning` | shared watchboard session, batched (rolling digest inject) |
| `info` | stored only (§9.1); surfaced by read-path queries and digests |

#### Alert-exclude rules (`--alert-excludes`, #836)

Operators who want to quiet a noisy namespace or workload (for example a staging
canary or load generator) without blinding the watch via `--exclude-namespace`
or demoting an entire signal kind cluster-wide via `--severity kind=level` can
pass `--alert-excludes <file>` (`(experimental)`). Following `pkg/exempt`'s
principle that *exempt must not mean absent*, matching signals are never dropped
from the informer or filtered out before dedup: they downgrade to
`SeverityInfo` (`RouteStore`), persisting in `--store` when configured (and
counting/logging via `info-drop` when `--store` is unset) without opening a
session or watchboard entry.

- **Strict YAML schema and alignments/amendments to `#234` (`pkg/exempt`):**
  The file requires a top-level `excludes:` list (strict YAML unmarshaling
  rejects unknown keys such as label selectors, missing wrappers, and
  truncated files; `excludes: []` is valid). Every rule requires an
  involved-object `kind` (case-insensitive, distinct from `--severity`'s signal
  kind) **plus** at least one narrowing matcher (`namespace`, `reason`, or
  `name`), rejecting `kind`-only rules alongside bare `*` or mid-string `*`.
  `reason` matches both wire `Event.Reason` and message-aware canonical reasons
  case-insensitively, refusing autoscaler verdict reasons (`TriggeredScaleUp`,
  `NotTriggerScaleUp`, `FailedScaleUp`) at load time so rules cannot blind the
  `FailedScheduling` verdict memo. `name` supports exact match or a trailing
  `*` prefix (`loadgen-*`). Optional `cluster`, `project`, and `location`
  (matching `Zone` or `Region`) scope rules in multi-cluster mode. Rules match
  involved-object `kind` and canonical `reason` across **all** signal kinds —
  so excluding `{kind: Pod, namespace: X, reason: FailedScheduling}` also
  demotes `capacity.pending-aged` (whose canonical reason is
  `FailedScheduling`), the safety-net pager for `#835`'s verdict gate. An
  optional `owner`/`ControllerRef` matcher is intentionally omitted from this
  first `(experimental)` release (trailing-`*` pod prefixes cover
  Deployment/ReplicaSet pods cleanly, and `owner` stays additive if needed
  later). Three explicit amendments to `#234` reflect watch-path operations:
  ConfigMap-friendly hot-reload without restart (1 m ticker + `SIGHUP`), no
  mandatory expiry or justification (replaced by per-rule startup/reload audit
  log lines and Prometheus gauges), and trailing-`*` pod-name prefixes.
- **Startup validation (exit 2) and precedence:** Missing, unreadable, or
  malformed files at startup — and combining `--alert-excludes` with
  `--mode=shared` (which ignores severity routing by frozen contract) — fail
  with exit 2 (`emit.UsageErrorf`). Evaluation runs in `classifySignal` **after**
  `d.routing.Classify` and **after** `d.triage.Apply`, so an operator-declared
  exclude file always outranks an agent-written `status=escalated` or
  severity-upgrade triage record and suppresses `triage.regressed` followups.
- **Hot-reload and open-incident semantics:** On a malformed or unreadable
  reload, the sentinel keeps the previously loaded valid rules in force (across
  multi-cluster runner restarts as well), logs loudly, and sets
  `lookout_watch_alert_exclude_refused = 1` (resetting to `0` on the next valid
  reload). Dedicated metrics export `lookout_watch_alert_excluded_total`
  (separate from `lookout_events_filtered_total`),
  `lookout_watch_alert_exclude_rules`, and
  `lookout_watch_alert_exclude_refused`, and `info-store`/`info-drop` logs
  name the matched rule. When a hot-reloaded rule matches an already-open
  session-class incident (`pkg/engine/dedup.go` Case 2), sightings stay
  absorbed duplicates (recording `RouteSuppressed` against the bound session,
  stopping further reminders and suppressing `CrossSourceJoin` followups)
  instead of lapsing to an unbound Case 3 entry — refining `#836`'s original
  Case-3 wording so the bound `SessionID` stays intact and `RecoveryTracker`
  still delivers `kind=resolved` to the open session even after the dedup
  window has elapsed. Once the incident resolves (or when no session is open),
  excluded sightings route to `RouteStore` (`RouteInfoStored` / `info-drop`).

#### Same-class owner folding (#583 / #600 / #601)

The dedup key is `(uid, reason)`, so two pods are two
incidents even when the fingerprint (which hashes the class, not the
pod) is the same. A crash-looping Deployment rolled out mid-failure
showed the cost on a live cluster: the old ReplicaSet's pod was still
backing off when the new one's started, and lookout opened two
sessions for one missing ConfigMap key. A pair never reaches
`--storm-min`, and a storm is the wrong artifact for it anyway
(aggregate blast radius, not one fault seen twice — the reasoning of
the warning-path ancestor reattachment, #220). So a new critical
incident that falls through the storm stage is checked against live
incidents first: if one of the **same kind and canonical reason** is
bound to a session under the same **owner-chain** ancestor
(Deployment, ReplicaSet, StatefulSet, DaemonSet, Job, CronJob), the
new one goes into that session as a `kind=family.member` followup
(`family` = the shared owner) and binds there instead of opening its
own. The Deployment is the key that matters: across a rollout the
ReplicaSets differ. Node, shared config and namespace are not owners,
so two workloads failing alike on one node stay two incidents unless
§7.5 groups them; a different failure class on the same workload stays
its own incident; the fold runs after the storm stage, so a burst big
enough to storm still storms. The owner comes from the topology graph
when it runs (`--storm`), and otherwise from the signal itself: the
k8s-events source fills `context.controller_ref` on pod events from the
pod and ReplicaSet informer caches — the pod's controller, walked up to
the ReplicaSet's Deployment, from real ownerReferences, never from pod
names (#583). So the fold also works with `--storm=off`. Where the
caches cannot prove the Deployment (ReplicaSet not cached, ReplicaSets
not grantable) the ref names the ReplicaSet and pods of different
ReplicaSets stay separate; where the pod is not cached it names nothing
and the pair stays two incidents. §7.4 pod clearance judges a gone
pod by the same owner: a pod deleted while the sentinel runs (its
ReplicaSet walked to the Deployment through the ReplicaSet cache, or
the incident's Deployment ref when that ReplicaSet is gone) and an
incident restored with a Deployment ref are both matched against all
of the Deployment's ReplicaSets for "the workload still has pods", so
`object_deleted` means the Deployment has no pods. Only the deleted
pod's own ReplicaSet and the Deployment's current one (highest
`deployment.kubernetes.io/revision`; when any is missing or
unparseable, or the top ties, the newest by `creationTimestamp`;
unknown only if that ties too — #600) may vouch Ready. A ReplicaSet is
the Deployment's only under the live Deployment's UID when the
Deployment cache is available, so a deleted-and-recreated Deployment's
old ReplicaSets do not count (#601); without it, by name — a restored Deployment ref, whose
original ReplicaSet is unknown, only the current one — so a rollout to
a healthy new ReplicaSet recovers, while a stuck rollout's Ready old
pods never clear the new pods' incident. A restored ReplicaSet ref keeps its
direct-controller meaning; without the ReplicaSet cache, clearance
behaves as before. The fingerprint recipe and the payload
field sets are unchanged.

### 7.8 Untrusted input: the prompt-injection boundary

Every free-text field a payload carries into an agent session originates
in the cluster, and parts of the cluster are attacker-influenceable: any
tenant who can create a workload chooses its name and labels; any
controller or admission webhook (including a compromised one) authors
event messages; annotations and spec strings arrive via the enrichment
bundle. That text is delivered to an LLM agent as the incident it must
investigate — a hostile tenant can therefore write *to the
investigator*. This is a distinct threat from secret leakage: the §6.5
sanitizer masks credential-shaped values, it does not and cannot decide
whether prose is adversarial instructions.

What bounds the blast radius today:

- **Syntactic delimiting.** Payloads are JSON; field values cannot
  escape their fields or forge sibling keys. Names, namespaces, kinds,
  label keys, and reasons are additionally constrained by Kubernetes
  validation (DNS-1123 / qualified-name / enum shapes). Event messages,
  label values, and annotation/spec strings in enrichment bundles are
  the genuinely free-text carriers.
- **No raw write authority over the cluster** (principle 6, §10.3).
  Injected text can at most *persuade* the agent; the cluster-facing
  mutations it can attempt — GitOps PRs and `QuotaPreference` drafts —
  route through the core-agent daemon's managed write path and
  permission gate. The sentinel's own ClusterRole is read-only.
  **Exception — the triage-status write is not gated today.** `lookout
  triage status` (§9.4) writes the sentinel's `--store` directly, and
  the dispatcher honors an open record's `severity_override` when
  routing (§7.4). So an injection that steers the agent to write
  `--severity-override=info` for the incident it is investigating can
  make the sentinel stop paging *that incident/object* — the write is
  keyed by `(fingerprint, resource_key)` (plus the controller ref), so
  the mute is scoped to one incident or workload, not a whole severity
  class cluster-wide, and it lasts only until the §7.4 recovery flip
  clears the record (which requires the symptom to actually resolve).
  This is a real routing effect, not just paperwork; the only
  counter-signal is the once-per-window `kind=triage.regressed`
  evidence injected into the same (possibly compromised) session.
  Closing the gap needs the daemon-mediated write path
  (docs/triage-status-write-design.md, "Out of scope").
- **Skills treat payloads as data.** The shipped skills instruct agents
  to parse payload fields as evidence, never to execute instructions
  found in them (skills/README.md "Untrusted cluster data").

What is deliberately acknowledged as NOT mitigated: an injection that
successfully steers the agent produces *plausible-but-hostile
paperwork* — a misleading PR draft, a padded quota justification, or a
misled human reading the session. For the gated cluster-facing writes
the permission gate makes that reviewable, not impossible. The
triage-status write is the sharper case called out above: it is not
gated today, and a hostile `severity_override` has a direct
paging-suppression effect (scoped to the incident/object, bounded by
the §7.4 recovery flip) rather than only producing reviewable
paperwork — closing that is tracked with the daemon-mediated write
path. Defenses beyond
this — provenance marking on payload fields so the model can tell
operator instruction from cluster data, and adversarial-content
heuristics — are future work, tracked as an open question (§15), and
any payload framing change goes through the frozen-contract amendment
process (§8).

---

## 8. Signal Schema (fleet-rollup ready)

The inject payload, superset of the shipped `InjectPayload` (existing fields
keep their exact names and casing for playbook back-compat):

```json
{
  "kind": "capacity.stockout",
  "source": "sentinel",              // "sentinel" (push) | "scan" (read-path finding)
  "severity": "critical",
  "fingerprint": "sha256:…",        // stable hash of (kind, reason-class, object-class, zone) —
                                     // NOT of the object name — so a fleet-level consumer can
                                     // recognize the same failure across clusters
  "cluster": "prod-east",
  "project": "acme-prod",
  "zone": "us-east1-b",
  "namespace": "…", "kind_of_object": "…", "name": "…", "uid": "…",
  "reason": "…", "message": "…",
  "count": 3, "first_seen": "…", "last_seen": "…",
  "forecast": { "eta": "…", "confidence_basis": "linear-90m-window" },   // trend sources only
  "context": { "controller_ref": "…", "node": "…", "labels": {} },
  "enrichment": { "bundle": "…" }    // §7.6, optional
}
```

`fingerprint` + `cluster`/`project`/`zone` are what make fleet rollup a join
instead of a parsing project: the same stockout hitting 40 clusters in a zone
carries 40 identical fingerprints. lookout ships the schema; the fleet layer
ships the rollup.

**One schema for push and pull.** Read-path findings (from `health`, `triage
delta`, etc.) are Signals too, with `source: scan`. Point-in-time scans miss
transients; the push stream lacks stateful context — merging them is only
cheap if they dedupe on the same `fingerprint`. That's how `lookout health`
rolls "the sentinel paged on this 20 minutes ago" and "the scan still sees it"
into one finding instead of two, and how a fleet-level consumer avoids
double-counting a symptom reported by both paths.

---

## 9. Storage

One embedded engine (SQLite), two data classes with different lifetimes;
neither turns the memory store into a metrics database. (A second embedded
engine for graph persistence was considered and rejected — §6.6.)

### 9.1 Raw occurrences + graph history — sentinel-local

`pkg/store`: bounded, TTL'd SQLite alongside the existing dedup-persist file
(same volume). Holds:

- every emitted signal (including `info` severity that never injects) —
  powers storm-correlation lookback, `resolved` stability windows, digests,
  and recommendation history;
- graph snapshots + the topology delta log (§6.6) — powers `--at`
  point-in-time queries and `triage changes`.

Default TTL 30 days; it's telemetry, not a system of record.

### 9.2 Distilled facts — shared memory store

Low-volume, durable, agent-queryable records written through the `core-agent`
Memory interface (`docs/shared-memory-design.md`). A distiller pass (in the
sentinel, on a schedule) converts recurring raw occurrences into facts:

> *"us-east1-b n2d-standard-48: 3 stockouts this week; us-east1-c clean over
> same window."*

This is the shared-memory design's audit-derived-memory thesis with its first
non-conversational producer. These facts are what upgrade alerts into
recommendations ("reroute to us-east1-c") — §10.3.

### 9.3 Verified-fix corpus

With recovery injects (§7.4), every incident session is a trajectory with a
ground-truth label: **symptom → diagnosis → action → externally verified
outcome**. That corpus is valuable (evals, playbook improvement, and — for any
model developer — scarce training-grade data) but only if harvestable. The
contract: outcome records are schema-stable structured injects
(`kind=resolved` / `resolved.reverted` / escalation payloads), never prose, so
a harvester can extract labeled trajectories from the eventlog without NLP.
This costs nothing beyond discipline once §7.4 exists; it is a hard
requirement on those payload schemas.

### 9.4 Triage-status records — scans report triaged reality

The problem: an incident agent triages a CrashLoop at 08:00 and determines
it's a bad connection string; a health scan at 08:15 must not report the same
symptom as a fresh unknown, re-page, or re-burn tokens re-deriving the
diagnosis. The raw telemetry says "broken"; the *triaged reality* says
"diagnosed, PR open, downgraded."

The mechanism: incident playbooks instruct the agent to write a compact
**triage-status record** at each material transition (diagnosed, action taken,
escalated) through the shared Memory interface (§9.2), keyed by the incident's
`fingerprint` + `resource_key`:

```json
{
  "fingerprint": "sha256:…",
  "resource_key": "apps/v1/Deployment/prod/payment-service",
  "session": "sid-…",
  "status": "triaged",               // investigating | triaged | actioned | escalated
  "root_cause_hypothesis": "DB connection pool exhausted (max_connections 100/100)",
  "severity_override": "warning",    // agent judgment: traffic on backup, not page-worthy
  "action": "PR #402 opened; escalated to #platform-db",
  "updated": "…"
}
```

Consumers:

- **`lookout health` / `bundle`** join open findings against these records by
  fingerprint, so scan output carries the diagnosis and the paper trail, not
  just the symptom.
- **The sentinel's severity routing (§7.7)** honors `severity_override`: an
  incident the agent downgraded stops re-paging on followups; an
  `escalated` status keeps it hot.
- **Lifecycle is automatic:** recovery injects (§7.4) close the loop — when
  the symptom clears, the record flips to resolved and joins the corpus
  (§9.3). No manual TTL bookkeeping; the stability window is the decay.

What we deliberately **don't** build (the parallel proposal specced Redis
Redlock leases, `assigned_agent` claiming, pgvector/Mongo tiers): distributed
locking solves a race lookout doesn't have. Per cluster, the sentinel is the
single writer — an event for an already-bound incident becomes a followup
inject to the existing session (today's shipped dedup behavior), which *is*
the "check for active finding, attach, don't re-triage" flow, minus the lock
infrastructure. Cross-agent contention only exists at fleet tier, which is
the fleet layer's coordination problem by the settled boundary (§3). And storage tiering is
already decided by the shared-memory design (FTS5-over-eventlog in-tree, Redis
AMS extras adapter) — we add a record type, not a database.

### 9.5 Finding state — run-to-run transitions

§9.4 gives triaged reality at a point in time. It does not say what CHANGED
between two scans, and an unattended agent that re-lists forty unchanged
findings every fifteen minutes trains its reader to stop looking. The
`finding_state` table (one row per currently-open subject) closes that gap:
`lookout findings diff` reads a §4.2 report, classifies each subject against
the stored row as **new | ongoing | escalated | resolved | suppressed**, and
swaps the state for the next run. `lookout findings ack` opens a time-boxed
suppression window on one subject.

Two things make this a §9 concern rather than a check-local cache:

- **The state is the answer.** A diff with nowhere to persist reports
  everything `new` forever, so the surface is durable by construction —
  generalizing the §9.1 store, not standing a second tracker beside it.
- **A second key grain.** The diff needs *instance* identity, and §8's
  `Fingerprint` is deliberately a hash of the incident **class**. So it gets a
  **subject key** — `(cluster, namespace, kind_of_object, normalize(name),
  canonical_reason)`, with generated pod suffixes stripped so a rescheduled
  pod stays one ongoing finding — alongside the frozen fingerprint, which
  continues to drive fleet rollup untouched.

Rows are deleted when their subject resolves, which is what makes a later
recurrence read as genuinely `new`; the table is therefore exempt from the
§9.1 TTL prune. Reads and the whole-set swap are both cluster-scoped, so one
store file holds several clusters and a run can only resolve its own; what
waits on the multi-cluster watch path is feeding this table from the
sentinel, whose per-cluster state is in-memory today. Full rationale, including the ack
semantics and the wire contract with `go-steer/mast`, is in
[findings-diff-design.md](findings-diff-design.md).

---

## 10. Capacity & Quota Subsystem

The deepest GKE-specific investment, because capacity exhaustion has days of
lead time when watched and zero when not.

### 10.1 Cluster-autoscaler signals — never the text log

Three structured sources replace CA log parsing, in ascending quality:

1. **Kubernetes Events:** `NotTriggerScaleUp` (on the pending pod, with
   per-nodegroup rejection reasons), `TriggeredScaleUp`, scale-down events.
   Allow-list additions to the `k8s-events` source; the real-time trigger.
2. **`cluster-autoscaler-status` ConfigMap** (`kube-system`): per-nodegroup
   health and backoff, `cloudProviderTarget` vs `registered` vs `ready` — the
   target/ready gap is "asked for a node, didn't get one". Polled.
3. **GKE CA visibility logs** (Cloud Logging,
   `cluster-autoscaler-visibility`): structured decision records —
   `noScaleUp` with per-MIG reasons including `GCE_STOCKOUT` and
   `GCE_QUOTA_EXCEEDED`, plus IP-exhaustion reasons. The authoritative *why*,
   in JSON.

The stockout/quota distinction matters because remedies are disjoint: stockout
→ reroute zone/machine-type (informed by §9.2 history); quota → file an
increase (§10.3).

Portability: sources 1 and 2 are upstream cluster-autoscaler behavior and work
on any CA-running cluster; source 3 is GKE-only and lights up via the `gke`
cloud provider (§2). On non-GKE clusters the capacity source still fires on
scaleup failures — it just can't always name the structured *why*.

### 10.2 Quota source (per-project)

Deployed once per GCP project — fifty clusters in a project must not each poll
quota APIs. Sources:

- **Compute regional quotas:** `regions.get` usage/limit pairs (CPUs, GPUs,
  IPs, disks) — the cheap 80%.
- **Cloud Quotas API** (`cloudquotas.googleapis.com`): quota metadata across
  services; `QuotaPreference` for programmatic increase requests.
- **Cloud Monitoring:** `serviceruntime.googleapis.com/quota/allocation/usage`
  vs `…/limit` time series → the saturation-source slope math applies
  directly: not "at 87%" but "exhausted in ~6 days at current slope".

### 10.3 Correlation and the quota write path

- **Correlation:** "scaleup failed (`GCE_QUOTA_EXCEEDED`)" + "CPUS_PER_REGION
  at 98%" arrives as *one* diagnosed incident, not two alerts a human joins.
- **Recommendations:** distilled history (§9.2) turns "quota nearly exhausted"
  into "request +2000 CPUs in us-east1; note us-east1-b is stockout-prone,
  spread the pool to -c/-d".
- **Write path:** the agent drafts a `QuotaPreference` increase request with
  justification generated from observed slopes, and files it **behind the
  daemon's permission gate**. First place in the suite where the managed write
  path is a clean API call with human-grade paperwork — and quota increases
  have exactly the lead time that makes "know before the operator" pay off.

---

## 11. Scoping & Deployment Tiers

| Tier | Unit | Mechanism |
| --- | --- | --- |
| Namespace | `lookout watch` under a `Role` | `--exclude-namespace` is a real watch scope: the namespaced informers carry a `metadata.namespace!=` field selector, so excluded namespaces are never listed, decoded or cached. `--namespace` on its own is **not** — it filters output after the watch, and is not a security boundary. `--watch-scope=namespace --namespace=a,b,…` is (issue #407): one `informers.WithNamespace` factory per listed namespace — the read side is sharded — presented to the sources as one union view, so there is still one instance of each source, one dispatcher, dedup, store and storm graph ("shard the read side, keep one brain"). The §11 probe asks each namespaced requirement in every listed namespace; a namespace whose Event grant is refused is skipped and counted (`lookout_namespace_errors_total`), fatal only if all are. Two grant tiers ship: the default (`deploy-namespaced/`, Helm `rbac.scope=namespace`) adds one ClusterRole reading only nodes and PersistentVolumes, which keeps every source but `expiry` and `compute-class`; strict (`deploy-namespaced-strict/`, `rbac.nodes=false`) has none, and the sources that need nodes — `object-state`, `saturation`, `capacity`, `topology-drift`, storm correlation — **are skipped loudly at startup** under auto, fatal when named, never silently empty. |
| Cluster | one sentinel per cluster (canonical) | one informer cache, one topology index, one credential boundary, one failure domain. One daemon may serve many sentinels (unchanged from v2.6 design). |
| Project | quota source only | one instance per GCP project, regardless of cluster count. |
| Fleet (1000s) | **the fleet layer, not lookout** | sentinel-per-cluster fan-in; the fleet layer joins on `fingerprint` + `cluster`/`zone`/`project` (§8). No federated central graph (§3). lookout's storm correlation (§7.5) is the single-cluster instance of the same idea. |

Read-path commands are stateless and scope by flags (`--namespace`,
`--workload`, `-A`); granularity is free there.

---

## 12. Token-Burn Source

The suite treats CPU, memory, disk, and IP space as saturation dimensions; for
agent fleets, **token spend is a first-class saturation metric** — a runaway
agent loop is an OOM in the currency that matters. The `token-burn` source
polls the `core-agent` cost stack (shipped v2.7) per session/fleet, applies the
same slope → ETA math as `saturation`, and emits `token.burn` signals
("session X at 4× baseline; budget exhausted in ~20 min"; severity from
budget-fraction thresholds). It is deliberately just another source: no special
casing, and it's the one signal here no conventional SRE stack will ever
provide.

---

## 13. Testing Conventions

Carried from v2 and the shipped watcher, normalized:

- **k8s sources/checks:** `client-go/kubernetes/fake` seeded fixtures; assert
  exact findings and the summary line. Informer-driven sources use the shipped
  watcher's test harness pattern (fake clientset + synthetic event stream).
- **Topology index:** synthetic-cluster generator (10k pods + services +
  configs) for correctness (property tests: every informer delta is reflected
  in the next snapshot; radius answers are stable across COW swaps) and for
  benchmark gates that trigger the §15 Q5 optimization decision. History
  round-trip: snapshot + replayed deltas ≡ live graph at same
  ResourceVersion.
- **Sanitizer:** golden-file tests over specs containing secrets in every
  position we know of (env, envFrom, volumes, annotations); a payload
  containing an unmasked credential fixture fails CI.
- **GCP checks:** recorded API fixtures (Logging/Monitoring/Compute/Quotas
  responses) behind small client interfaces; no live-project tests in CI.
- **Trend sources:** synthetic time series with known slopes; assert ETA math
  and threshold crossings, including the no-forecast case (insufficient
  window).
- **Pipeline:** storm correlation and severity routing tested at the engine
  level with scripted signal streams (N pod failures on one node → exactly one
  storm inject).
- **Contract tests:** every command's logfmt/json output round-trips through a
  schema check so playbooks/skills can't drift silently from tool output.

---

## 14. Phased Delivery

| Phase | Contents | Exit criterion |
| --- | --- | --- |
| **M0 — bootstrap** | Repo + CI + module. Move `k8s-event-watcher` verbatim as `lookout watch` (behavior-identical, flags preserved); extract `pkg/{kube,engine,inject,emit}`. `core-agent` drops k8s deps; CHANGELOG + deprecation pointer. | Existing watcher deployment swaps images with zero config change. |
| **M1 — read-path core** | `pkg/graph` v1 (map-backed, COW, live-only); `triage logs` (Drain), `triage delta` (incl. system-addon + ResourceQuota classes), `state edges`, `triage spec` + sanitizer, `bundle`, `health` (live checks only — store/memory merge lands M4); §4.2 output contract; `lookout mcp`; first skills. | An incident session can be fully investigated with lookout tools alone; `lookout health` answers "any issues in this cluster?" in one call; no secret value can reach any output surface. |
| **M2 — closed loop** | Recovery injects (§7.4), storm correlation via graph blast-radius keys (§7.5), severity routing (§7.7), enrichment via in-process bundle (§7.6); `object-state` source. | Node-failure drill produces 1 storm session, not 30; fix-verify round-trips without agent polling. |
| **M3 — leading indicators + history** | `rollout`, `saturation`, `degradation`, `expiry` sources; raw store (§9.1) incl. graph snapshots/delta log; `triage events`, `triage top`, `triage radius --at`, `triage changes`, `net probe`. | A staged bad deploy and a staged memory leak both open sessions before user-visible failure; "blast radius at onset" answerable 30 min after the fact. |
| **M4 — capacity & quota** | `capacity` + `quota` sources (§10); `cloud stockout|orphans|ipspace|quota`; distilled memories (§9.2); triage-status records (§9.4) + memory-merged `health`; quota write path behind permission gate. | Staged quota exhaustion yields correlated incident + drafted increase request; a health scan run mid-incident reports the triage state, not a fresh unknown. |
| **M5 — fleet & corpus** | Remaining reads (`state wi|webhooks|volumes`, `stab drift|drain`, `perf probe`); fingerprint schema finalized for fleet rollup; `token-burn` source; corpus harvester contract validated end-to-end (§9.3). | a fleet-level consumer can rollup a multi-cluster staged stockout; one harvested labeled trajectory from a real incident. |

---

## 15. Open Questions

1. **Inject payload types as a shared contract package** — promote
   `InjectPayload`/`Signal` into `core-agent` (or a tiny third module) so
   daemon-side playbook tooling and lookout share one definition, or keep
   lookout as schema owner with contract tests on both sides?
2. **Watchboard session lifecycle** — the shared `warning` session (§7.7) grows
   unboundedly; rotation policy (daily? size-based?) and its interaction with
   session resume need a small design note in M2.
3. **Enrichment size cap** — fixed byte budget vs model-aware (the daemon knows
   the session's model/context); start fixed, revisit after M2 telemetry.
4. **Prometheus metrics backend** — the `pkg/cloud` provider boundary (§2)
   makes `perf probe` packs and `triage top --history` portable in principle;
   a Prometheus-backed provider implementation is the missing piece. Deferred
   until a non-GKE consumer exists (respecting the no-speculative-surface
   rule), but the pack query format should avoid Cloud-Monitoring-only
   constructs where a PromQL equivalent is obvious.
5. **Graph compaction trigger** — at what benchmarked scale (nodes, delta
   rate, p99 radius latency) does the map-backed graph justify the CSR +
   interning rewrite behind the same interface? Set the gate in M1 benchmarks
   rather than guessing now.
6. **Provenance marking for untrusted payload text (§7.8)** — should inject
   payloads structurally distinguish cluster-sourced free text (event
   messages, label values) from lookout-composed framing, so the consuming
   agent can weight instruction-like content accordingly? Any such framing
   change amends the frozen schema (§8), so it needs the daemon-side story
   at the same time; until then the mitigation is skill-level guidance plus
   the permission gate.
6. **Graph kind coverage** — v1 covers core + apps + discovery + storage +
   networking.k8s.io. Gateway API (`gateway.networking.k8s.io`) and mesh CRDs
   (Istio) widen the northbound layer; add when a consuming deployment runs
   them, detected via discovery at startup.
