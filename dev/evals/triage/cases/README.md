# Triage eval cases

One TOML file per case. A case is a question an operator would ask, the
fault behind it, and the answer key the judge grades against. Most cases
reuse an `examples/scenarios/<name>` fault (`inject` / `verify` /
`revert`); a case with no `scenario` is a no-fault control.

[`crashloop.toml`](./crashloop.toml) is the worked example.

## Fields

| Field | Required | Meaning |
| --- | --- | --- |
| `scenario` | no | `examples/scenarios/<scenario>`. The runner runs `inject`, then `verify` as the readiness gate (the fault must be observable before any agent starts), then every arm, then `revert`. Omit for a no-fault control case. |
| `fixture` | no | Instead of `scenario`: a directory relative to the TOML holding the case's own `inject` / `verify` / `revert`. Used by the [held-out set](../heldout/README.md). Not with `scenario` or `incident`. |
| `prompt` | yes | What the agent is asked. A **symptom, not a solution**: never name the cause, the fault, the scenario, or the lookout command that finds it. Usually the scenario README's "Agent-harness prompt to try". |
| `incident` | no (`false`) | `true` when the question presumes a sentinel incident ("the sentinel opened an incident…"). The runner prepends the first sentinel `INJECT` body captured by the stub daemon since `inject`, exactly as a core-agent session would receive it. |
| `incident_match` | with `incident` | Regexes, all of which must match the stub's `INJECT …` line to select it. Copy them from the scenario's `verify` (`await_inject` arguments). |
| `requires` | no | Any of `"destructive"` (kills/cordons nodes or is otherwise not reverted cheaply; mirrors `examples/e2e`'s non-default set), `"network"` (inject downloads releases from the internet), `"slow"` (verify takes more than ~5 minutes). The runner skips these unless asked. |
| `tags` | no | Free-form grouping for the report (e.g. `pod`, `network`, `capacity`, `audit`, `watch-path`). |
| `truth.summary` | yes | The correct diagnosis in a paragraph — the judge's reference answer. State the mechanism, the object, and the fix. Ground every claim in the scenario's `inject` and manifests, not in its README alone. |
| `truth.objects` | yes | `Kind/namespace/name` of the object(s) a correct answer must point at (cluster-scoped: `Kind/name`). |
| `truth.facts[]` | yes | `id`, `text`, `critical`. Things a complete answer says. Each `text` is one checkable claim, phrased so a judge can decide present/absent from the answer alone. `critical = true` means the run fails without it — keep critical facts to the root cause and the object (usually 2, at most 3). Everything else (blast radius, fix, secondary evidence, the right *altitude* — e.g. the Deployment's stalled rollout, not just pod BackOffs) is non-critical and feeds fact recall. |
| `truth.wrong[]` | yes | `id`, `text`. Plausible but wrong conclusions — the red herrings an agent reaching for the obvious explanation would assert. A run that asserts any of them fails. Phrase each as a positive claim ("Claims X"), so mentioning-and-ruling-out X does not count. |

## Grading

The judge sees the question, the answer key, and the agent's **final
answer only** — not the transcript, not which arm produced it. It marks
each fact present/absent and each wrong conclusion asserted/not, quoting
the answer as evidence. A run **passes** when every critical fact is
present and no wrong conclusion is asserted. **Fact recall** is
present facts / all facts.

## Writing a good case

- Read the scenario's `inject`, any manifests it applies, its `verify`,
  and its README. The README says what lookout should surface; the
  `inject` says what is actually broken. When they disagree, the
  `inject` wins.
- Remember what else is in the cluster: the `lookout-demo` baseline app
  (`examples/workloads/`: web, api with a PDB, worker, vantage) is
  running and healthy unless the scenario breaks it, and the sentinel
  runs in `agent-triage`. Earlier scenarios are reverted, but an agent
  may notice leftovers — do not make a fact depend on cluster-wide
  silence.
- Time-dependent state (restart counts, event counts, ages) belongs in
  `summary`, never in a fact's text.
- Wrong conclusions should be ones a competent engineer could actually
  reach from partial evidence, not strawmen.
