---
title: Sanitization guarantees
description: What is stripped and masked on every output surface, how CI enforces it with golden tripwires, and the documented recall gaps.
sidebar:
  order: 5
---

Anything `lookout` emits can end up in a model's context window, a chat
transcript, or a log file — places a database password must never
appear. This page explains what is stripped or masked before any output
leaves the process, how CI proves it, and the guarantee's honest
limits. The mechanism is a single sanitizer applied in the emit layer,
before anything reaches stdout, an MCP response, or a session inject —
not opt-in per tool, not skippable by a new command that forgets to
call it.

## What is stripped and masked

- **Secret material is masked everywhere.** `Secret.data` values render as
  key names plus byte sizes only (`keys=password(19B)`); env vars sourced
  from Secrets render as the *reference*
  (`DB_PASSWORD=secretKeyRef:checkout-db.password`), never the value;
  credential-shaped strings (key-anchored values, JWTs, PEM blocks) become
  `[REDACTED]` wherever they appear.
- **ConfigMap values render, credentials masked.** A ConfigMap is
  configuration, and the answer is often what it says, so `triage spec`
  and the bundle show its values (`spec.config_data`). A credential-named
  key's value is `[REDACTED]`, and a config-file value (`app.yaml`,
  `.properties`, `.env`, JSON) is masked line by line: a `password: …` or
  `api_key=…` line keeps its key and loses its value. `binaryData` stays
  size-only.
- **System metadata is stripped.** `managedFields`, `resourceVersion`,
  `uid`, and noisy status are removed. `triage spec` and the bundle's spec
  section then carry the complete spec (`spec=`) with the API server's
  defaults left out: everything the object sets, secret-safe.
- **The topology graph never stores secret values at all** — only names,
  keys, and content hashes, so `triage changes` can report "secret
  db-credentials changed" without ever having held the payload.

## How it is enforced

Two layers of proof, not policy:

- **Golden tripwire tests in CI.** Fixtures plant secrets in every position
  the sanitizer knows about — env, envFrom, volumes, annotations — and a
  payload containing an unmasked credential fixture fails CI. The fixtures
  are the promise: adding a new output surface without sanitizer coverage
  breaks the build.
- **Live drill evidence.** A live validation drill planted a marker
  value (`SUPERSECRETVALUE_M1`) in a cluster Secret, mounted it as env in a
  broken workload, and ran the full investigation surface over it — bundle,
  spec, edges, health, and a complete MCP session. Every captured stdout and
  stderr byte was then grepped for the marker and its base64 form:

  ```
  $ grep -r SUPERSECRETVALUE_M1 /tmp/kl-m1-evidence/          # → no matches (exit 1)
  $ grep -r U1VQRVJTRUNSRVRWQUxVRV9NMQ /tmp/kl-m1-evidence/   # base64 form → no matches (exit 1)
  ```

  The value's only traces in any output were the reference and the length.

## The documented gaps — honest scope

The guarantee covers **what `lookout` renders from cluster objects**. Two
recall limits are documented rather than papered over:

- **Free-form application logs.** If an application prints its own secret
  into its log stream, `triage logs` masks it only when it is
  credential-shaped (key-anchored, JWT, PEM, …). An arbitrary string with
  no credential shape — a passphrase that looks like a sentence — is not
  recognizable as a secret in free text. The heuristics' scope is
  documented in the sanitizer source.
- **Value-shape heuristics are heuristics.** They are tuned for recall on
  known credential shapes, and the golden fixtures pin exactly which shapes
  are covered. A shape outside that set is a fixture to add, and the
  tripwire convention makes that a one-file change.

If you need a secret's *value*, `lookout` will not give it to you — by
design, on every surface.

## Defense in depth — withhold the grant entirely

Masking is the guarantee for what `lookout` reads. If you would rather
it never read Secret values in the first place, withhold the
`secrets: list` grant from the sentinel's role: the bundle and
enrichment paths tolerate the resulting `Forbidden` and degrade to a
documented partial (a `skipped=secrets` note on the head) instead of
failing. The bundle is then secret-free *at the source* — the sanitizer
never even has a value to mask. Run-time knobs (`--lists=all,-secrets`,
`--enrich-lists=all,-secrets`) select the same posture without editing
RBAC. See [Deploy the sentinel → Narrowing the
role](/getting-started/deploy/#narrowing-the-role--partial-bundles-not-errors).
