# Held-out triage eval cases

The core cases (`../cases/`) reuse `examples/scenarios`, which were written
to exercise lookout. lookout was then fixed against those same cases (epic
#886). Its score there is optimistic. The cases here are the control for
that: each one was written **blind** to what lookout detects.

Run them with `dev/evals/triage/run run --case-set heldout`.

## How they were written

- The author was a fresh agent session given only the case format
  (`../cases/README.md`), the cluster's facts (images, CNI, installed
  add-ons, the reader's permissions), and the core case **names**, so it
  could pick fault classes the core set lacks. It was barred from
  lookout's source, docs, skills, `examples/`, the core case files, and
  the `lookout` binary.
- Every gate (`fixtures/<name>/verify`) uses **kubectl only**. A core
  gate waits for lookout and the sentinel to see the fault, which lets
  lookout decide when a fault is live.
- Fixtures run in their own namespaces under realistic, non-revealing
  names. App code is shipped compressed where the code itself would
  give the fault away.
- Every fixture was run live (inject, verify, a stability window, a
  read-only kubectl check of the critical facts, revert) before its first
  graded run.

## Keeping them held out

A case stops measuring generalization once lookout is tuned against it.
When a held-out run finds a lookout gap:

1. File the gap as an issue like any other.
2. Don't change a held-out answer key or fixture to match what lookout
   reports. Fix a key only when it is wrong about the cluster, and say so
   in the commit.
3. After the fix lands, the case has been seen. Move it, with its
   fixture directory, to `../cases/`, and have a fresh blind session
   write a replacement.

The format is the core one plus `fixture = "fixtures/<name>"` in place of
`scenario`. Each blind set gets its own name prefix: `ho-`, then `ho2-`, and so on.

## Sets

| set | where | status |
| --- | --- | --- |
| `ho-*` (12) | `../cases/` | **Seen.** Written for #896. Its first run found the gaps in epic #897, and lookout was then fixed against them, so the set moved to core. |
| `ho2-*` (12) | `../cases/` | **Seen.** Written blind after #897 was designed, by a session with no repo access at all. It got the case format, the cluster facts, and the names and faults of every earlier case so it could avoid them. Its first run found the gaps in epic #907 (#908, #909, #910), and the complete spec (#918), ConfigMap values and complete status were then shaped by its results, so the set moved to core. |
| `ho3-*` (12) | `../cases/` | **Seen.** Written blind after #907 was designed, under the same rules as `ho2-*`. Its runs on kind and GKE showed the curated renderers hiding spec fields (dnsPolicy, a `512m` memory limit, `backoffLimitPerIndex`) and ConfigMap values; #918 and its follow-ups were built against those cases, so the set moved to core. |
| `ho4-*` (12) | `../cases/` | **Seen.** Written blind after the #918 work, to the harder brief of #919, for the GKE eval cluster (two nodes; validated there, not on kind). Every case meets at least three of: noise (unrelated failures in other namespaces of its own), a vague prompt (no prompt names a namespace), two or more hops, aftermath (the trigger's direct evidence is partly gone), an aggregate across many objects. Each TOML carries a `# reads:` comment with the author's minimum kubectl read estimate. Its final GKE run (#921) put every tool within a few passes of the others and Hydrogen at 36/36 on all of them, so it moved to core. |
| `ho5-*` (12) | here | **Held out.** Written blind after the #921 run, for the GKE eval cluster, to a brief aimed past what one careful read of current spec and status shows: every case needs evidence a snapshot lacks. The criteria are time (several spaced changes, one matching the onset in the prompt), intermittent faults, causes carried in application logs (often of another pod), two independent causes, interactions between individually reasonable objects, and a misleading surface on the asked-about service itself. Each criterion covers at least two cases, and every case keeps ho4's noise, vague prompts (none names a namespace) and `# reads:` estimate. Injects take 3–7 minutes because they space their changes out in time. One no-fault control (`ho5-quiet-restarts`). No inject-first cases. |
