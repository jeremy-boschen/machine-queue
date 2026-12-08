---
name: render-run
description: Freeze, validate, delegate, submit and verify repeatable image, video and audio generation. Use for render runs, edits, music, speech, comparisons and reproducibility claims, including quick tests and instructions to another rendering agent. Requires a hashed execution contract and a reviewed backend adapter; stops on unresolved settings or unsupported backends.
---

# Render run

A generation model may receive exact frozen prompt prose as **data**. An executing agent
must never reconstruct generation settings from prose such as “same as before”, “the
validated recipe”, “similar settings”, or “use your judgment”. Every executable choice
comes from a frozen contract. Prose describes intent; it cannot override that contract.
There is no quick-test path: a smoke test, a one-off check or a "just try it" render is
a v1 contract like any other.

The skill lives in the Machine Queue checkout at `skills/render-run` (Mac `/path/to/machine-queue`,
WORKER-GPU `/srv/machine-queue`); `$RENDER_RUN` below is that folder. Claude Code also reaches it as
`~/.claude/skills/render-run`. The queue serves the same text as MCP resources: `queue://skill/render-run`
(this file), `queue://skill/render-run/contract`, `queue://skill/render-run/executor-brief`, and one note per
gated task (`queue://skill/image.generate@1`, `queue://skill/audio.song@1`, `queue://skill/comfy.workflow@1`)
with that task's contract shape and what its worker gate checks.

Adapters and draft fillers for gated tasks ship with the skill in `$RENDER_RUN/adapters/`
(`mq_comfy.py` + `draft.py` for generic `comfy.workflow@1` contracts; project-specific adapters
for `image.generate@1` / `audio.song@1` live in their own application checkouts); a contract
pins the adapter by its path and hash.

## Freeze before running

1. Read `<project root>/recipes/RECORD.md` (and any project-specific agent rules). That one file is
   the only record of validated choices and authorizations; notes elsewhere do not count.
   Use choices it lists; do not invent an approval or ask again for choices it already
   authorizes. If the file is missing, nothing is authorized yet.
2. Start a project-local `recipes/<name>-v<N>.draft.json` from [TEMPLATE.json](TEMPLATE.json).
   Read [CONTRACT.md](CONTRACT.md) for the format and adapter requirements. Legacy flat
   recipes are rejected, not silently converted. The template is intentionally invalid
   until populated; its image modality is an example, not a default for audio/video.
3. Pin the **entire final Machine Queue spec**, including task revision, engine, pool,
   inputs, exact prompts/lyrics, all parameters, full graph nodes AND links, extensions,
   outputs and postprocessing. Materialize backend defaults. No random-seed sentinels,
   implicit samplers, wildcard models, mutable aliases, deferred prompt rewriting or
   inference-time “helpful” substitutions. One concrete seed per stochastic stage/run;
   batches contain the complete ordered per-item/per-stage seed assignment.
4. Inventory every dependency with its actual SHA-256 and worker path: input media,
   checkpoints, adapters, encoders, tokenizers, vocoders, graph/prompt files, node code,
   adapter code and configuration. Pin software, hardware and determinism settings.
   A recipe name/path alone is never an input identity. Freeze generated intermediate
   outputs by hash before using them in a downstream contract. The local adapter path
   is the sole local-path exception in the worker inventory.
5. Review the resolved contract against the user's request. New settings require a new
   version and a complete diff. A variant is authorized only if RECORD.md lists its exact
   field values, or a finite enumeration containing them, and you quote that entry by
   path in the run record. Otherwise stop and present the concrete variant for approval.
   "Covered by the spirit of" an earlier approval is not authorization. Never self-label
   a draft as approved.
6. Seal with the commands below. Preserve the expected hash in the authorized executor brief
   or project run record independently of the bundle. Sealing proves content identity,
   not approval, completeness of engine semantics, or worker readiness. Do not compute
   a replacement expected hash from a changed bundle to make a failed check pass.

```bash
python3 -B $RENDER_RUN/check.py seal recipes/run-v1.draft.json recipes/run-v1.lock.json
python3 -B $RENDER_RUN/check.py verify recipes/run-v1.lock.json --sha256 <expected-hash>
python3 -B $RENDER_RUN/check.py check recipes/run-v1.lock.json job.json --sha256 <expected-hash>
```

`check` compares the entire exact queue spec against a job file that must be the
queue's own accepted record (from `get_job`), never a file you wrote from the lock;
it does not flatten graphs or ignore unknown fields. Unknown backend options/defaults must be rejected by the reviewed
adapter. Null means literal null, never “do not check”. `--allow` no longer exists.
Prompt files are hashed dependencies, resolved relative to their explicit absolute
paths; never read relative to whichever working directory happens to be active.

## Submit through the guarded runner

Read `queue://agent-guide` and check `queue_status` before submitting. Follow the live
queue API and project instructions. The contract names the task type, pool and engine;
nothing in the queue guide or a busy pool changes them. Pin a stable run
identifier: v1 `idempotency_key`, v2 `client_ref`. A client reference is for correlation;
do not assume it provides deduplication. Distinct intended reruns need distinct keys.

```bash
python3 -B $RENDER_RUN/run.py recipes/run-v1.lock.json --sha256 <expected-hash> --receipt runs/run-v1.submission.jsonl
```

Create project-local parent folders first. The runner never overwrites an existing
receipt. It loads a hash-pinned, reviewed project adapter, checks its resolved payload,
worker runtime and asset inventory against the contract, and passes exactly that
payload to its Machine Queue submission method. The worker must recheck and hold those
inputs/runtime stable **at execution**, including after queue wait. Read
[CONTRACT.md](CONTRACT.md) before implementing or trusting an adapter.

**No backend adapters ship with this skill.** If the project lacks a reviewed adapter
and worker gate, prepare the contract and report the missing integration; do not submit
through an alternate path or pretend a local check provides worker enforcement. Never
create a pass-through adapter that merely echoes the expected values. Implementing a
real adapter is backend integration work, not permission to mutate shared services.

Check the accepted job record, then poll `get_job` every 5–15 seconds until terminal.
Accepted is not succeeded. Lost, uncertain or cancelling work retains reservations;
never automatically retry or clear it. Reconcile using the job ID and recorded run key.
Receive verified artifacts into the project and `ack_job` after delivery verification.
Keep logs, receipts, caches, downloads and test output inside the project root.

## Machines and explicit choices

- Pool, machine and engine come from the contract, which takes them from RECORD.md. No
  prose rule, convenience or "proof-of-concept" judgment picks a machine. Never silently
  move work because a machine is busy/offline.
- Explicit machine, pool, model, resolution, sampler, steps, mode and method are fixed.
  Permission to iterate does not release those constraints. If unavailable, stop and
  report the concrete blocker. Do not lower settings or use a “closest” alternative.
- Explicit cloud authorization is sufficient; do not repeat cost questions. Report
  measured cost afterwards, distinguishing estimates and unavailable cost data.
- All generation goes through Machine Queue. Never restart ComfyUI yourself.

## Delegate without translating the contract

An executor brief (the note that hands a sealed contract to the agent that runs it; not the general `handoff` skill) contains the absolute bundle path, independently recorded expected hash,
project root, authorized objective, output destination, numeric/explicit acceptance
checks and stop conditions. State the fixed pool/machine and require this skill.
The contract is the only execution authority; do not paste a second parameter table
or ask another model to turn narrative direction into executable settings.

Write the brief from [EXECUTOR-BRIEF.md](EXECUTOR-BRIEF.md): fill its fields, paste its closing
block unchanged, and add no further prose. The receiving agent is an executor only.

Variations are separate fully resolved contracts. Each must already be authorized in
RECORD.md by exact values or a finite enumeration; quote that entry in the brief.
The delegating agent never grants authorization itself. No open-ended exemptions. When correcting a brief, replace it with a complete
brief referring to the new version/hash and mark the prior brief superseded.
Do not assume that replacing a brief cancels an already submitted job.

## Compare and prove repeatability

Use `check.py diff A.draft.json B.draft.json` to list **all** changed JSON pointers.
Exit 1 means differences exist, not a validator failure to bypass. Separate bookkeeping
(name/version/run key/output destination) from effective generation differences
using the reviewed backend's documented field semantics. Never silently discard a
field. A controlled comparison varies one named experimental factor; list every exact
field it changes, including derived fields. Report additional differences as confounds.

Re-run approved results once with identical effective settings, artifacts and runtime,
a new run key/output destination, and an explicit diff. Compare decoded pixels for
images; every decoded frame and timestamp for video; decoded PCM samples, sample rate,
channels and sample count for audio. Video with sound requires BOTH video and audio
verification. Pin the decoding/comparison tools. Container metadata may differ without
changing samples; keep file hashes and decoded-content evidence separately.

The checker and runner do not implement media decoding or quality assessment. Use the
project's pinned comparison tools, record their commands/versions and reports, and
report verification incomplete if unavailable. A matching contract does not prove
identical output. If exact reproduction fails, report failure; never quietly loosen a
tolerance. Cross-hardware similarity is a separate claim with explicitly authorized
metrics/thresholds, not an exact-reproduction pass. Preserve approved artifacts even
when their upstream recipe is not yet proven reproducible, and label that limitation.

For image identity, compare against the frozen anchor at the same scale: face, age,
hair, outfit, props, placement, style and project head-pose measurements where available.
A seed does not preserve identity across changed prompts. Do not reuse an anchor's
seed at its original size for edits when the project's validated method avoids that
composition-copying behavior. For audio, listen to pinned reference/output windows;
identity/style and perceptual quality are separate from sample equality. If using
loudness-matched listening copies, retain the originals and pin the normalization.

## Report verified evidence

Read job records yourself; a subagent's summary or submission receipt is insufficient.
Verify actual pool/machine, terminal state, full accepted payload, worker attestation,
contract hash and output hashes. Check for requested runs that never happened.
Inspect full images and relevant crops, first/middle/last video frames for presentation
(in addition to all-frame reproducibility checks), and listen to audio. Put requested
review media on a project-local page and check that files load.

For each result give the recipe version/hash, job ID, actual pool/machine, exact variant,
artifact paths/hashes, reproduction evidence and any failed/unrun checks. A near miss,
an unsupported backend, and an accepted job are never reported as a successful render.
