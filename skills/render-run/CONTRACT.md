# Execution contract and adapter obligations

Requires Python 3.10+. `check.py` and `run.py` use only the standard library.

## Contract v2

`TEMPLATE.json` defines the required top-level structure. Top-level, execution, runtime,
artifact and verification keys are exact; missing/extra keys fail. `version` is the recipe
version, distinct from `schema_version` and the queue spec's version/revision. No approval
claim is stored in the JSON. Authorization comes from the user/project record for the
exact hash or a bounded experiment that includes its exact variant.

`execution.spec` is the complete **submission argument**, without a `spec` response
wrapper. Supported envelopes: v2 `kind: task` with explicit task/revision/engine/payload,
or v1 `kind: comfy` with a complete `workflow`. Pin the v1 `idempotency_key` or v2
`client_ref`; the latter is a correlation identifier, not a promise of deduplication.
The v2 API does not accept an invented `idempotency_key` field. Other kinds stop until supported and
tested. The adapter validates the actual API schema, including resource profiles,
required fields, unsupported fields and all output-affecting defaults. The generic
checker does not know every backend's parameter schema. Do not confuse a successful
structural seal/check with that backend validation.

The whole spec is hashed/compared, including unknown keys, node types, wiring, ordered
adapters, CLIP strengths, all stages, negative prompts, batching, resizing/cropping,
conditioning, audio/video muxing, codecs and postprocessing. JSON types and array order
are significant. Objects are canonicalized by sorted keys; whitespace is not significant.
No numeric coercion occurs. Missing, null, false, 0 and empty collections are distinct.
Nonfinite numbers and duplicate keys are rejected. Prompt/lyrics whitespace is retained.

`execution.runtime` records the actual worker identity; exact GPU/CPU architecture and
relevant hardware; software versions/immutable source commits (engine, adapter and
worker gate, Python, framework, accelerator libraries/driver, nodes, codecs); and
explicit dtype/precision, deterministic algorithms, TF32, attention/kernel backend,
RNG algorithm/stage seeds, thread/batch controls and other relevant engine controls.
The adapter enforces the required inventory for its supported engine. Reject mutable
versions/aliases. Content-hash code and configuration dependencies in `artifacts` too.

`execution.artifacts` maps stable dependency IDs to role, absolute path and SHA-256.
The adapter entry names the local Python adapter loaded by the runner. Other paths are
on the execution worker, and must refer to immutable staged bytes. Include every
transitive dependency; empty inputs for text-only generation do not excuse missing
weights/code. Directory dependencies need per-file hashes or a pinned inventory whose
entries the adapter verifies. Hashes must be measured, never fabricated placeholders.
Store full prompt text in the final payload; if a backend consumes files, pin those
files as well. No unpinned URLs, downloaded “latest” weights or mutable named recipes.
`--local-artifacts` is useful only where every listed path is accessible on this host;
it never substitutes for worker verification.

`modalities` lists all output types, including audio when video contains sound.
`verification` must contain exactly the corresponding required methods:

| Modality | Required value | Required effective controls (adapter validates) |
| --- | --- | --- |
| image | `decoded_pixels_exact` | model/encoders, prompt/negative, seeds, sampler/scheduler/steps/CFG/denoise/shift, dimensions, inputs/crops, adapter/ControlNet stages, decoding and export |
| video | `decoded_frames_and_timestamps_exact` | image controls plus generation mode, frame count, rational FPS/timebase, temporal/context windows, per-stage seeds, interpolation, encoding/muxing |
| audio | `decoded_pcm_exact` | prompt/lyrics/language/phonemes, voice or reference hash and exact segment, model/tokenizer/vocoder, each stage's RNG/temperature/top-k/top-p/guidance/steps, duration/sample count, sample rate/channels, continuation context, resampling, mastering/normalization/effects/export |

This table is a completeness checklist, not a replacement for a backend schema. Controls
that do not apply must be explicitly accounted for in the reviewed adapter's schema;
never add meaningless null fields to bypass checks. Generated prompts, translations,
lyrics or arrangements must be finalized before sealing, or produced as a separately
pinned upstream stage with frozen outputs.

## Adapter API 1

Adapters are trusted executable project code. Review and pin their transitive imports
and configuration. Import and preflight must have no submission/render side effects.
The runner hashes and executes the same adapter source bytes; it is not a sandbox and
cannot prove that malicious or incorrectly written adapter code tells the truth.
Do not give a model permission to author a lying adapter to satisfy the interface.

```python
API_VERSION = 1

def prepare(contract):
    # Read-only inspection of actual engine/worker; schema validation and resolution.
    # Return independently observed/resolved values, NOT an echo of contract values.
    return {
        "spec": resolved_full_queue_spec,
        "runtime": observed_worker_runtime,
        "artifacts": measured_complete_dependency_inventory,
        "enforcement": {
            "contract_sha256": verified_contract_digest,
            "atomic_worker_gate": True,
        },
    }

def submit(spec, enforcement):
    # Submit exactly spec through Machine Queue. Do not rebuild it from prompts or
    # mutate it. Attach/enforce the digest through a supported pre-pinned mechanism.
    # Read back the accepted job record; do not return the request as fake evidence.
    return {
        "job_id": accepted_job_id,
        "contract_sha256": accepted_contract_digest,
        "spec": accepted_job_spec,
    }
```

`prepare` must reject unknown or unsupported task revisions/node classes/parameters,
random seeds, missing settings, unresolved links, lazy downloads, provider-managed
mutable model aliases, dynamic prompts, incomplete dependencies, and unsupported
modalities. Preserve ordered graph structure and independently validate every linked
value. Multi-stage graphs are validated as graphs, never flattened into one sampler.
Resolve ALL defaults; if resolution changes the frozen spec, the runner rejects it.
Resolve the worker rather than assuming that the pool name fixes the hardware.

`atomic_worker_gate: True` is a capability attestation, not a switch the runner magically
installs. Only return it if the worker enforces the contract at execution time: verifies
payload and dependency hashes/runtime, rejects mismatches, and holds immutable snapshots
or appropriate locks through execution. The worker records actual observations and
output hashes against the contract digest. A preflight minutes before queue execution
is insufficient. The same applies to files changed between hashing and opening.
If the queue/engine cannot transport or enforce the digest, **raise an error**. Do not
invent queue fields, change the spec after checking, or submit anyway. The contract
metadata must live in a backend-supported mechanism chosen before freezing; hash
transport may be out-of-band to avoid a self-referential hash inside the spec.

The runner makes no submission after preflight mismatch. Once submission starts, errors
are recorded as uncertain and never retried. A receipt says accepted, not completed.
After completion, read actual job/worker records and perform the decoded-media checks.
The runner cannot authenticate a fabricated receipt or retroactively prevent a bad
adapter's side effects; adapter review and worker enforcement are part of the trust boundary.

## Variants, repeat runs and migration

No `--allow` exists. Write a complete new version, run `check.py diff` on the drafts,
review all changes, then seal the authorized variant. The diff reports JSON pointers,
not guessed meanings. Do not treat a changed model hash or altered graph link as bookkeeping.
Record the original hash and the full diff in the project run record for provenance.

A repeat uses a distinct run key (`idempotency_key` or `client_ref`) and destination but the same effective
execution. The adapter's reviewed schema must identify operational fields and prove
they do not feed RNG/prompt/other generation inputs. Do not rerun the identical key and
count the returned cached job as a reproduction. Multiple seeds become individually
resolved runs or an explicit ordered batch accepted by the backend schema.

Old recipes must be resolved into this format from the actual job/graph, inputs and
runtime. Do not fill unknown values from memory, current defaults, or descriptive prose.
Missing evidence means the old run is not yet reproducible. Preserve old artifacts.

## Validation

Run `python3 -B -m unittest discover -s ~/.claude/skills/render-run -p 'test_*.py' -v`.
Tests use fake adapters and project-local temporary files; they never access the queue
or generate media. A real adapter additionally needs tests showing missing defaults,
asset changes during queue wait, hardware substitution and payload mutation are rejected
by the worker, plus one explicitly authorized reproducibility run per supported modality.
