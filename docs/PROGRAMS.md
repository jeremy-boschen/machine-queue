# Program releases and `program.run@1`

**Cloud first:** `program.run@1` runs on `modal-render`. The local engine
(`engines/program_engine.py`) runs on local GPU pools when enrolled.

## What it is for

A standalone program, such as a model repository or a Blender script, runs
through the queue like any other task: one generic task, `program.run@1`, and one **release folder** per
program. Adding the next program means adding a folder and a review record. No engine code changes.

## A release: `programs/<name>/`

| file | what |
| --- | --- |
| `release.json` | the pins: repo URL and full commit, Python version, patches, release-owned files, one lock per target, model files, entries, resources |
| `entry.py` (any name, listed in `files`) | the program's entry script, owned by the release |
| `patches/*.patch` | small changes to the repo, applied with `git apply` |
| `lock-<target>.txt` | `uv pip compile --generate-hashes` output: exact pins, every one hashed |
| `reviews/<identity>.json` | the review record; only a passing record for the exact identity lets an engine offer it |
| `measurements.jsonl` | smoke and later measurements: identity, pool kind, seconds, cost |

The **identity** is the SHA-256 of `release.json` plus every file it names. Any change to a script,
patch or lock is a new identity, so it needs a new review. Release folders are byte-exact in git
(`.gitattributes`: `programs/** -text`), so the identity is the same on Windows and the Mac.

Targets: `windows-x86_64` and `linux-x86_64` (the cloud image). Each has its own lock,
because Windows and Linux wheels differ. A pool is offered a release only if the release has a lock for that pool's target.

`release.json` fields:

- `source`: `{"repo": "https://github.com/…", "commit": "<40 hex>"}`.
- `python`: e.g. `"3.10"`. `indexes`: extra package indexes (only `download.pytorch.org`, `pypi.org`).
- `targets.<t>.lock`, `targets.<t>.source_builds` (packages allowed to build from source; all others
  must be wheels), and for Linux `base_image` (pinned by digest) and `apt`.
- `models`: `[{"path", "bytes", "sha256", "url"}]`, where `url` is a Hugging Face URL at a full commit.
  Models are fetched and checked at build/staging time only.
- `tools`: host programs the entry calls (only `ffmpeg` so far). Each machine names its copy
  (`--tool ffmpeg=DIR` on a local engine, `apt` in the Linux image); this is not pinned by the release.
- `source` is optional: a release made only of its own `files` has no repo; its cwd is an empty
  `/opt/program/src`.
- `data`: `[{"path", "bytes", "sha256"}]`, dataset or asset files for the cloud target only, at most 40 GB in
  all. `build-image --data-dir DIR` checks each file in DIR by bytes and SHA-256 and bakes it into the image (layers
  before the venv, so a lock change keeps them cached; a script change does not rebuild at all). Jobs read them
  read-only under `/opt/program/data/<path>`; `job.json` names that folder as `"data"`. Nothing is downloaded or uploaded
  per job. Local engines do not offer data releases.
- `resources`: `device` (`cuda`/`cpu`), `min_vram_gib` (pools with less are not offered it),
  `cloud_gpu` (`L40S` default, `H100` only when the release declares it).
- `entries.<name>`: `script`, `args` (a JSON Schema object), `inputs` (named, with MIME types),
  `outputs` (`{"file": …}` or `{"dir": …}`, `required`, and one `"report": true` file), `max_runs`.

## How an entry is called

The engine runs `<release venv python> <entry script> <job.json>` from the repo checkout. `job.json`:

```json
{"release": "example-program", "identity": "…", "entry": "run", "models": "<verified model folder>",
 "runs": [{"id": "item-1", "args": {"threshold": 0.5}, "inputs": {"source": "…/source.png",
           "driving": "…/driving.mp4"}, "out": "…/out/item-1"}]}
```

- All runs share one process, so models load once. Time each run separately and report model load apart.
- Write each run's declared outputs into its `out` folder, plus the report file (e.g. `report.json` with
  `ok`, `error`, `wall_s`, `model_load_s`). A run whose report says `"ok": false` fails the
  job; the other runs' outputs are still returned. **A silent wrong result is worse than a failure:**
  if the program can detect an invalid output, report `"ok": false` in the report.
- Print `{"mq": "progress", "message": "…", "current": 1, "total": 3}` lines for queue progress; every
  line goes to the job log.
- Environment: `MQ_MODELS` (the verified models), `HF_HUB_OFFLINE=1`, `TRANSFORMERS_OFFLINE=1`,
  `PYTHONUTF8=1`, and `HF_HOME`, `TORCH_HOME`, `XDG_CACHE_HOME` pointing at an empty per-job folder. A
  hidden lazy download therefore fails instead of fetching. Put every such file in `models` (and a patch
  pointing the code at it) instead.
- A `dir` output comes back as tar bundles of at most 1.5 GiB, each with `MANIFEST.json` (SHA-256 and
  bytes per file), the `mq_archive` format.

## Calling it

```python
q.submit("program_run", {
    "release": "example-program", "entry": "run",
    "args": {"crop_input": True},
    "runs": [{"id": "item-1", "inputs": {"source": "input1", "driving": "input2"}},
             {"id": "item-2", "args": {"threshold": 0.5}, "inputs": {"source": "input3", "driving": "input2"}}],
    "input_names": {"input1": "source_a.png", "input2": "driving.mp4", "input3": "source_b.png"}},
    inputs={"input1": "source_a.png", "input2": "driving.mp4", "input3": "source_b.png"},
    pool="modal-render", ext={"mq-program": {"v": 1, "params": {"gpu": "L40S"}}},
    timeout_seconds=600, output_timeout_seconds=300, idempotency_key="…")
```

`identity` pins the exact release. A release with no verified measurement on a kind of pool (`local` or
`modal`) takes only calls with `"smoke": true`. After the smoke job, add its row to
`measurements.jsonl`.

A cloud job's `timeout_seconds` may be up to 6 hours.

On `modal-render` no cost estimate or cap is needed: admission uses Modal's actual
spend this month from its billing API, and Modal's own limits stop work beyond them. Pick the card with
`ext.mq-program.params.gpu` (any Modal CUDA GPU). Costs are reported from Modal's billing, not estimated.

## Release flow (an agent can run it)

1. **Write the folder.** Freeze a venv that already ran the program (`uv pip freeze`), then compile one
   lock per target:
   `uv pip compile freeze.txt --generate-hashes --python-version 3.10 --python-platform x86_64-pc-windows-msvc`
   (and `x86_64-manylinux_2_28`), with `--extra-index-url` for the torch index. Take model hashes from the
   Hugging Face tree API at a full commit and check them against the files that ran.
2. **Review.** `python -m machine_queue.programs review programs/<name>` prints what the build
   executes and reaches, the model sources, patch targets, and network calls in the entry script. Read
   the repo code the entry imports. Then
   `python -m machine_queue.programs approve programs/<name> --reviewer WHO --note "…"`. Commit and push.
3. **Optional local build** (only for checking a lock installs; no jobs run there):
   `python -m machine_queue.programs build programs/<name> --target windows-x86_64 --root /srv/ai/apps/programs --models-root /srv/ai/models/programs [--reuse <folder with the same model files>]`.
   Environments are shared by lock (`envs/<target>-py<ver>-<key>`), so a script-only change builds in
   seconds.
4. **Cloud image** (on the operator's "run it in the cloud"):
   `python -m engines.modal_backend.programs build-image programs/<name> --state-dir data/modal` on the
   pool owner. A script-only change reuses the image; entry files travel with each job and are
   hash-checked in the sandbox before they run.
5. **Smoke** one run with `"smoke": true`; compare with the result that ran before; append the
   measurement; commit.

## Where it runs

**Local engine:** `engines/program_engine.py` (supervisor entry `program`, stack `program`, so ComfyUI is asked
to release the GPU first). Each job runs in a kill-on-close process group. The network
cannot be blocked on a local pool; only the offline variables and the empty caches apply. The result
records peak whole-card memory, and `dedicated_memory_full` marks a run where Windows may have spilled to
shared memory (timings not comparable).

**modal-render:** the existing controller (`engines/modal_engine.py`) serves `program.run@1` alongside
`comfy.workflow@1`, under the same ledger, lock and one-job-at-a-time limit:
- Each job is a one-off Modal Sandbox on the job's chosen GPU: `block_network=True`, hard timeout from
  the job, 2–4 CPUs, 16–32 GiB. The image puts pip's NVIDIA libraries on the loader path (cuDNN 8 needs
  `libnvrtc.so`).
- Mounts: the program models volume read-only, and the program jobs volume. Never the ComfyUI models,
  jobs or state.
- Models are staged into `mq-private-render-program-models/<release>/` by a CPU-only sandbox (900 s),
  using the existing staging script.
- A lost submission response is uncertain and never resubmitted.
- A restart follows the saved sandbox.
- Cancelling waits until the sandbox has stopped, or the job becomes uncertain (its reservation kept for the operator to reconcile).
- Cloud job folders are removed one hour after verified import.

## Safety boundaries

- No job-supplied code. A script change is a new reviewed identity. A job-supplied script would run in
  the same container as the volumes. The comfy runtime's state and watchdog would be in reach in the
  shared function design, and on WORKER-GPU there is no sandbox at all.
- Blender releases must pin `--disable-autoexec`, and every `.blend` must be a hashed release file:
  a `.blend` can carry Python that runs on load.
- Not built yet:
  - one job split across many GPUs (use N jobs and a merge job with `depends_on`)
  - shared asset sets other than release model files
  - output globs (use a `dir` output)
