# Machine Queue engine SDK

Standard-library-only Python packages for building protocol v2 engines (see `../docs/ENGINES.md`).

| Package | Use |
| --- | --- |
| `mq_engine` | Registration, long-poll claiming, heartbeats and cancel delivery, time limits, the local journal and restart recovery, blob upload/download, progress, finish, idle hook. `mq_engine.conformance` checks an engine end to end. |
| `mq_engine_process` | `run_process(job, argv)`: one subprocess per job, output streamed to the job log, the whole process tree stopped on cancel (Windows `taskkill /T`, POSIX process group). |
| `mq_client` | For callers (apps, scripts), not engines: `connect()`, `call(tool, payload, files=..., dest=...)` (submit, wait, download verified, ack), `submit`, `wait`, `fetch`, `text`, `ack`, `cancel`, `Machines` (pools and targets through the gateway). `python -m mq_client` is the `mq` command line (`../scripts/mq`). |
| `mq_engine_comfy` | `ComfyClient` and `run_graph(job, comfy, graph)`: uploads inputs, submits under the job's UUID, per-step progress from ComfyUI's websocket, outputs fetched through ComfyUI's API as temp previews, targeted interrupt, `free()` for the idle hook, `listening_pids()` for GPU attribution, `wait_prompt()` for recovery. `mq_engine_comfy.manager.SharedComfy`: the engine side of the machine's ComfyUI manager (lease, idle, release, rerun after a verified restart). |

Install into an engine's environment: `pip install -e /srv/machine-queue/sdk` (no dependencies). `jsonschema`, if present, adds engine-side payload validation; the coordinator validates regardless.

## Enroll an engine

On WORKER-GPU, from Git Bash:

```bash
cd /srv/machine-queue
./.venv/Scripts/machine-queue.exe enroll-engine example-app --machine worker-gpu-host   # local GPU/CPU work
./.venv/Scripts/machine-queue.exe enroll-engine openrouter                  # remote-only work
```

This writes `data/<name>.engine.json` (server, token, engine name). Give it privately to the engine and point `MQ_ENGINE_CONFIG` at it. The credential can only register, claim, report and finish its own jobs, and upload/download blobs. `machine-queue remove-engine NAME` removes an engine with no active jobs and revokes its credential.

## Write an engine

```python
from mq_engine import Engine, TaskType, TaskFailed

def generate(job):
    job.progress("Starting", force=True)
    control = job.input_bytes("control") if "control" in job.inputs else None
    ...                                   # call job.check() / job.wait() so cancellation is honoured
    job.artifact(png_bytes, "image", "image/png", width=1024, height=1024)
    return {"seed": used_seed, "models": [...]}   # the recipe; task, payload, engine and timings are added

Engine([TaskType("image.generate@1", "Generate an image", SCHEMA, generate, resources="gpu")],
       version="1.0", idle_seconds=300, on_idle=release_models, pids=lambda: my_gpu_pids(),
       recover=check_backend_after_restart).run()
```

- Raise `TaskFailed` for a known failure, `Uncertain` when the backend's state cannot be verified, and let `Cancelled` (from `job.check()`) propagate.
- Report progress or log at least every `output_timeout_seconds` of the job, or the SDK stops it.
- `recover(job)` runs for jobs that were in progress when the engine stopped. It must verify the backend (never resubmit) and either return a recipe after attaching artifacts, or raise `TaskFailed`/`Uncertain`. Without it, interrupted jobs are reported `uncertain`.
- `pids` returns the processes holding GPU memory for this engine (for a ComfyUI engine, `comfy.listening_pids()`), so its own warm models do not block its next job.
- `on_idle` runs once after `idle_seconds` without work; release what you hold there (`comfy.free()`).

## Check an engine

```bash
PYTHONPATH=sdk ./.venv/Scripts/python.exe -m mq_engine.conformance --token-file data/agent.token \
  --task test.echo@1 --payload '{"text": "hi"}' --cancel-payload '{"text": "hi", "delay_seconds": 30}'
```

The reference engine is `examples/fake_engine.py`.
