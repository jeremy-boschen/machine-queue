# Agent operating instructions

**Scope: resource-constrained compute tasks.** Use Machine Queue for GPU inference, content generation, rendering, encoding, and sustained CPU-heavy computation that needs shared-resource scheduling. All GPU workloads go through the queue. Prefer registered task tools, including supporting operations such as `file_checksum`. Do not bypass shared-resource reservations over SSH.

**Do not queue builds, downloads, app testing, test harnesses, dependency installation, dev servers, background servers, watchers, polling or waiting processes.** Use normal project tools for these, and the project's `services.sh` for services on the machine you are on. **To restart a service on another machine, use `restart_service(service, host)`** (`svc:<project>`, `engine:<name>`, `comfy-manager`; an unknown name lists the valid ones), never `services.sh` over SSH: that machine's code sync service runs it in the machine's own session once nothing it would cut off is running, and dispatch ends as it was. A process started from an SSH session on WORKER-GPU cannot follow directory junctions (Windows error 448), so engines restarted that way fail their jobs. Long duration or incidental CPU usage does not make them queue tasks. If an app test needs a real GPU operation, submit only that compute operation through its registered task tool; keep the harness outside the queue. Machine Queue is not a general job runner or service manager.

Maintenance reservations are only for changes to shared compute infrastructure that must exclude queued work, not routine project setup. These scope rules apply on every machine and to raw manifests as well as task tools.

Each machine runs its own queue with its own pools (`worker-gpu`, `worker-cpu`, `mac-gpu`, `mac-cpu`), and its own **gateway** on `127.0.0.1:8790`, which finds the other machines on the LAN and reaches all of their pools. Agents connect to the gateway of the machine they run on, either over MCP streamable HTTP at `http://127.0.0.1:8790/mcp` with the gateway token (`data/gateway.token`; config `examples/mcp-http.json`, the token in `MQ_GATEWAY_TOKEN`; Claude Code: `claude mcp add --transport http machine-queue http://127.0.0.1:8790/mcp --header "Authorization: Bearer $MQ_GATEWAY_TOKEN"`; Codex: `codex mcp add machine-queue --url http://127.0.0.1:8790/mcp --bearer-token-env-var MQ_GATEWAY_TOKEN`), or through the stdio bridge (`machine-queue mcp --gateway`, config `examples/mcp-gateway.json`). Both list the same tools, the same on every machine; no SSH or hostnames in your config. Every task tool takes an optional `pool`; without one the job runs on the machine you are on when it can, else the tool's configured default (video goes to `worker-gpu`). Paid pools (a cloud account with a monthly budget) are never a default: name the pool and give `cost_estimate_cents` and `cost_cap_cents`, and only with the user's approval of the cost. Without `pool`, the job goes only where an engine has everything its `requires` names (say `{"devices": ["cuda"]}`), this machine first. Apps use the same tools over HTTP (`GET /api/tools`, `POST /api/tools/{name}`, `GET /api/tools/{name}/targets`).

**Tools are contracts, served by offers.** A task tool such as `image_generate` takes generic fields (`prompt`, `seed`, `width`/`height` or `aspect_ratio`, `num_inference_steps`, ...; see `list_tasks`). Each machine's engine offers part of it: its models, limits and device (`facts`: `cuda` on WORKER-GPU, `mps` on the Mac). Something only one implementation understands goes in `ext`, keyed by implementation (`{"example-app": {"v": 1, "params": {...}}}`); mark it `"optional": true` if the call works without it. To see where a call can run and why not elsewhere, `POST /api/tools/{name}/targets` with its arguments: each pool's `fits` and readable `reasons`. **Where matters for GPU work:** the same seed gives a different image on CUDA than on MPS (measured), so a target's `output_class` says which outputs match; to reproduce a result, name the same pool. Tools whose output is the same everywhere (`file_checksum`) share one class, and the gateway sends them to the fastest place. Each target's `estimate` is its typical run time in seconds, learned from recent runs. Job IDs carry their pool (`worker-gpu:<id>`), or their host (`worker-gpu-host:<id>`) for old jobs that have no pool. `queue_status` lists every active job but only counts waiting ones (`waiting`), listing the newest five per host. Give `deliver_to` (an absolute local folder) to a task tool or `get_job` and the gateway copies the finished outputs there and checks their SHA-256; then call `ack_job`. `input_files` (name to local path) uploads inputs to the job's pool for you. Browser dashboards: `https://machine-queue.worker-gpu-host.internal` and `https://machine-queue.worker-mac.internal` (person certificate).

**Task tools first.** Engines register task types (images, audio, and so on); each appears as its own MCP tool, for example `image_generate`. Call it with a `payload` matching its schema (add `wait_seconds` to wait for the result), or `list_tasks` to see every schema. Input files go through `upload_blob` (a path on WORKER-GPU, or small base64). A result shows image previews and small text inline and gives every file an `ssh` location: copy it with `scp`, check the SHA-256 in its `sha256:` reference, then call `ack_job`. Unacknowledged outputs are deleted after their retention, at most 7 days. GPU task jobs share resource time and batch compatible stacks; `priority_hint` is advisory. Operator priority normally takes precedence, but continuously eligible jobs waiting five minutes gain protection at the next nonpreemptive dispatch boundary. CPU and remote-only tasks retain priority/oldest-fit order. Where results go is up to you: engines never deliver them anywhere.

For work within this scope that no engine provides, submit a v1 manifest:

1. Call `queue_status`; inspect pools (limits and slots in use), machine availability, current resource reservations and blockers.
2. Prepare a v1 manifest. Explain the purpose. Name the `pool` (for example `worker-gpu` for GPU work, `worker-cpu` for CPU work), and use an absolute executable, a cwd on that pool's machine, explicit profile, finite runtime, output-silence limit and artifact paths.
3. Use `maintenance` for changes to shared compute environments that must exclude queued work. Use `video`, `audio` or `gpu` for any GPU consumer (a GPU pool). `background` is CPU-only; `compile` consumes two CPU slots (a CPU pool).
4. Make the program log startup, meaningful progress/liveness, errors and final outputs. Flush stdout. Emit `{"mq":"progress","message":"..."}` JSONL for dashboard updates. Unmodified verbose installers are fine; wrap silent tools with truthful health output. Silent exit-zero jobs fail.
5. Submit with a stable idempotency key identifying the intended operation. Keep the returned job ID. Installation followed by execution should be separate jobs connected with `depends_on`.
6. Poll `get_job` at a reasonable interval (e.g. 5–15 seconds). Report actual state, progress and artifacts to the user. Never call submission success execution success. A 503 while polling means the job's host did not answer just then (its job carries on there): poll again, never mark the job failed for it.
7. Cancel via `control_job`; wait for confirmed termination. Pause affects dispatch only. Arbitrary process suspension and automatic checkpoint/resume are not supported.
8. If the job is lost/uncertain, inspect the process or ComfyUI history before any retry. Do not clear reservations. Ask the operator to reconcile only after stopped state is verified.

Machine Queue runs trusted code as the worker's account, without automatic elevation. Never put secrets in command arguments, workflows or logs. Install into explicit project environments and pin versions; prefer reviewed lockfiles over global package changes. Do not detach a service or spawn work intended to outlive the parent job.

The manager does not need to understand your application's internals. You own validation, meaningful log content, output correctness and cleanup. Jobs may produce ordinary text; the protocol requires timely useful output, not a particular application framework.

Read [PROTOCOL.md](PROTOCOL.md) for field definitions. `examples/demo.json` and `examples/progress_job.py` are executable references. Do not replay old ComfyUI history, parked workflows, or disabled scheduled tasks without a new user request.

MCP tools: one tool per registered task type (`payload`, `pool?`, `deliver_to?`, `input_files?`, `wait_seconds?`), `list_tasks()`, `queue_status()`, `submit_job(spec)` (`spec.pool` picks the pool; v1 jobs without one run on this machine), `get_job(job_id, wait_seconds?, deliver_to?)`, `ack_job(job_id)`, `upload_blob(path? | base64?, pool?)`, `control_job(job_id, action, priority?)`, `pause_queue(paused, pool? | host?)`, `restart_service(service, host)`. Connection config: `examples/mcp-http.json` (HTTP) or `examples/mcp-gateway.json` (stdio). A host's own bridge without the gateway (`machine-queue mcp` on that host, or `examples/mcp-ssh.json` for WORKER-GPU) still works for that host alone.


Task tools beyond images and songs: `image_caption` (a question about an image, or text alone), `text_generate` (the local writing model), `comfy_workflow` (any ComfyUI API graph; inputs `input1`..`input8` named `{{input:input1}}` in it), `file_checksum`. **Freeing disk space:** `file_archive` / `file_restore` (WORKER-GPU only, `/var/lib/machine-queue/archive`) through `sdk/mq_archive.py`: `python3 sdk/mq_archive.py put <folder or file>` sends finished work to WORKER-GPU, deletes the local copies only after every file is checked there, and leaves `ARCHIVED.json` (names, sizes, SHA-256); `get <folder or file>` brings it back, checked; `list` shows what is archived.

Scripts on a machine call tasks with `scripts/mq` (`mq call TOOL --file NAME=PATH --field KEY=VALUE --out DIR`, `mq status`, `mq job ID --wait`, `mq cancel ID`) or Python's `mq_client` (`connect().call(...)`). Never call ComfyUI or another GPU backend directly, and never start, stop or kill ComfyUI: each machine's ComfyUI manager owns it ([ENGINES.md](ENGINES.md)).

## Renders run under a sealed contract

A project render of a gated task (`image.generate@1`, `image.edit@1`, `audio.song@1`, `comfy.workflow@1`) is never a direct tool call with hand-written settings. It is a **render-run contract**: a sealed JSON bundle that pins the exact queue spec, every weight file by SHA-256, the runtime versions and the seed, submitted through the project's reviewed adapter and the skill's `run.py`, and verified on the worker before anything renders (a mismatch is refused, and the job record carries the verified `contract`). Read `queue://skill/render-run` first, then the task's note (`queue://skill/image.generate@1`, `queue://skill/audio.song@1`, `queue://skill/comfy.workflow@1`) for the ext shape and what the gate checks. The skill files live in this checkout at `skills/render-run` (Claude Code also sees them as `~/.claude/skills/render-run`); the project's `recipes/RECORD.md` is the only authorization record. A call without a contract is accepted but unverified; use it only for bootstrap or exploration the project allows, never as a project result.

## Scheduling a job for later (`not_before`)

Any task tool, `submit_job` manifest (v1 or v2) or `mq call --not-before` takes `not_before`: an ISO-8601 time **with** a UTC offset or `Z`. The job is accepted now and does not start before then; until then it holds no slots and blocks nothing, and its `waiting` says `scheduled for 14:45 EST (2000-01-01T14:45:00-05:00)`. A time with no offset is refused; a past time starts as usual. Cancel, hold, resume and priority work as usual (a held job still needs resume). For example:

```json
{"tool": "comfy_workflow", "arguments": {"pool": "worker-gpu", "not_before": "2000-01-01T14:45:00-05:00",
  "idempotency_key": "nightly-upscale-1", "payload": {"graph": {"...": "ComfyUI API graph"}}}}
```

```json
{"version": 1, "name": "Overnight encode", "purpose": "Encode the day's renders once the GPU is free tonight",
 "pool": "worker-gpu", "profile": "video", "argv": ["/usr/local/bin/ffmpeg.exe", "-i", "in.mov", "out.mp4"],
 "cwd": "/srv/example", "timeout_seconds": 3600, "not_before": "2000-01-01T23:00:00-05:00",
 "idempotency_key": "overnight-encode-1"}
```

## Long jobs that survive a restart (`restart: "resume"`)

A long command (such as a multi-stage batch render) that can pick up from its own saved state should say so with `"restart": "resume"` in its v1 manifest. If the machine shuts down or restarts mid-run (for example during overnight OS maintenance), the job goes back in the queue by itself and runs again when the machine is back, instead of sitting `uncertain` and holding the GPU until someone reconciles it. The command must:

- save its state regularly and reload it when started again with the same argv;
- check the file named by `MQ_STOP_FILE` between steps; when it exists, save and exit with code 75 (it gets about 20 seconds, and on Windows only a few seconds before the machine goes down);
- read `MQ_RESTARTS` (0 on the first run) if it wants to log that it resumed.

Only declare it when a rerun is really safe: the queue runs the same argv again with no person checking first. After 3 automatic restarts the job fails instead. Jobs without it behave as before.

## Waiting for shared GPU resources

Compatible jobs can reuse a warm stack for up to three starts or 120 GPU slot-seconds. The coordinator then favors families with less recent GPU usage; a long song counts for its actual reserved GPU time, not as equal to a short image job. Five-minute eligible-wait protection prevents a continuous stream of another type from retaining every turn, but cannot interrupt a running job or clear an uncertain reservation.

For queued work, inspect its `waiting` reason and machine/engine status before retrying. A managed idle backend can be asked to stop when another stack wins the next turn. Failed or unverified release keeps the job waiting; it is not permission to kill an arbitrary GPU process, cancel unrelated ComfyUI work, or reconcile a reservation without verifying stopped state. Do not submit duplicates to work around a pending handoff. Only the queue's own GPU use (registered engines' contexts and ComfyUI work) holds a job back; other programs on the machine never do.

### Optional private Modal engine

`engines/modal_engine.py` serves the existing `comfy.workflow@1` contract through a
private Modal deployment. It must be enrolled in a **paid**, explicit-only pool:
`machine-queue add-pool modal-render --concurrent 1 --budget 800`. The budget is
US cents per UTC month. Both the pool's budget and the controller's ledger count
Modal's **actual** spend this month from its billing API (`engines/modal_backend/billing.py`,
refreshed every 10 minutes); no per-job holds. Modal's own usage and spend limits stop work
beyond them. Deploy via `engines/modal_backend/release.py` and stage weights via
`engines/modal_backend/stage_public.py` or `engines/modal_backend/admin.py`. No Modal backend is selected by default.

Report costs only from provider billing (`python -m engines.modal_backend.billing`),
never from your own estimates.

## Shared cloud pool

`modal-render` is one paid pool owned by Worker-MAC, reachable through either
machine's gateway. Name it explicitly. When the operator says run it in the cloud, that
is the approval: no estimates or caps of your own. Pick the card per job with
`params.gpu` (any Modal CUDA GPU: T4, L4, A10G, L40S, A100-40GB, A100-80GB,
RTX-PRO-6000, H100, H200, B200, B300; default L40S). Never
register a duplicate pool or bypass it with direct GPU calls. Choose a registered
pipeline using `ext.mq-modal-comfy` version 1, `params.pipeline`; discover supported
names in the engine's `cloud_pipelines` capability. `params.vram_cap_gib` (4 to 192,
below the card's memory) makes a job act as if the card had that much memory: ComfyUI plans
its offloading for that size and torch cannot allocate past it, so a job that needs more fails
rather than quietly using the rest. Use it to find the smallest card a workflow fits on; a
real card of that size also keeps about 0.5 GiB for its CUDA context, so leave that margin.
The result's `memory` reports `torch_allocated_bytes` and `torch_reserved_bytes` (torch's own
peaks for that job; `peak_device_used_mib` from nvidia-smi includes the allocator's cache) and
`vram_cap_gib`. A job with a different cap than the warm worker's restarts ComfyUI (a cold
start). The cloud controller owns CPU
model preparation, immutable model verification, warm-worker reuse and one-hour
post-import cleanup. New runtime dependencies require a reviewed pipeline release.
Local backends remain the defaults.

## Blender frames on RunPod (`blender.render@1`)

`runpod-render` is a second paid pool on Worker-MAC: rented RunPod pods, one per job slot, kept warm for
three minutes between chunks and then deleted. Name it explicitly; the operator's "run it in the cloud" is
the approval. Send the scene as input `scene`, the render script as `script` and up to eight assets
(`asset1`…), with `names` giving their file names (they sit beside `scene.blend`, so `//` paths work).
Split a clip into jobs of a few dozen frames: chunks share warm pods, uploads are sent once per pod, and a
failed chunk is resubmitted alone. Pick the card with `ext.mq-runpod.params.gpu` (a RunPod GPU type id,
default `NVIDIA GeForce RTX 5090`) and `cloud` (`COMMUNITY`, the default and cheapest, or `SECURE`). The pool's
budget counts RunPod's actual spend this month from its billing API (`engines/runpod_backend/billing.py`).

## Standalone programs (`program.run@1`)

Run a model repo or other standalone program with the `program_run` tool, not a raw v1 manifest:
name the `release` (programs/<name>/ in machine-queue), its `entry`, `args`, and `runs` (several inputs
in one job so models load once), and give files as `input1`… with `input_names`. Use
`modal-render` (the operator's "run it in the cloud" is the approval; pick a card with
`ext.mq-program.params.gpu`); WORKER-GPU runs program jobs only when the operator says the machine is free
(overnight). Read each run's report artifact. To add a program, follow the release flow in
[PROGRAMS.md](PROGRAMS.md): folder, hashed locks, review record, build, smoke, measurement. Never
send code in a job; a script change is a new reviewed release.

The dashboard's **Shared cloud pools** section discovers machine-independent pools
through the gateway on both hosts. `modal-render` is owned by Worker-MAC; Worker-GPU
shows its live status and a link to the owner's controls. Displayed budget usage is
Modal's metered spend this month from its billing API.
