# Job submission protocol (v1 commands and ComfyUI graphs, v2 task jobs)

Public browser endpoint: `https://machine-queue.worker-gpu-host.internal`. People reach it with a person certificate and the role `data/people.json` gives them (the people listener); programs use bearer tokens and roles. Noninteractive clients use the existing authenticated MCP-over-SSH bridge or a loopback SSH tunnel; a queue bearer token alone does not pass the public Reverse Proxy gate.

`POST /api/jobs`, authenticated with `Authorization: Bearer <device-or-agent-token>`. The MCP `submit_job` tool accepts the same object as its `spec` argument. A response contains a durable UUID immediately; clients poll job state without holding the tool call open.

```json
{
  "version": 1,
  "name": "Encode video",
  "purpose": "Encode the source video using sustained CPU compute with shared-resource scheduling",
  "pool": "worker-cpu",
  "kind": "command",
  "profile": "background",
  "argv": ["/usr/local/bin/ffmpeg.exe", "-i", "input.mov", "-c:v", "libx264", "-threads", "4", "output.mp4"],
  "cwd": "/srv/example",
  "timeout_seconds": 1800,
  "output_timeout_seconds": 300,
  "expected_outputs": ["/srv/example/output.mp4"],
  "priority": 0,
  "idempotency_key": "example-encode-source-abc123",
  "depends_on": [],
  "held": false
}
```

Submission scope: resource-constrained compute tasks such as GPU inference, content generation, rendering, encoding, and sustained CPU-heavy computation needing shared-resource scheduling. Builds, downloads, app testing, test harnesses, dependency installation and background servers stay outside the queue. If a test needs a real GPU operation, queue only that operation, not the harness. Long duration or incidental CPU usage does not qualify. Maintenance reservations are only for shared compute infrastructure changes that must exclude queued work. Raw command support does not make this a general job runner. See [agent guidance](AGENT_GUIDE.md). This is agent routing guidance, not a new server-side admission check.

## Fields

`name` and `purpose` are required; purpose is at least 10 characters. `version` is 1. `pool` names the resource pool the job reserves from (`worker-gpu`, `worker-cpu`; `queue_status` lists them); paths and installed programs are resolved on that pool's machine. With no `pool`, the job goes to the queue's only machine pool with the slots its profile takes, and is refused (400) if there are several. Prefer absolute executable paths. `argv` is an array, passed without a shell. For a PowerShell script explicitly use `pwsh -NoProfile -File ...`; for a `.cmd` file use `cmd.exe /d /c ...`. Do not embed credentials in argv or logs.

`profile` is one of `gpu` (default), `video`, `audio`, `compile`, `background`, `maintenance`. `gpu`, `video` and `audio` take the pool's one GPU slot; `compile` takes two CPU slots and `background` one; the pool must have that slot type. `maintenance` takes every slot of every pool on the pool's machine: use it for shared compute infrastructure changes that must exclude queued work, not routine project setup. Slots are cooperative declarations.

### Pools

Each host runs its own queue, holding that host's pools (design: [POOLS-AND-GATEWAY.md](POOLS-AND-GATEWAY.md)). A pool has a unique name and typed limits: `gpu` and `cpu` slots belong to a machine (its worker probes and runs v1 jobs); `concurrent` caps jobs at once and suits a pool with no machine, such as a cloud account, where every job takes one. `budget` is US cents per calendar month (UTC) and makes a pool *paid*: its jobs must name it; `cost_estimate_cents` and `cost_cap_cents` are optional (a given cap must not exceed the budget). When the pool's controller writes the provider's actual spend for the month to `data/billing/<pool>.json` (`{"spent_cents", "month"}`; modal-render does, from Modal's billing API), that figure is the budget's use and nothing is held per job: a job starts while it is under the budget. Without that file an active job holds its cap, and a job that ran counts its reported `result.cost_cents`, or its cap when it reports none. A job that does not fit waits. Engines in a paid pool claim only jobs that name that pool, and the gateway never picks a paid pool by default. `machine-queue init --host NAME [--gpu 1] [--cpu 4]` creates the machine `NAME` with pools `NAME-gpu` and `NAME-cpu`; `machine-queue add-pool NAME [--machine M] [--gpu N] [--cpu N] [--concurrent N]` adds another. A pool can be paused on its own.

`timeout_seconds` defaults to 86,400 and is bounded 1–604,800 seconds. `output_timeout_seconds` defaults to 300 and is bounded 5–3,600 seconds. The runtime starts at actual execution. A quiet command must be wrapped to emit truthful liveness/progress at an appropriate interval; do not claim that work progressed merely because time elapsed.

`expected_outputs` documents artifact paths for agents and humans. Jobs should explicitly emit artifact events and verify their own outputs before exiting. A nonempty expected-output list is checked for existence after a successful command. Paths are relative to cwd unless absolute. Artifact content correctness is the job's responsibility.

`idempotency_key` is global to the queue. Retrying the same key and exactly the same manifest returns the original job. A different manifest with the same key returns HTTP 409. Use a new key for intentional reruns. Never automatically retry a lost/uncertain job.

`depends_on` contains existing job IDs; all must succeed. Failed dependencies leave the dependent job waiting, visible in its manifest. `held: true` creates work for review. Priority is -1000…1000; higher normally starts first. GPU age protection can override priority (below). Running work is never preempted.

`not_before` (optional, v1 and v2, and every task tool) schedules dispatch: the job is accepted now but does not start before that time. It is an ISO-8601 timestamp **with** a UTC offset or `Z`, such as `"2000-01-01T14:45:00-05:00"` or `"2000-01-01T19:45:00Z"`; a time without an offset is refused (400), since the queue's machines need not share the caller's zone. A time in the past, or now, dispatches as usual. Until the time the job stays `queued` (or `held`, which still needs `resume`; after resume it still waits for its time) and takes no part in dispatch: it reserves no GPU, CPU, concurrency or budget, blocks no other job, gains no fairness wait credit and is never a fair-scheduling selection. Its `waiting` reads `scheduled for 14:45 EST (2000-01-01T14:45:00-05:00)` (the hour in the queue host's local zone, with the weekday and date when it is not today; the caller's original string in parentheses); a held one reads `held until resumed; then scheduled for ...`. Once the time arrives it is an ordinary queued job: it keeps its creation order (like a resumed held job), and GPU age protection counts from the time it became due, not from submission. Cancel, hold, resume and priority work as for any queued job. The job record carries `spec.not_before` (the original string) and a top-level `not_before`, UTC epoch seconds like `created` and `started` (`null` when none was given). Dispatch has no extra timer: workers claim every 2 seconds and engine long-polls re-check at least every 5, so a due job is considered within about 5 seconds of its time. `idempotency_key` compares the manifest as sent, so the same call with a different `not_before` is a 409.

`restart` (optional, v1 command jobs only): `"never"` (default) or `"resume"`. `"resume"` declares that the command picks up from its own saved state when it is started again with the same argv (a long-running batch job that reloads its last checkpoint, for example), so the queue may stop it and start it again. The job gets two environment variables: `MQ_STOP_FILE`, a path that appears when the machine is shutting down (the job should save, then exit with code 75), and `MQ_RESTARTS`, how many times it has been interrupted and started again (0 on the first run). The worker learns of a shutdown from SIGTERM, or on Windows from the end-session messages (`WM_QUERYENDSESSION`/`WM_ENDSESSION`) sent before a shutdown or restart, Windows Update's included. It then creates the stop file and gives the job `shutdown_grace_seconds` (worker config, default 20) before stopping it. Windows itself ends the session a few seconds after the end-session message, whatever the job is doing. When the worker starts again and finds a resume job that was running, and the machine has booted since that job was claimed, the process cannot have survived. The worker reports it `interrupted` instead of `uncertain`, so no person has to reconcile it. An `interrupted` completion puts the job back to `queued` with the same id (a new lease; the old one is fenced off). It keeps its priority and creation order. `result` then reads `{"interrupted": reason, "restarts": n}` and an `interrupted` event is logged. After 3 automatic restarts the next interruption fails the job instead. Exit code 75 from a resume job is reported `interrupted` even without a shutdown; from any other job it is an ordinary failure. A clean exit 0 during the grace period is a success. Each run gets its own `timeout_seconds`. A job without `restart: "resume"` behaves as before: a worker restart leaves it `uncertain` for a person to verify and reconcile. v2 engines keep their own restart handling (below).

## The gateway

Design: [POOLS-AND-GATEWAY.md](POOLS-AND-GATEWAY.md). Every machine runs one: `machine-queue gateway` (the aggregator) serves the queue API above on `127.0.0.1` (`port` in `data/gateway.json`, default 8790) for every host it knows, with its own bearer token (`token_file`). `data/gateway.json`: `host` (this host), `hosts` (this host's own queue as `{"server", "token_file"}`; a fixed peer may be listed too, as `{"url"}`, with an optional `"direct": {"address", "when_local"}` for a cable between two machines: while this machine holds `when_local` the gateway connects to `address`, still naming the site in `url` for the certificate check; otherwise it uses `url` over the LAN), `discovery: true` (find the other machines on the LAN and reach each through its machine site `https://mq.<id>.internal` with this machine's certificate; found hosts are kept in `data/known-hosts.json`) and `defaults` (tool name to pool). A supervisor with `"gateway": true` in `config.json` runs it. A host that does not answer is left out of `pools`, `registry` and `targets` (and named in `unreachable`) for 30 s; the rest keep working. Its pools are still known (from its last answer, kept in `data/known-pools.json`): a request for one of them, or for a job ID prefixed with one, gets 503 (try again), never 404 `unknown pool`. A host that connects but does not answer within 60 s counts as not answering for that request. `data/gateway.log` notes, timestamped, when each host stops answering and when it answers again (with how long it was gone); every coordinator and gateway log line carries a timestamp.

The same port serves MCP over streamable HTTP at `/mcp`, with the same bearer token: the tools below, one per task type, as the stdio bridge (`machine-queue mcp --gateway`) lists them. It sends `tools/list_changed` when an engine registers or leaves.

| Endpoint | Use |
| --- | --- |
| `GET /api/pools` | Every host's pools, each with `host` and `paid`; `unreachable` names hosts that did not answer |
| `GET /api/registry`, `GET /api/state` | Merged task types (engines carry `pool` and `host`); a compact every-host status: every active job, `waiting` (queued and held counts per host, newest five listed) and recent finished jobs |
| `GET /api/route?task=&pool=&requires=` | The pool a task job would run in |
| `GET /api/tools`, `GET /api/tools/{name}/targets`, `POST /api/tools/{name}` | As on each queue, over every host (targets name their `host`, this host's first). A call routes like `POST /api/jobs` and uploads `input_files` (absolute local paths) to the pool it runs in |
| `POST /api/tools/{name}/targets?choice=1` | A call's arguments (`payload`, `ext`, `input_files`, `requires`, ...) checked against every pool's offers: each target's `fits` and `reasons`; `choice` as below |
| `POST /api/tools/{name}/route` | The arguments of a call: `{pool, host}` it would run in, or 400 with the reasons no pool takes it |
| `POST /api/call` | The canonical call every face makes: `{tool, revision?, args, ext?, files?, pool?, requires?, queue?, follow?}`. `tool` is a task (`image.generate@1`) or tool name; `args` the payload; `files` names absolute local paths to upload; `queue` the queue fields (`name`, `purpose`, `idempotency_key`, ...); `follow` `{wait_seconds, deliver_to}` |
| `POST /api/jobs` | Task jobs go to `spec.pool`; else, when every pool that takes the call gives the same output (one output class), the fastest; else this host's pool, else `defaults`, else the only unpaid pool, counting only pools with an engine whose offer takes the call and has everything `requires` names (a named pool without one is refused with its reasons; a named pool whose host did not answer, 503); paid pools are refused here. v1 jobs go to `spec.pool`'s host, else this host |
| `GET /api/jobs/{pool}:{id}`, `POST .../ack`, `POST .../control` | Forwarded to the pool's host; artifact `http` locations point at the gateway. A job with no pool (submitted before pools) has the ID `{host}:{id}` |
| `POST /api/jobs/{pool}:{id}/deliver` | `{"folder": "/abs/path"}`: copies the succeeded job's outputs there, verifying each SHA-256 |
| `POST /api/blobs?pool=`, `GET /api/blobs/{ref}?pool=` | Blobs on a pool's host (default this host); `pool` may also name a host |
| `POST /api/pause` | `{"paused", "pool"}` or `{"paused", "host"}` |
| `POST /api/services/restart`, `GET /api/services?host=` | `{"service", "host"}`: forwarded to that host's queue (below) |

## Output contract

Write useful stdout/stderr and flush it. Python jobs inherit `PYTHONUNBUFFERED=1`. The manager captures both streams in one log. It kills a command after the output-silence limit or overall timeout, and rejects exit-zero jobs with empty output. A log larger than 64 MiB fails the job; put bulky artifacts in files.

Plain text is valid. For dashboard progress, emit JSON Lines:

```json
{"mq":"progress","message":"Installing dependency 3 of 8","current":3,"total":8}
{"mq":"progress","message":"Renderer still working; elapsed 120 s","elapsed_seconds":120}
{"mq":"artifact","path":"D:/ai/generated/clip.mp4","label":"Final video"}
```

The most recent `mq=progress` object is exposed as `job.progress`; ordinary logs stay intact. These messages are data, never executed or rendered as HTML. Structured progress is optional; useful timely output is mandatory. Exit 0 means success after output/artifact checks; nonzero means failure. Log the final outcome and artifact locations before exiting.

Persistent services and development servers belong under the project's `services.sh`, outside the queue. For qualifying finite CPU work, `background` describes a CPU reservation, not permission to queue arbitrary background processes. Child processes must remain attached; intentionally daemonizing/escaping a process group breaks lifecycle guarantees on POSIX. On Windows a Job Object kills descendants even when the job's main command exits.

## ComfyUI adapter

Use `kind: comfy`, `profile: video/audio/gpu`, and `workflow: {...}` containing an **API-format graph**, not a UI canvas JSON. With `comfy_manager` (`{url, token_file, install}`) in the worker config, the worker leases ComfyUI from the machine's ComfyUI manager for the job's profile first (the manager starts it; it never belongs to the worker), and gives the lease back after; otherwise it uses its configured `comfy_url`. Agents cannot redirect this adapter to arbitrary URLs. New callers should prefer the `comfy.workflow@1` task, which returns the graph's output files. It submits one prompt while holding the GPU and waits for history. The queue UUID is sent as `prompt_id` and recorded in results. It emits liveness logs and requests model unloading after completion when ComfyUI's queue is empty.

Cancellation deletes only its pending prompt and sends a targeted interrupt. The configured ComfyUI must support `prompt_id` in `/interrupt`; WORKER-GPU's source was checked. On unreachable/ambiguous submission or cancellation, the job becomes uncertain and retains its reservation. No blind POST retry.

## State and controls

`queued → running → succeeded|failed|cancelled`; `held ↔ queued`; a `restart: "resume"` job goes `running → queued` when a shutdown interrupts it (see Fields). Active work may become `cancelling`, `lost`, or `uncertain`, all of which retain resource reservations. A machine heartbeat older than 20 seconds prevents dispatch; after 30 seconds active running jobs become lost. A late authenticated completion can resolve a lost job.

| Endpoint | Use |
| --- | --- |
| `GET /api/state` | Pools (`limits`, `used`, `paused`), machines, engines, newest 500 job summaries (without logs/workflows/results), recent 80 audit events, profiles |
| `GET /api/jobs/{id}` | Full manifest, latest progress, bounded log, result |
| `POST /api/jobs/{id}/control` | `{ "action": "hold/resume/cancel/priority", "priority": 10 }` |
| `POST /api/pause` | `{ "paused": true }` globally, or with `"pool"` or `"machine"` for one pool or machine |
| `POST /api/jobs/{id}/reconcile` | Admin-only `{ "note": "How stopped state was verified" }` |
| `POST /api/services/restart` | Operator `{ "service": "svc:machine-queue" }`, 202: this machine's code sync service restarts it in the machine's own session once nothing it would cut off runs; an unknown name is a 400 listing the valid ones |
| `GET /api/services` | `{services, pending, requested}`: what the sync service can restart here and what it has still to do |

Worker endpoints live under `/api/worker/`. Credentials are restricted to one enrolled machine. Claiming reserves resources atomically with a fenced lease. Completion requires that lease; reconciliation invalidates it. Offline workers never free resources merely because time elapsed.


## Version 2: task jobs and engines

Design and rationale: [ENGINES.md](ENGINES.md). Engine SDK: [`sdk/`](../sdk/README.md).

A v2 manifest asks for a registered **task type**; any online engine that registered it may run it. The same `POST /api/jobs` endpoint and MCP `submit_job` accept it; each registered task type is also its own MCP tool.

```json
{
  "version": 2,
  "kind": "task",
  "task": "image.generate@1",
  "name": "Lighthouse at dusk",
  "purpose": "Generate a key-art candidate",
  "payload": {"prompt": "a lighthouse at dusk"},
  "inputs": {"control": "sha256:<64 hex>"},
  "retention": {"mode": "until_ack", "max_seconds": 604800},
  "priority_hint": 0,
  "pool": null,
  "engine": null,
  "client_ref": null,
  "requires": {"models": ["example-diffusion"], "adapters": ["detail.safetensors"]},
  "timeout_seconds": 1800,
  "output_timeout_seconds": 300,
  "idempotency_key": "lighthouse-key-art-1",
  "depends_on": [],
  "held": false,
  "not_before": null
}
```

- `task` is `<domain>.<verb>@<major>`. `payload` is validated at submission (HTTP 400 lists the errors): against the task's contract and the offers of the engines that could run it (below), or, for an engine registered without an offer, its own input schema. A task type nobody has registered yet is accepted and waits; it is validated when an engine claims it, and fails then if it does not match.
- `ext` carries what only one implementation understands, keyed by implementation: `{"example-app": {"v": 1, "params": {...}, "optional": false}}`. Engines that do not take a key the call sends are skipped, unless it is marked `optional`. `revision` asks for a contract revision at least that new.
- `inputs` are blob references uploaded beforehand (`POST /api/blobs`). Unknown references are rejected.
- `retention`: `{"mode": "duration", "seconds": N}` or `{"mode": "until_ack", "max_seconds": N}`; capped at `retention_max_seconds` (7 days). Default: `duration` for the cap.
- `priority_hint` is advisory; operator reordering (`control` `priority`) sets dispatch priority. GPU task jobs use the fairness and batching rules below; other task jobs retain priority/oldest-fit ordering.
- `requires` maps capability keys to values the running engine must all offer; engines publish `capabilities` (same shape: key to list of strings) when they register and when they change. An engine claims a job only if, for every key, its list contains every required value. Jobs without `requires` go to any engine serving the task type; a job no engine can satisfy waits.
- `cost_estimate_cents`/`cost_cap_cents` are optional, given both or neither (see Pools); engines report what a job cost as `result.cost_cents` only from provider billing, never their own estimate.
- `not_before` delays dispatch until a time (ISO-8601 with an offset); semantics as for v1 under Fields.
- `pool`/`engine` optionally pin the job. There is no `profile`: the engine's registration declares each task type's resources, taken from the engine's pool.
- Callers own provenance. The job has no destination; `client_ref` is echoed back and otherwise ignored.

### Contracts, offers and where a call runs

A **contract** (`contracts/<task>.json`: `image.generate@1`, `image.edit@1`, `image.upscale@1`, `image.caption@1`, `comfy.workflow@1`, `text.generate@1`, `audio.song@1`, `file.checksum@1`, `program.run@1`, `blender.render@1`) is the implementation-agnostic tool: an open JSON Schema for the payload with generic field names (`prompt`, `negative_prompt`, `seed`, `num_inference_steps`, `guidance_scale`, `width`/`height` or `aspect_ratio` `"W:H"`, `output_format` as a MIME type, ...), named input and output slots with MIME types, and a revision. Later revisions only add optional fields (marked `"x-revision": N`) or widen limits.

An engine says what it does of a contract with an **offer** in its registration, instead of an input schema:

```json
{"implementation": "example-app", "revision": 1,
 "narrow": {"properties": {"num_images": {"maximum": 1}, "model": {"enum": ["example-diffusion"]}}},
 "ext": {"example-app": 1}, "inputs": ["image", "control", "reference"],
 "facts": {"device": "cuda", "accelerator": "NVIDIA GeForce RTX 4070", "vram_gib": 12, "os": "windows", "arch": "x86_64", "provider": "local"},
 "output_class": null}
```

A call fits an offer when its payload matches the contract and the offer's `narrow` schema, uses no field newer than the offer's revision, sends only `ext` keys the offer takes (up to its version) or marks them optional, and fills only input slots the offer takes. Facts count as one-value capabilities for `requires` (`{"device": ["cuda"]}`). Several engines may register the same task with different offers; nothing is refused for differing.

**Output class**: offers in the same class give the same output for the same call. Default: `implementation/device` (`example-app/cuda`, `example-app/mps`, `mq-checksum/cpu`); an offer may declare one (only after a measured match); an engine without an offer is a class of its own. **Estimate**: from the engine's last 30 succeeded runs of the task, newest weighted most (each older run counts 0.85 as much): `{typical, low, high, runs}` in seconds (median, 10th and 90th percentiles).

`targets` reports per pool: `fits`, `reasons` (why not, readable: `payload (here).num_images: 2 is greater than the maximum of 1`), `missing`, `output_class`, `estimate` and `offers` (each with `facts`). With `choice=1` it adds `choice: {show, classes, pick, why}`: `show` when the fitting, online, unpaid pools span more than one output class (outputs differ, so comparing makes sense) or their typical run times differ by more than 1.5 times and by a second or more; `pick` is the fastest pool. Apps show "Render on" and "Compare" only when `show` is true.

`program.run@1` ([PROGRAMS.md](PROGRAMS.md)) runs a reviewed program release: payload `release`, optional `identity` (pins the release's SHA-256), `entry`, `args`, `inputs` (entry input name → slot), `runs` (several runs in one process), `input_names` (file names for slots) and `smoke`. Slots are `input1`…`input16`. Offers narrow `release` to the releases reviewed and built for that pool; a release not yet measured on a kind of pool takes only `smoke: true` calls. Each run's outputs carry `run`, `filename` and `sha256` in their metadata; a run whose report says `ok: false` fails the job and its other runs' outputs are still attached. On `modal-render` the job's `timeout_seconds` bounds the sandbox; `ext: {"mq-program": {"v": 1, "params": {"gpu": "RTX-PRO-6000"}}}` picks the card (any Modal CUDA GPU; default the release's `cloud_gpu`, else L40S). `comfy.workflow@1` on `modal-render` takes the same `gpu` in its `mq-modal-comfy` params, and `vram_cap_gib` (4–192 GiB, below the card's memory): ComfyUI starts with `--reserve-vram` so it plans for that size and torch's per-process memory fraction stops allocation past it. Its result's `memory` gives `torch_allocated_bytes`/`torch_reserved_bytes` (torch's peaks for the job, read inside ComfyUI) or `torch_memory_error`, and `vram_cap_gib`.

`blender.render@1` (`engines/runpod_engine.py`) renders a chunk of frames of a Blender scene with a render script the caller sends: payload `frames` (1–500 frame numbers), `args` (passed to the script in its job JSON beside `out_dir`, `frames`, `device` and `assets_dir`) and `names` (file names for `script` and `asset1`…`asset8`); inputs `scene` and `script` are required. Every file the script writes to `out_dir` comes back hash-checked as `frames` tar bundles (`MANIFEST.json` first), plus a `report` (pod, card, data centre, the pod's hourly rate as RunPod reported it, render and job seconds, mean seconds per frame from `RENDER_SECONDS` lines). It runs on the paid `runpod-render` pool; `ext: {"mq-runpod": {"v": 1, "params": {"gpu": "NVIDIA GeForce RTX 4090", "cloud": "SECURE"}}}` picks the RunPod GPU type id and cloud (default RTX 5090, community). No card is substituted when the named one is out of stock: the job fails and says so.

### Results, delivery and retention

A succeeded task job's `result` holds `artifacts` and a `recipe` (resolved payload, models, engine, timings). comfy-engine recipes also carry `runtime` (ComfyUI's reported versions and device) and, for calls that pinned an execution contract in `ext.mq-comfy.params.contract`, a `contract` block with the verified digest and the observed weight hashes (docs/ENGINES.md, "Execution contracts"). On `GET /api/jobs/{id}` each artifact gains `available`, `bytes`, `locations` (`http`, and `ssh` when `ssh_target` is configured) and, at or below `inline_max_bytes` (256 KiB), `inline_base64`. Large files are fetched from a location: `scp` the `ssh` path with existing SSH access, or `GET /api/blobs/{ref}` with a queue credential. Verify the SHA-256, then `POST /api/jobs/{id}/ack`; a download is not an acknowledgement.

Outputs are deleted after their retention expires or after acknowledgement. When the blob store exceeds its budget (the smaller of `budget_free_percent` of free space plus the store's size, and `budget_max_bytes`), the oldest unexpired outputs are pruned first. Inputs of unfinished jobs are never pruned. A pruned job reports `pruned: true`, its artifacts `available: false`, and an audit event records it.

### Engines

Enrollment is local-console-only: `machine-queue enroll-engine NAME [--pool worker-gpu]` writes `data/NAME.engine.json`. Engine credentials reach only `/api/engine/*` and `/api/blobs`.

| Endpoint | Use |
| --- | --- |
| `POST /api/engine/register` | `{version, tasks: [{task, description, input_schema? \| offer?, output_schema?, resources, stack?}], concurrency, pids, capabilities, keeps_stack?}` on every start. A task with a contract takes an `offer` (above); one without takes its own `input_schema`. `resources` is a v1 profile other than maintenance, whose slots the engine's pool must have, or `remote` (no machine slots; `concurrency` limits it, and a pool's `concurrent` limit if it has one). |
| `POST /api/engine/claim?wait=S` | Long-poll (S up to 30). Returns the coordinator-selected admissible job whose call this engine's offer takes, with `lease`, `inputs` and resolved `stack`, or `null`; a job no engine's offer takes fails with the reasons. Local-resource tasks need a fresh worker probe of the engine's pool's machine; a paused pool admits nothing; GPU contexts whose PIDs the engine registered do not block it, but require an idle release handshake before a conflicting claimant can proceed; GPU contexts no registered engine owns never block. |
| `POST /api/engine/heartbeat` | `{pids, released?: {token, ok, detail?}}`; returns `{jobs: {job_id: state}, release: request-or-null}` for the engine's active jobs and any pending handoff (below). `cancelling` means stop; a job missing from the map was reconciled away. Without contact for 30 s, running jobs become `lost` and keep their reservation. |
| `POST /api/engine/jobs/{id}/progress` | `{lease, progress: {message, current?, total?, preview?}, log?}` |
| `POST /api/engine/jobs/{id}/finish` | `{lease, state, result: {artifacts, recipe?, error?}, log}`; `state` is succeeded, failed, cancelled or uncertain. Artifact blobs must be uploaded first. |
| `POST /api/blobs` | Raw body; returns `{blob, bytes}`. Content-addressed; limit `blob_max_bytes` (2 GiB). |
| `GET /api/blobs/{ref}` | Download. |
| `GET /api/registry` | Task types, schemas and serving engines. |
| `GET /api/tools` | The tools every caller shares, built from the registry: one per task type (`image_generate`; older majors `image_generate_v1`), each `{name, task, description, inputSchema}`. `inputSchema` takes `payload`, `ext` and `revision` plus the queue fields (`name`, `purpose`, `inputs`, `retention`, `idempotency_key`, `client_ref`, `requires`, `pool`, `held`, `not_before`, `timeout_seconds`, `output_timeout_seconds`, cost fields). The MCP server lists exactly these. |
| `GET /api/tools/{name}/targets?requires=&choice=` | Every pool with an engine for the tool, `{pool, host, paid, online, fits, missing, reasons, output_class, estimate, engines, offers}`: `fits` when an engine there lists everything `requires` (JSON, as in a spec) names; else `missing` is what the closest engine lacks. `POST` with a call's arguments checks the whole call. `choice=1` wraps it as `{targets, choice}` (above). For a "Render on" choice. |
| `POST /api/tools/{name}` | Call a tool: the body is its arguments (unknown ones are refused); submits the task job and returns it. |
| `POST /api/jobs/{id}/ack` | Acknowledge a finished task job's outputs. |

Engines enforce their jobs' time limits, journal claimed jobs before starting them, and after a restart report each interrupted job's verified outcome or `uncertain`; they never resubmit. The SDK implements all of this.

Every GPU workload is a job: apps and scripts never call a GPU backend (ComfyUI, Ollama, or audio backends) directly, and the engine that serves a task owns its backend. ComfyUI-backed engines lease the machine's ComfyUI from its ComfyUI manager ([ENGINES.md](ENGINES.md)) rather than starting it; a ComfyUI engine whose render failed asks the manager (`/suspect`) whether its instance is gone and runs the job once more on the new one. Text outputs (`image.caption@1`, `text.generate@1`) come back as a `text` artifact (`text/plain`) and as `recipe.text`.


### GPU fairness and stack transitions

The coordinator selects the next GPU job across eligible worker and engine claims in one transaction. An engine cannot win merely by polling faster. A task registration may declare `stack` (for example `image`, `video` or `audio`); otherwise its task-name prefix is used. Related operations can share a stack, such as image generation, editing and upscaling. `keeps_stack` is an engine-registration boolean, default false. The SDK sets it when `on_release` is configured: these engines must release retained backend state on a stack switch, even when their PID list is empty. Stateless engines need no forced release after completion. Observed foreign GPU processes still block admission regardless of this flag.

Fairness families are `engine:stack` for task jobs and `worker:profile` for v1 jobs. Stack labels describe compatible backend state; they do not grant process ownership.

Within the normal priority level, a warm family receives a bounded batch: at most three starts or 120 completed GPU slot-seconds before its affinity preference expires. Selection then favors the family with the least recent GPU service, with submission order as a tie-breaker. Service is actual reservation time multiplied by GPU slots, not a count of jobs. Recent service decays with a one-hour half-life. A long-running job can exceed the batch budget; work is never preempted.

A continuously eligible job waiting at least 300 seconds takes precedence at the next free dispatch boundary, including over ordinary priority and warm affinity; the oldest such waiter wins. Held work, unresolved dependencies, unavailable engines and paused pools clear eligible wait when observed; eligible work waiting for an occupied slot retains its age, including a busy report from the reserved managed backend and one stale busy probe after completion. Eligibility age is not a promise of a wall-clock start deadline: active work, retained uncertain reservations and a failed backend handoff can still prevent a start. CPU and remote-only scheduling is unchanged. Settings are `fair_batch_jobs` (3), `fair_batch_seconds` (120), `fair_max_wait_seconds` (300) and `fair_half_life_seconds` (3600).

A queued job exposes its current explanation in `waiting` (including `scheduled for ...` while its `not_before` is still to come); dashboards and callers should show it before execution output exists. The queue stores fairness history and batch state durably. Completion or explicit reconciliation charges elapsed time since claim multiplied by reserved GPU slots once, including time a reservation was retained as lost or uncertain. Lost, uncertain and cancelling jobs keep reservations; neither aging nor a backend release acknowledgement clears them.

When the chosen job needs another stack, the coordinator asks the idle engine holding the warm backend to release it. The heartbeat response includes:

```json
{"jobs": {}, "release": {"for": "next-job-id", "by": "engine:media-worker", "at": 1791327600.0,
                 "token": "opaque-release-token", "next_stack": "audio"}}
```

`by` is `engine:<name>` or `worker:<machine>`. `next_stack` may be null. A subsequent heartbeat acknowledges the exact request:

```json
{"pids": [], "released": {"token": "opaque-release-token", "ok": true, "detail": "Managed backend stopped"}}
```

The token is immutable for that request. An old or mismatched token cannot acknowledge a newer handoff; `at` is informational, not a fence. `ok: false` leaves the handoff pending. A successful acknowledgement must mean verified release, not merely acceptance of an unload request. Admission still checks current resource reservations and machine GPU observations before starting the next job.

### Paid-pool CLI enrollment

`machine-queue add-pool NAME --concurrent 1 --budget 800` exposes the existing
`limits.budget` field without changing scheduling or protocol semantics. `--budget`
is gross US cents per UTC calendar month; omitting it preserves an unpaid pool.
The optional Modal engine uses the existing task, progress, cancel, artifact and
uncertain-result contracts (`engines/modal_engine.py`).

The optional SDK `job.report_cost(cents)` forwards a handler's nonnegative whole-cent
report to the existing `result.cost_cents` field on terminal completion. Uncertain
completion ignores it and retains its cap. The Modal adapter labels its report as
a conservative rate-based upper bound including idle tail/egress, not invoiced cost.

## Opt-in remote batching

An engine may register `remote_batching` with `implementation`, `default_pipeline`,
`max_jobs` (1–3), `max_seconds` (1–120), and `max_wait_seconds` (1–300). It requires
concurrency one and remote-only tasks. The compatibility key is task plus
`ext[implementation].params.pipeline` (or the registered default). Only explicitly
named, eligible pool jobs participate. Operator priority precedes bounded affinity;
eligible jobs older than the waiting threshold precede both. Batch state persists in
coordinator settings and updates transactionally with the claim. Reservations,
dependencies and offers remain authoritative. This does not alter local GPU fairness.

The shared `modal-render` pool is owned by Worker-MAC and reached through both
machines' gateways. Its controller prepares immutable assets before GPU submission.

### Shared pool dashboard discovery

Authenticated `GET /api/shared-pools` returns `{host, pools, engines, unreachable}`
from the local gateway, restricted to pools without a physical machine and their
engines. Viewer access is read-only; worker/engine credentials are refused. Gateway
credentials stay server-side. Discovery failure returns 503 without affecting the
local `/api/state` snapshot or queue controls. The dashboard polls this separately
and identifies the owning host; remote pool management opens that host's dashboard.
