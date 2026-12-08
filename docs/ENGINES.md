# Engines and task jobs (protocol v2)

Status: **Implemented** in the coordinator, the engine SDK (`sdk/`) and the MCP bridge. [PROTOCOL.md](PROTOCOL.md) is the field-level contract; this document explains the design.

## Goal

Any client (an app UI, an agent, a script) can ask for a specific kind of work, such as "generate an image" or "render a song", without knowing how or where it runs. Long-running **engines** register the task types they serve and claim matching jobs. The queue arbitrates machine resources between them exactly as it does for v1 jobs. Agents discover the available task types as MCP tools.

## Roles

| Role | Owns | Does not know |
| --- | --- | --- |
| **Caller** (application UIs, agents, scripts) | Where a request came from, where its results go, its own project structure, how long it needs results kept | Which machine or engine runs the work |
| **Queue** (coordinator) | Task-type registry, schema validation, scheduling, reservations, leases, blob storage and retention, audit | What a payload means, how an engine does the work, an engine's backend credentials |
| **Engine** (`example-app`, `media-worker`, an OpenRouter engine, …) | How to do one kind of work: models, graphs, weights, its backend (ComfyUI, an audio worker, a cloud API) and that backend's authentication, cost and lifecycle | Who asked, or what happens to the result |
| **MCP gateway** | Presenting registered task types to agents as tools | Engine internals |

## Principles

1. **Engines are stateless.** Request and input blobs in, artifacts and recipe out. An engine keeps no project, history or caller state between jobs. Warm models and warm cloud servers are a cache, not state.
2. **Callers own provenance.** A job carries no destination, project or app field. A caller that wants a result inside a UI imports it itself (for example, an application `/api/import` endpoint). An optional opaque `client_ref` string is stored and echoed back for the caller's own correlation; the queue and engines never interpret it.
3. **The queue does not interpret payloads.** It validates them against the registered schema and passes them through.
4. **Whatever can do the work gets it.** Any online engine registered for the task type may claim a job. The queue does not care whether the engine runs on WORKER-GPU's GPU, on another machine, or forwards to a hosted API.
5. **Same safety rules as v1.** Claims reserve resources atomically with a fenced lease. Lost, uncertain and cancelling jobs keep their reservations. No automatic retry of external side effects. Reconciliation stays admin-only.
6. **One protocol.** This extends Machine Queue's protocol to v2. `command` and `comfy` jobs keep working; engines are a second kind of claimant beside workers.

## Task types

Name: `<domain>.<verb>@<major>`, e.g. `image.generate@1`, `image.edit@1`, `image.upscale@1`, `audio.song@1`, `text.complete@1`.

- The task type names the capability. The **engine that implements it publishes its input and output JSON Schemas** when it registers. There is no shared generic schema up front: today each capability has one implementation, so a "generic" schema would only be a copy of it.
- When a second engine implements an existing task type, the common fields move into a shared contract in this repository and engine-specific fields move under `ext.<engine>`. Until then, two engines registering the same task type with different schemas is rejected.
- A breaking schema change is a new major version. An engine may serve several majors at once.

Initial candidates: `image.generate@1`, `image.edit@1`, `image.upscale@1` (`example-app`); `audio.song@1` (`media-worker`).

## Task job manifest

```json
{
  "version": 2,
  "kind": "task",
  "task": "image.generate@1",
  "name": "Lighthouse at dusk",
  "purpose": "Generate a key-art candidate for the harbour story",
  "payload": { "prompt": "a lighthouse at dusk", "width": 1024, "height": 1024, "seed": -1 },
  "inputs": { "control": "sha256:…" },
  "retention": { "mode": "until_ack", "max_seconds": 604800 },
  "priority_hint": 0,
  "pool": null,
  "engine": null,
  "client_ref": "optional opaque caller string",
  "timeout_seconds": 1800,
  "output_timeout_seconds": 300,
  "idempotency_key": "…",
  "depends_on": [],
  "held": false
}
```

- `payload` is validated against the registered input schema at submission; an invalid payload is rejected with the schema errors.
- `inputs` maps names to blob references the caller has already uploaded. Payloads never embed file bytes or caller-side paths.
- `retention` is described under Retention.
- `priority_hint` is a request, not a guarantee. It is recorded and shown; operator reordering from the dashboard sets dispatch priority. GPU jobs use bounded warm batches and resource-time fairness, with eligible-wait protection; see [PROTOCOL.md](PROTOCOL.md#gpu-fairness-and-stack-transitions).
- `pool` and `engine` are optional pins. Unpinned jobs go to any registered, online engine serving the task type.
- `name`, `purpose`, timeouts, idempotency, dependencies and hold behave as in v1.
- A submission for a task type with no registered engine is accepted and waits, visibly blocked, like a job for an offline machine.

## Capabilities and requirements

Several engines may serve one task type with different hardware and weights (WORKER-GPU's CUDA GPU and the Mac's MPS both run image and audio engines). Each engine publishes `capabilities`, a map from a key to a list of strings (`models`, `adapters`, `controlnets` for an image engine; `profiles`, `devices`, `features` for an audio engine), and refreshes them when they change. A job may carry `requires` in the same shape; only an engine listing every required value under every key may claim it. The queue compares strings and nothing else: what a profile or an adapter is stays with the engines and their callers. Client applications fill `requires` from their own settings; agents may add it, and `list_tasks` shows each engine's capabilities. `machine` and `engine` pins remain for "run it there".

## Engine resources

Each registration declares, per task type, what a job consumes **on the queue's books**:

- **Local slots** (`gpu`, `audio`, `video`, `compile`, `background`) from the engine's pool, as v1 profiles. `example-app` on WORKER-GPU reserves WORKER-GPU's GPU.
- **None locally** (`remote`): the work happens elsewhere (a hosted API, a cloud GPU the engine manages). It consumes no machine slots. The engine declares its own concurrency limit, and the queue never gives it more simultaneous jobs than that.

The queue enforces only what is declared. How an engine authenticates to its backend, what it costs, and how long it keeps a cloud server running are the engine's business.

## Engine lifecycle and idle policy

Engines decide their ordinary idle policy, but must cooperate with a coordinator-requested stack change on a shared GPU. A task registration's optional `stack` identifies compatible backend state; the default is the task prefix (`image`, `video`, `audio`). Compatible jobs may keep models warm within the queue's bounded batch. When another family wins admission, the coordinator sends an idle release request and waits for its token-matched acknowledgement.

Registration `keeps_stack` defaults to false; the SDK enables it when a release hook exists. An idle-only hook does not grant ownership of a shared backend or promise a verified handoff. It requires an explicit handoff for retained stacks even with no reported PIDs. Stateless engines such as an audio worker need no forced shutdown after completion. Observed foreign GPU processes remain an admission blocker regardless of this declaration.

The SDK provides `Engine(..., on_release=callback)` separately from `on_idle`. The callback receives the complete release request (`for`, `by`, `at`, `token`, `next_stack`) and must return literal `True` only after verified release. `None`, `False` or an exception refuses the handoff; it may be retried. Active, lost, uncertain or journalled unfinished work prevents release. Ordinary `/free` acceptance is not proof that a backend relinquished GPU memory.

Every ComfyUI install on a machine belongs to that machine's **ComfyUI manager** (`machine_queue/comfy_manager.py`, below). Engines are its clients through `mq_engine_comfy.manager.SharedComfy`: they lease an install for a stack before using it, give the lease back on idle (`on_idle=shared.idle`), stop it through the manager when the coordinator hands the GPU to another stack (`on_release=shared.release`, literal `True` only once ComfyUI is stopped or was not running), and report its process ids (`pids=shared.pids`). An engine never starts, stops or kills ComfyUI itself, and never adopts a listener it finds on a port.

`example-app` takes `--comfy-manager URL --comfy-manager-token FILE --comfy-install NAME --comfy-cache FILE`. The cache keeps its offers and capabilities so it registers while ComfyUI sleeps; it leases ComfyUI once to build the cache on a machine that has none. Handlers run through `shared.run(job, stack, fn)`: when a render fails and the manager confirms the instance it ran on is gone (a crash, or a hang it restarted), the render runs once more on the new instance; a second loss fails the job with "safe to retry". A render has no side effect outside ComfyUI's temp folder, so this is not a retried external side effect.

## The ComfyUI manager

One loopback service per machine (`python -m machine_queue.comfy_manager serve`, port 8791), supervised by the machine's service manager: login task `comfy-manager` on WORKER-GPU, launchd `internal.comfy-manager` on the Mac. Configuration `data/comfy-manager.json` (example: `examples/comfy-manager.json`) names each install: argv, cwd, port, log, env and env files, and policy. Requests carry the bearer token from `data/comfy-manager.token` (written on first start).

- **Ownership.** Each install runs as the manager's child: in a kill-on-close job object on Windows (so it also dies with the manager), in its own process group elsewhere (the leader's pid and start time are recorded; a manager restarted after a crash stops the group it left). Stops are verified: no process of the tree may remain. The tree's process ids (`pids` in status) are what engines report to the queue: a Windows venv `python.exe` is a launcher whose child is the real interpreter. A port already taken by a process the manager did not start makes the install `blocked`; it is reported, never killed.
- **Leases.** `POST /acquire {install, stack, client, wait, lease?}` starts the install if needed and waits until `/system_stats` answers; it returns `{lease, ready, state, error, generation, pid, url}`. Leases expire after `lease_seconds` (120) unless renewed (`/renew`; the SDK renews every 30 s). `POST /release {lease, stop?}`: with `stop`, the install stops now unless another lease holds it. `POST /stop {install, reason, if_idle}`, `POST /restart {install, reason, generation?}`. All transitions of one install run in order on its own thread, so concurrent clients never race a start against a stop.
- **Health.** Every `health_seconds` (5): an exited process is restarted while wanted (`crash_limit` 5 per `crash_window` 600 s, then `failed` until acquired again); `health_failures` (3) unanswered `/system_stats` calls of `health_timeout` (10 s) are a hang; a running prompt with no ComfyUI output and no change for `hang_seconds` (900 on WORKER-GPU) is a hang. Hangs restart the install. Every start has a new `generation` id. `POST /suspect {install, generation, reason}` is how a client that lost its prompt asks whether that instance is gone: the manager checks it at once and restarts it if it does not answer.
- **Memory.** No leases for `idle_stop_seconds` (300): stop. An idle install acquired for a different stack restarts first (`restart_on_stack_change`). Together with the coordinator's release requests this is the restart between batches that frees memory.
- **Logs.** ComfyUI's output and the manager's own lines (`[comfy-manager ...] starting / ready / exited with code / hung: ... / stopping (reason) / stopped`) go to the install's `log` (WORKER-GPU `/srv/ai/comfyui.log`, Mac `~/dev/ai/comfyui.log`); the manager's log is `data/comfy-manager.log`. `GET /status` (or `python -m machine_queue.comfy_manager status`) shows each install's state, process ids, leases, last restart and recent events.

## The engines on each machine

| Engine | Machine | Tasks | Stack | Backend it owns |
| --- | --- | --- | --- | --- |
| `example-app` | WORKER-GPU, Mac | `image.generate@1`, `image.edit@1`, `image.upscale@1`, `image.caption@1` | image | ComfyUI through the machine's ComfyUI manager; caption worker |
| comfy (`engines/comfy_engine.py`) | WORKER-GPU, Mac | `comfy.workflow@1` | comfy | ComfyUI through the machine's ComfyUI manager |
| writer (`engines/ollama_engine.py`) | WORKER-GPU, Mac | `text.generate@1` | text | Ollama's loaded models (unloads them on idle and release; the Ollama service is the machine's) |
| `media-worker` | WORKER-GPU, Mac | `audio.song@1` | audio | Audio subprocess worker per take; its own models, so the queue stops ComfyUI before each take |
| checksum (`engines/checksum_engine.py`) | WORKER-GPU, Mac | `file.checksum@1`; `file.archive@1`, `file.restore@1` where an archive root exists (`MQ_ARCHIVE_ROOT`, or `/var/lib/machine-queue/archive` on Windows: WORKER-GPU) | (CPU) | the archive folder (client `sdk/mq_archive.py`) |

## Engine runner protocol

1. **Enrollment** is local-console-only, as for workers: `machine-queue enroll-engine example-app --pool worker-gpu`. The credential can only register, claim, report and finish task jobs for that engine identity. How an engine reaches the coordinator (loopback, an SSH tunnel) is the engine host's concern; the coordinator still listens only on loopback.
2. **Registration** on every engine start: task types served, input/output schemas, resources per task type, concurrency limit, engine version, capabilities (e.g. models available), and the engine's own process IDs on that machine.
3. **Claim** by long-poll: the engine waits on a claim request that returns as soon as a matching job can be admitted, or after a timeout. Target: an idle engine starts a job within 250 ms of submission. Admission uses the same transaction, slot accounting and lease fencing as worker claims.
4. **Heartbeat** at least every 10 s while running; the response carries cancel requests. Missing heartbeats make running jobs `lost`, as for workers.
5. **Progress**: `{message, current?, total?, preview?}` where `preview` is an optional blob reference.
6. **Finish** under the lease with `succeeded` or `failed`, artifacts and recipe (below). An engine that cannot tell whether its backend finished reports `uncertain`. If the queue says an output blob is gone (results are stored by content, and an identical result's ack can prune it), the SDK uploads the job's outputs again, or fails the job if it no longer has them, so a job never holds its slot retrying a finish that cannot succeed.
7. **Cancel**: the engine stops the specific work (a targeted ComfyUI prompt interrupt, a process tree, a hosted-API cancel) and reports `cancelled` only once it has stopped.
8. **Restart recovery**: an engine journals claimed jobs locally. On restart it inspects its backend for each journalled job and reports the real outcome, or `uncertain` if it cannot verify. It never resubmits.

Engines pull; the queue never connects to an engine.

## Engine SDK packages

Engines should not reimplement the runner protocol. This repository ships Python packages that engines build on and extend:

- **`mq_engine`** (core): enrollment config, registration, the long-poll claim loop, heartbeats, cancel delivery, the local journal and restart recovery, blob upload/download, progress reporting, finish, and lifecycle hooks (`on_idle(seconds)`, `on_release(request)`, `on_shutdown`) where the engine releases whatever it holds.
- **`mq_engine_comfy`**: for ComfyUI-backed engines. Uploads input blobs, submits a graph with the job's UUID as `prompt_id`, streams progress from ComfyUI's websocket, waits on history, fetches outputs through ComfyUI's API (never its filesystem), targeted interrupt, model unloading, and `SharedComfy`, the client of the machine's ComfyUI manager.
- **`mq_engine_process`**: for engines that run a per-job subprocess, with cross-platform process-tree cancellation.
- **Remote-backend helpers** (later): for engines in front of hosted APIs (OpenRouter and similar): concurrency limits, cost/usage reporting in the recipe, and keep-alive timers for engine-managed cloud servers.

## Result contract

```json
{
  "artifacts": [
    { "blob": "sha256:…", "role": "image", "mime": "image/png", "bytes": 1843200, "width": 1024, "height": 1024 }
  ],
  "recipe": {
    "task": "image.generate@1",
    "payload": { "…": "fully resolved request, including the seed actually used" },
    "models": [ { "name": "example-diffusion.safetensors", "sha256": "…" } ],
    "engine": { "name": "example-app", "version": "…", "pool": "worker-gpu" },
    "timings": { "queued_seconds": 0.4, "run_seconds": 7.4 }
  }
}
```

## Execution contracts (comfy-engine, ext `mq-comfy` v1)

A `comfy.workflow@1` call may pin what must run: `ext: {"mq-comfy": {"v": 1, "params": {"contract": {"sha256", "runtime", "models"}}}}` (`sdk/mq_engine_comfy/contract.py`). `models` maps every weight name in the graph to its SHA-256; `runtime` pins some of ComfyUI's reported `comfyui_version`, `python_version`, `pytorch_version`, `os`, `device_type`, `device_name`; `sha256` is the digest of `{graph, inputs, models, runtime}` (canonical JSON, sorted keys). Immediately before submitting, under the ComfyUI lease, the engine locates each weight under its `--model-roots`, hashes it (cached by path, size and mtime in `--hash-cache`), reads `/system_stats`, requires every input ComfyUI declares for each node class to be given explicitly (no silent defaults), recomputes the digest and fails the job on any difference; nothing is rendered. The recipe then carries `contract` (verified digest, observed runtime, model paths and hashes) and every comfy recipe carries `runtime`. The engine's capabilities list the last observed runtime versions, its `model_roots` and `contract_gate`. An engine started without `--model-roots` fails any contract naming weights. This is the worker-side gate the render-run skill's adapters rely on; it proves bytes and versions at execution, not that they are the right ones.

The recipe must be enough for a caller to import the result as a rerunnable item: resubmitting `recipe.payload` to the same task type on an engine with the same models reproduces the work as closely as the backend allows.

## Delivery

Every artifact in a result carries its blob reference, size and SHA-256, plus two locations:

```json
{
  "blob": "sha256:…",
  "bytes": 1073741824,
  "http": "http://127.0.0.1:8787/api/blobs/sha256:…",
  "ssh": "operator@worker-gpu.example.internal:/var/lib/machine-queue/blobs/ab/abcd…"
}
```

- **`http`** is for callers on WORKER-GPU or with a tunnel, authenticated with their queue credential.
- **`ssh`** is for everyone else on the LAN: `scp` with existing key-based SSH access, no queue credential or tunnel needed. Blobs are immutable and content-addressed, so the path is stable until pruning.
- Callers verify each download against its SHA-256, then acknowledge (see Retention).
- **Inline content for HTTP callers**: artifacts at or below a configurable limit (default 256 KiB) are also embedded as base64 in the job result, so small text and JSON results arrive in one poll.

### MCP callers

MCP tool results go into the agent's model context, not to its disk. The protocol sets no size limit, but clients cap tool output (Claude Code: 25,000 tokens by default, about 75 KB of base64; larger non-image results are written to a file as text). MCP is therefore not a file-transfer channel. The gateway returns:

- **Text artifacts** up to a configurable limit (default 32 KiB) inline as text.
- **Images** as MCP image content the agent can see and judge: the original when it is at most 1 MiB and 1568 px on its longest side, otherwise a JPEG downscaled to 1568 px.
- **Everything** also as a location list (`ssh` and `http`) so the agent copies the full file with `scp` and then calls `ack_job`.

## Retention

Blobs are stored in `blob_dir` (`config.json`; default `blobs/` beside the database, and `/var/lib/machine-queue/blobs` on WORKER-GPU, which has room for this), up to `blob_max_bytes` each (default 2 GiB); the rest of the coordinator state stays in `data/`. Most callers move artifacts out immediately; retention exists for when they cannot (the caller's machine is off, or its operator is away for days).

**Callers declare retention per job:**

- `{"mode": "duration", "seconds": N}`: keep the outputs for N seconds after the job ends.
- `{"mode": "until_ack", "max_seconds": N}`: keep them until the caller acknowledges receipt, but never longer than N seconds.

**Acknowledgement is explicit:** `POST /api/jobs/{id}/ack`, after the caller has verified and stored what it needs. A successful download or poll response is *not* an acknowledgement. The server only knows it sent the bytes, not that the caller received and persisted them; a dropped connection or a caller crash between download and write would otherwise lose the result. The ack releases all of that job's outputs. MCP exposes it as `ack_job`.

**The queue enforces limits:**

- A configurable **maximum retention** caps every request. Default: **7 days**.
- A **storage budget** for `blob_dir`: a configurable percentage of the drive's free space, bounded by a configurable fixed cap; the smaller of the two applies. Above the budget, the queue prunes in this order: acknowledged or expired outputs first, then the oldest unexpired outputs.
- Inputs of non-terminal jobs are never pruned.
- Every pruned output is recorded in the audit log and on its job (`artifacts_pruned: true`), so a caller that fetches too late gets a clear "pruned" answer rather than a missing file.

## MCP gateway

- One tool per registered task type, generated from the registry: `image_generate`, `audio_song`, … The tool's input schema is the task type's input schema; its description comes from the registration.
- Calling a task tool submits a job (default retention `until_ack`) and returns it; `wait_seconds` (up to 120) waits for the result in the same call. `get_job` reports state, progress and, on success, the result as described under MCP callers. `ack_job` completes the loop.
- `upload_blob` stores an input from a path on WORKER-GPU (copy it there with `scp` first) or small base64 content, and returns its reference for a task's `inputs`. `list_tasks` returns the registry with full schemas.
- The tool list changes when engines register or disappear; the gateway sends MCP `tools/list_changed`.
- Agents keep using the SSH stdio bridge. Engines and UIs never speak MCP.

## Conformance

The contracts phase delivers, alongside this document:

- JSON Schemas for the v2 manifest, registration, progress, result and retention.
- A reference fake engine built on `mq_engine` (`examples/fake_engine.py`) that registers a trivial task type, claims, reports progress and returns both an inline and a linked artifact.
- A conformance test suite that any engine can run against a test coordinator.

Engines and UI callers are built against these in parallel and are not considered done until the suite passes.

## Migration

- v1 `command` and `comfy` jobs continue unchanged.
- Application engines split into a UI caller and a stateless engine built on `mq_engine`.

## Open questions

None at present.

Paid handlers may call `job.report_cost(nonnegative_whole_cents)` to populate the
existing completion `result.cost_cents`. When using a conservative estimate,
label its basis in the recipe; do not present it as a provider invoice. The SDK
omits this value for uncertain completions so the queue retains the full cap.

The Modal cloud controller is the single `modal-render` engine on Worker-MAC,
reachable from both gateways. Its remote-batching registration opts into bounded
pipeline affinity. The controller owns asset preparation and retention; the generic
coordinator continues to own job admission and leases.
