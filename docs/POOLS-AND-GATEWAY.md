# Resource pools, one queue per host, and the gateway

Status: implemented across the coordinator, pool scheduler, and gateway, including the shared `modal-render` cloud pool.

## The problem it fixes

Joining multiple hosts to a single coordinator over a tunnel allowed unpinned jobs to land on the wrong machine; if a job lost ComfyUI mid-render, its uncertain reservation blocked unrelated local work. Each machine's GPU is a fixed resource that only that machine should arbitrate, and agents should not need SSH, hostnames or tokens to reach any of it.

## Three ideas

1. **A queue referees one limited resource: a pool.** A pool has a name, limits and the handlers
   (engines) that use it. Every job reserves from exactly one pool.
2. **Each host runs one Machine Queue holding its own pools.** No host's queue knows any other host exists.
3. **One gateway is the only thing that knows about several hosts.** Agents and apps reach every pool
   through it.

```mermaid
flowchart LR
    A[Agents: Claude, Codex] -->|local MCP| G[Gateway]
    D[Client Apps on any host] -->|local HTTP, optional| G
    G -->|its own credentials| QC[WORKER-GPU's Machine Queue]
    G -->|its own credentials| QN[worker-mac's Machine Queue]
    G -.->|later| QS[Remote Machine Queue]
    QC --- PC1[pool worker-gpu] & PC2[pool worker-cpu]
    QN --- PN1[pool mac-gpu] & PN2[pool mac-cpu]
    QS -.- PS1[pool cloud, inactive]
    D2[An app on its own host] -->|direct, its own queue| QC
```

## Pools

| Pool | Host | Limits | Handlers (examples) | State |
|---|---|---|---|---|
| `worker-gpu` | WORKER-GPU | 1 GPU slot | `example-app`, `media-worker`, video | active |
| `worker-cpu` | WORKER-GPU | 4 CPU slots | scripts, `background`/`compile` work | active |
| `mac-gpu` | worker-mac | 1 GPU slot | `example-app`, `media-worker` | active |
| `mac-cpu` | worker-mac | CPU slots | scripts | active |
| `modal-render` | worker-mac | 1 concurrent job, shared spending cap | Modal cloud controller | active |

Rules:
- **A physical GPU's pool lives on that GPU's own host,** so each machine keeps working when another is off.
- **A cloud account's pool lives on exactly one host,** so its spending cap and job limit are enforced in
  one place. Two hosts never register the same account.
- **Pool names are unique across all hosts.** The pool name is the "where" in every call.
- **A pool's limits are typed.** Today: `gpu` and `cpu` slots. Designed for cloud: `concurrent` (jobs at once)
  and `budget` (money per period, with a per-job cost estimate). A cloud pool needs no worker process: its
  handlers make API calls and reserve only from their pool.
- What today's code already has: each "machine" carries its own `cpu`/`gpu` capacities and engines may use
  no local GPU (`resources: "remote"`). The change is to name pools explicitly, give each its own limits and
  handlers, and drop remote machines joining another host's coordinator.
- Profiles map to pools on the job's host: `gpu`, `video`, `audio` reserve the GPU pool; `background`,
  `compile` reserve the CPU pool; `maintenance` reserves both.
- Capability matching (`requires`) stays, but only chooses between handlers inside one pool
  (for example which adapters a handler has). It never chooses a host.

## The gateway

A small local service on each host where agents run. It holds the only list of hosts and the only
credentials for reaching them (SSH or HTTPS details, tokens, cloud API keys).

- **Agents connect to it locally as an MCP server.** Their MCP config names only the gateway: no SSH,
  hostnames or tokens.
- **Tools are built from what the pools serve.** The gateway asks each host's queue for its task types and
  offers one tool per task (`image_generate`, `video_generate`, `audio_song`, ...). Each tool takes an
  optional `pool` argument listing the pools that can run it.
- **The default pool is the gateway's own host.** A call that names no pool runs on the host the gateway is
  running on, when that host has a pool serving the tool (`image_generate` from worker-mac runs on
  `mac-gpu`, from WORKER-GPU on `worker-gpu`). Only when the own host cannot serve the tool does the
  tool's configured default apply: `video_generate` goes to `worker-gpu`, the only pool with video.
- **Paid pools are never a default.** A call to a cloud pool must name it and carry a cost estimate and a
  cap; the pool enforces its own budget again.
- **Job IDs carry their pool** (`worker-gpu:4dc2c99f-...`), so `get_job`, `ack_job` and cancel go back to
  the right host without the caller saying where. Jobs from before pools carry their host (`worker-gpu-host:<id>`).
- **It delivers files.** A call may give a local folder; the gateway copies finished outputs there and checks
  their SHA-256, so callers no longer `scp` from another host.
- **Apps can use it too, through plain HTTP.** Client apps on `worker-mac` get a "render on" choice that sends
  work to `worker-gpu` through the gateway, without knowing how WORKER-GPU is reached.
- **If the gateway is down, each host still works:** apps keep submitting to their own host's queue.

## How things run

1. **"Create an image on worker-gpu-host that ..."**: the agent calls `image_generate(pool="worker-gpu", ...)`; the
   gateway submits to WORKER-GPU's queue; WORKER-GPU's `example-app` handler renders; the gateway returns the result.
2. **A workflow says "use worker-gpu-host to make a video"**: the same call with `pool: worker-gpu` as a setting,
   or no pool and the own-host/tool default.
3. **A client app on worker-mac renders elsewhere**: it asks the gateway for `worker-gpu`; worker-mac's queue is
   not involved.
4. **A client app on WORKER-GPU renders on WORKER-GPU**: it submits to WORKER-GPU's own queue directly; no gateway, no other
   host.

## Architecture summary

1. Pools in Machine Queue: pool table and typed limits, jobs and handlers bound to a pool, `init` taking
   the host's name and pools, profiles mapped to pools.
2. Per-host isolation: each host runs its own queue, worker, and engines under its local service manager.
3. The gateway: MCP and HTTP faces, host list, per-tool defaults, pool-prefixed job IDs, file delivery.
4. App integration: "render on" choice through the gateway.
5. Cloud pools: machine-independent pools activated with a concurrency limit and spending budget.

## Pool semantics

- Tables: `pools` (name, machine or none, typed limits, paused); jobs and engines carry their pool.
  A job's machine is its pool's machine.
- `job.pool` (v1 and v2) replaces `job.machine`; a v1 job naming no pool goes to the queue's only machine
  pool with the slots its profile takes, else it is refused and must name one. Within one host's queue
  that is always unambiguous.
- GPU profiles take only the GPU slot now, so CPU work runs beside them.
- Existing databases migrate on start: each machine's old capacities become `<machine>-gpu` and
  `<machine>-cpu`; active, lost and uncertain jobs keep their reservations in those pools.
- `init --host NAME`, `add-pool`, `enroll-engine --pool`, pool pause (API, MCP `pause_queue`, dashboard).

## Host and gateway behavior

- WORKER-GPU runs `worker-gpu` and `worker-cpu` pools.
- `worker-mac` runs its own queue from `data/` under a launchd agent (`internal.machine-queue`, supervising coordinator, worker, and engines) with pools `mac-gpu` and `mac-cpu`.
- People reach it at `https://machine-queue.worker-mac.internal` (reverse proxy site with roles in `data/people.json`).
- Client apps on `worker-mac` submit to `127.0.0.1:8787`, the local queue.
- Default pool when none is named: the gateway's own host.
- The gateway is a bespoke MCP/HTTP bridge over the per-host REST APIs, aggregating tools across hosts with a `pool` parameter rather than duplicating tools per host.
