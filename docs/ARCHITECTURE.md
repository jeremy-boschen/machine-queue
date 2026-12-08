# Architecture and implementation plan

## Design

The coordinator owns durable truth. SQLite WAL transactions atomically reserve resources and move queued jobs to running. Separate workers execute claimed jobs and report logs/results through machine-scoped credentials. HTTP dashboard, CLI and MCP are clients of the same coordinator.

```mermaid
flowchart LR
    A[Agents on Mac] -->|MCP stdio over SSH| B[MCP bridge]
    H[Browser / phone] -->|HTTPS + person certificate| G[Reverse Proxy Caddy]
    G -->|Loopback HTTP + X-User| C[Coordinator API]
    B -->|Local authenticated HTTP| C
    C <--> D[(SQLite jobs / leases / audit)]
    W[WORKER-GPU worker] -->|Claim / heartbeat / logs| C
    R[Remote workers] -->|HTTPS or SSH tunnel| C
    W --> P[Process supervisor + process tree]
    W --> F[ComfyUI adapter]
```

The built-in HTTP server serves the dashboard independently of MCP. MCP uses stdio and an authenticated HTTP bridge; this avoids another public authentication surface. Two loopback listeners serve one app and store: plain HTTP on 8787 for programs and SSH forwarding (bearer credentials), and the people listener (`router_port`, plain HTTP on loopback; its requests carry an ASGI `router_link` mark set by the listener, never by a header). Reverse Proxy's Caddy terminates HTTPS at `machine-queue.worker-gpu.example.internal` with a person certificate. People use person certificates: this machine's Caddy verifies the certificate and proxies to the coordinator's people listener (plain HTTP on loopback, `router_port` in `data/config.json`); Caddy is the machine's gateway, and anything already on the machine is past it. There, `X-User` names the person, mapped to viewer/operator/admin by the gitignored `data/people.json`; an unmapped person gets no access. `X-User` is accepted only on the people listener, never on the API listener; login cookies never authorize. Programs (workers, engines, application queue clients, the MCP bridge) keep bearer tokens on `http://127.0.0.1:8787`. The coordinator validates the public Host and same-origin requests. Noninteractive remote workers and MCP use SSH, with their own queue credentials.

## Delivered plan

1. Discover current workloads and constraints without resubmitting or stopping external work.
2. Define a v1 command/ComfyUI manifest, resource profiles, log contract, dependency and idempotency rules.
3. Implement durable scheduling, fenced leases, cancellation, failure recovery and audit events.
4. Implement a generic process runner, whole-machine install profile, structured progress and output checks.
5. Expose shared HTTP/CLI/MCP clients and build an operational dashboard.
6. Add locally initiated, one-time device pairing, TLS, role-based credentials and worker enrollment.
7. Exercise concurrency, process-tree cancellation, failure recovery, auth and live UI/MCP flows; run under a supervised per-user startup.

## Failure choices

There is no promise of exactly-once execution across a crash. A claim may succeed while its network response is lost; a command may finish before its completion reaches WORKER-GPU. These situations retain resources and require reconciliation rather than risking duplicate renders/installations. Worker journals preserve completed results for resubmission after restart. A running journal without completion becomes uncertain, never automatically reexecuted.

Worker loss is not proof that work stopped. Lease reservations do not expire into free capacity. Cancellation requests likewise retain capacity until confirmation. Explicit reconciliation invalidates the old lease so a stale worker cannot subsequently change the outcome.

The Windows command supervisor assigns itself to a kill-on-close Job Object before launching children. Cancelling the supervisor terminates descendants. A worker crash can leave a command supervisor alive; the durable reservation prevents another conflicting job. POSIX uses a new process session and process-group kill; deliberately detached children are outside the supported contract.

ComfyUI is an external side effect: the adapter fixes the prompt UUID, never blindly retries submission, and queries history/queue. Unreachable or ambiguous state is uncertain. Targeted cancellation avoids cancelling unrelated prompts. No preemption/checkpoint assumptions are made about arbitrary programs.

## GPU scheduling and backend handoff

GPU admission has one coordinator-selected winner per pool across workers and engines. Durable family service records (`engine:stack` or v1 `worker:profile`) measure GPU slot-seconds, with a one-hour decay half-life; short warm batches improve reuse without letting polling frequency select the winner. Ordinary priority precedes fairness, but the oldest continuously eligible job waiting five minutes precedes both priority and warm affinity at the next nonpreemptive boundary. A batch gets at most three starts or 120 GPU slot-seconds of affinity. CPU and remote-only paths retain their existing admission policy.

Backend warmth and job reservations are separate state. Switching stacks requests release from the idle owner through its heartbeat; the request has a durable random token, and only an acknowledgement with that exact token can finish it. Successful release does not override reservations or fresh GPU observations. Completion/reconciliation charges a reservation once; loss and uncertainty retain it.

Engine SDK release callbacks are distinct from idle unloading. ComfyUI itself belongs to one ComfyUI manager per machine (`machine_queue/comfy_manager.py`, docs/ENGINES.md): engines lease an install, and a release request becomes a manager stop that only succeeds when no other client holds the install and the whole process tree is verified gone. The manager restarts crashed or hung instances and stops idle ones; a new generation id per start tells a client its prompt died with the old process. Nothing acquires ownership by discovering a PID. Cached registration data keeps a sleeping backend discoverable without starting it during another engine's GPU turn.

## Trust model

Operators are trusted code submitters with the effective permissions of the worker user. There is no multi-tenant sandbox, elevated install service, arbitrary credential broker or public registration. The queue does not prevent an SSH user from bypassing it; agent instructions establish the shared contract. GPU observations warn/block known external activity, with unavoidable observation races.

Pairing secrets and API tokens are random; only SHA-256 token hashes are stored in SQLite. Local CA/private keys and plaintext worker/operator credentials are restricted to the owning account under ignored `data/`. The browser uses a strict same-origin policy and CSP; it renders untrusted job output with textContent. Queue authorization is bearer-based for programs and person-certificate-based (Caddy's `X-User` on the people listener, mapped by `data/people.json`) for people. Origin and Host checks reduce cross-origin request/DNS-rebinding risks.

## Practical limits and follow-up work

One coordinator/SQLite database is appropriate for a home fleet. There is no coordinator high availability, distributed artifact storage, resource preemption, GPU memory partitioning, OS CPU quota, recurring job schedules, or OS-level resource isolation. Current dashboard state includes 500 newest jobs by creation time and recent events; older records remain addressable by ID and in SQLite. Backup/retention are operator tasks.

Windows WORKER-GPU is the exercised platform. Remote worker transport and identity separation are tested locally; a physical remote machine requires enrollment and a smoke job. Reverse Proxy manages HTTPS certificate renewal. Before-login Windows service installation remains future operational work; current startup is at user login.
