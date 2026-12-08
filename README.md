# Machine Queue

Machine Queue is a durable, resource-aware compute scheduler and MCP gateway for heterogeneous GPU/CPU workers and AI agents. Each host runs a coordinator backed by SQLite WAL. An aggregator gateway discovers peers over mDNS (DNS-SD) or static host configuration and exposes every pool behind one HTTP API and MCP server.

## Architecture

```mermaid
flowchart LR
    Agent["AI Agents / Scripts"] -->|"MCP (stdio or HTTP :8790)"| Gateway["Gateway / Aggregator"]
    Browser["Operator Browser"] -->|"HTTPS + mTLS / X-User"| Proxy["Reverse Proxy"]
    Proxy -->|"Loopback HTTP + router_link"| API["Coordinator API (:8787)"]
    Gateway -->|"Local or mTLS peer HTTP"| API
    API <--> DB[("SQLite WAL (jobs, leases, blobs, audit)")]
    Worker["Local Worker"] -->|"Claim / heartbeat / logs"| API
    Engines["Task Engines (ComfyUI, Ollama, Cloud)"] -->|"Offer / claim_task / finish_task"| API
    Worker --> Proc["Job Object / Process Group Runner"]
    Engines --> Manager["ComfyUI Process Manager (:8791)"]
```

## Key properties

- Job submissions, slot reservations, claims, completions, and audit events commit atomically inside SQLite WAL transactions.
- Worker claims issue a random lease token so stale workers or invalidated leases cannot overwrite job outcomes after reconciliation.
- Lost, cancelling, or crashed jobs hold onto their resource reservations until an administrator verifies the process or backend prompt has stopped and reconciles them; external side effects are never retried automatically.
- Machines expose typed local pools (`<host>-gpu` and `<host>-cpu`), while remote backends declare concurrency and budget limits. GPU pools batch compatible job families within bounded slot-second turns while promoting older waiting jobs to prevent starvation.
- Version 2 task jobs validate payloads against open JSON Schema contracts in [`contracts/`](contracts/) (`image.generate@1`, `image.edit@1`, `image.upscale@1`, `image.caption@1`, `audio.song@1`, `text.generate@1`, `blender.render@1`, `comfy.workflow@1`, `program.run@1`, `file.checksum@1`), served by engines built on the stdlib-only [`sdk/`](sdk/README.md).
- Loopback API listeners (`127.0.0.1:8787`) authenticate programs with SHA-256-hashed bearer tokens, whereas dedicated loopback proxy listeners (`router_port`, `machine_port`) trust reverse-proxy identity headers (`X-User`, `X-Machine`) only when marked at the ASGI socket layer.
- An embedded web dashboard ([`machine_queue/static/`](machine_queue/static/)), REST endpoints (`/api/jobs`, `/api/tools`, `/api/blobs`, `/api/pools`), and an MCP server (`machine-queue mcp`) share the same coordinator state.

## Repository layout

| Path | Contents |
| --- | --- |
| [`machine_queue/`](machine_queue/) | Coordinator server, SQLite store, worker, supervisor, ComfyUI manager, aggregator gateway, mDNS discovery, MCP server, and web dashboard |
| [`engines/`](engines/) | Engines for ComfyUI (`comfy_engine.py`), Ollama (`ollama_engine.py`), checksums/archival (`checksum_engine.py`), reviewed releases (`program_engine.py`), Modal (`modal_engine.py`), and RunPod (`runpod_engine.py`) |
| [`contracts/`](contracts/) | Open JSON Schema task contracts (`<domain>.<verb>@1.json`) |
| [`sdk/`](sdk/README.md) | Stdlib-only `mq_client` and `mq_engine` packages for callers and external engines |
| [`programs/`](programs/README.md) | Reviewed, hash-locked program release format for `program.run@1` |
| [`skills/render-run/`](skills/render-run/SKILL.md) | Sealed execution-contract tooling and MCP skill resources for reproducible renders |
| [`docs/`](docs/ARCHITECTURE.md) | Architecture, protocol, engine design, discovery, gateway, and cloud backend notes |
| [`tests/`](tests/) | Isolated unit and integration test suite |

## Quickstart & running tests

Machine Queue targets Python 3.11+ and uses `uv` with pinned dependencies in `uv.lock`.

```bash
# Install dependencies
uv sync --locked

# Run the test suite
uv run --with pytest pytest -q
```

Initialize a standalone local queue node and inspect the CLI:

```bash
uv run machine-queue init --host worker-gpu-host --gpu 1 --cpu 4 --no-nvidia-probe
uv run machine-queue --help
```

Further documentation lives in [docs/ARCHITECTURE.md](docs/ARCHITECTURE.md), [docs/PROTOCOL.md](docs/PROTOCOL.md), [docs/ENGINES.md](docs/ENGINES.md), [docs/POOLS-AND-GATEWAY.md](docs/POOLS-AND-GATEWAY.md), [docs/PROGRAMS.md](docs/PROGRAMS.md), and [docs/AGENT_GUIDE.md](docs/AGENT_GUIDE.md).
