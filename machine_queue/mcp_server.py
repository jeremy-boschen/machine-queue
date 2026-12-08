"""The MCP face: tools, result shaping and the stdio shim. All state and execution remain in the queues.

Besides the queue tools, every task type an engine has registered appears as its own tool, and the tool
list follows the registry (notifications/tools/list_changed). Task tools are the queue's own (GET
/api/tools, POST /api/tools/{name}), the same ones apps call over HTTP; only results are shaped here.

The aggregator serves this face itself over streamable HTTP (mcp_http.py, on the core directly);
`machine-queue mcp [--gateway]` runs it over stdio against a queue's or the aggregator's REST face, for
clients that only speak stdio."""
import base64
import hashlib
import json
import os
import time
from pathlib import Path

import anyio
import httpx
import mcp.types as types
from mcp.server.lowlevel import NotificationOptions, Server
from mcp.server.lowlevel.helper_types import ReadResourceContents
from mcp.server.stdio import stdio_server

from .config import DATA
from .aggregator import load as load_gateway
from .tools import WAIT_MAX_SECONDS, shape_job
from .models import JobSpec, TaskSpec

WORKLOAD_SCOPE = (
    "Machine Queue is for resource-constrained compute tasks: GPU inference, content generation, "
    "rendering, encoding, training, and sustained CPU-heavy computation that needs shared-resource scheduling. "
    "It is not a general job runner. Do not queue builds, downloads, app testing, test harnesses, "
    "dependency installation, dev servers, background servers, watchers, polling or waiting processes. "
    "Use normal project tools for these, and the project's services.sh for services on this machine; restart a service "
    "on another machine with restart_service, never over SSH. Long duration or "
    "incidental CPU usage does not make them queue tasks. If an app test needs a real GPU operation, "
    "submit only that compute operation through its registered task tool; keep the harness outside the queue. "
    "All GPU workloads go through the queue. Maintenance reservations are only for changes to shared "
    "compute infrastructure that must exclude queued work, not routine project setup. "
    "Prefer registered task tools; raw manifests follow the same scope. "
)

INSTRUCTIONS = (WORKLOAD_SCOPE + "Registered task types (image generation, audio, "
                "and so on) appear as their own tools: call one with a payload, then get_job for the result. Large "
                "results are files: copy them with scp from the artifact's ssh location, then call ack_job. "
                "Video/audio/GPU work shares one exclusive GPU. Never bypass a reservation or retry uncertain jobs "
                "automatically. Hold/resume controls pending work; pause stops new dispatch and lets running work finish.")

GATEWAY_INSTRUCTIONS = (WORKLOAD_SCOPE + "Use this gateway to reach the machines' pools. Each registered task type (image "
                        "generation, audio, video, ...) is its own tool with a pool choice: omit it to run on this machine "
                        "when it can, or name a pool (worker-gpu, mac-gpu, ...). Give deliver_to (an absolute local "
                        "folder) to receive verified output files, then call ack_job. Job IDs carry their pool (or host, for old jobs). Never "
                        "bypass a reservation or retry uncertain jobs automatically.")

TERMINAL = {"succeeded", "failed", "cancelled"}


def manifest_schema():
    v1, v2 = JobSpec.model_json_schema(), TaskSpec.model_json_schema()
    defs = {**v1.pop("$defs", {}), **v2.pop("$defs", {})}
    return {"type": "object", "properties": {"spec": {"anyOf": [v1, v2]}}, "required": ["spec"], "$defs": defs}


def static_tools(gateway=False):
    tools = [
        types.Tool(name="queue_status", description="List pools (limits and slots in use), machines, engines, resource profiles, jobs, blockers, recent ComfyUI history and audit events.",
                   inputSchema={"type": "object", "additionalProperties": False}),
        types.Tool(name="list_tasks", description="List registered task types with their engines and full input schemas.",
                   inputSchema={"type": "object", "additionalProperties": False}),
        types.Tool(name="submit_job", description=WORKLOAD_SCOPE + "Submit a raw manifest: v1 (argv+cwd or a ComfyUI API graph; defaults to exclusive GPU; "
                   "paths are on the target worker) or v2 (a task job; prefer the per-task tools). Use a stable idempotency_key for retries. Returns immediately with the job.",
                   inputSchema=manifest_schema()),
        types.Tool(name="get_job", description="Read one job: state, progress, bounded live log (v1) and result. Task results include "
                   "image previews and small text inline, and ssh/http locations for every file.",
                   inputSchema={"type": "object", "properties": {"job_id": {"type": "string"},
                                "wait_seconds": {"type": "integer", "minimum": 0, "maximum": WAIT_MAX_SECONDS}},
                                "required": ["job_id"], "additionalProperties": False}),
        types.Tool(name="ack_job", description="Acknowledge a finished task job after copying its files, so the queue may delete them.",
                   inputSchema={"type": "object", "properties": {"job_id": {"type": "string"}}, "required": ["job_id"], "additionalProperties": False}),
        types.Tool(name="upload_blob", description="Store an input file for a task job and get its blob reference. Give a path on WORKER-GPU "
                   "(copy it there with scp first) or small content as base64.",
                   inputSchema={"type": "object", "properties": {"path": {"type": "string"}, "base64": {"type": "string"}}, "additionalProperties": False}),
        types.Tool(name="control_job", description="action: hold, resume, cancel, priority. Higher priority runs first. Hold/resume only queued/held jobs. "
                   "Cancel running work waits for worker or engine confirmation.",
                   inputSchema={"type": "object", "properties": {"job_id": {"type": "string"}, "action": {"enum": ["hold", "resume", "cancel", "priority"]},
                                "priority": {"type": "integer"}}, "required": ["job_id", "action"], "additionalProperties": False}),
        types.Tool(name="pause_queue", description="Pause/resume dispatch globally, for one pool or for one machine; active jobs continue safely.",
                   inputSchema={"type": "object", "properties": {"paused": {"type": "boolean"}, "pool": {"type": "string"}, "machine": {"type": "string"}},
                                "required": ["paused"], "additionalProperties": False}),
        types.Tool(name="restart_service", description="Restart a service on this machine (svc:<project>, engine:<name>, comfy-manager, ...) "
                   "through its code sync service: it runs in the machine's own session once nothing it would cut off is running, "
                   "and dispatch ends as it was. Use this, never SSH, to restart apps. An unknown name lists the valid ones.",
                   inputSchema={"type": "object", "properties": {"service": {"type": "string"}},
                                "required": ["service"], "additionalProperties": False}),
    ]
    if gateway:
        for tool in tools:
            props = tool.inputSchema.get("properties", {})
            if tool.name == "get_job":
                props["deliver_to"] = {"type": "string", "description": "Absolute local folder to copy a succeeded job's outputs into (SHA-256 checked)."}
            elif tool.name == "upload_blob":
                tool.description = ("Store an input file for a task job and get its blob reference: a local path on this machine "
                                    "or small content as base64, sent to the pool that will run the job (default: this machine).")
                props["pool"] = {"type": "string"}
            elif tool.name == "pause_queue":
                tool.description = "Pause/resume dispatch for one pool, or for a whole host (host: worker-gpu-host, worker-mac); active jobs continue safely."
                props["host"] = {"type": "string"}
            elif tool.name == "restart_service":
                tool.description = tool.description.replace("on this machine", "on a host (worker-gpu-host, worker-mac)")
                props["host"] = {"type": "string"}
                tool.inputSchema["required"] = ["service", "host"]
            elif tool.name == "queue_status":
                tool.description = "Every host's pools (limits, slots in use), machines, engines and recent jobs."
    return tools


class HttpBackend:
    """A queue or the aggregator's REST face, over HTTP (the stdio shim)."""

    def __init__(self, client, gateway=False):
        self.client = client
        self.gateway = gateway

    def call(self, method, path, **kwargs):
        r = self.client.request(method, path, **kwargs)
        if r.status_code >= 400:
            try:
                detail = r.json().get("detail", r.text)
            except ValueError:
                detail = r.text
            raise RuntimeError(f"{r.status_code}: {detail}")
        return r.json()

    def tools(self):
        return self.call("GET", "/api/tools")

    def call_tool(self, name, args):
        return self.call("POST", f"/api/tools/{name}", json=args)

    def registry(self):
        return self.call("GET", "/api/registry")

    def state(self):
        return self.call("GET", "/api/state")

    def submit(self, spec):
        return self.call("POST", "/api/jobs", json=spec)

    def follow(self, job_id, wait_seconds=0, deliver_to=None):
        deadline = time.monotonic() + min(wait_seconds or 0, WAIT_MAX_SECONDS)
        job = self.call("GET", f"/api/jobs/{job_id}")
        while job["state"] not in TERMINAL and time.monotonic() < deadline:
            time.sleep(1)
            job = self.call("GET", f"/api/jobs/{job_id}")
        if deliver_to and job["state"] == "succeeded":
            if not self.gateway:
                raise ValueError("deliver_to needs the gateway")
            job["delivery"] = self.call("POST", f"/api/jobs/{job_id}/deliver", json={"folder": deliver_to})
        return job

    def ack(self, job_id):
        return self.call("POST", f"/api/jobs/{job_id}/ack")

    def control(self, job_id, action, priority=None):
        return self.call("POST", f"/api/jobs/{job_id}/control", json={"action": action, "priority": priority})

    def pause(self, paused, pool=None, host=None, machine=None):
        self.call("POST", "/api/pause", json={"paused": paused, "machine": machine, "pool": pool, **({"host": host} if host else {})})
        return {"ok": True}

    def restart_service(self, service, host=None):
        return self.call("POST", "/api/services/restart", json={"service": service, **({"host": host} if host else {})})

    def upload(self, data, pool=None):
        return self.call("POST", "/api/blobs", content=data, headers={"Content-Type": "application/octet-stream"},
                         params={"pool": pool} if pool else None)

    def fetch(self, ref, job_id=""):
        pool = job_id.partition(":")[0] if ":" in job_id else None
        r = self.client.get("/api/blobs/" + ref, params={"pool": pool} if pool else None)
        r.raise_for_status()
        return r.content


class CoreBackend:
    """The aggregator core itself, in this process (the MCP face over streamable HTTP)."""

    gateway = True

    def __init__(self, aggregator):
        self.core = aggregator

    def tools(self):
        return self.core.tools()

    def call_tool(self, name, args):
        return self.core.call_tool(name, args)

    def registry(self):
        return self.core.registry()

    def state(self):
        return self.core.state()

    def submit(self, spec):
        return self.core.submit(spec)

    def follow(self, job_id, wait_seconds=0, deliver_to=None):
        return self.core.follow(job_id, wait_seconds, deliver_to)

    def ack(self, job_id):
        return self.core.ack(job_id)

    def control(self, job_id, action, priority=None):
        return self.core.control(job_id, action, priority)

    def pause(self, paused, pool=None, host=None, machine=None):
        return self.core.pause(paused, pool, host, machine)

    def restart_service(self, service, host=None):
        return self.core.restart_service(service, host)

    def upload(self, data, pool=None):
        return self.core.upload(data, pool)

    def fetch(self, ref, job_id=""):
        return self.core.fetch(ref, job_id)


class Bridge:
    """MCP tools over a backend: a client (httpx or a test client) for HTTP, or a CoreBackend. Results are
    shaped for a model here (previews, inline text); everything else is the backend's."""

    def __init__(self, backend, gateway=False):
        self.backend = backend if isinstance(backend, (HttpBackend, CoreBackend)) else HttpBackend(backend, gateway)
        self.gateway = self.backend.gateway
        self.task_by_tool = {}

    def tools(self):
        dynamic = self.backend.tools()
        self.task_by_tool = {t["name"]: t["task"] for t in dynamic}
        return static_tools(self.gateway) + [types.Tool(name=t["name"], description=t["description"], inputSchema=t["inputSchema"]) for t in dynamic]

    def job_result(self, job_id, wait_seconds=0, deliver_to=None):
        job = self.backend.follow(job_id, wait_seconds, deliver_to)
        delivery = job.pop("delivery", None)
        blocks, structured = shape_job(job, lambda ref: self.backend.fetch(ref, job_id), self.gateway)
        if delivery:
            structured["delivery"] = delivery
            structured.pop("next_steps", None)
        content = [types.TextContent(type="text", text=json.dumps(structured, indent=2))]
        for b in blocks:
            content.append(types.ImageContent(**b) if b["type"] == "image" else types.TextContent(**b))
        return content, structured

    def handle(self, name, args):
        if name in self.task_by_tool:
            job = self.backend.call_tool(name, {k: v for k, v in args.items() if k not in ("wait_seconds", "deliver_to")})
            return self.job_result(job["id"], args.get("wait_seconds", 0), args.get("deliver_to"))
        if name == "queue_status":
            return self.backend.state()
        if name == "list_tasks":
            return {"tasks": self.backend.registry()}
        if name == "submit_job":
            return self.backend.submit(args["spec"])
        if name == "get_job":
            return self.job_result(args["job_id"], args.get("wait_seconds", 0), args.get("deliver_to"))
        if name == "ack_job":
            return self.backend.ack(args["job_id"])
        if name == "upload_blob":
            if bool(args.get("path")) == bool(args.get("base64")):
                raise ValueError("give exactly one of path or base64")
            data = Path(args["path"]).read_bytes() if args.get("path") else base64.b64decode(args["base64"])
            return self.backend.upload(data, args.get("pool"))
        if name == "control_job":
            return self.backend.control(args["job_id"], args["action"], args.get("priority"))
        if name == "pause_queue":
            return self.backend.pause(args["paused"], args.get("pool"), args.get("host"), args.get("machine"))
        if name == "restart_service":
            return self.backend.restart_service(args["service"], args.get("host"))
        # A tool from a registry the client listed earlier but which is gone now.
        raise ValueError(f"unknown tool {name}; the engine serving it may have been removed. List tools again.")

    def registry_digest(self):
        return hashlib.sha256(json.dumps(self.backend.registry(), sort_keys=True, default=str).encode()).hexdigest()


REPO = Path(__file__).resolve().parent.parent
SKILL_DIR = REPO / "skills" / "render-run"


def resources():
    """The agent guide and the render-run skill, served as MCP resources so every client (Claude Code,
    Codex, apps) reads the same text the Machine Queue checkout carries: the skill itself, its contract
    format and executor-brief template, and one note per gated task (skills/render-run/tasks/<task>.md)."""
    out = {"queue://agent-guide": ("Agent guide", REPO / "docs" / "AGENT_GUIDE.md"),
           "queue://skill/render-run": ("render-run skill: sealed execution contracts for every render", SKILL_DIR / "SKILL.md"),
           "queue://skill/render-run/contract": ("render-run contract format and adapter requirements", SKILL_DIR / "CONTRACT.md"),
           "queue://skill/render-run/executor-brief": ("render-run executor brief: handing a sealed contract to the agent that runs it", SKILL_DIR / "EXECUTOR-BRIEF.md")}
    for path in sorted((SKILL_DIR / "tasks").glob("*.md")):
        out[f"queue://skill/{path.stem}"] = (f"{path.stem} under a render-run contract", path)
    return out


def build_server(bridge):
    server = Server("Machine Queue", instructions=GATEWAY_INSTRUCTIONS if bridge.gateway else INSTRUCTIONS)
    sessions = []

    @server.list_tools()
    async def list_tools():
        session = server.request_context.session
        if session not in sessions:
            sessions.append(session)
        return await anyio.to_thread.run_sync(bridge.tools)

    @server.call_tool()
    async def call_tool(name, arguments):
        return await anyio.to_thread.run_sync(bridge.handle, name, arguments or {})

    @server.list_resources()
    async def list_resources():
        return [types.Resource(uri=uri, name=name, mimeType="text/markdown") for uri, (name, _) in resources().items()]

    @server.read_resource()
    async def read_resource(uri):
        entry = resources().get(str(uri))
        if entry is None:
            raise ValueError("unknown resource")
        return [ReadResourceContents(content=entry[1].read_text(encoding="utf-8"), mime_type="text/markdown")]

    return server, sessions


async def watch_registry(bridge, sessions, interval=10):
    """Tell connected clients to list tools again when engines register, change or disappear."""
    last = None
    while True:
        await anyio.sleep(interval)
        try:
            digest = await anyio.to_thread.run_sync(bridge.registry_digest)
        except Exception:
            continue  # coordinator restarting; try again next round
        if last is not None and digest != last:
            for session in list(sessions):
                try:
                    await session.send_tool_list_changed()
                except Exception:
                    sessions.remove(session)
        last = digest


def run(gateway=False):
    if gateway:
        cfg, token = load_gateway(DATA)
        server_url = f"http://127.0.0.1:{cfg.get('port', 8790)}"
    else:
        token = os.environ.get("MQ_TOKEN") or (DATA / "agent.token").read_text().strip()
        server_url = os.environ.get("MQ_SERVER", "http://127.0.0.1:8787")
    # Deliveries of large files can take a while; the gateway streams them host to disk.
    client = httpx.Client(base_url=server_url, headers={"Authorization": "Bearer " + token}, timeout=600, trust_env=False)
    bridge = Bridge(client, gateway)
    server, sessions = build_server(bridge)

    async def main():
        async with stdio_server() as (read, write):
            async with anyio.create_task_group() as tg:
                tg.start_soon(watch_registry, bridge, sessions)
                await server.run(read, write, server.create_initialization_options(NotificationOptions(tools_changed=True)))
                tg.cancel_scope.cancel()

    anyio.run(main)
