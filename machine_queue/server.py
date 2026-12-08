import asyncio
import contextlib
import json
import sys
from pathlib import Path
from urllib.parse import urlsplit

from fastapi import FastAPI, Request, HTTPException
from fastapi.responses import FileResponse, JSONResponse
from pydantic import BaseModel, Field

from . import people
from .blobs import BlobTooLarge
from .config import DATA, config, host as config_host, lan_address, public_url
from .models import EngineRegistration, parse_spec
from .store import Store, Conflict, DEFAULT_SETTINGS
from .tools import find_tool, parse_requires, targets, task_tools, tool_spec, with_choice


class Action(BaseModel):
    action: str
    priority: int | None = None


class Pause(BaseModel):
    paused: bool
    machine: str | None = None
    pool: str | None = None


class Completion(BaseModel):
    lease: str
    state: str
    result: dict = Field(default_factory=dict)
    log: str = Field(default="", max_length=65536)


class Progress(BaseModel):
    lease: str
    progress: dict
    log: str | None = Field(default=None, max_length=65536)


class Released(BaseModel):
    token: str = Field(min_length=1, max_length=128)
    ok: bool
    detail: str = Field(default="", max_length=500)


class EngineBeat(BaseModel):
    pids: list[int] | None = Field(default=None, max_length=64)
    released: Released | None = None


def configured_store():
    cfg = config()
    return Store(DATA / "queue.sqlite3", {k: v for k, v in cfg.items() if k in DEFAULT_SETTINGS})


def create_app(store=None, allowed_hosts=None, people_file=None, machines_file=None):
    store = store or configured_store()
    people_file = people_file or DATA / "people.json"
    machines_file = machines_file or DATA / "machines.json"
    host = config_host()
    allowed_hosts = allowed_hosts or {"127.0.0.1", "localhost", "::1", "testserver", urlsplit(public_url()).hostname,
                                      *([f"mq.{host}.internal"] if host else []), *filter(None, [lan_address()])}

    @contextlib.asynccontextmanager
    async def lifespan(app):
        async def monitor():
            ticks = 0
            while True:
                await asyncio.to_thread(store.mark_lost)
                if ticks % 12 == 0:
                    try:
                        await asyncio.to_thread(store.prune)
                    except Exception as exc:  # retention must not stop lost-job detection
                        print(f"Retention pruning failed: {exc!r}", file=sys.stderr, flush=True)
                ticks += 1
                await asyncio.sleep(5)
        task = asyncio.create_task(monitor())
        yield
        task.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await task

    app = FastAPI(title="Machine Queue", lifespan=lifespan, docs_url=None, redoc_url=None, openapi_url=None)
    app.state.store = store

    @app.middleware("http")
    async def security(request, call_next):
        host = request.url.hostname
        if host not in allowed_hosts:
            return JSONResponse({"detail": "Unrecognized host"}, status_code=400)
        origin = request.headers.get("origin")
        if origin and origin != f"{request.url.scheme}://{request.headers.get('host')}":
            return JSONResponse({"detail": "Cross-origin requests are forbidden"}, status_code=403)
        path = request.url.path
        blob_route = path == "/api/blobs" or path.startswith("/api/blobs/")
        if request.method in {"POST", "PUT", "PATCH"} and not blob_route:
            if int(request.headers.get("content-length", "0")) > 8_000_000:
                return JSONResponse({"detail": "Payload too large"}, status_code=413)
        if path.startswith("/api/"):
            auth = request.headers.get("authorization", "")
            identity = store.authenticate(auth[7:]) if auth.startswith("Bearer ") else None
            if not identity and request.scope.get("router_link") and request.headers.get("x-user"):
                # A person, named by this machine's Caddy on the people listener (people.py).
                # X-User is read nowhere else: on the API listener it never authorizes.
                try:
                    name = people.person(request.headers["x-user"])
                except people.Refused as exc:
                    return JSONResponse({"detail": str(exc)}, status_code=403)
                role = people.load(people_file).get(name)
                if not role:
                    return JSONResponse({"detail": f"{name} has no Machine Queue role"}, status_code=403)
                identity = {"name": "person:" + name, "role": role, "machine": None}
            if not identity and request.scope.get("machine_link") and request.headers.get("x-machine"):
                # Another machine's aggregator, named by this machine's Caddy on the machine listener.
                try:
                    name = people.machine(request.headers["x-machine"])
                except people.Refused as exc:
                    return JSONResponse({"detail": str(exc)}, status_code=403)
                role = people.load(machines_file).get(name)
                if not role:
                    return JSONResponse({"detail": f"{name} has no Machine Queue role"}, status_code=403)
                identity = {"name": "machine:" + name, "role": role, "machine": None}
            if not identity:
                return JSONResponse({"detail": "Bearer token required"}, status_code=401)
            request.state.identity = identity
            role = identity["role"]
            if path.startswith("/api/worker/"):
                if role != "worker":
                    return JSONResponse({"detail": "Worker credential required"}, status_code=403)
            elif path.startswith("/api/engine/"):
                if role != "engine":
                    return JSONResponse({"detail": "Engine credential required"}, status_code=403)
            elif role == "worker":
                return JSONResponse({"detail": "Worker credentials cannot access operator API"}, status_code=403)
            elif role == "engine" and not blob_route:
                return JSONResponse({"detail": "Engine credentials cannot access operator API"}, status_code=403)
            elif request.method != "GET" and role == "viewer":
                return JSONResponse({"detail": "Read-only credential"}, status_code=403)
        response = await call_next(request)
        response.headers.update({"X-Content-Type-Options": "nosniff", "X-Frame-Options": "DENY",
                                 "Referrer-Policy": "no-referrer", "Cache-Control": "no-store",
                                 "Content-Security-Policy": "default-src 'self'; script-src 'self'; style-src 'self'; connect-src 'self'; frame-ancestors 'none'; base-uri 'none'; form-action 'self'"})
        return response

    @app.exception_handler(Conflict)
    async def conflict(request, exc):
        return JSONResponse({"detail": str(exc)}, status_code=409)

    @app.exception_handler(ValueError)
    async def invalid(request, exc):
        return JSONResponse({"detail": str(exc)}, status_code=400)

    @app.exception_handler(KeyError)
    async def missing(request, exc):
        return JSONResponse({"detail": str(exc)}, status_code=404)

    @app.get("/")
    def index():
        return FileResponse(Path(__file__).parent / "static" / "index.html")

    @app.get("/static/{name}")
    def static(name: str):
        if name not in {"app.js", "style.css"}:
            raise HTTPException(404)
        return FileResponse(Path(__file__).parent / "static" / name)

    @app.get("/health")
    def health():
        return {"status": "ok"}

    @app.post("/pair")
    def redeem(body: dict):
        return {"token": store.redeem(str(body.get("code", "")))}

    @app.get("/api/whoami")
    def whoami(request: Request):
        """Who this request is, so the dashboard skips token entry for a person named by Caddy."""
        identity = request.state.identity
        return {"name": identity["name"], "role": identity["role"]}

    @app.get("/api/state")
    def state():
        return store.snapshot()

    @app.get("/api/shared-pools")
    def shared_pools():
        """Read-only fleet visibility; queue mutations stay on the owning coordinator."""
        import httpx
        from .aggregator import load
        try:
            cfg, token = load(DATA)
            response = httpx.get(f"http://127.0.0.1:{int(cfg.get('port', 8790))}/api/state",
                                 headers={"Authorization": "Bearer " + token}, timeout=10,
                                 trust_env=False)
            response.raise_for_status()
            fleet = response.json()
        except (OSError, ValueError, httpx.HTTPError):
            raise HTTPException(503, "Shared pool discovery is unavailable; local pools are still shown.")
        pools = [p for p in fleet.get("pools", []) if not p.get("machine")]
        keys = {(p["host"], p["id"]) for p in pools}
        return {"host": fleet["gateway_host"], "pools": pools,
                "engines": [e for e in fleet.get("engines", []) if (e["host"], e.get("pool")) in keys],
                "unreachable": [name for name, status in fleet.get("hosts", {}).items() if not status.get("online")]}

    @app.get("/api/jobs/{jid}")
    def get_job(jid: str):
        return store.get(jid)

    @app.post("/api/jobs", status_code=201)
    def submit(body: dict, request: Request):
        return store.submit(parse_spec(body), request.state.identity["name"])

    @app.post("/api/jobs/{jid}/ack")
    def ack(jid: str, request: Request):
        return store.ack(jid, request.state.identity["name"])

    @app.get("/api/pools")
    def pools():
        return store.pools()

    @app.get("/api/registry")
    def registry():
        return store.registry()

    # The same tools agents get through MCP (tools.py), for apps over plain HTTP.
    @app.get("/api/tools")
    def tools():
        return task_tools(store.registry())

    @app.get("/api/tools/{name}/targets")
    def tool_targets(name: str, requires: str | None = None, choice: bool = False):
        registry = store.registry()
        task = find_tool(task_tools(registry), name)["task"]
        return with_choice(targets(registry, store.pools(), task, parse_requires(requires)), choice)

    @app.post("/api/tools/{name}/targets")
    def call_targets(name: str, body: dict, choice: bool = False):
        """Where this call (a tool call's arguments) could run, with each offer's reasons when it cannot."""
        registry = store.registry()
        tools = task_tools(registry)
        _, spec = tool_spec(tools, name, body)
        return with_choice(targets(registry, store.pools(), spec["task"], spec.get("requires"), call=spec), choice)

    @app.post("/api/tools/{name}", status_code=201)
    def call_tool(name: str, body: dict, request: Request):
        _, spec = tool_spec(task_tools(store.registry()), name, body)
        return store.submit(parse_spec(spec), request.state.identity["name"])

    @app.post("/api/blobs", status_code=201)
    async def upload(request: Request):
        writer = store.blobs.writer()
        try:
            async for chunk in request.stream():
                writer.write(chunk)
            ref, size = writer.commit()
        except BlobTooLarge as exc:
            writer.abort()
            return JSONResponse({"detail": str(exc)}, status_code=413)
        except BaseException:
            writer.abort()
            raise
        await asyncio.to_thread(store.add_blob, ref, size, request.state.identity["name"])
        return {"blob": ref, "bytes": size}

    @app.get("/api/blobs/{ref}")
    def download(ref: str):
        if not store.blob_known(ref) or not store.blobs.exists(ref):
            raise HTTPException(404, "blob not found or pruned")
        return FileResponse(store.blobs.path(ref), media_type="application/octet-stream")

    @app.post("/api/jobs/{jid}/control")
    def control(jid: str, body: Action, request: Request):
        return store.control(jid, body.action, request.state.identity["name"], body.priority)

    @app.post("/api/pause")
    def pause(body: Pause, request: Request):
        store.pause(body.paused, request.state.identity["name"], body.machine, body.pool)
        return {"ok": True}

    @app.get("/api/services")
    def services():
        """What this machine's code sync service can restart, and what it has still to do."""
        from . import sync
        try:
            cfg = json.loads(sync.CONFIG.read_text(encoding="utf-8"))
            state = json.loads(sync.STATE.read_text(encoding="utf-8")) if sync.STATE.exists() else {}
        except (OSError, ValueError):
            raise HTTPException(409, "this machine has no code sync service (data/sync.json)")
        requested = sorted(json.loads(f.read_text(encoding="utf-8"))["action"] for f in sync.REQUESTS.glob("*.json")) \
            if sync.REQUESTS.is_dir() else []
        return {"services": sync.actions(cfg), "pending": state.get("pending", []), "requested": requested}

    @app.post("/api/services/restart", status_code=202)
    def restart_service(body: dict, request: Request):
        """Restart a service on this machine through its code sync service (its own session, never cutting work off)."""
        if request.state.identity["role"] not in ("operator", "admin"):
            raise HTTPException(403, "Operator required")
        from . import sync
        try:
            cfg = json.loads(sync.CONFIG.read_text(encoding="utf-8"))
        except (OSError, ValueError):
            raise HTTPException(409, "this machine has no code sync service (data/sync.json)")
        try:
            out = sync.request(str(body.get("service") or ""), request.state.identity["name"], cfg)
        except ValueError as exc:
            raise HTTPException(400, str(exc))
        return {**out, "note": "the machine's sync service runs it once nothing it would cut off is running "
                               "(see GET /api/services); dispatch ends as it was"}

    @app.post("/api/jobs/{jid}/reconcile")
    def reconcile(jid: str, body: dict, request: Request):
        if request.state.identity["role"] != "admin":
            raise HTTPException(403, "Admin required")
        store.reconcile(jid, request.state.identity["name"], body.get("note", ""))
        return store.get(jid)

    @app.post("/api/worker/heartbeat")
    def heartbeat(body: dict, request: Request):
        return store.heartbeat(request.state.identity["machine"], body)

    @app.post("/api/worker/claim")
    def claim(request: Request):
        return store.claim(request.state.identity["machine"])

    @app.post("/api/worker/jobs/{jid}/finish")
    def finish(jid: str, body: Completion, request: Request):
        store.finish(request.state.identity["machine"], jid, body.lease, body.state, body.result, body.log)
        return {"ok": True}

    @app.post("/api/worker/jobs/{jid}/log")
    def log(jid: str, body: dict, request: Request):
        store.append_log(request.state.identity["machine"], jid, body["lease"], str(body["log"])[-65536:])
        return {"ok": True}

    @app.post("/api/engine/register")
    def register(body: EngineRegistration, request: Request):
        store.register_engine(request.state.identity["machine"], body)
        return {"ok": True}

    @app.post("/api/engine/claim")
    async def engine_claim(request: Request, wait: float = 0):
        engine = request.state.identity["machine"]
        loop = asyncio.get_running_loop()
        deadline = loop.time() + min(max(wait, 0), 30)
        while True:
            version = store.version
            job = await asyncio.to_thread(store.claim_task, engine)
            remaining = deadline - loop.time()
            if job or remaining <= 0 or await request.is_disconnected():
                return job
            await asyncio.to_thread(store.wait_change, version, min(remaining, 5))

    @app.post("/api/engine/heartbeat")
    def engine_heartbeat(body: EngineBeat, request: Request):
        return store.engine_heartbeat(request.state.identity["machine"], body.pids,
                                      body.released.model_dump() if body.released else None)

    @app.post("/api/engine/jobs/{jid}/progress")
    def engine_progress(jid: str, body: Progress, request: Request):
        store.task_progress(request.state.identity["machine"], jid, body.lease, body.progress, body.log)
        return {"ok": True}

    @app.post("/api/engine/jobs/{jid}/finish")
    def engine_finish(jid: str, body: Completion, request: Request):
        store.finish_task(request.state.identity["machine"], jid, body.lease, body.state, body.result, body.log)
        return {"ok": True}

    return app
