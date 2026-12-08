"""The aggregator's faces on 127.0.0.1 (docs/POOLS-AND-GATEWAY.md, docs/PROTOCOL.md).

The core (aggregator.py) does the work; this file only translates. Both faces need the gateway token.

- REST: the queue's own HTTP API, made pool-aware.
  - `GET /api/pools`, `/api/registry`, `/api/state` merge every host's, each entry naming its `host`.
  - `GET /api/tools`, `GET /api/tools/{name}/targets?requires=`, `POST /api/tools/{name}`: the tool list
    every caller shares (tools.py), over every host. A tool call's `input_files` (local paths) go to the
    pool it runs in; with `wait_seconds` or `deliver_to` the reply waits for the job and delivers it.
    `POST /api/tools/{name}/targets` with a call's arguments checks it against every offer and says why
    each pool can or cannot take it (`?choice=1` adds whether the choice of where matters);
    `POST /api/tools/{name}/route` names the pool it would run in.
  - `POST /api/call`: the canonical call itself, `{tool, revision, args, ext, files, pool, requires, queue,
    follow}` (tools.canonical_call), for callers that build it directly.
  - `POST /api/jobs` sends a raw job to the host of its pool; `GET /api/jobs/{id}`, ack, control.
  - `POST /api/jobs/{id}/deliver` copies a job's outputs into a local folder and checks their SHA-256.
  - Blobs go to and come from a pool's host (`?pool=`).
- MCP over streamable HTTP at `/mcp` (mcp_http.py). `machine-queue mcp --gateway` is the stdio shim, over REST.
"""
import contextlib
import secrets

from fastapi import FastAPI, Request
from fastapi.responses import JSONResponse, StreamingResponse
from starlette.routing import Route

from .aggregator import Aggregator, HostError, Unreachable, load
from .config import log_config
from .mcp_http import MCPFace
from .tools import find_tool, parse_requires, with_choice

Gateway = Aggregator  # the name callers and tests have used
LOOPBACK = {"127.0.0.1", "localhost", "::1", "testserver"}


def create_gateway_app(gateway, token, mcp=True):
    face = MCPFace(gateway) if mcp else None

    @contextlib.asynccontextmanager
    async def lifespan(app):
        if face is None:
            yield
            return
        async with face.running():
            yield

    app = FastAPI(title="Machine Queue gateway", lifespan=lifespan, docs_url=None, redoc_url=None, openapi_url=None)

    @app.middleware("http")
    async def security(request, call_next):
        if request.url.hostname not in LOOPBACK:
            return JSONResponse({"detail": "Unrecognized host"}, status_code=400)
        if request.headers.get("origin"):
            return JSONResponse({"detail": "Cross-origin requests are forbidden"}, status_code=403)
        path = request.url.path
        if path.startswith("/api/") or path == "/mcp" or path.startswith("/mcp/"):
            auth = request.headers.get("authorization", "")
            if not secrets.compare_digest(auth, "Bearer " + token):
                return JSONResponse({"detail": "Bearer token required"}, status_code=401)
        return await call_next(request)

    @app.exception_handler(HostError)
    async def host_error(request, exc):
        return JSONResponse({"detail": exc.detail}, status_code=exc.status)

    @app.exception_handler(Unreachable)
    async def unreachable(request, exc):
        return JSONResponse({"detail": str(exc)}, status_code=503)

    @app.exception_handler(ValueError)
    async def invalid(request, exc):
        return JSONResponse({"detail": str(exc)}, status_code=400)

    @app.exception_handler(KeyError)
    async def missing(request, exc):
        return JSONResponse({"detail": str(exc).strip("'\"")}, status_code=404)

    if face is not None:
        app.router.routes.append(Route("/mcp", endpoint=face, methods=["GET", "POST", "DELETE"]))

    @app.get("/health")
    def health():
        return {"status": "ok", "host": gateway.own}

    @app.get("/api/pools")
    def pools():
        pools, errors = gateway.pools()
        return {"pools": pools, "unreachable": errors}

    @app.get("/api/registry")
    def registry():
        return gateway.registry()

    @app.get("/api/state")
    def state():
        return gateway.state()

    @app.get("/api/tools")
    def tools():
        return gateway.tools()

    @app.get("/api/tools/{name}/targets")
    def tool_targets(name: str, requires: str | None = None, choice: bool = False):
        return with_choice(gateway.targets(find_tool(gateway.tools(), name)["task"], parse_requires(requires)), choice)

    @app.post("/api/tools/{name}/targets")
    def call_targets(name: str, body: dict, choice: bool = False):
        return with_choice(gateway.call_targets(name, body), choice)

    @app.post("/api/tools/{name}/route")
    def call_route(name: str, body: dict):
        return gateway.route_call(name, body)

    @app.post("/api/tools/{name}", status_code=201)
    def call_tool(name: str, body: dict):
        return gateway.call_tool(name, body)

    @app.post("/api/call", status_code=201)
    def call(body: dict):
        return gateway.call(body)

    @app.get("/api/route")
    def route(task: str | None = None, pool: str | None = None, requires: str | None = None):
        chosen = gateway.route(task, pool, parse_requires(requires))
        return {"pool": chosen, "host": gateway._host_of(chosen) if chosen else gateway.own}

    @app.post("/api/jobs", status_code=201)
    def submit(body: dict):
        return gateway.submit(body)

    @app.get("/api/jobs/{gid}")
    def get_job(gid: str):
        return gateway.get(gid)

    @app.post("/api/jobs/{gid}/ack")
    def ack(gid: str):
        return gateway.ack(gid)

    @app.post("/api/jobs/{gid}/control")
    def control(gid: str, body: dict):
        return gateway.control(gid, body.get("action"), body.get("priority"))

    @app.post("/api/jobs/{gid}/deliver")
    def deliver(gid: str, body: dict):
        return gateway.deliver(gid, str(body.get("folder", "")))

    @app.post("/api/pause")
    def pause(body: dict):
        return gateway.pause(body.get("paused"), body.get("pool"), body.get("host"), body.get("machine"))

    @app.get("/api/services")
    def services(host: str):
        return gateway.services(host)

    @app.post("/api/services/restart", status_code=202)
    def restart_service(body: dict):
        return gateway.restart_service(str(body.get("service") or ""), str(body.get("host") or ""))

    @app.post("/api/blobs", status_code=201)
    async def upload(request: Request, pool: str | None = None):
        data = await request.body()  # inputs are bounded by each queue's blob_max_bytes
        return gateway.upload(data, pool)

    @app.get("/api/blobs/{ref}")
    def download(ref: str, pool: str):
        cm = gateway.blob(ref, pool)  # a pool, or a host for jobs with no pool
        r = cm.__enter__()
        if r.status_code >= 400:
            cm.__exit__(None, None, None)
            raise HostError(r.status_code, "blob not found or pruned")

        def body():
            try:
                yield from r.iter_bytes()
            finally:
                cm.__exit__(None, None, None)
        return StreamingResponse(body(), media_type="application/octet-stream")

    return app


def serve(data):
    import uvicorn
    cfg, token = load(data)
    gateway = Aggregator(cfg, data)
    try:
        uvicorn.run(create_gateway_app(gateway, token), host="127.0.0.1", port=cfg.get("port", 8790), access_log=False,
                    log_config=log_config())
    finally:
        gateway.close()
