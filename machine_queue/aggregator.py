"""The aggregator core: every host's queue behind one execution schema, with no transport of its own.

Faces sit on top and only translate: REST (gateway.py), MCP over streamable HTTP (mcp_http.py) and the
stdio MCP shim (mcp_server.py). Every tool call, whatever face it came through, becomes one canonical
call (tools.canonical_call):

    {tool, revision, args, ext, files, pool?, requires?, queue: {...queue fields}, follow: {wait_seconds, deliver_to}}

and the core routes it, uploads its files to the pool it runs in, submits it and follows the job.

Hosts: this host over plain loopback HTTP with a bearer token; every other host found on the LAN
(discovery.py, `"discovery": true`) or remembered in data/known-hosts.json, reached at
`https://mq.<id>.internal` through that machine's Caddy with this machine's certificate
(data/machine.crt, machine.key; server checked against data/home-root.crt). `hosts` in
gateway.json may also name hosts by hand (a fallback where multicast does not reach), and the
older `ssh` form (an SSH tunnel the aggregator keeps open) still works. A host that fails to connect
is skipped for a while, so a sleeping machine does not slow every request.

Routing (docs/POOLS-AND-GATEWAY.md): a task job naming no pool goes to this host's pool serving the task,
else the task's configured default, else the only free pool serving it, counting only pools with an engine
that has everything the job `requires`. Paid pools (with a budget limit) are never chosen by default. Job
IDs carry their pool (`worker-gpu:<uuid>`), so get, ack, control and deliver find the host; jobs with no
pool (from before pools existed) carry their host instead (`worker-gpu-host:<uuid>`).
"""
import contextlib
import hashlib
import json
import logging
import mimetypes
import socket
import ssl
import subprocess
import threading
import time
from pathlib import Path

import httpx

from .offers import choice
from .tools import WAIT_MAX_SECONDS, _base, canonical_call, call_spec, task_tools, targets

CACHE_SECONDS = 3
STATE_JOBS = 40
RETRY_DOWN_SECONDS = 30  # a host that failed to connect is skipped this long
CONNECT_SECONDS = 3
LOOKUP_RETRY_SECONDS = 0.3
log = logging.getLogger("machine_queue.gateway")
WAITING_SHOWN = 5  # queued or held jobs listed per host in state(); the rest are only counted
ACTIVE = ("running", "cancelling", "lost", "uncertain")
WAITING = ("queued", "held")
TERMINAL = ("succeeded", "failed", "cancelled")


class Unreachable(RuntimeError):
    pass


class HostError(Exception):
    def __init__(self, status, detail):
        super().__init__(detail)
        self.status, self.detail = status, detail


def holds_address(address):
    """Whether this machine has the address on one of its interfaces right now (a plugged-in cable)."""
    try:
        with socket.socket() as s:
            s.bind((address, 0))
        return True
    except OSError:
        return False


def machine_tls(data):
    """This machine's client certificate and the Home Root CA, for other hosts' machine sites."""
    ctx = ssl.create_default_context(cafile=str(data / "home-root.crt"))
    ctx.load_cert_chain(str(data / "machine.crt"), str(data / "machine.key"))
    return ctx


class Host:
    """One host's queue: over loopback HTTP, its machine site over HTTPS, or an SSH tunnel this process owns."""

    def __init__(self, name, cfg, data, client=None):
        self.name = name
        self.ssh = cfg.get("ssh")
        self.url = cfg.get("url")  # https://mq.<id>.internal: identity is the machine certificate
        # {"address": "198.51.100.2", "when_local": "198.51.100.1"}: a direct cable, used while this machine holds
        # when_local; the name in url still picks the site and checks its certificate. Else url, over the LAN.
        self.direct = cfg.get("direct")
        self.server = cfg.get("server")
        self.remote_port = cfg.get("remote_port", 8787)
        self.token = None if self.url else cfg.get("token") or (data / cfg["token_file"]).read_text(encoding="utf-8").strip()
        self.tls = machine_tls(data) if self.url and client is None else None
        self.client = client  # tests pass a client already bound to an app
        self.tunnel = None
        self.down_until = 0.0
        self.error = None
        self.failing_since = None  # when this host last stopped answering, for one log line each way
        self.port = None
        self.lock = threading.Lock()

    def _open_tunnel(self):
        with socket.socket() as s:
            s.bind(("127.0.0.1", 0))
            self.port = s.getsockname()[1]
        self.tunnel = subprocess.Popen(
            ["ssh", "-N", "-o", "BatchMode=yes", "-o", "ExitOnForwardFailure=yes", "-o", "ServerAliveInterval=15",
             "-o", "ServerAliveCountMax=3", "-L", f"127.0.0.1:{self.port}:127.0.0.1:{self.remote_port}", self.ssh],
            stdin=subprocess.DEVNULL, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
        deadline = time.monotonic() + 15
        while time.monotonic() < deadline:
            if self.tunnel.poll() is not None:
                break
            with contextlib.suppress(OSError), socket.create_connection(("127.0.0.1", self.port), timeout=1):
                return
            time.sleep(0.2)
        self.close()
        raise Unreachable(f"{self.name}: SSH tunnel to {self.ssh} did not open")

    def http(self):
        if self.client is not None:
            return self.client
        with self.lock:
            if self.ssh and (self.tunnel is None or self.tunnel.poll() is not None):
                self._open_tunnel()
            direct = self.url and self.direct and holds_address(self.direct["when_local"])
            base = (f"http://127.0.0.1:{self.port}" if self.ssh else
                    f"https://{self.direct['address']}" if direct else self.url or self.server)
            if getattr(self, "_client", None) is None or str(self._client.base_url).rstrip("/") != base.rstrip("/"):
                if getattr(self, "_client", None) is not None:
                    self._client.close()
                headers = {"Authorization": "Bearer " + self.token} if self.token else {}
                hooks = {}
                if direct:
                    name = httpx.URL(self.url).host
                    headers["Host"] = name
                    hooks["request"] = [lambda request: request.extensions.update(sni_hostname=name)]
                self._client = httpx.Client(base_url=base, headers=headers, verify=self.tls or True, trust_env=False,
                                            timeout=httpx.Timeout(60, connect=CONNECT_SECONDS), event_hooks=hooks)
            return self._client

    def request(self, method, path, **kwargs):
        if time.monotonic() < self.down_until:
            raise Unreachable(f"{self.name}: queue unreachable ({self.error}); retrying shortly")
        try:
            response = self._request(method, path, **kwargs)
        except Unreachable as exc:
            if self.failing_since is None:
                self.failing_since = time.monotonic()
                log.warning("%s stopped answering (%s %s): %s", self.name, method, path, exc)
            raise
        if self.failing_since is not None:
            log.warning("%s answering again after %.0f s", self.name, time.monotonic() - self.failing_since)
            self.failing_since = None
        return response

    def _request(self, method, path, **kwargs):
        # A connection that never opened sent nothing, so one retry through a fresh tunnel is safe.
        for attempt in (1, 2):
            try:
                response = self.http().request(method, path, **kwargs)
                self.error = None
                return response
            except (httpx.ConnectError, httpx.ConnectTimeout) as exc:
                if self.ssh and self.client is None and attempt == 1:
                    self.close()
                    continue
                if attempt == 1 and lookup_failed(exc):
                    time.sleep(LOOKUP_RETRY_SECONDS)  # home DNS drops the odd lookup (1 in 60 on WORKER-GPU)
                    continue
                self.error = str(exc) or type(exc).__name__
                self.down_until = time.monotonic() + RETRY_DOWN_SECONDS
                raise Unreachable(f"{self.name}: queue unreachable ({self.error})") from None
            except (httpx.RemoteProtocolError, httpx.ReadError) as exc:
                # A kept-alive connection the far end had closed. A read is safe to send again; a write
                # may have arrived, so it is reported, never resent.
                if method == "GET" and attempt == 1:
                    continue
                raise Unreachable(f"{self.name}: connection dropped ({exc}); "
                                  + ("check before sending again" if method != "GET" else "try again")) from None
            except httpx.TimeoutException as exc:
                # Connected but no answer in time (a busy host): never resent, a write may have arrived.
                raise Unreachable(f"{self.name}: no answer in time ({exc or type(exc).__name__}); "
                                  + ("check before sending again" if method != "GET" else "try again")) from None

    def stream(self, method, path, **kwargs):
        try:
            return self.http().stream(method, path, **kwargs)
        except httpx.ConnectError as exc:
            raise Unreachable(f"{self.name}: queue unreachable ({exc})") from None

    def close(self):
        if self.tunnel and self.tunnel.poll() is None:
            self.tunnel.terminate()
        self.tunnel = None
        if getattr(self, "_client", None) is not None:
            self._client.close()
            self._client = None


def lookup_failed(exc):
    """Whether a connection failed at looking up the host's name (nothing was sent)."""
    while exc is not None:
        if isinstance(exc, socket.gaierror):
            return True
        exc = exc.__cause__ or exc.__context__
    return False


def reply(response):
    if response.status_code >= 400:
        try:
            detail = response.json().get("detail", response.text)
        except ValueError:
            detail = response.text
        raise HostError(response.status_code, detail)
    return response.json()


class Aggregator:
    """Every host's queue as one. base_url is where the REST face serves blobs, for download links in jobs."""

    def __init__(self, cfg, data, clients=None):
        self.own = cfg["host"]
        self.data = data
        self.base_url = f"http://127.0.0.1:{cfg.get('port', 8790)}"
        self.defaults = cfg.get("defaults", {})
        self.hosts = {name: Host(name, hc, data, (clients or {}).get(name)) for name, hc in cfg["hosts"].items()}
        if self.own not in self.hosts:
            raise ValueError(f"the aggregator's own host {self.own} must be in its host list")
        self.static = set(self.hosts)
        self.registry_errors = {}  # {host: error} from the last registry fetch
        self.found = {}  # what discovery last said of each host: added/updated/removed, when
        self.seen_pools = self._read("known-pools.json")  # {pool: host} from each host's last answer, so a host that stops answering keeps its pools
        self._cache = {}
        self.discovery = None
        if cfg.get("discovery"):
            for name in self._known():
                self.add_host(name, remember=False)
            from .discovery import Discovery
            self.discovery = Discovery(on_change=self.discovered)

    # -- hosts found on the LAN --------------------------------------------

    def _read(self, name):
        try:
            return json.loads((self.data / name).read_text(encoding="utf-8"))
        except (FileNotFoundError, ValueError):
            return {}

    def _known(self):
        return self._read("known-hosts.json")

    def add_host(self, name, remember=True):
        """A host reached at its machine site; hosts named in gateway.json keep their own settings."""
        if name in self.hosts:
            return
        self.hosts[name] = Host(name, {"url": f"https://mq.{name}.internal"}, self.data)
        self._cache.clear()
        if remember:
            known = self._known()
            known[name] = {"url": f"https://mq.{name}.internal", "added": time.time()}
            (self.data / "known-hosts.json").write_text(json.dumps(known, indent=2) + "\n", encoding="utf-8")

    def discovered(self, event, peer):
        """Discovery's hint about a host. Announcements are not trusted: a host is used only through its
        machine site, whose certificate proves who it is. A removed host stays, so its job IDs resolve."""
        self.found[peer["id"]] = {"event": event, "at": time.time(), "addresses": peer.get("addresses")}
        if event != "removed":
            self.add_host(peer["id"])
            self.hosts[peer["id"]].down_until = 0.0  # it just spoke; try it again now
        self._cache.clear()

    def close(self):
        if self.discovery is not None:
            self.discovery.close()
        for host in list(self.hosts.values()):
            host.close()

    def _cached(self, key, fetch):
        hit = self._cache.get(key)
        if hit and time.monotonic() - hit[0] < CACHE_SECONDS:
            return hit[1]
        value = fetch()
        self._cache[key] = (time.monotonic(), value)
        return value

    def _each(self, path):
        """path's reply from every host: {host: reply}, and {host: error} for hosts that failed."""
        results, errors = {}, {}
        for name, host in list(self.hosts.items()):
            try:
                results[name] = reply(host.request("GET", path))
            except (Unreachable, HostError) as exc:
                errors[name] = str(exc)
        return results, errors

    # -- pools and routing ------------------------------------------------

    def pools(self):
        def fetch():
            results, errors = self._each("/api/pools")
            pools = [{**p, "host": name, "paid": "budget" in p["limits"]} for name, ps in results.items() for p in ps]
            seen = {k: v for k, v in self.seen_pools.items() if v not in results}
            seen.update({p["id"]: p["host"] for p in pools})
            if seen != self.seen_pools:
                self.seen_pools = seen
                with contextlib.suppress(OSError):
                    (self.data / "known-pools.json").write_text(json.dumps(seen, indent=2) + "\n", encoding="utf-8")
            return pools, errors
        return self._cached("pools", fetch)

    def pool(self, pool):
        for p in self.pools()[0]:
            if p["id"] == pool:
                return p
        self._cache.pop("pools", None)  # a pool added since the last look
        pools, errors = self.pools()
        for p in pools:
            if p["id"] == pool:
                return p
        host = self.seen_pools.get(pool)
        if host in errors:  # a pool whose host is not answering right now is not an unknown one
            raise Unreachable(f"pool {pool}: {errors[host]}")
        raise KeyError(f"unknown pool {pool}; known: " + ", ".join(sorted(p["id"] for p in self.pools()[0])))

    def registry(self):
        def fetch():
            results, self.registry_errors = self._each("/api/registry")
            merged = {}
            for name, tasks in results.items():
                for t in tasks:
                    entry = merged.setdefault(t["task"], {**t, "engines": []})
                    entry["engines"] += [{**e, "host": name} for e in t["engines"]]
            return [merged[k] for k in sorted(merged)]
        return self._cached("registry", fetch)

    def targets(self, task, requires=None, call=None):
        return targets(self.registry(), self.pools()[0], task, requires, self.own, call)

    def call_targets(self, name, arguments):
        """Where a tool call could run: each pool, whether an offer there takes it, and why not."""
        spec = call_spec(self.tools(), canonical_call(self.tools(), name, arguments))
        spec.setdefault("inputs", {}).update({n: "" for n in arguments.get("input_files") or {}})
        return self.targets(spec["task"], spec.get("requires"), spec)

    def route_call(self, name, arguments):
        """The pool a tool call would run in, routed by the whole call (its payload, ext and inputs)."""
        spec = call_spec(self.tools(), canonical_call(self.tools(), name, arguments))
        spec.setdefault("inputs", {}).update({n: "" for n in arguments.get("input_files") or {}})
        pool = self.route(spec["task"], spec.get("pool"), spec.get("requires"), spec)
        return {"pool": pool, "host": self._host_of(pool)}

    def route(self, task=None, pool=None, requires=None, call=None):
        """The pool a job runs in. Task jobs: named pool; else, when every fitting pool gives the same output,
        the fastest; else this host's, else the task's default, else the only free pool, among pools with an engine whose offer takes the call (a task
        spec) and has everything requires names. Command jobs: the named pool, else this host's own default."""
        if task is None:
            return pool and self.pool(pool)["id"]
        found = self.targets(task, requires, call)
        serving = [t["pool"] for t in found]
        if pool:
            if pool not in serving:
                down = self.registry_errors.get(self._host_of(pool))
                if down:
                    raise Unreachable(f"pool {pool}: {down}")
                raise ValueError(f"pool {pool} has no engine for {task}; pools serving it: {', '.join(serving) or 'none'}")
            target = next(t for t in found if t["pool"] == pool)
            if not target["fits"]:
                raise ValueError(f"no engine in {pool} takes this call: {'; '.join(target['reasons'])}")
            return pool
        fitting = [t for t in found if t["fits"] and not t["paid"]]
        picked = choice(found)
        if len(picked["classes"]) == 1 and picked["pick"]:
            return picked["pick"]  # the same output wherever it runs: the fastest (this host's, with no timings)
        own = [t["pool"] for t in fitting if t["host"] == self.own]
        if own:
            return own[0]
        default = self.defaults.get(_base(task)) or self.defaults.get(task)
        if default in [t["pool"] for t in fitting]:
            return default
        if len(fitting) == 1:
            return fitting[0]["pool"]
        if not found:
            raise ValueError(f"no pool serves {task}")
        if not fitting:
            raise ValueError("no free pool takes this call: " + " | ".join(f"{t['pool']}: {'; '.join(t['reasons'])}" for t in found))
        raise ValueError(f"name a pool for {task}: " + ", ".join(t["pool"] for t in fitting))

    def _host_of(self, pool):
        return self.pool(pool)["host"]

    def host_named(self, name):
        """The host a pool lives on, or the host itself when name is a host."""
        return self.hosts[name] if name in self.hosts else self.hosts[self._host_of(name)]

    def host_for_job(self, gid):
        """(host, prefix, id) for an aggregator job ID: <pool>:<id>, or <host>:<id> for a job with no pool."""
        prefix, sep, jid = gid.partition(":")
        if not sep:
            raise KeyError("job IDs here look like <pool>:<id> or <host>:<id>")
        return self.host_named(prefix), prefix, jid

    # -- the canonical call -----------------------------------------------

    def tools(self):
        return task_tools(self.registry(), gateway=True)

    def call_tool(self, name, arguments):
        """A tool call as a face receives it (name and arguments): made canonical, then run."""
        return self.call(canonical_call(self.tools(), name, arguments))

    def call(self, call):
        """Run one canonical call: route it, upload its files to the pool it runs in, submit, then follow the
        job for up to follow.wait_seconds, delivering its outputs to follow.deliver_to when it succeeds."""
        spec = call_spec(self.tools(), call)
        names = {**{n: "" for n in call.get("files") or {}}, **spec.get("inputs", {})}
        pool = spec["pool"] = self.route(spec["task"], spec.get("pool"), spec.get("requires"), {**spec, "inputs": names})
        for input_name, path in (call.get("files") or {}).items():
            path = Path(path).expanduser()
            if not path.is_absolute():
                raise ValueError(f"files.{input_name} needs an absolute path")
            host = self.hosts[self._host_of(pool)]
            blob = reply(host.request("POST", "/api/blobs", content=path.read_bytes(), headers={"Content-Type": "application/octet-stream"}))
            spec.setdefault("inputs", {})[input_name] = blob["blob"]
        job = self.submit(spec)
        follow = call.get("follow") or {}
        if follow.get("wait_seconds") or follow.get("deliver_to"):
            return self.follow(job["id"], follow.get("wait_seconds", 0), follow.get("deliver_to"))
        return job

    def follow(self, gid, wait_seconds=0, deliver_to=None):
        """The job after waiting up to wait_seconds for it to finish; with its outputs delivered to deliver_to
        (an absolute local folder) when it succeeded."""
        deadline = time.monotonic() + min(wait_seconds or 0, WAIT_MAX_SECONDS)
        job = self.get(gid)
        while job["state"] not in TERMINAL and time.monotonic() < deadline:
            time.sleep(1)
            job = self.get(gid)
        if deliver_to and job["state"] == "succeeded":
            job["delivery"] = self.deliver(gid, deliver_to)
        return job

    # -- jobs -------------------------------------------------------------

    def present(self, job, prefix, host=None):
        """A host's job as the aggregator shows it: pool-prefixed ID (host-prefixed with no pool) and
        download links on the REST face."""
        job = dict(job)
        prefix = job.get("pool") or prefix or host or self.own
        job["id"] = f"{prefix}:{job['id']}"
        job["host"] = self.host_named(prefix).name
        pool = prefix
        for artifact in (job.get("result") or {}).get("artifacts", []) or []:
            if artifact.get("locations"):
                artifact["locations"] = {**artifact["locations"],
                                         "http": f"{self.base_url}/api/blobs/{artifact['blob']}?pool={pool}"}
        return job

    def submit(self, spec):
        if spec.get("version") == 2:
            pool = self.route(spec.get("task"), spec.get("pool"), spec.get("requires"), spec)
            spec = {**spec, "pool": pool}
        else:
            pool = self.route(None, spec.get("pool"))
        host = self.hosts[self._host_of(pool)] if pool else self.hosts[self.own]
        job = reply(host.request("POST", "/api/jobs", json=spec))
        return self.present(job, pool, host.name)

    def get(self, gid):
        host, pool, jid = self.host_for_job(gid)
        return self.present(reply(host.request("GET", f"/api/jobs/{jid}")), pool)

    def forward(self, gid, action, body=None):
        host, pool, jid = self.host_for_job(gid)
        return self.present(reply(host.request("POST", f"/api/jobs/{jid}/{action}", json=body)), pool)

    def ack(self, gid):
        return self.forward(gid, "ack")

    def control(self, gid, action, priority=None):
        return self.forward(gid, "control", {"action": action, "priority": priority})

    def pause(self, paused, pool=None, host=None, machine=None):
        if pool:
            target = self.host_named(pool)
        elif host:
            target = self.hosts[host]
        else:
            raise ValueError("name a pool or a host to pause")
        reply(target.request("POST", "/api/pause", json={"paused": bool(paused), "pool": pool, "machine": machine}))
        return {"ok": True}

    def restart_service(self, service, host):
        """Ask a host's Machine Queue to restart one of its services (its code sync service runs it)."""
        if host not in self.hosts:
            raise ValueError(f"name a host: {', '.join(sorted(self.hosts))}")
        return reply(self.hosts[host].request("POST", "/api/services/restart", json={"service": service}))

    def services(self, host):
        if host not in self.hosts:
            raise ValueError(f"name a host: {', '.join(sorted(self.hosts))}")
        return reply(self.hosts[host].request("GET", "/api/services"))

    def upload(self, data, pool=None):
        """Store an input file in the queue of the pool that will run the job (default: this host's)."""
        host = self.hosts[self._host_of(pool)] if pool else self.hosts[self.own]
        # the body goes in one write: allow it time at a slow tunnel's pace (about 19 MB/s measured to WORKER-GPU)
        timeout = httpx.Timeout(60, connect=CONNECT_SECONDS, write=max(60, len(data) / 4_000_000))
        return reply(host.request("POST", "/api/blobs", content=data, timeout=timeout,
                                  headers={"Content-Type": "application/octet-stream"}))

    def blob(self, ref, pool):
        """A context manager streaming a blob from the host of pool (or a host, for jobs with no pool)."""
        return self.host_named(pool).stream("GET", f"/api/blobs/{ref}")

    def fetch(self, ref, gid):
        """A small blob's bytes, from the host that ran job gid (for previews)."""
        with self.blob(ref, gid.partition(":")[0]) as r:
            if r.status_code >= 400:
                raise HostError(r.status_code, "blob not found or pruned")
            return r.read()

    def deliver(self, gid, folder):
        """Copy a job's available outputs into folder, checking each against its sha256 reference."""
        folder = Path(folder).expanduser()
        if not folder.is_absolute():
            raise ValueError("deliver needs an absolute folder")
        host, pool, jid = self.host_for_job(gid)
        job = reply(host.request("GET", f"/api/jobs/{jid}"))
        if job.get("state") != "succeeded":
            raise ValueError(f"job is {job.get('state')}; only succeeded jobs have outputs to deliver")
        folder.mkdir(parents=True, exist_ok=True)
        delivered = []
        for i, artifact in enumerate((job.get("result") or {}).get("artifacts", [])):
            if not artifact.get("available"):
                delivered.append({"blob": artifact["blob"], "role": artifact.get("role"), "error": "not available (pruned)"})
                continue
            ext = mimetypes.guess_extension(artifact.get("mime", "")) or ""
            target = folder / f"{jid[:8]}-{i}-{artifact.get('role', 'output')}{ext}"
            partial = target.with_name(target.name + ".part")
            digest = hashlib.sha256()
            with host.stream("GET", f"/api/blobs/{artifact['blob']}") as r:
                if r.status_code >= 400:
                    raise HostError(r.status_code, f"download failed for {artifact['blob']}")
                with partial.open("wb") as out:
                    for chunk in r.iter_bytes():
                        digest.update(chunk)
                        out.write(chunk)
            if "sha256:" + digest.hexdigest() != artifact["blob"]:
                partial.unlink(missing_ok=True)
                raise ValueError(f"checksum mismatch for {artifact['blob']}; nothing kept")
            partial.replace(target)
            delivered.append({"path": str(target), "blob": artifact["blob"], "role": artifact.get("role"),
                              "mime": artifact.get("mime"), "bytes": target.stat().st_size})
        return {"job": f"{pool}:{jid}", "delivered": delivered,
                "next_steps": "Outputs are in place and verified; call ack_job so the queue may delete its copies."}

    def state(self):
        """A compact view of every host for queue_status: pools, machines, engines, every active job, a count
        of waiting jobs per host with the newest few, and recent finished jobs."""
        results, errors = self._each("/api/state")
        out = {"gateway_host": self.own, "hosts": {}, "pools": [], "machines": [], "engines": [], "waiting": {}, "jobs": []}
        for name in list(self.hosts):
            out["hosts"][name] = {"online": name in results, **({"error": errors[name]} if name in errors else {}),
                                  **({"lan": self.found[name]["event"]} if name in self.found else {})}
        for name, s in results.items():
            out["hosts"][name]["paused"] = s.get("paused")
            out["pools"] += [{**p, "host": name} for p in s.get("pools", [])]
            out["machines"] += [{"id": m["id"], "host": name, "online": m["online"], "paused": m["paused"],
                                 "gpu_blockers": m["report"].get("gpu_blockers"), "gpu_held_warm_by": m.get("gpu_held_warm_by")}
                                for m in s.get("machines", [])]
            out["engines"] += [{**e, "host": name} for e in s.get("engines", [])]
            waiting, finished = {}, 0
            for j in s.get("jobs", []):  # newest first
                if j["state"] in WAITING:
                    waiting[j["state"]] = waiting.get(j["state"], 0) + 1
                    if sum(waiting.values()) > WAITING_SHOWN:
                        continue
                elif j["state"] not in ACTIVE:
                    finished += 1
                    if finished > STATE_JOBS:
                        continue
                out["jobs"].append({"id": f"{j.get('pool') or j['spec'].get('pool') or name}:{j['id']}", "host": name,
                                    "name": j["spec"].get("name"), "task": j.get("task"), "state": j["state"],
                                    "progress": (j.get("progress") or {}).get("message"), "waiting": j.get("waiting"),
                                    "created": j["created"]})
            if waiting:
                out["waiting"][name] = {**waiting, "listed": min(sum(waiting.values()), WAITING_SHOWN)}
        out["jobs"].sort(key=lambda j: -j["created"])
        return out


def load(data):
    cfg = json.loads((data / "gateway.json").read_text(encoding="utf-8"))
    token = (data / cfg.get("token_file", "gateway.token")).read_text(encoding="utf-8").strip()
    return cfg, token
