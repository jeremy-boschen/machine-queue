"""ComfyUI manager: the one owner of every ComfyUI install on this machine.

Engines (and anything else that needs ComfyUI) are its clients. A client acquires a lease on an install
for a stack; the manager starts ComfyUI if needed, waits until it answers, and keeps it healthy while
leases are held. Nothing else starts, stops or kills ComfyUI.

- Ownership: each install runs as this process's child (owned_process: a job object on Windows, a
  process group elsewhere). A port already taken by something the manager did not start is reported,
  never killed.
- Health: /system_stats every few seconds; a process that exits is restarted while it is wanted, a
  server that stops answering, or a running prompt with no output and no change for hang_seconds,
  is restarted with the reason logged. Each start has a new generation id, so a client can tell its
  prompt died with the old process.
- Memory: an install with no leases stops after idle_stop_seconds; acquiring for a different stack
  restarts an idle install (restart_on_stack_change), and a client answering the queue's release request
  stops it outright (release with stop). All transitions of one install run on its own thread, in
  order, so two clients never race a start against a stop.

Configuration: data/comfy-manager.json (see examples/comfy-manager.json). HTTP on loopback, bearer token
from token_file (created on first start). Standard library only.

    python -m machine_queue.comfy_manager serve
    python -m machine_queue.comfy_manager status | restart <install> [reason] | stop <install> [reason]
"""
import argparse
import collections
import hmac
import json
import os
import secrets
import socket
import sys
import threading
import time
import urllib.error
import urllib.request
import uuid
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

from .owned_process import OwnedProcess, StopNotVerified, start_stamp, stop_recorded_group

DATA = Path(os.environ.get("MQ_DATA", Path(__file__).resolve().parent.parent / "data"))
CONFIG = DATA / "comfy-manager.json"
DEFAULT_PORT = 8791

INSTALL_DEFAULTS = {
    "host": "127.0.0.1",
    "startup_timeout": 300,          # seconds from start until /system_stats answers
    "stop_timeout": 30,
    "health_seconds": 5,             # how often a running install is checked
    "health_timeout": 10,            # one /system_stats call
    "health_failures": 3,            # consecutive unanswered checks that make a hang
    "hang_seconds": 900,             # a running prompt with no output and no change this long is a hang
    "idle_stop_seconds": 300,        # no leases this long: stop, freeing all its memory
    "restart_on_stack_change": True,  # an idle install acquired for another stack starts fresh
    "lease_seconds": 60,             # a lease not renewed this long is dropped (clients renew every 20 s)
    "crash_limit": 5,                # unplanned exits within crash_window before giving up until asked again
    "crash_window": 600,
}

ACTIVE = ("starting", "ready")


def log(*parts):
    print(time.strftime("%Y-%m-%d %H:%M:%S"), "[comfy-manager]", *parts, file=sys.stderr, flush=True)


class InstallError(RuntimeError):
    pass


class Install:
    def __init__(self, name, cfg, state_dir):
        self.name = name
        self.cfg = {**INSTALL_DEFAULTS, **cfg}
        for key in ("argv", "port"):
            if key not in self.cfg:
                raise ValueError(f"install {name}: {key} is required")
        if self.cfg["host"] not in ("127.0.0.1", "localhost", "::1"):
            raise ValueError(f"install {name}: ComfyUI must listen on loopback")
        self.url = f"http://{self.cfg['host']}:{self.cfg['port']}"
        self.state_file = Path(state_dir) / f"comfy-manager-{name}.json"
        self.cond = threading.Condition()
        self.actions = collections.deque()
        self.working = False  # an action is being performed (the install thread holds it)
        self.state = "stopped"
        self.error = None
        self.proc = None
        self.generation = None
        self.stack = None
        self.leases = {}
        self.unleased_since = time.monotonic()
        self.started_at = None
        self.ready_at = None
        self.last_output = time.monotonic()
        self.running_prompt = None
        self.prompt_since = None
        self.health_failures = 0
        self.crashes = collections.deque()
        self.events = collections.deque(maxlen=60)
        self.restarts = 0
        self.last_restart = None
        self.closed = False
        self._log_handle = None
        self.thread = threading.Thread(target=self._run, name=f"install-{name}", daemon=True)

    # -- events and log ---------------------------------------------------

    def note(self, text):
        self.events.append({"at": time.time(), "text": text, "generation": self.generation})
        log(f"{self.name}: {text}")
        self._write_log(f"[comfy-manager {time.strftime('%Y-%m-%d %H:%M:%S')}] {text}\n".encode())

    def _write_log(self, data):
        path = self.cfg.get("log")
        if not path:
            return
        try:
            if self._log_handle is None:
                Path(path).parent.mkdir(parents=True, exist_ok=True)
                self._log_handle = open(path, "ab", buffering=0)
            self._log_handle.write(data)
        except OSError:
            self._log_handle = None

    def _output(self, chunk):
        self.last_output = time.monotonic()
        self._write_log(chunk)

    # -- ComfyUI over HTTP ------------------------------------------------

    def _get(self, path, timeout):
        opener = urllib.request.build_opener(urllib.request.ProxyHandler({}))
        with opener.open(self.url + path, timeout=timeout) as r:
            return json.loads(r.read())

    def _answers(self):
        try:
            self._get("/system_stats", self.cfg["health_timeout"])
            return True
        except (OSError, ValueError):
            return False

    def _port_taken(self):
        try:
            with socket.create_connection((self.cfg["host"], self.cfg["port"]), timeout=1):
                return True
        except OSError:
            return False

    # -- the install thread: every transition happens here, in order ------

    def start_thread(self):
        self._stop_recorded()
        self.thread.start()

    def _run(self):
        while True:
            with self.cond:
                if not self.actions and not self.closed:
                    self.cond.wait(self.cfg["health_seconds"])
                if self.closed:
                    break
                action = self.actions.popleft() if self.actions else None
                self.working = True  # until this action or check is done; waits settle after it
            try:
                if action:
                    self._perform(*action)
                else:
                    self._monitor()
            except Exception as exc:  # never let the install thread die
                self.note(f"internal error: {type(exc).__name__}: {exc}")
            finally:
                with self.cond:
                    self.working = False
                    self.cond.notify_all()
        self._halt("manager shutting down")

    def enqueue(self, kind, reason, fence=None):
        with self.cond:
            self.actions.append((kind, reason, fence))
            self.cond.notify_all()

    def _perform(self, kind, reason, fence):
        if kind == "restart" and fence is not None and fence != self.generation:
            return  # aimed at an instance that is already gone
        if kind == "start":
            if self.state not in ACTIVE:
                self._start(reason)
        elif kind == "restart":
            self.restarts += 1
            self.last_restart = {"at": time.time(), "reason": reason, "generation": self.generation}
            self._halt(f"restart: {reason}")
            if self.state == "stopped":
                self._start(f"restart: {reason}")
        elif kind == "stop":
            self._halt(reason, if_idle=fence == "if-idle")

    def _set(self, state, error=None):
        with self.cond:
            self.state, self.error = state, error
            self.cond.notify_all()

    def _start(self, reason):
        if self.proc is not None:  # an earlier stop was not verified: never run two
            self._halt("before starting again")
            if self.proc is not None:
                return
        if self._port_taken():
            self._set("blocked", f"port {self.cfg['port']} is already in use by a process this manager did not start; "
                                 "stop it (it is not killed here)")
            self.note(self.error)
            return
        env = {**os.environ, **{k: str(v) for k, v in (self.cfg.get("env") or {}).items()}}
        for key, path in (self.cfg.get("env_files") or {}).items():
            try:
                env[key] = Path(path).read_text(encoding="utf-8").strip()
            except OSError:
                pass  # optional secrets; never logged
        env.setdefault("PYTHONUNBUFFERED", "1")
        with self.cond:
            self.generation = uuid.uuid4().hex[:12]
            self.state, self.error = "starting", None
            self.started_at, self.ready_at = time.time(), None
            self.running_prompt, self.prompt_since, self.health_failures = None, None, 0
            self.cond.notify_all()
        self.note(f"starting ({reason})")
        try:
            self.proc = OwnedProcess(self.cfg["argv"], cwd=self.cfg.get("cwd"), env=env, on_output=self._output)
        except OSError as exc:
            self.proc = None
            self._set("failed", f"could not start: {exc}")
            self.note(self.error)
            return
        self._record()
        deadline = time.monotonic() + self.cfg["startup_timeout"]
        while time.monotonic() < deadline:
            if self.proc.poll() is not None:
                code = self.proc.poll()
                self._reap(f"exited with code {code} while starting")
                self._crash(f"exited with code {code} while starting", retry=False)
                return
            if self._answers():
                with self.cond:
                    self.state, self.ready_at = "ready", time.time()
                    self.last_output = time.monotonic()
                    self.cond.notify_all()
                self.note(f"ready (pid {self.proc.pid}, generation {self.generation}, "
                          f"{time.time() - self.started_at:.0f} s)")
                return
            with self.cond:
                if self.closed:
                    return
                if any(a[0] in ("stop", "restart") for a in self.actions):
                    return  # the next action halts it
            time.sleep(0.5)
        self._halt(f"no answer within {self.cfg['startup_timeout']} s of starting")
        self._set("failed", f"ComfyUI did not answer within {self.cfg['startup_timeout']} s of starting")

    def _halt(self, reason, if_idle=False):
        """Verified stop of the running instance, if any. Leaves state stopped, or failed if unverified.
        With if_idle, does nothing when a lease is held (checked under the lock, so a lease taken at the
        same moment either sees "stopping" and waits for a fresh start, or keeps the instance)."""
        with self.cond:
            if if_idle and self.leases:
                return
            if self.proc is None:
                if self.state != "failed" or reason.startswith("restart"):
                    self.state, self.error = "stopped", None
                    self.cond.notify_all()
                return
            self.state = "stopping"
            self.cond.notify_all()
        self.note(f"stopping ({reason})")
        try:
            self.proc.stop(self.cfg["stop_timeout"])
        except StopNotVerified as exc:
            self._set("failed", f"stop not verified: {exc}; not starting another instance")
            self.note(self.error)
            return
        deadline = time.monotonic() + self.cfg["stop_timeout"]
        while self._port_taken() and time.monotonic() < deadline:
            time.sleep(0.2)
        self.proc = None
        self._record()
        with self.cond:
            self.state, self.error = "stopped", None
            self.unleased_since = time.monotonic()
            self.cond.notify_all()
        self.note("stopped")

    def _reap(self, why):
        """The main process exited on its own: make sure nothing it started lives on, then forget it."""
        try:
            self.proc.stop(self.cfg["stop_timeout"])
        except StopNotVerified as exc:
            self._set("failed", f"{why}; descendants did not stop: {exc}")
            self.note(self.error)
            return False
        self.proc = None
        self._record()
        return True

    def _crash(self, why, retry=True):
        now = time.monotonic()
        self.crashes.append(now)
        while self.crashes and now - self.crashes[0] > self.cfg["crash_window"]:
            self.crashes.popleft()
        self.note(why)
        if self.state == "failed":
            return
        if len(self.crashes) >= self.cfg["crash_limit"]:
            self._set("failed", f"{why}; {len(self.crashes)} unplanned exits in {self.cfg['crash_window']} s, "
                                "not restarting until asked")
            self.note(self.error)
        elif retry:
            self._set("stopped")
            self.restarts += 1
            self.last_restart = {"at": time.time(), "reason": why, "generation": self.generation}
            self._start(f"recovering: {why}")
        else:
            self._set("failed", why)

    def _monitor(self):
        now = time.monotonic()
        with self.cond:
            expired = [lid for lid, lease in self.leases.items() if lease["expires"] < now]
            for lid in expired:
                lease = self.leases.pop(lid)
                self.note(f"lease of {lease['client']} expired")
            if expired and not self.leases:
                self.unleased_since = now
            state, leased = self.state, bool(self.leases)
        if state != "ready" or self.proc is None:
            return
        if self.proc.poll() is not None:
            code = self.proc.poll()
            if self._reap(f"exited with code {code}"):
                self._crash(f"exited with code {code}")
            return
        try:
            queue = self._get("/queue", self.cfg["health_timeout"])
            self._get("/system_stats", self.cfg["health_timeout"])
            self.health_failures = 0
        except (OSError, ValueError) as exc:
            try:
                code = self.proc.proc.wait(timeout=2)  # a process on its way out refuses connections first
            except Exception:
                code = None
            if code is not None:
                if self._reap(f"exited with code {code}"):
                    self._crash(f"exited with code {code}")
                return
            self.health_failures += 1
            if self.health_failures >= self.cfg["health_failures"]:
                self._hang(f"hung: not answering ({self.health_failures} checks failed: {exc})")
            return
        running = [r[1] for r in queue.get("queue_running", [])]
        busy = bool(running or queue.get("queue_pending"))
        prompt = running[0] if running else None
        if prompt != self.running_prompt:
            self.running_prompt, self.prompt_since = prompt, now
        if prompt is not None:
            quiet = now - max(self.prompt_since, self.last_output)
            if quiet > self.cfg["hang_seconds"]:
                self._hang(f"hung: prompt {prompt} made no progress for {quiet:.0f} s")
            return
        if not leased and not busy and now - self.unleased_since > self.cfg["idle_stop_seconds"]:
            self._halt(f"idle for {self.cfg['idle_stop_seconds']} s without leases", if_idle=True)

    def _hang(self, why):
        self.restarts += 1
        self.last_restart = {"at": time.time(), "reason": why, "generation": self.generation}
        self.note(why)
        self._halt(f"restart: {why}")
        if self.state == "stopped":
            self._start(f"recovering: {why}")

    # -- ownership across manager restarts (POSIX) -------------------------

    def _record(self):
        try:
            if self.proc is None:
                self.state_file.unlink(missing_ok=True)
            else:
                self.state_file.write_text(json.dumps({"pid": self.proc.pid, "stamp": start_stamp(self.proc.pid)}))
        except OSError:
            pass

    def _stop_recorded(self):
        try:
            recorded = json.loads(self.state_file.read_text())
        except (OSError, ValueError):
            return
        if os.name == "nt":  # the job object ended it with the earlier manager
            self.state_file.unlink(missing_ok=True)
            return
        if recorded.get("pid") and stop_recorded_group(recorded["pid"], recorded.get("stamp"), self.cfg["stop_timeout"]):
            self.note(f"stopped the instance an earlier manager left running (pid {recorded['pid']})")
            self.state_file.unlink(missing_ok=True)

    # -- client operations (HTTP threads) ---------------------------------

    def _lease_view(self, lid):
        lease = self.leases.get(lid)
        return {"lease": lid, "install": self.name, "url": self.url, "state": self.state, "error": self.error,
                "ready": self.state == "ready", "generation": self.generation if self.state == "ready" else None,
                "pid": self.proc.pid if self.proc and self.state in ACTIVE else None,
                "stack": lease and lease["stack"]}

    def acquire(self, stack, client, wait=30, lid=None):
        """Lease the install for a stack; start it if needed and wait up to `wait` s for it to answer."""
        wait = max(0, min(float(wait), 120))
        with self.cond:
            if lid and lid not in self.leases:
                lid = None  # expired or from an earlier manager: lease again
            pending = [a[0] for a in self.actions]
            if lid is None:
                lid = secrets.token_urlsafe(16)
                fresh = (self.state == "ready" and not self.leases and self.stack not in (None, stack)
                         and self.cfg["restart_on_stack_change"] and "restart" not in pending)
                self.leases[lid] = {"client": str(client)[:80], "stack": str(stack)[:40], "acquired": time.time(),
                                    "expires": time.monotonic() + self.cfg["lease_seconds"]}
                if fresh:
                    self.actions.append(("restart", f"stack {self.stack} -> {stack}", self.generation))
                    pending.append("restart")
                self.stack = stack
            else:
                self.leases[lid]["expires"] = time.monotonic() + self.cfg["lease_seconds"]
            if self.state not in ACTIVE and "start" not in pending and "restart" not in pending:
                if self.state in ("failed", "blocked"):
                    self.crashes.clear()  # being asked again is the operator's "try again"
                self.actions.append(("start", f"acquired by {client} for {stack}", None))
            self.cond.notify_all()
            deadline = time.monotonic() + wait
            while True:
                if self.state in ("ready", "failed", "blocked") and not self.actions and not self.working:
                    break
                left = deadline - time.monotonic()
                if left <= 0:
                    break
                self.cond.wait(min(left, 1))
            return self._lease_view(lid)

    def retry_failed(self, client):
        with self.cond:
            if self.state in ("failed", "blocked") and self.proc is None and not self.actions:
                self.crashes.clear()
                self.actions.append(("start", f"retry requested by {client}", None))
                self.cond.notify_all()

    def renew(self, lid):
        with self.cond:
            lease = self.leases.get(lid)
            if not lease:
                raise KeyError("no such lease")
            lease["expires"] = time.monotonic() + self.cfg["lease_seconds"]
            return self._lease_view(lid)

    def release(self, lid, stop=False, reason=None):
        """Drop a lease. With stop, also stop the install now unless another lease holds it."""
        with self.cond:
            lease = self.leases.pop(lid, None)
            if lease is None and lid:
                raise KeyError("no such lease")
            if not self.leases:
                self.unleased_since = time.monotonic()
            holders = sorted({v["client"] for v in self.leases.values()})
        if lease:
            self.note(f"released by {lease['client']}" + (" (stop)" if stop else ""))
        if not stop:
            return {"released": True, "stopped": self.state == "stopped", "held_by": holders}
        if holders:
            return {"released": True, "stopped": False, "held_by": holders}
        return self.stop(reason or f"released by {lease['client'] if lease else 'a client'} with stop", if_idle=True)

    def forget(self, client):
        """Drop the leases a client holds: a client starting again calls this, so leases its earlier process
        held (it was killed or restarted) do not hold the install until they expire."""
        with self.cond:
            gone = [lid for lid, lease in self.leases.items() if lease["client"] == client]
            for lid in gone:
                del self.leases[lid]
            if gone and not self.leases:
                self.unleased_since = time.monotonic()
        if gone:
            self.note(f"forgot {len(gone)} lease(s) of {client} from its earlier process")
        return {"forgotten": len(gone)}

    def stop(self, reason, if_idle=False, wait=60):
        with self.cond:
            if if_idle and self.leases:
                return {"released": True, "stopped": False, "held_by": sorted({v["client"] for v in self.leases.values()})}
            self.actions.append(("stop", reason, "if-idle" if if_idle else None))
            self.cond.notify_all()
            deadline = time.monotonic() + wait
            while (self.actions or self.working) and time.monotonic() < deadline:
                self.cond.wait(1)
            return {"released": True, "stopped": self.state == "stopped" and not self.actions,
                    "state": self.state, "error": self.error, "held_by": sorted({v["client"] for v in self.leases.values()})}

    def restart(self, reason, generation=None, wait=0):
        with self.cond:
            if generation is not None and generation != self.generation:
                return self.status()
            self.actions.append(("restart", reason, generation))
            self.cond.notify_all()
        if wait:
            self.wait_settled(wait)
        return self.status()

    def wait_settled(self, wait):
        with self.cond:
            deadline = time.monotonic() + wait
            while (self.actions or self.working) and time.monotonic() < deadline:
                self.cond.wait(1)

    def suspect(self, generation, reason, wait=60):
        """A client lost its prompt on `generation`. Reports whether that instance is gone (restarted or
        exited), checking its health right away and restarting it when it does not answer."""
        with self.cond:
            current = self.generation if self.state in ACTIVE else None
        if generation != current or current is None:
            self.wait_settled(wait)
            return {"restarted": True, "reason": (self.last_restart or {}).get("reason") or f"instance {generation} is gone",
                    **self.status()}
        alive = self.proc is not None and self.proc.poll() is None
        if alive and self._answers():
            return {"restarted": False, **self.status()}
        why = f"hung: reported by a client ({reason[:200]}) and not answering" if alive else "exited (reported by a client)"
        self.restart(why, generation=generation)
        self.wait_settled(wait)
        return {"restarted": True, "reason": why, **self.status()}

    def _pids(self):
        """The tree's process ids, cached briefly: the queue's engines ask every few seconds."""
        now = time.monotonic()
        cached = getattr(self, "_pid_cache", None)
        if cached and cached[0] is self.proc and now - cached[1] < 2:
            return cached[2]
        pids = self.proc.pids()
        self._pid_cache = (self.proc, now, pids)
        return pids

    def status(self):
        with self.cond:
            return {"install": self.name, "url": self.url, "state": self.state, "error": self.error,
                    "generation": self.generation if self.state in ACTIVE else None,
                    "pid": self.proc.pid if self.proc and self.state in ACTIVE + ("stopping",) else None,
                    "pids": self._pids() if self.proc and self.state in ACTIVE + ("stopping",) else [],
                    "stack": self.stack, "started_at": self.started_at, "ready_at": self.ready_at,
                    "restarts": self.restarts, "last_restart": self.last_restart,
                    "running_prompt": self.running_prompt,
                    "leases": [{"client": v["client"], "stack": v["stack"], "acquired": v["acquired"]} for v in self.leases.values()],
                    "idle_stop_seconds": self.cfg["idle_stop_seconds"], "events": list(self.events)[-20:]}

    def close(self):
        with self.cond:
            self.closed = True
            self.cond.notify_all()
        self.thread.join(timeout=self.cfg["stop_timeout"] + 10)


class Manager:
    def __init__(self, cfg, state_dir=None):
        self.cfg = cfg
        state_dir = Path(state_dir or DATA)
        state_dir.mkdir(parents=True, exist_ok=True)
        self.installs = {name: Install(name, icfg, state_dir) for name, icfg in (cfg.get("installs") or {}).items()}
        if not self.installs:
            raise ValueError("comfy-manager configuration names no installs")
        self.token = cfg.get("token") or load_token(Path(cfg.get("token_file") or state_dir / "comfy-manager.token"))

    def install(self, name):
        if name not in self.installs:
            raise KeyError(f"no install named {name!r}")
        return self.installs[name]

    def by_lease(self, lid):
        for inst in self.installs.values():
            if lid in inst.leases:
                return inst
        raise KeyError("no such lease")

    def start(self):
        for inst in self.installs.values():
            inst.start_thread()

    def close(self):
        for inst in self.installs.values():
            inst.close()

    def status(self):
        return {"installs": {name: inst.status() for name, inst in self.installs.items()}}


def load_token(path):
    path = Path(path)
    try:
        token = path.read_text(encoding="utf-8").strip()
        if token:
            return token
    except FileNotFoundError:
        pass
    path.parent.mkdir(parents=True, exist_ok=True)
    token = secrets.token_urlsafe(32)
    fd = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
    with os.fdopen(fd, "w", encoding="utf-8") as f:
        f.write(token)
    return token


def make_handler(manager):
    class Handler(BaseHTTPRequestHandler):
        protocol_version = "HTTP/1.1"

        def log_message(self, fmt, *args):
            pass

        def _send(self, code, body):
            data = json.dumps(body).encode()
            self.send_response(code)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(data)))
            self.end_headers()
            self.wfile.write(data)

        def _authorized(self):
            given = self.headers.get("Authorization", "")
            return hmac.compare_digest(given.encode(), f"Bearer {manager.token}".encode())

        def _body(self):
            length = int(self.headers.get("Content-Length") or 0)
            if length > 65536:
                raise ValueError("request too large")
            return json.loads(self.rfile.read(length) or b"{}") if length else {}

        def _dispatch(self, method):
            if not self._authorized():
                return self._send(401, {"error": "missing or wrong bearer token"})
            try:
                path = self.path.split("?")[0].rstrip("/")
                if method == "GET" and path == "/status":
                    return self._send(200, manager.status())
                if method == "GET" and path.startswith("/lease/"):
                    lid = path[len("/lease/"):]
                    return self._send(200, manager.by_lease(lid)._lease_view(lid))
                if method != "POST":
                    return self._send(404, {"error": "not found"})
                b = self._body()
                if path == "/acquire":
                    inst = manager.install(b["install"])
                    view = inst.acquire(b.get("stack") or "default", b.get("client") or "unnamed", b.get("wait", 30), b.get("lease"))
                    return self._send(200, view)
                if path == "/retry":
                    inst = manager.install(b["install"])
                    inst.retry_failed(b.get("client") or "unnamed")
                    return self._send(200, inst.status())
                if path == "/renew":
                    return self._send(200, manager.by_lease(b["lease"]).renew(b["lease"]))
                if path == "/forget":
                    return self._send(200, manager.install(b["install"]).forget(str(b.get("client") or "")))
                if path == "/release":
                    lid = b.get("lease")
                    inst = manager.by_lease(lid) if lid else manager.install(b["install"])
                    if not lid:
                        return self._send(200, inst.stop(b.get("reason") or "stop requested", if_idle=True)
                                          if b.get("stop") else {"released": True, "stopped": inst.state == "stopped"})
                    return self._send(200, inst.release(lid, bool(b.get("stop")), b.get("reason")))
                if path == "/stop":
                    inst = manager.install(b["install"])
                    return self._send(200, inst.stop(b.get("reason") or "stop requested", if_idle=bool(b.get("if_idle", True)),
                                                     wait=min(float(b.get("wait", 60)), 120)))
                if path == "/restart":
                    inst = manager.install(b["install"])
                    return self._send(200, inst.restart(b.get("reason") or "restart requested", b.get("generation"),
                                                        wait=min(float(b.get("wait", 0)), 300)))
                if path == "/suspect":
                    inst = manager.install(b["install"])
                    return self._send(200, inst.suspect(b.get("generation"), str(b.get("reason") or "lost contact"),
                                                        wait=min(float(b.get("wait", 60)), 300)))
                return self._send(404, {"error": "not found"})
            except KeyError as exc:
                return self._send(404, {"error": str(exc).strip("'\"")})
            except (ValueError, TypeError) as exc:
                return self._send(400, {"error": str(exc)})

        def do_GET(self):
            self._dispatch("GET")

        def do_POST(self):
            self._dispatch("POST")

    return Handler


def serve(cfg, state_dir=None, ready=None):
    manager = Manager(cfg, state_dir)
    port = int(cfg.get("port", DEFAULT_PORT))
    httpd = ThreadingHTTPServer(("127.0.0.1", port), make_handler(manager))
    httpd.daemon_threads = True
    manager.start()
    log(f"listening on 127.0.0.1:{httpd.server_address[1]} for {', '.join(manager.installs)}")
    if ready:
        ready(manager, httpd)
    try:
        httpd.serve_forever(poll_interval=0.5)
    finally:
        httpd.server_close()
        manager.close()


def _client_call(cfg, method, path, body=None):
    token = cfg.get("token") or load_token(Path(cfg.get("token_file") or DATA / "comfy-manager.token"))
    data = json.dumps(body).encode() if body is not None else None
    req = urllib.request.Request(f"http://127.0.0.1:{int(cfg.get('port', DEFAULT_PORT))}{path}", data=data, method=method,
                                 headers={"Authorization": f"Bearer {token}", "Content-Type": "application/json"})
    opener = urllib.request.build_opener(urllib.request.ProxyHandler({}))
    try:
        with opener.open(req, timeout=330) as r:
            return json.loads(r.read())
    except urllib.error.HTTPError as exc:
        return {"error": exc.read().decode("utf-8", "replace"), "status": exc.code}


def main(argv=None):
    ap = argparse.ArgumentParser(prog="comfy-manager", description=__doc__.split("\n\n")[0])
    ap.add_argument("--config", type=Path, default=CONFIG)
    sub = ap.add_subparsers(dest="command", required=True)
    sub.add_parser("serve", help="Run the manager (supervised by reverse-proxy app-tasks or launchd)")
    sub.add_parser("status", help="Every install's state, leases and recent events")
    for name in ("restart", "stop"):
        p = sub.add_parser(name, help=f"{name.capitalize()} an install now")
        p.add_argument("install")
        p.add_argument("reason", nargs="?", default=f"{name} requested by an operator")
    a = ap.parse_args(argv)
    cfg = json.loads(a.config.read_text(encoding="utf-8"))
    if a.command == "serve":
        if os.name != "nt":
            import signal
            signal.signal(signal.SIGTERM, lambda *_: (_ for _ in ()).throw(KeyboardInterrupt()))
        from .locking import single_instance
        with single_instance(DATA / "comfy-manager.lock"):
            try:
                serve(cfg)
            except KeyboardInterrupt:
                pass
        return
    if a.command == "status":
        out = _client_call(cfg, "GET", "/status")
    elif a.command == "restart":
        out = _client_call(cfg, "POST", "/restart", {"install": a.install, "reason": a.reason, "wait": 300})
    else:
        out = _client_call(cfg, "POST", "/stop", {"install": a.install, "reason": a.reason, "if_idle": False, "wait": 60})
    print(json.dumps(out, indent=2))


if __name__ == "__main__":
    main()
