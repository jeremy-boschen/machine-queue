"""Engines as clients of the machine's ComfyUI manager (machine_queue.comfy_manager).

The manager owns every ComfyUI install on the machine; an engine never starts, stops or kills ComfyUI.
It leases the install for a stack before using it (the manager starts it and waits until it answers),
releases the lease when idle, and stops it through the manager when the queue hands the GPU to another
stack. A job whose ComfyUI was restarted under it (crash, hang) is run once more on the new instance:
the manager's generation ids prove the old process, and the prompt with it, is gone.

    manager = ManagerClient("http://127.0.0.1:8791", token_file=".../data/comfy-manager.token")
    shared = SharedComfy(manager, "comfyui", client="example-app")
    Engine(tasks, ..., on_idle=shared.idle, on_release=shared.release, pids=shared.pids)
    # in a handler:
    return shared.run(job, job.stack, lambda: render(job))
"""
import json
import threading
import time
import urllib.error
import urllib.request
from pathlib import Path

from mq_engine import Cancelled, TaskFailed, Uncertain


class ManagerError(Exception):
    def __init__(self, status, message):
        super().__init__(f"{status}: {message}")
        self.status = status


class ManagerClient:
    def __init__(self, url="http://127.0.0.1:8791", token=None, token_file=None):
        self.url = url.rstrip("/")
        self._token, self._token_file = token, token_file
        self.opener = urllib.request.build_opener(urllib.request.ProxyHandler({}))

    def token(self):
        # Read on each call: the manager writes the file on its first start, possibly after the engine's.
        if self._token:
            return self._token
        if not self._token_file:
            raise ManagerError(0, "no manager token configured")
        return Path(self._token_file).read_text(encoding="utf-8").strip()

    def call(self, method, path, body=None, timeout=None):
        data = json.dumps(body).encode() if body is not None else None
        req = urllib.request.Request(self.url + path, data=data, method=method,
                                     headers={"Authorization": f"Bearer {self.token()}", "Content-Type": "application/json"})
        wait = (body or {}).get("wait", 0) if isinstance(body, dict) else 0
        try:
            with self.opener.open(req, timeout=timeout or float(wait) + 30) as r:
                return json.loads(r.read())
        except urllib.error.HTTPError as exc:
            try:
                message = json.loads(exc.read()).get("error", "")
            except ValueError:
                message = ""
            raise ManagerError(exc.code, message or exc.reason) from None

    def status(self):
        return self.call("GET", "/status")

    def acquire(self, install, stack, client, wait=30, lease=None):
        return self.call("POST", "/acquire", {"install": install, "stack": stack, "client": client, "wait": wait, "lease": lease})

    def renew(self, lease):
        return self.call("POST", "/renew", {"lease": lease})

    def release(self, lease, stop=False, reason=None):
        return self.call("POST", "/release", {"lease": lease, "stop": stop, "reason": reason, "wait": 60 if stop else 0})

    def stop(self, install, reason, if_idle=True, wait=60):
        return self.call("POST", "/stop", {"install": install, "reason": reason, "if_idle": if_idle, "wait": wait})

    def restart(self, install, reason, generation=None, wait=0):
        return self.call("POST", "/restart", {"install": install, "reason": reason, "generation": generation, "wait": wait})

    def forget(self, install, client):
        return self.call("POST", "/forget", {"install": install, "client": client})

    def suspect(self, install, generation, reason, wait=120):
        return self.call("POST", "/suspect", {"install": install, "generation": generation, "reason": reason, "wait": wait})


class SharedComfy:
    """One engine's use of a manager-owned ComfyUI install. Its methods are the engine's hooks."""

    RENEW_SECONDS = 20
    PID_CACHE_SECONDS = 5

    def __init__(self, manager, install, client, ready_timeout=600):
        self.manager, self.install, self.client = manager, install, client
        self.ready_timeout = ready_timeout
        self.lease = None
        self.lease_stack = None
        self.generation = None
        self.lock = threading.RLock()
        self._pids = ([], 0.0)
        self._renewer = None
        self._closed = threading.Event()
        try:
            # Leases this client's earlier process held (it was stopped or crashed) would hold ComfyUI up, and
            # refuse the queue's release requests, until they expired.
            manager.forget(install, client)
        except (ManagerError, OSError):
            pass  # the manager is down or older; those leases expire on their own

    # -- leasing ----------------------------------------------------------

    def ensure(self, stack, job=None):
        """Lease the install for `stack`, waiting until ComfyUI answers. Returns its generation id."""
        deadline = time.monotonic() + self.ready_timeout
        told = False
        with self.lock:
            if self.lease and self.lease_stack != stack:
                self._drop(stop=False)
            while True:
                if job:
                    job.check()
                left = deadline - time.monotonic()
                try:
                    view = self.manager.acquire(self.install, stack, self.client, wait=max(1, min(30, left)), lease=self.lease)
                except (ManagerError, OSError) as exc:
                    raise TaskFailed(f"ComfyUI manager unavailable: {exc}") from None
                self.lease, self.lease_stack = view["lease"], stack
                if view["ready"]:
                    self.generation = view["generation"]
                    self._start_renewer()
                    return self.generation
                if view["state"] in ("failed", "blocked"):
                    raise TaskFailed(f"ComfyUI ({self.install}) {view['state']}: {view['error']}")
                if job and not told:
                    job.progress("Starting ComfyUI", force=True)
                    told = True
                if time.monotonic() >= deadline:
                    raise TaskFailed(f"ComfyUI ({self.install}) not ready after {self.ready_timeout} s ({view['state']})")

    def _drop(self, stop, reason=None):
        lease, self.lease, self.lease_stack = self.lease, None, None
        if lease is None:
            return None
        try:
            return self.manager.release(lease, stop=stop, reason=reason)
        except ManagerError as exc:
            if exc.status == 404:
                return None  # already expired
            raise

    def _start_renewer(self):
        if self._renewer is None or not self._renewer.is_alive():
            self._renewer = threading.Thread(target=self._renew_loop, name="comfy-lease", daemon=True)
            self._renewer.start()

    def _renew_loop(self):
        while not self._closed.wait(self.RENEW_SECONDS):
            with self.lock:
                lease = self.lease
            if lease is None:
                continue
            try:
                self.manager.renew(lease)
            except ManagerError as exc:
                if exc.status == 404:
                    with self.lock:
                        if self.lease == lease:
                            self.lease = self.lease_stack = None  # the next ensure leases again
            except OSError:
                pass

    # -- engine hooks -----------------------------------------------------

    def idle(self):
        """on_idle: give the lease back; the manager stops ComfyUI after its own idle period."""
        with self.lock:
            try:
                self._drop(stop=False)
            except (ManagerError, OSError):
                return False
        return True

    def release(self, request=None):
        """on_release: the queue gives the GPU to another stack. True only once ComfyUI is stopped (or was
        not running); False while another client still holds it or the stop could not be verified."""
        reason = f"{self.client} releasing the GPU" + (f" for job {request.get('for')}" if request else "")
        with self.lock:
            try:
                out = self._drop(stop=True, reason=reason)
                if out is None:
                    out = self.manager.stop(self.install, reason, if_idle=True)
            except (ManagerError, OSError):
                return False
            self.generation = None
        self._pids = ([], 0.0)
        return bool(out.get("stopped"))

    def pids(self):
        """The install's process ids while it runs: the queue counts their GPU memory as this engine's."""
        pids, at = self._pids
        if time.monotonic() - at < self.PID_CACHE_SECONDS:
            return pids
        try:
            state = self.manager.status()["installs"][self.install]
            pids = state.get("pids") or ([state["pid"]] if state.get("pid") else [])
        except (ManagerError, OSError, KeyError):
            pids = []
        self._pids = (pids, time.monotonic())
        return pids

    def ready(self):
        try:
            return self.manager.status()["installs"][self.install]["state"] == "ready"
        except (ManagerError, OSError, KeyError):
            return False

    # -- running a job --------------------------------------------------------

    def run(self, job, stack, fn, attempts=2):
        """Run fn() on a ready instance. If it fails and the manager confirms the instance it ran on is gone
        (crashed, or hung and restarted), run it again on the new one, up to `attempts` times in all."""
        for attempt in range(1, attempts + 1):
            generation = self.ensure(stack, job)
            try:
                return fn()
            except Cancelled:
                raise
            except (TaskFailed, Uncertain, OSError) as exc:
                try:
                    verdict = self.manager.suspect(self.install, generation, f"{self.client}: {exc}"[:300],
                                                   wait=self.ready_timeout)
                except (ManagerError, OSError):
                    raise exc from None
                if not verdict.get("restarted"):
                    raise
                why = verdict.get("reason") or "restarted"
                job.log(f"ComfyUI {self.install} was restarted while this job ran ({why}); its prompt ended with it")
                if attempt == attempts:
                    raise TaskFailed(f"ComfyUI was restarted during the job ({why}); not completed, safe to retry") from None
                job.progress("ComfyUI was restarted; running the job again", force=True)

    def close(self):
        self._closed.set()
        with self.lock:
            try:
                self._drop(stop=False)
            except (ManagerError, OSError):
                pass
