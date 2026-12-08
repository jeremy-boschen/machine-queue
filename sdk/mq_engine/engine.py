"""Engine runtime: register task types, claim jobs, run handlers, report, and recover after restarts.

Safety rules follow the coordinator's: every report is fenced by the job's lease, a claimed job is
journalled before work starts, and a job whose outcome cannot be verified after a restart is reported
`uncertain` rather than run again.
"""
import json
import os
import shutil
import subprocess
import sys
import threading
import time
import traceback
from pathlib import Path

from .client import Client, CoordinatorError, LeaseLost, load_config


class Cancelled(Exception):
    """Raised inside a handler (via job.check()) once the job was cancelled or hit a time limit."""


class TaskFailed(Exception):
    """A handler's known failure; the message is reported to the caller."""


class Uncertain(Exception):
    """The backend's outcome cannot be verified; the job keeps its reservation until reconciled."""


def log(*parts):
    print("[mq-engine]", *parts, file=sys.stderr, flush=True)


class TaskType:
    """One task this engine serves. For a task with a generic contract (machine-queue contracts/), give an
    offer instead of an input_schema: {"implementation", "revision", "narrow", "ext", "facts"} (a dict, or a
    function returning one at each registration); the queue then checks calls against the contract and the
    offer, and the handler reads the generic payload and its own extras from job.ext_params()."""

    def __init__(self, task, description, input_schema, handler, resources="gpu", output_schema=None, offer=None, stack=None):
        self.task, self.description, self.input_schema = task, description, input_schema
        self.handler, self.resources, self.output_schema = handler, resources, output_schema
        self.offer = offer
        self.stack = stack

    def registration(self):
        reg = {"task": self.task, "description": self.description, "resources": self.resources}
        if self.stack is not None:
            reg["stack"] = self.stack
        if self.input_schema is not None:
            reg["input_schema"] = self.input_schema
        if self.output_schema is not None:
            reg["output_schema"] = self.output_schema
        if self.offer is not None:
            reg["offer"] = self.offer() if callable(self.offer) else self.offer
        return reg


MISSING_BLOB = "artifact blob has not been uploaded"


class Job:
    """What a handler receives: the request, its inputs, and ways to report back."""

    PROGRESS_INTERVAL = 0.5

    def __init__(self, engine, record, work_dir):
        self.engine = engine
        self.record = record
        self.id = record["id"]
        self.stack = record.get("stack", record["task"].split(".")[0])
        self.task = record["task"]
        self.spec = record["spec"]
        self.payload = record["spec"].get("payload", {})
        self.ext = record["spec"].get("ext") or {}  # implementation extras: {implementation: {"v", "params"}}
        self.inputs = record.get("inputs", {})
        self.lease = record["lease"]
        self.work_dir = Path(work_dir)
        self.work_dir.mkdir(parents=True, exist_ok=True)
        self.artifacts = []
        self.artifact_sources = {}  # blob ref -> local file, to upload again if the queue has lost it before finish
        self.cost_cents = None
        self.abort_reason = None
        self.started = self.last_output = time.monotonic()
        self._cancel = threading.Event()
        self._log = []
        self._last_progress = 0.0

    def report_cost(self, cents):
        """Report nonnegative whole cents for a completed paid operation.

        If estimated, describe the conservative basis in the recipe. Uncertain
        completions never release their full queue budget reservation.
        """
        if isinstance(cents, bool) or not isinstance(cents, int) or cents < 0:
            raise ValueError("cost must be nonnegative whole cents")
        self.cost_cents = cents

    def ext_params(self, implementation, version=1):
        """This implementation's extras from the call (its params), or {} when the call sent none. A newer
        version than this engine takes was refused by the queue already."""
        entry = self.ext.get(implementation) or {}
        if entry and entry.get("v", 1) > version:
            raise TaskFailed(f"ext {implementation} version {entry['v']}; this engine takes up to {version}")
        return dict(entry.get("params") or {})

    @property
    def cancelled(self):
        return self._cancel.is_set()

    def cancel(self, reason=None):
        if reason and not self.abort_reason:
            self.abort_reason = reason
        self._cancel.set()

    def check(self):
        if self.cancelled:
            raise Cancelled(self.abort_reason or "cancelled")

    def wait(self, seconds):
        """Sleep that wakes early on cancellation; returns True if cancelled."""
        return self._cancel.wait(seconds)

    # inputs
    def input_path(self, name):
        if name not in self.inputs:
            raise TaskFailed(f"missing input {name!r}")
        dest = self.work_dir / "inputs" / name
        if not dest.is_file():
            dest.parent.mkdir(parents=True, exist_ok=True)
            self.engine.client.download(self.inputs[name], dest)
        return dest

    def input_bytes(self, name):
        return self.input_path(name).read_bytes()

    # reporting
    def log(self, text):
        self.last_output = time.monotonic()
        self._log.append(str(text).rstrip("\n"))
        joined = "\n".join(self._log)
        if len(joined) > 60000:
            self._log = joined[-60000:].splitlines()

    def log_text(self):
        return "\n".join(self._log)

    def progress(self, message, current=None, total=None, preview=None, preview_mime="image/png", force=False, **extra):
        self.last_output = time.monotonic()
        now = time.monotonic()
        if not force and now - self._last_progress < self.PROGRESS_INTERVAL:
            return
        self._last_progress = now
        report = {"message": str(message)[:500], **extra}
        if current is not None:
            report["current"] = current
        if total is not None:
            report["total"] = total
        try:
            if preview is not None:
                report["preview"] = self.engine.client.upload(preview)
                report["preview_mime"] = preview_mime
            self.engine.client.progress(self.id, self.lease, report, self.log_text())
        except LeaseLost:
            self.cancel("lease no longer valid (job reconciled)")
        except (CoordinatorError, OSError) as exc:
            log(f"progress for {self.id} not delivered: {exc}")

    def artifact(self, source, role, mime, **meta):
        """Upload bytes or a file and attach it to the result."""
        ref = self.engine.client.upload(source)
        if isinstance(source, (bytes, bytearray)):
            kept = self.work_dir / "artifacts" / ref.replace(":", "-")
            kept.parent.mkdir(parents=True, exist_ok=True)
            kept.write_bytes(source)
            source = kept
        self.artifact_sources[ref] = str(source)
        entry = {"blob": ref, "role": role, "mime": mime, **meta}
        self.artifacts.append(entry)
        return entry


class Engine:
    def __init__(self, tasks, version, config=None, concurrency=1, state_dir=None, idle_seconds=None, on_idle=None,
                 pids=None, recover=None, capabilities=None, claim_wait=25, heartbeat_seconds=5, refresh_seconds=300, on_release=None,
                 remote_batching=None):
        self.cfg = config if isinstance(config, dict) else load_config(config)
        self.client = Client(self.cfg["server"], self.cfg["token"])
        self.name = self.cfg["engine"]
        self.tasks = {t.task: t for t in tasks}
        self.version, self.concurrency = version, concurrency
        self.remote_batching = remote_batching
        # A dict, or a function returning one (re-read every refresh_seconds; a change re-registers).
        self.capabilities_fn = capabilities if callable(capabilities) else (lambda: dict(capabilities or {}))
        self.refresh_seconds = refresh_seconds
        self.registered_capabilities = None
        self.last_refresh = time.monotonic()
        self.idle_seconds, self.on_idle, self.pids_fn, self.recover_fn = idle_seconds, on_idle, pids, recover
        self.claim_wait, self.heartbeat_seconds = claim_wait, heartbeat_seconds
        self.state_dir = Path(state_dir or self.cfg.get("state_dir") or Path.home() / ".mq-engine" / self.name)
        self.journal = self.state_dir / "journal"
        self.work = self.state_dir / "work"
        self.journal.mkdir(parents=True, exist_ok=True)
        self.work.mkdir(parents=True, exist_ok=True)
        self.stop = threading.Event()
        self.lock = threading.Lock()
        self.active = {}
        self.threads = []
        self.last_busy = time.monotonic()
        # The idle period starts now: whatever the backend already holds (models another client
        # loaded into a shared ComfyUI) is released like after a job, so it cannot block other work.
        self.idle = False
        # Held while on_idle runs, so no handler starts using the backend in the middle of a release.
        self.release_lock = threading.Lock()
        self.on_release = on_release
        self.remote_busy = True  # heartbeat must establish no uncertain work before releasing
        self.handled_release = None  # `at` of the last coordinator release request acted on
        self.release_report = None   # its answer, sent with the next heartbeat
        self._caffeinate = None

    # -- lifecycle -------------------------------------------------------

    def pids(self):
        try:
            return [int(p) for p in (self.pids_fn() if self.pids_fn else [])]
        except Exception as exc:
            log(f"pid discovery failed: {exc}")
            return []

    def current_capabilities(self):
        try:
            return self.capabilities_fn()
        except Exception as exc:
            log(f"capability discovery failed: {exc}")
            return self.registered_capabilities or {}

    def registration(self, capabilities=None):
        return {**({'remote_batching': self.remote_batching} if self.remote_batching else {}),
                "version": self.version, "tasks": [t.registration() for t in self.tasks.values()],
                "concurrency": self.concurrency, "pids": self.pids(),
                "keeps_stack": self.on_release is not None,
                "capabilities": self.current_capabilities() if capabilities is None else capabilities}

    def register(self):
        delay = 1
        while not self.stop.is_set():
            try:
                registration = self.registration()
                self.client.register(registration)
                self.registered_capabilities = registration["capabilities"]
                log(f"registered {self.name} {self.version}: {', '.join(self.tasks)}")
                return
            except CoordinatorError as exc:
                if 400 <= exc.status < 500:
                    raise  # schema conflict, bad credential: not fixed by retrying
                log(f"registration failed, retrying: {exc}")
            except OSError as exc:
                log(f"coordinator unreachable, retrying: {exc}")
            self.stop.wait(delay)
            delay = min(delay * 2, 30)

    def run(self):
        self.register()
        beat = threading.Thread(target=self._heartbeat_loop, name="mq-heartbeat", daemon=True)
        beat.start()
        self.recover()
        self._claim_loop()
        for t in list(self.threads):
            t.join()
        self._flush_pending()

    def shutdown(self):
        """Stop claiming; running jobs finish and report."""
        self.stop.set()

    # -- claiming and execution -----------------------------------------

    def _claim_loop(self):
        delay = 1
        while not self.stop.is_set():
            with self.lock:
                full = len(self.active) >= self.concurrency
            if full:
                self.stop.wait(0.2)
                continue
            try:
                record = self.client.claim(self.claim_wait)
                delay = 1
            except (CoordinatorError, OSError) as exc:
                log(f"claim failed, retrying: {exc}")
                self.stop.wait(delay)
                delay = min(delay * 2, 30)
                continue
            if record:
                self._start(record, self.tasks[record["task"]].handler)

    def _start(self, record, handler):
        with self.release_lock:
            self._save(record["id"], {"job": record})
            job = Job(self, record, self.work / record["id"])
            with self.lock:
                self.active[job.id] = job
                self.idle = False
        self._keep_awake()
        t = threading.Thread(target=self._execute, args=(job, handler), name=f"mq-job-{job.id[:8]}")
        self.threads.append(t)
        t.start()

    def _validate(self, job):
        try:
            from jsonschema import Draft202012Validator
        except ImportError:
            return  # the coordinator validated at submission or claim
        schema = self.tasks[job.task].input_schema
        if schema is None:
            return  # an offer: the coordinator checked the call against the contract and the offer
        errors = list(Draft202012Validator(schema).iter_errors(job.payload))
        if errors:
            raise TaskFailed("payload does not match schema: " + "; ".join(e.message for e in errors[:5]))

    def _execute(self, job, handler):
        recipe = None
        with self.release_lock:
            pass  # a release already under way finishes before this job touches the backend
        try:
            self._validate(job)
            recipe = handler(job)
            state, result = "succeeded", {}
        except Cancelled:
            limit = job.abort_reason in ("timeout", "output silence limit exceeded")
            state, result = ("failed" if limit else "cancelled"), {"error": job.abort_reason or "cancelled"}
        except TaskFailed as exc:
            state, result = "failed", {"error": str(exc)}
        except Uncertain as exc:
            state, result = "uncertain", {"error": str(exc)}
        except Exception as exc:
            job.log(traceback.format_exc())
            state, result = "failed", {"error": f"{type(exc).__name__}: {exc}"}
        result["artifacts"] = job.artifacts
        if state != "uncertain" and job.cost_cents is not None:
            result["cost_cents"] = job.cost_cents
        if state == "succeeded":
            recipe = dict(recipe or {})
            recipe.setdefault("task", job.task)
            recipe.setdefault("payload", job.payload)
            recipe.setdefault("engine", {"name": self.name, "version": self.version})
            recipe.setdefault("timings", {})["run_seconds"] = round(time.monotonic() - job.started, 3)
            result["recipe"] = recipe
        completion = {"state": state, "result": result, "log": job.log_text(), "artifact_sources": job.artifact_sources}
        try:
            try:
                self._save(job.id, {"job": job.record, "completion": completion})
            except OSError as exc:
                # Deliver anyway; if delivery also fails, the claim-time journal makes a restart report uncertain.
                log(f"{job.id}: completion not journalled: {exc}")
            self._deliver(job.record, completion)
        finally:
            with self.lock:
                self.active.pop(job.id, None)
                self.last_busy = time.monotonic()
            self._keep_awake()

    def _deliver(self, record, completion, restored=False):
        try:
            self.client.finish(record["id"], record["lease"], completion["state"], completion["result"], completion.get("log", ""))
        except LeaseLost as exc:
            log(f"{record['id']}: completion refused ({exc}); discarding local journal")
        except (CoordinatorError, OSError) as exc:
            if not restored and isinstance(exc, CoordinatorError) and exc.status == 400 and MISSING_BLOB in str(exc.detail):
                return self._restore_artifacts(record, completion, exc)
            log(f"{record['id']}: completion not delivered, will retry: {exc}")
            return False
        (self.journal / (record["id"] + ".json")).unlink(missing_ok=True)
        shutil.rmtree(self.work / record["id"], ignore_errors=True)
        return True

    def _restore_artifacts(self, record, completion, cause):
        """The queue lost an output before this job's finish named it. Retrying cannot help and the job would hold
        its slot forever: upload the outputs again, or report them lost so the job ends."""
        sources = completion.get("artifact_sources") or {}
        for artifact in completion["result"].get("artifacts", []):
            ref = artifact["blob"]
            try:
                path = sources.get(ref)
                if not path or not Path(path).is_file() or self.client.upload(Path(path)) != ref:
                    log(f"{record['id']}: output {ref} lost and cannot be restored ({cause})")
                    completion = {"state": "failed", "result": {"error": f"output {ref} was lost before delivery", "artifacts": []},
                                  "log": completion.get("log", "")}
                    self._save(record["id"], {"job": record, "completion": completion})
                    break
            except (CoordinatorError, OSError) as exc:
                log(f"{record['id']}: outputs not restored, will retry: {exc}")
                return False
        return self._deliver(record, completion, restored=True)

    def _save(self, jid, entry):
        path = self.journal / (jid + ".json")
        tmp = path.with_suffix(".tmp")
        tmp.write_text(json.dumps(entry), encoding="utf-8")
        for attempt in range(20):
            try:
                tmp.replace(path)
                return
            except PermissionError:
                # Windows refuses to replace a file another handle has open (a scanner, a reader);
                # such sharing violations clear within milliseconds.
                if attempt == 19:
                    raise
                time.sleep(0.05)

    def _keep_awake(self):
        """On macOS, hold an idle-sleep assertion while any job runs: a sleeping Mac stops answering
        heartbeats and its jobs turn lost. caffeinate -w ends with this process if it dies."""
        if sys.platform != "darwin":
            return
        with self.lock:
            busy = bool(self.active)
            if busy and self._caffeinate is None:
                self._caffeinate = subprocess.Popen(["caffeinate", "-i", "-w", str(os.getpid())])
            elif not busy and self._caffeinate is not None:
                self._caffeinate.terminate()
                self._caffeinate = None

    # -- recovery --------------------------------------------------------

    def _default_recover(self, job):
        raise Uncertain("Engine restarted during execution; verify the backend before reconciling")

    def recover(self):
        """Report every journalled job: resend finished ones, ask the recover hook about interrupted ones."""
        for path in sorted(self.journal.glob("*.json")):
            entry = json.loads(path.read_text(encoding="utf-8"))
            record = entry["job"]
            if entry.get("completion"):
                self._deliver(record, entry["completion"])
            else:
                log(f"recovering interrupted job {record['id']}")
                self._start(record, self.recover_fn or self._default_recover)

    def _flush_pending(self):
        """Retry completions that could not be delivered. Journals of jobs still running belong to
        their job thread and are not opened here."""
        with self.lock:
            active = set(self.active)
        for path in self.journal.glob("*.json"):
            if path.stem in active:
                continue
            entry = json.loads(path.read_text(encoding="utf-8"))
            if entry.get("completion"):
                self._deliver(entry["job"], entry["completion"])

    # -- heartbeat, cancellation, limits, idle ---------------------------

    def restart_file(self):
        """Touched (by machine-queue's code sync) to ask for a graceful restart: stop claiming, finish the jobs
        running, exit; the supervisor then starts this engine again on the new code."""
        return self.state_dir / "restart-requested"

    def _check_restart(self):
        flag = self.restart_file()
        if not self.stop.is_set() and flag.exists():
            flag.unlink(missing_ok=True)
            log("restart requested: finishing running jobs, then exiting")
            self.shutdown()

    def _heartbeat_loop(self):
        while not self.stop.is_set() or self.active:
            self._check_restart()
            try:
                report = self.release_report
                beat = self.client.heartbeat(self.pids(), report)
                if report is not None and self.release_report is report:
                    self.release_report = None
                states = beat["jobs"]
                self.remote_busy = any(state in ("running", "cancelling", "lost", "uncertain") for state in states.values())
                with self.lock:
                    jobs = list(self.active.values())
                for job in jobs:
                    state = states.get(job.id)
                    if state == "cancelling":
                        job.cancel()
                    elif state is None:
                        job.cancel("lease no longer valid (job reconciled)")
                self._flush_pending()
                self._handle_release(beat.get("release"))
            except CoordinatorError as exc:
                log(f"heartbeat refused: {exc}")
            except OSError as exc:
                log(f"heartbeat failed: {exc}")
            self._limits()
            self._maybe_idle()
            self._refresh_capabilities()
            time.sleep(self.heartbeat_seconds)

    def _refresh_capabilities(self):
        if time.monotonic() - self.last_refresh < self.refresh_seconds:
            return
        self.last_refresh = time.monotonic()
        capabilities = self.current_capabilities()
        if capabilities == self.registered_capabilities:
            return
        try:
            self.client.register(self.registration(capabilities))
            self.registered_capabilities = capabilities
            log("capabilities changed; registration updated")
        except (CoordinatorError, OSError) as exc:
            log(f"capability update not registered: {exc}")

    def _limits(self):
        now = time.monotonic()
        with self.lock:
            jobs = list(self.active.values())
        for job in jobs:
            if now - job.started > job.spec.get("timeout_seconds", 86400):
                job.cancel("timeout")
            elif now - job.last_output > job.spec.get("output_timeout_seconds", 300):
                job.cancel("output silence limit exceeded")

    def _release(self, request=None):
        """Serialize against job activation; unknown or unfinished work cannot be released."""
        with self.release_lock:
            with self.lock:
                if self.active or self.remote_busy:
                    return False, "active or unresolved coordinator work"
            if any(self.journal.glob("*.json")):
                return False, "unfinished recovery or completion journal"
            hook = self.on_release if request is not None else self.on_idle
            if hook is None:
                return False, "engine has no release hook"
            answer = hook(request) if request is not None else hook()
            # Handoff acknowledges only an explicit verified success, never an implicit None.
            ok = answer is True if request is not None else answer is not False
            return ok, "released" if ok else "backend did not confirm release"

    def _maybe_idle(self):
        if not self.on_idle or self.idle_seconds is None:
            return
        with self.lock:
            due = not self.active and not self.idle and time.monotonic() - self.last_busy >= self.idle_seconds
            if due:
                self.idle = True
        if due:
            try:
                released, detail = self._release()
            except Exception as exc:
                released, detail = False, f"idle hook failed: {exc}"
            if released:
                log("idle: released held resources")
                return
            log(f"idle: nothing released ({detail}); trying again after another idle period")
            with self.lock:
                self.idle = False
                self.last_busy = time.monotonic()

    def _handle_release(self, request):
        """Answer the coordinator's immutable token; a failed attempt may be retried when idle."""
        if not request or not request.get("token"):
            return
        token = request["token"]
        if token == self.handled_release:
            return
        try:
            released, detail = self._release(request)
        except Exception as exc:
            released, detail = False, f"{type(exc).__name__}: {exc}"
        if released:
            self.handled_release = token
            with self.lock:
                # The idle hook still runs after another idle period: an on-demand engine exits there, and a
                # hook that only releases finds nothing left to release.
                self.last_busy = time.monotonic()
        log(f"release requested for job {request.get('for')}: {detail}")
        self.release_report = {"token": token, "ok": released, "detail": detail[:500]}
