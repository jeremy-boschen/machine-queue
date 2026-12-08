import concurrent.futures
import json
import os
from pathlib import Path
import signal
import socket
import subprocess
import sys
import threading
import time

import httpx
import psutil

from .config import DATA

RESTART_EXIT = 75  # a restart=resume job exits with this after saving its state for a restart (EX_TEMPFAIL)
SHUTDOWN_GRACE_SECONDS = 20  # how long a restart=resume job has to save and exit once the machine is shutting down


def tail(path):
    if not path.exists():
        return ""
    with path.open("rb") as f:
        f.seek(max(0, path.stat().st_size - 60000))
        return f.read().decode("utf-8", errors="replace")


def probe(cfg):
    blockers, contexts, observations = [], [], {}
    comfy = cfg.get("comfy_url")
    if comfy:
        try:
            with httpx.Client(timeout=3, trust_env=False) as c:
                q = c.get(comfy + "/queue").raise_for_status().json()
                observations["comfy"] = {"online": True, "running": len(q["queue_running"]), "pending": len(q["queue_pending"])}
                if q["queue_running"] or q["queue_pending"]:
                    blockers.append("ComfyUI has running or pending work")
                h = c.get(comfy + "/history", params={"max_items": 8}).raise_for_status().json()
                observations["comfy"]["history"] = [{"id": k, "status": v.get("status", {}).get("status_str"),
                    "outputs": list(v.get("outputs", {}))} for k, v in h.items()]
        except httpx.ConnectError:
            observations["comfy"] = {"online": False}
        except Exception as exc:
            observations["comfy"] = {"online": False, "error": str(exc)[:200]}
            blockers.append("ComfyUI status could not be verified")
    if cfg.get("nvidia_probe", True):
        try:
            flags = subprocess.CREATE_NO_WINDOW if os.name == "nt" else 0
            gpu = subprocess.run(["nvidia-smi", "--query-gpu=name,memory.total,memory.used,utilization.gpu", "--format=csv,noheader,nounits"], capture_output=True, text=True, timeout=5, creationflags=flags, check=True)
            observations["gpu"] = gpu.stdout.strip()
            apps = subprocess.run(["nvidia-smi", "--query-compute-apps=pid,process_name", "--format=csv,noheader,nounits"], capture_output=True, text=True, timeout=5, creationflags=flags, check=True)
            observations["gpu_processes"] = apps.stdout.strip()
            # Desktop graphics and an empty ComfyUI with negligible VRAM are not workloads.
            comfy_pids = set()
            if observations.get("comfy", {}).get("online"):
                try:
                    port = httpx.URL(comfy).port or 80
                    comfy_pids = {x.pid for x in psutil.net_connections(kind="tcp") if x.laddr.port == port and x.status == "LISTEN"}
                except psutil.AccessDenied:
                    pass
            memory_used = max(float(line.split(',')[2]) for line in gpu.stdout.strip().splitlines())
            # Operator-listed apps (e.g. game launchers) hold idle GPU contexts but are not workloads.
            ignore = {"dwm.exe", "csrss.exe"} | {n.lower() for n in cfg.get("gpu_ignore_processes", [])}
            ignored = []
            for line in apps.stdout.strip().splitlines():
                pid = int(line.split(',')[0])
                try:
                    name = psutil.Process(pid).name().lower()
                except (psutil.NoSuchProcess, psutil.AccessDenied):
                    name = "unknown"
                if name in ignore:
                    ignored.append(f"{name} (PID {pid})")
                    continue
                if pid in comfy_pids and memory_used < 1024 and not observations["comfy"]["running"] and not observations["comfy"]["pending"]:
                    continue
                # Reported by PID so the coordinator can let an engine past its own warm models.
                contexts.append({"pid": pid, "name": name})
            observations["gpu_ignored"] = ignored
        except Exception as exc:
            blockers.append("NVIDIA probe unavailable: " + str(exc)[:150])
    processes = []
    for p in psutil.process_iter(["pid", "name", "memory_info"]):
        try:
            if any(x in (p.info["name"] or "").lower() for x in ("python", "node", "ffmpeg", "ollama", "cl.exe", "blender")):
                memory = p.info["memory_info"]  # None where the OS denies it (other users' processes on macOS)
                processes.append({"pid": p.pid, "name": p.info["name"], "rss_mb": memory and round(memory.rss / 1048576)})
        except (psutil.AccessDenied, psutil.NoSuchProcess):
            pass
    return {"hostname": socket.gethostname(), "gpu_blockers": blockers, "gpu_contexts": contexts, "observations": observations,
            "processes": processes, "cpu_percent": psutil.cpu_percent(), "memory_percent": psutil.virtual_memory().percent,
            "at": time.time()}


class Worker:
    def __init__(self, cfg):
        self.cfg = cfg
        import ssl
        verify = ssl.create_default_context(cafile=cfg["ca_file"]) if cfg.get("ca_file") else True
        self.client = httpx.Client(base_url=cfg["server"], headers={"Authorization": "Bearer " + cfg["token"]}, timeout=10, trust_env=False, verify=verify)
        self.active = {}
        self.states = {}
        self.stop = threading.Event()
        self.shutting_down = threading.Event()  # the machine is going down: resume jobs save and stop, then run again
        self.pool = concurrent.futures.ThreadPoolExecutor(max_workers=32)
        self.logs = DATA / "logs"
        self.logs.mkdir(parents=True, exist_ok=True)
        self.journal = DATA / "worker-journal"
        self.journal.mkdir(parents=True, exist_ok=True)

    def post(self, path, data=None):
        return self.client.post("/api/worker/" + path, json=data).raise_for_status().json()

    def save(self, job, completion=None, claimed_at=None):
        path = self.journal / (job["id"] + ".json")
        if claimed_at is None and path.exists():
            claimed_at = json.loads(path.read_text(encoding="utf-8")).get("claimed_at")
        tmp = path.with_suffix(".tmp")
        tmp.write_text(json.dumps({"job": job, "completion": completion, "claimed_at": claimed_at}), encoding="utf-8")
        tmp.replace(path)

    def shutdown(self, wait=0):
        """The machine is shutting down: restart=resume jobs are asked to save and stop, then the worker stops.
        With wait, block up to that many seconds until every running job has stopped (Windows gives an
        application only a few seconds once the session ends)."""
        self.shutting_down.set()
        self.stop.set()
        deadline = time.monotonic() + wait
        while time.monotonic() < deadline and not self.idle():
            time.sleep(0.1)

    def idle(self):
        return all(f.done() for _, f in list(self.active.values()))

    def cancelled(self, jid):
        return self.stop.is_set() or self.states.get(jid) == "cancelling"

    def kill(self, process):
        if os.name == "nt":
            process.kill()  # runner's Job Object terminates every descendant
        else:
            os.killpg(process.pid, signal.SIGKILL)
        process.wait(timeout=10)

    def command(self, job, path):
        spec = job["spec"]
        resume = spec.get("restart") == "resume"
        stop_file = path.with_suffix(".stop")
        stop_file.unlink(missing_ok=True)
        mq_env = {"MQ_STOP_FILE": str(stop_file), "MQ_RESTARTS": str(job.get("restarts", 0))} if resume else {}
        flags = subprocess.CREATE_NO_WINDOW if os.name == "nt" else 0
        with path.open("ab", buffering=0) as log:
            proc = subprocess.Popen([sys.executable, "-m", "machine_queue.runner"], stdin=subprocess.PIPE,
                                    stdout=log, stderr=log, creationflags=flags, start_new_session=os.name != "nt")
            try:
                proc.stdin.write((json.dumps({**spec, "mq_env": mq_env}) + "\n").encode())
                proc.stdin.close()
                start = last_output = time.monotonic()
                last_size = path.stat().st_size
                asked_at = None
                while proc.poll() is None:
                    if resume and self.shutting_down.is_set():
                        if asked_at is None:
                            asked_at = time.monotonic()
                            stop_file.write_text("machine shutting down\n", encoding="utf-8")
                            log.write(b"machine-queue: the machine is shutting down; asked the job to save and stop\n")
                        if time.monotonic() - asked_at > self.cfg.get("shutdown_grace_seconds", SHUTDOWN_GRACE_SECONDS):
                            self.kill(proc)
                            return "interrupted", {"reason": "machine shutdown; the job did not stop in time and was stopped"}
                        time.sleep(.1)
                        continue
                    size = path.stat().st_size
                    if size > 64 * 1024 * 1024:
                        self.kill(proc)
                        return "failed", {"reason": "64 MiB job log limit exceeded"}
                    if size != last_size:
                        last_output, last_size = time.monotonic(), size
                    if time.monotonic() - last_output > spec["output_timeout_seconds"]:
                        self.kill(proc)
                        return "failed", {"reason": "output silence limit exceeded", "seconds": spec["output_timeout_seconds"]}
                    if self.cancelled(job["id"]) or time.monotonic() - start > spec["timeout_seconds"]:
                        self.kill(proc)
                        return ("cancelled" if self.cancelled(job["id"]) else "failed"), {"reason": "cancelled" if self.cancelled(job["id"]) else "timeout"}
                    time.sleep(.25)
                if resume and proc.returncode != 0 and (asked_at is not None or proc.returncode == RESTART_EXIT):
                    return "interrupted", {"exit_code": proc.returncode, "reason": "machine shutdown; the job saved and stopped"
                                           if proc.returncode == RESTART_EXIT else "machine shutdown"}
                if proc.returncode == 0 and path.stat().st_size == 0:
                    return "failed", {"exit_code": 0, "reason": "Output contract violated: job produced no output"}
                if proc.returncode == 0:
                    base = Path(spec.get("cwd") or os.getcwd())
                    missing = [p for p in spec.get("expected_outputs", []) if not (base / p).exists()]
                    if missing:
                        return "failed", {"exit_code": 0, "reason": "Expected outputs missing", "missing": missing}
                return ("succeeded" if proc.returncode == 0 else "failed"), {"exit_code": proc.returncode}
            finally:
                if proc.poll() is None:
                    self.kill(proc)
                stop_file.unlink(missing_ok=True)

    def comfy_lease(self, job):
        """With comfy_manager in the worker config ({"url", "token_file", "install"}), lease ComfyUI from the
        machine's ComfyUI manager for the job's profile (its stack) and wait until it answers. Returns
        (lease or None, ComfyUI URL); the manager owns ComfyUI, the worker never starts or stops it."""
        manager = self.cfg.get("comfy_manager")
        if not manager:
            return None, self.cfg.get("comfy_url")
        sdk = str(Path(__file__).resolve().parent.parent / "sdk")
        if sdk not in sys.path:
            sys.path.insert(0, sdk)
        from mq_engine_comfy.manager import ManagerClient, SharedComfy
        client = ManagerClient(manager["url"], token_file=manager["token_file"])
        install = manager.get("install", "comfyui")
        shared = SharedComfy(client, install, client=f"worker:{job.get('machine') or socket.gethostname()}")
        shared.ensure(job["spec"]["profile"])
        return shared, client.status()["installs"][install]["url"]

    def comfy(self, job, path):
        try:
            shared, url = self.comfy_lease(job)
        except Exception as exc:  # TaskFailed from the manager client, or the manager unreachable
            return "failed", {"error": f"ComfyUI not available: {exc}"}
        if not url:
            return "failed", {"error": "No ComfyUI URL configured on worker"}
        try:
            return self._comfy(job, path, url)
        finally:
            if shared is not None:
                shared.close()  # give the lease back; the manager stops ComfyUI when idle

    def _comfy(self, job, path, url):
        with httpx.Client(base_url=url, timeout=15, trust_env=False) as c:
            q = c.get("/queue").raise_for_status().json()
            if q["queue_running"] or q["queue_pending"]:
                return "failed", {"error": "External ComfyUI work appeared before submission; retry after it finishes"}
            # Fixed prompt ID lets an operator identify work after ambiguous network failure.
            response = c.post("/prompt", json={"prompt": job["spec"]["workflow"], "prompt_id": job["id"], "client_id": "machine-queue"})
            if response.status_code >= 400:
                return "failed", {"error": response.text[:5000]}
            pid = response.json()["prompt_id"]
            path.write_text(f"ComfyUI prompt_id={pid}\n", encoding="utf-8")
            start, stopping, stop_at = time.monotonic(), False, None
            while True:
                history = c.get(f"/history/{pid}").raise_for_status().json()
                if pid in history:
                    h = history[pid]
                    success = h.get("status", {}).get("status_str") == "success"
                    q = c.get("/queue").raise_for_status().json()
                    if not q["queue_running"] and not q["queue_pending"]:
                        c.post("/free", json={"unload_models": True, "free_memory": True}).raise_for_status()
                    return ("cancelled" if stopping and self.cancelled(job["id"]) else "succeeded" if success else "failed"), {"prompt_id": pid, "history": h}
                q = c.get("/queue").raise_for_status().json()
                running = [r[1] for r in q["queue_running"]]
                pending = [r[1] for r in q["queue_pending"]]
                if pid not in running + pending:
                    if stopping:
                        return ("cancelled" if self.cancelled(job["id"]) else "failed"), {"prompt_id": pid, "reason": "cancelled or timed out; confirmed absent from queue"}
                    return "uncertain", {"prompt_id": pid, "error": "Prompt disappeared without history; inspect ComfyUI before reconciling"}
                if not stopping and (self.cancelled(job["id"]) or time.monotonic() - start > job["spec"]["timeout_seconds"]):
                    # Targeted cancellation only. Never interrupt an unrelated user's render.
                    c.post("/queue", json={"delete": [pid]}).raise_for_status()
                    c.post("/interrupt", json={"prompt_id": pid}).raise_for_status()
                    stopping, stop_at = True, time.monotonic()
                if stopping and time.monotonic() - stop_at > 60:
                    return "uncertain", {"prompt_id": pid, "error": "Cancellation not confirmed; reservation retained"}
                with path.open("a", encoding="utf-8") as log:
                    log.write(json.dumps({"mq": "progress", "message": "ComfyUI running" if pid in running else "ComfyUI pending", "elapsed_seconds": round(time.monotonic()-start)}) + "\n")
                time.sleep(1)

    def execute(self, job):
        path = self.logs / (job["id"] + ".log")
        try:
            state, result = self.comfy(job, path) if job["spec"]["kind"] == "comfy" else self.command(job, path)
        except Exception as exc:
            state, result = "uncertain", {"error": str(exc)[:2000], "prompt_id": job["id"] if job["spec"]["kind"] == "comfy" else None}
        completion = {"lease": job["lease"], "state": state, "result": result, "log": tail(path)}
        self.save(job, completion)
        return completion

    def recover(self):
        booted = psutil.boot_time()
        for path in self.journal.glob("*.json"):
            entry = json.loads(path.read_text(encoding="utf-8"))
            job = entry["job"]
            log = tail(self.logs / (job["id"] + ".log"))
            completion = entry.get("completion")
            if not completion and job["spec"].get("restart") == "resume" and (entry.get("claimed_at") or booted) < booted:
                # The machine has booted since this job started, so its process cannot have survived.
                completion = {"lease": job["lease"], "state": "interrupted", "log": log,
                              "result": {"reason": "the machine restarted during the run"}}
            completion = completion or {"lease": job["lease"], "state": "uncertain", "result": {"error": "Worker restarted during execution; verify process and ComfyUI state before reconciling"}, "log": log}
            self.post(f"jobs/{job['id']}/finish", completion)
            path.unlink()

    def run(self):
        self.recover()
        while not self.stop.is_set():
            try:
                report = probe(self.cfg)
                report["managed_jobs"] = list(self.active)
                self.states = self.post("heartbeat", report)
                for jid, (job, future) in list(self.active.items()):
                    if future.done():
                        self.post(f"jobs/{jid}/finish", future.result())
                        (self.journal / (jid + ".json")).unlink(missing_ok=True)
                        del self.active[jid]
                    else:
                        self.post(f"jobs/{jid}/log", {"lease": job["lease"], "log": tail(self.logs / (jid + ".log"))})
                job = self.post("claim")
                if job:
                    self.save(job, claimed_at=time.time())
                    self.active[job["id"]] = (job, self.pool.submit(self.execute, job))
            except Exception as exc:
                print(f"Worker connection/probe error: {exc}", file=sys.stderr, flush=True)
            self.stop.wait(2)
        self.pool.shutdown(wait=True)
        try:
            self.recover()  # report what stopped (an interrupted job goes back in the queue); after boot otherwise
        except Exception as exc:
            print(f"Worker could not report stopped jobs now; they are reported when it starts: {exc}", file=sys.stderr, flush=True)
