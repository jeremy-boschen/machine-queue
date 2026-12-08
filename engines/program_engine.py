"""program.run@1 on this machine: run a reviewed program release (docs/PROGRAMS.md).

    MQ_ENGINE_CONFIG=data/program.engine.json .venv/Scripts/python.exe engines/program_engine.py \\
        --target windows-x86_64 --root /srv/ai/apps/programs --models-root /srv/ai/models/programs \\
        --tool ffmpeg=/usr/local/bin

It offers every release under programs/ that has a passing review record and is built here for --target
(`python -m machine_queue.programs build ...`). A job names the release and entry; its runs go to one process
that loads the models once. The process is `<release venv python> <entry script> <job.json>` from the release's
checkout, in a kill-on-close process group, with the offline variables and caches pointed at the job folder
(a hidden download fails instead of fetching). Each run's declared outputs come back hash-checked; a run whose
report says ok false fails the job (other runs' outputs are still attached).

A release with no verified measurement on this kind of pool takes only calls marked "smoke": true; the smoke
job's result gives the numbers for programs/<name>/measurements.jsonl.
"""
import argparse
import json
import os
import shutil
import signal
import subprocess
import sys
import threading
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path[:0] = [str(ROOT / "sdk"), str(ROOT)]
from mq_engine import Cancelled, Engine, TaskFailed, TaskType  # noqa: E402
from machine_queue import programs  # noqa: E402
from machine_queue.owned_process import OwnedProcess, StopNotVerified  # noqa: E402

IMPLEMENTATION = "mq-program"
TASK = "program.run@1"


def gpu_facts():
    try:
        name, mem = subprocess.run(["nvidia-smi", "--query-gpu=name,memory.total", "--format=csv,noheader,nounits"],
                                   capture_output=True, text=True, timeout=10,
                                   creationflags=subprocess.CREATE_NO_WINDOW if os.name == "nt" else 0
                                   ).stdout.splitlines()[0].split(", ")
        return {"accelerator": name.strip(), "vram_gib": round(float(mem) / 1024), "vram_mib": int(float(mem))}
    except (OSError, IndexError, ValueError, subprocess.TimeoutExpired):
        return {}


class GpuSampler:
    """Peak whole-card memory while a job runs (includes other processes on the card)."""
    def __init__(self):
        self.peak, self.stop = None, threading.Event()

    def __enter__(self):
        def loop():
            while not self.stop.is_set():
                try:
                    out = subprocess.run(["nvidia-smi", "--query-gpu=memory.used", "--format=csv,noheader,nounits"],
                                         capture_output=True, text=True, timeout=5,
                                         creationflags=subprocess.CREATE_NO_WINDOW if os.name == "nt" else 0).stdout
                    self.peak = max(self.peak or 0, int(out.strip().splitlines()[0]))
                except (OSError, IndexError, ValueError, subprocess.TimeoutExpired):
                    pass
                self.stop.wait(1)
        self.thread = threading.Thread(target=loop, daemon=True)
        self.thread.start()
        return self

    def __exit__(self, *exc):
        self.stop.set()
        self.thread.join(timeout=10)


class Lines:
    """Split the child's output into lines: progress lines become queue progress, all go to the log."""
    def __init__(self, job):
        self.job, self.buf = job, b""

    def feed(self, chunk):
        self.buf += chunk
        *lines, self.buf = self.buf.split(b"\n")
        for raw in lines:
            line = raw.decode("utf-8", "replace").rstrip("\r")
            self.job.log(line)
            p = programs.progress_line(line)
            if p:
                self.job.progress(p.get("message", "running"), current=p.get("current"), total=p.get("total"), force=True)

    def flush(self):
        if self.buf:
            self.feed(b"\n")


class Runner:
    def __init__(self, a):
        self.target, self.root, self.models_root = a.target, a.root, a.models_root
        self.folder = Path(a.releases)
        self.tools = {}
        for spec in a.tool:
            name, _, path = spec.partition("=")
            if name not in programs.TOOLS or not Path(path).is_dir():
                raise SystemExit(f"--tool {spec}: a known tool name and an existing folder")
            self.tools[name] = path
        self.gpu = gpu_facts()
        self.proc = None

    def available(self):
        """{name: (Release, build record)} for reviewed releases built here, re-read at each registration."""
        found, _ = programs.releases(self.folder)
        out = {}
        for name, r in found.items():
            if not r.reviewed() or self.target not in r.spec["targets"] or r.spec.get("data"):
                continue   # data releases are cloud-only (their data is baked into the cloud image)
            if set(r.spec.get("tools", [])) - set(self.tools):
                continue
            if r.spec["resources"]["device"] == "cuda" and self.gpu.get("vram_gib", 0) < r.spec["resources"].get("min_vram_gib", 0):
                continue
            record = programs.built(r, self.target, self.root, self.models_root)
            if record:
                out[name] = (r, record)
        return out

    def offer(self):
        found = self.available()
        os_name, arch = self.target.split("-", 1)
        return {"implementation": IMPLEMENTATION, "revision": 1,
                "narrow": {"properties": {"release": {"enum": sorted(found) or ["(none built)"]}}},
                "facts": {"device": "cuda" if self.gpu else "cpu", "os": os_name, "arch": arch, "provider": "local",
                          **{k: v for k, v in self.gpu.items() if k in ("accelerator", "vram_gib")}},
                "inputs": [f"input{i}" for i in range(1, 17)], "ext": {IMPLEMENTATION: 1}}

    def capabilities(self):
        return {"releases": {n: {"identity": r.identity, "entries": sorted(r.spec["entries"]),
                                 "measured": bool(r.measured("local"))} for n, (r, _) in self.available().items()}}

    def pids(self):
        proc = self.proc
        return proc.pids() if proc is not None else []

    def run(self, job):
        p = job.payload
        found = self.available()
        if p["release"] not in found:
            raise TaskFailed(f"release {p['release']!r} is not reviewed and built here")
        release, record = found[p["release"]]
        if p.get("identity") and p["identity"] != release.identity:
            raise TaskFailed(f"{release.name} here is {release.short}, not the identity the call pins")
        if not p.get("smoke") and not release.measured("local"):
            raise TaskFailed(f"{release.name} {release.short} has no verified measurement on a local pool yet; "
                             "submit one run with \"smoke\": true first and record it")
        entry_name = p.get("entry") or next(iter(release.spec["entries"]))
        entry = release.entry(entry_name)
        try:
            runs = programs.plan_runs(release, {**p, "entry": entry_name}, set(job.inputs))
        except programs.ReleaseError as exc:
            raise TaskFailed(str(exc)) from None
        work = job.work_dir
        names = p.get("input_names") or {}
        slot_paths = {}
        for slot in sorted({s for r in runs for s in r["inputs"].values()}):
            src = job.input_path(slot)
            name = names.get(slot, slot)
            dest = work / "in" / slot / programs.safe_rel(name, "input name")
            dest.parent.mkdir(parents=True, exist_ok=True)
            if not dest.exists():
                shutil.copyfile(src, dest)
            slot_paths[slot] = dest
        cache = work / "cache"
        programs.write_job_file(work / "job.json", release, entry_name, runs, slot_paths, record["models"], work / "out")
        env = {**os.environ, **programs.OFFLINE_ENV, "MQ_MODELS": record["models"], "HF_HOME": str(cache / "hf"),
               "TORCH_HOME": str(cache / "torch"), "XDG_CACHE_HOME": str(cache / "xdg"), "MPLCONFIGDIR": str(cache / "mpl")}
        env["PATH"] = os.pathsep.join([*(self.tools[t] for t in release.spec.get("tools", [])), env.get("PATH", "")])
        script = Path(record["source"]) / ".mq" / entry["script"]
        argv = [record["python"], str(script), str(work / "job.json")]
        job.log(f"[program-engine] {release.name} {release.short} entry {entry_name}: {len(runs)} run(s)")
        job.progress(f"Starting {release.name} ({len(runs)} run(s))", force=True)
        lines = Lines(job)
        started = time.monotonic()
        with GpuSampler() as gpu:
            self.proc = OwnedProcess(argv, cwd=record["source"], env=env, on_output=lines.feed)
            try:
                while self.proc.poll() is None:
                    if job.cancelled:
                        self.proc.stop(60)
                        raise Cancelled(job.abort_reason or "cancelled")
                    time.sleep(0.5)
                code = self.proc.poll()
                try:
                    self.proc.stop(60)
                except StopNotVerified as exc:
                    job.log(f"[program-engine] {exc}")
            finally:
                proc, self.proc = self.proc, None
                if proc.poll() is None or proc.alive():
                    try:
                        proc.stop(60)
                    except StopNotVerified:
                        pass
        lines.flush()
        seconds = round(time.monotonic() - started, 2)
        if code != 0:
            tail = "\n".join(job.log_text().splitlines()[-15:])
            raise TaskFailed(f"{release.name} exited with code {code}:\n{tail}")
        return self.collect(job, release, entry, runs, work, seconds, gpu.peak)

    def collect(self, job, release, entry, runs, work, seconds, peak_mib):
        reports, failed, files = programs.collect_runs(entry, [r["id"] for r in runs], work / "out", work)
        for path, role, mime, meta in files:
            job.artifact(path, role, mime, **meta)
        vram = self.gpu.get("vram_mib")
        result = {"release": release.name, "identity": release.identity, "target": self.target,
                  "run_seconds": seconds, "runs": reports, "peak_card_mib": peak_mib,
                  "card_mib": vram, "dedicated_memory_full": bool(peak_mib and vram and peak_mib >= vram - 256),
                  "network_at_run_time": "not blocked on a local pool; offline variables set, caches empty per job"}
        if result["dedicated_memory_full"]:
            job.log("[program-engine] the card's dedicated memory was full; on Windows the driver may have spilled "
                    "to shared memory, so timings are not comparable")
        if failed:
            raise TaskFailed("; ".join(failed)[:2000])
        return result

    def recover(self, job):
        # The program ran in a kill-on-close group of the engine process that died, so it is not running.
        if os.name == "nt":
            raise TaskFailed("the engine restarted while the program ran; it ended with the engine")
        from mq_engine import Uncertain
        raise Uncertain("the engine restarted while the program ran; check for a running process before reconciling")


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--target", choices=programs.TARGETS, required=True)
    ap.add_argument("--root", required=True, help="where releases are built (python -m machine_queue.programs build --root)")
    ap.add_argument("--models-root", required=True)
    ap.add_argument("--releases", default=str(programs.PROGRAMS), help="the release folders (default: programs/)")
    ap.add_argument("--tool", action="append", default=[], metavar="NAME=DIR", help="a host tool's folder, e.g. ffmpeg=/usr/local/bin")
    ap.add_argument("--config", help="Engine credential file (default: MQ_ENGINE_CONFIG)")
    a = ap.parse_args()
    runner = Runner(a)
    task = TaskType(TASK, "Run a reviewed program release (repo + locked environment + pinned models) on this machine.",
                    None, runner.run, resources="gpu" if runner.gpu else "background", stack="program", offer=runner.offer)
    engine = Engine([task], version="1.0", config=a.config, pids=runner.pids, recover=runner.recover,
                    capabilities=runner.capabilities)
    signal.signal(signal.SIGINT, lambda *_: engine.shutdown())
    signal.signal(signal.SIGTERM, lambda *_: engine.shutdown())
    print(f"program-engine {a.target}: {', '.join(sorted(runner.available())) or 'no releases built yet'}", flush=True)
    engine.run()


if __name__ == "__main__":
    main()
