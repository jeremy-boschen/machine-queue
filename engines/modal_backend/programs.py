"""program.run@1 on the shared cloud pool: a reviewed program release in a one-off Modal Sandbox.

Each release's Linux image (pinned base, apt tools, the repo at its commit plus patches, a venv from the hashed
lock) is built once by an operator command (`build-image`, $0.75 reserved per build) and recorded by its build
key; a script-only change reuses it because entry files travel with the job and are hash-checked in the
sandbox before they run. Models are staged by path and SHA-256 into a separate volume by a CPU-only sandbox
and mounted read-only. The GPU sandbox runs with network blocked, a hard timeout from the job, and only the
programs job volume (never the comfy models or state). Admission reserves the job's worst case in the shared
ledger before anything starts; a lost submission is uncertain and never resubmitted; cancellation waits for
the sandbox to stop. Verified outputs are imported, and the job's cloud folder is removed an hour later.

    python -m engines.modal_backend.programs build-image programs/example-program --state-dir data/modal
"""
import argparse
import hashlib
import io
import json
import math
import re
import threading
import time
from pathlib import Path

from mq_engine import Cancelled, TaskFailed, Uncertain
from machine_queue import programs
from .adapter import APP, ENV, GPUS, digest_payload
from .core import ALLOWANCE, Ledger, atomic_json, digest, record, relative_path

MODELS = APP + "-program-models"
JOBS = APP + "-program-jobs"
TARGET = "linux-x86_64"
# Modal's list rates per GPU-hour (from its billing rates API); used only for the ledger's audit record.
GPU_HOURLY = {"T4": .59, "L4": .80, "A10G": 1.10, "L40S": 1.95, "A100-40GB": 2.10, "A100-80GB": 2.50,
              "RTX-PRO-6000": 3.03, "H100": 3.95, "H200": 4.54, "B200": 6.25, "B300": 7.10}
HOST_HOURLY = 4 * .0473 + 32 * .008              # up to 4 CPUs and 32 GiB
STARTUP_SECONDS = 300                            # allocation, image pull and model load before the program's own timeout
EGRESS_USD = .08
MAX_TIMEOUT = 6 * 3600   # maximum job timeout; the admission hold still scales with it
BUILD_USD = .75

# Runs inside the sandbox before the program: check every entry file and input against the request, then
# replace this process with the release's Python. Standard library only; the request comes from the volume.
BOOTSTRAP = r'''
import hashlib, json, os, sys
request = json.load(open(sys.argv[1]))
def sha(p):
    h = hashlib.sha256()
    with open(p, "rb") as f:
        for b in iter(lambda: f.read(8 << 20), b""): h.update(b)
    return h.hexdigest()
for path, want in request["check"].items():
    if sha(path) != want: raise SystemExit("MQ_INTEGRITY " + path)
os.makedirs(request["cache"], exist_ok=True)
for k, v in request["env"].items(): os.environ[k] = v
os.chdir(request["cwd"])
print("MQ_VERIFIED", len(request["check"]), flush=True)
os.execv(request["argv"][0], request["argv"])
'''


def image_key(release):
    spec, t = release.spec, release.spec["targets"][TARGET]
    files = {p: release.file_hashes[p] for p in spec.get("patches", [])}
    return hashlib.sha256(programs.canonical({
        "base": t.get("base_image"), "apt": t.get("apt", []), "python": spec["python"], "env": release.env_key(TARGET),
        "source": spec.get("source"), "patches": files, "data": spec.get("data", []), "recipe": IMAGE_RECIPE}).encode()).hexdigest()[:24]


IMAGE_RECIPE = 2   # 2: NVIDIA pip libraries on the loader path, with unversioned names (cuDNN 8 opens "libnvrtc.so")


def nvidia_lib_dirs(release):
    """Loader folders of the lock's NVIDIA pip packages (nvidia-cuda-nvrtc-cu11 -> nvidia/cuda_nvrtc/lib)."""
    lock = (release.folder / release.spec["targets"][TARGET]["lock"]).read_text(encoding="utf-8")
    site = f"/opt/venv/lib/python{release.spec['python']}/site-packages/nvidia"
    names = sorted({re.sub(r"-cu\d+$", "", n[len("nvidia-"):]).replace("-", "_")
                    for n, _, _ in programs.lock_packages(lock) if n.startswith("nvidia-")})
    return [f"{site}/{n}/lib" for n in names]


DATA_ROOT = "/opt/program/data"


def check_data(release, data_dir):
    """The release's data files in the operator's folder, each matching its bytes and sha256: [(local, image path)]."""
    out = []
    for d in release.spec.get("data", []):
        local = Path(data_dir or "") / d["path"]
        if not data_dir or not local.is_file():
            raise programs.ReleaseError(f"data {d['path']}: give --data-dir holding it")
        if local.stat().st_size != d["bytes"] or programs.sha256_file(local) != d["sha256"]:
            raise programs.ReleaseError(f"data {d['path']}: bytes or sha256 differ from the release")
        out.append((local, f"{DATA_ROOT}/{relative_path(d['path'])}"))
    return out


def build_image_definition(modal, release, data_dir=None):
    """The Modal image for a release. Nothing here runs at job time."""
    spec, t = release.spec, release.spec["targets"][TARGET]
    if not t.get("base_image"):
        raise programs.ReleaseError(f"{release.name}: the linux target needs a pinned base_image")
    lock = release.folder / t["lock"]
    pip = ["/opt/venv/bin/python", "-m", "pip", "install", "--no-cache-dir", "--require-hashes", "--no-deps", "-r", "/opt/lock.txt"]
    for url in spec.get("indexes", []):
        pip += ["--extra-index-url", url]
    pip += ["--only-binary", ":all:"]
    for name in t.get("source_builds", []):
        pip += ["--no-binary", name]   # the reviewed exceptions, built from their sdist
    image = modal.Image.from_registry(t["base_image"])
    apt = sorted(set(t.get("apt", [])) | {"git"})
    image = image.run_commands("timeout 300 sh -c 'apt-get update && apt-get install -y --no-install-recommends "
                               + " ".join(apt) + " && rm -rf /var/lib/apt/lists/*'")
    if spec.get("source"):
        image = image.run_commands(f"git init -q /opt/program/src && git -C /opt/program/src fetch -q --depth 1 "
                                   f"{spec['source']['repo']} {spec['source']['commit']} && git -C /opt/program/src checkout -q FETCH_HEAD")
    else:
        image = image.run_commands("mkdir -p /opt/program/src")
    for local, remote in check_data(release, data_dir):   # first, so a script or lock change keeps these layers cached
        image = image.add_local_file(local, remote, copy=True)
    for p in spec.get("patches", []):
        image = image.add_local_file(release.folder / p, "/opt/program/patches/" + relative_path(p), copy=True)
        image = image.run_commands(f"git -C /opt/program/src apply --whitespace=nowarn /opt/program/patches/{relative_path(p)}")
    image = (image.add_local_file(lock, "/opt/lock.txt", copy=True)
             .run_commands(f"python{spec['python']} -m venv /opt/venv || python -m venv /opt/venv",
                           "timeout 1500 " + " ".join(pip)))
    libs = nvidia_lib_dirs(release)
    if libs:
        # pip's CUDA wheels ship only versioned files (libnvrtc.so.11.2); cuDNN 8 dlopens the bare name.
        image = image.run_commands(
            "for d in " + " ".join(libs) + "; do [ -d $d ] || continue; for f in $d/lib*.so.*; do "
            "b=${f%%.so.*}.so; [ -e $b ] || ln -s $(basename $f) $b; done; done").env({"LD_LIBRARY_PATH": ":".join(libs)})
        if any(d.endswith("/cuda_nvrtc/lib") for d in libs):
            image = image.run_commands("/opt/venv/bin/python -c \"import ctypes; ctypes.CDLL('libnvrtc.so'); print('libnvrtc.so loads')\"")
    return image


def rate(gpu):
    return GPU_HOURLY[gpu] + HOST_HOURLY


CPU_USD_HOUR, MEM_USD_GIB_HOUR = 0.0473, 0.008   # Modal list prices per core-hour and GiB-hour (2026-11)


def sandbox_size(release):
    """(cpu, memory MiB) requests for the sandbox: the default, or the release's cloud_cpu / cloud_memory_gib"""
    res = release.spec.get("resources") or {}
    cpu = res.get("cloud_cpu"); mem = res.get("cloud_memory_gib")
    return ((cpu, cpu) if cpu else (2, 4)), ((mem * 1024, mem * 1024) if mem else (16384, 32768))


def admission_usd(gpu, timeout, cpu=None, mem_gib=None):
    # rate() already covers the default sandbox (HOST_HOURLY: 4 CPUs, 32 GiB); charge only what a release adds
    extra = max(0, (cpu or 4) - 4) * CPU_USD_HOUR + max(0, (mem_gib or 32) - 32) * MEM_USD_GIB_HOUR
    return round((timeout + STARTUP_SECONDS) * (rate(gpu) + extra) / 3600 + EGRESS_USD, 2)


class CloudPrograms:
    def __init__(self, state_dir, ledger, modal_module=None, folder=None):
        if modal_module is None:
            import modal as modal_module
        self.modal, self.ledger = modal_module, ledger
        self.root = Path(state_dir) / "programs"
        self.root.mkdir(parents=True, exist_ok=True)
        self.folder = Path(folder or programs.PROGRAMS)
        self.images_path = self.root / "images.json"

    # ---- what is offered -----------------------------------------------------------------------------------
    def images(self):
        try:
            return json.loads(self.images_path.read_text())
        except (OSError, ValueError):
            return {}

    def available(self):
        found, _ = programs.releases(self.folder)
        images = self.images()
        return {n: r for n, r in found.items() if r.reviewed() and TARGET in r.spec["targets"] and image_key(r) in images}

    def offer(self):
        names = sorted(self.available())
        return {"implementation": "mq-program", "revision": 1,
                "narrow": {"properties": {"release": {"enum": names or ["(none built)"]}}},
                "facts": {"provider": "modal", "device": "cuda", "accelerator": "L40S", "vram_gib": 48, "os": "linux", "arch": "x86_64"},
                "inputs": [f"input{i}" for i in range(1, 17)], "ext": {"mq-program": 1}}

    def capabilities(self):
        return {n: {"identity": r.identity, "gpu": r.spec["resources"].get("cloud_gpu", "L40S"),
                    "measured": bool(r.measured("modal")),
                    "admission_usd_per_10_min": admission_usd(r.spec["resources"].get("cloud_gpu", "L40S"), 600)}
                for n, r in self.available().items()}

    # ---- operator: build an image --------------------------------------------------------------------------
    def build_image(self, release, data_dir=None):
        if not release.reviewed():
            raise programs.ReleaseError(f"{release.name} {release.short} has no passing review record")
        key = image_key(release)
        if key in self.images():
            print(f"image for {release.name} ({key}) already built", flush=True)
            return self.images()[key]
        self.ledger.reserve("program-image:" + key, BUILD_USD, {"purpose": "bounded program image build", "release": release.name})
        image = build_image_definition(self.modal, release, data_dir)
        app = self.modal.App.lookup(APP, environment_name=ENV, create_if_missing=True)
        with self.modal.enable_output():
            image.build(app)
        entry = {"image_id": image.object_id, "release": release.name, "identity": release.identity, "built_at": time.time()}
        images = self.images()
        images[key] = entry
        atomic_json(self.images_path, images)
        return entry

    # ---- models --------------------------------------------------------------------------------------------
    def prepare_models(self, release, check, progress):
        """Every model of the release in the program models volume under /<release>/, verified by a CPU sandbox."""
        from .stage_public import download_script
        volume = self.modal.Volume.from_name(MODELS, environment_name=ENV, create_if_missing=True)
        manifest = {"files": [{k: m[k] for k in ("path", "bytes", "sha256", "url")} for m in release.spec.get("models", [])]}
        if not manifest["files"]:
            return volume
        name = f"/{release.name}/.manifest.json"
        key = digest_payload(manifest)
        journal = self.root / f"stage-{key}.json"
        if journal.exists() and json.loads(journal.read_text()).get("verified_at"):
            return volume   # this manifest was read back from the volume and matched; the volume only grows
        try:
            if json.loads(b"".join(volume.read_file(name))) == manifest:
                atomic_json(journal, {**(json.loads(journal.read_text()) if journal.exists() else {}), "verified_at": time.time()})
                return volume
        except FileNotFoundError:
            pass
        size = sum(f["bytes"] for f in manifest["files"])
        if journal.exists():
            saved = json.loads(journal.read_text())
            if not saved.get("sandbox_id"):
                raise Uncertain("model staging submission uncertain; never resubmitted automatically")
            sandbox = self.modal.Sandbox.from_id(saved["sandbox_id"])
        else:
            self.ledger.reserve("program-storage:" + key, max(.01, round(size / 1024**3 * .09 * 7 / 30, 2)),
                                {"bytes": size, "purpose": "program model storage seven days at list rate"})
            self.ledger.reserve("program-stage:" + key, .25, {"purpose": "900 second CPU-only model staging"})
            atomic_json(journal, {"phase": "submitting"})
            try:
                sandbox = self.modal.Sandbox.create(
                    "python", "-u", "-c", download_script(manifest, root=f"/models/{release.name}", manifest_name=".manifest.json"),
                    app=self.modal.App.lookup(APP, environment_name=ENV), image=self.modal.Image.debian_slim(python_version="3.12"),
                    cpu=(2, 2), memory=(256, 256), timeout=900, volumes={"/models": volume})
            except Exception:
                raise Uncertain("model staging submission outcome unknown; hold retained") from None
            atomic_json(journal, {"sandbox_id": sandbox.object_id, "started": time.time()})
        try:
            while sandbox.poll() is None:
                check()
                progress(f"Staging {release.name} models ({size / 1e9:.1f} GB, CPU only)")
                time.sleep(5)
        except BaseException:
            sandbox.terminate()
            if sandbox.poll() is None:
                raise Uncertain("model staging termination unconfirmed") from None
            raise
        if sandbox.returncode:
            raise TaskFailed("model staging failed; journal and hold retained for reconciliation")
        if json.loads(b"".join(volume.read_file(name))) != manifest:
            raise TaskFailed("staged model manifest differs from the release")
        atomic_json(journal, {**json.loads(journal.read_text()), "verified_at": time.time()})
        return volume

    # ---- a job ---------------------------------------------------------------------------------------------
    def run(self, job):
        if job.spec.get("pool") != "modal-render":
            raise TaskFailed("cloud programs require the explicit paid pool modal-render")
        p = job.payload
        found = self.available()
        if p["release"] not in found:
            raise TaskFailed(f"release {p['release']!r} is not reviewed with a built cloud image")
        release = found[p["release"]]
        if p.get("identity") and p["identity"] != release.identity:
            raise TaskFailed(f"{release.name} here is {release.short}, not the identity the call pins")
        if not p.get("smoke") and not release.measured("modal"):
            raise TaskFailed(f"{release.name} {release.short} has no verified cloud measurement yet; submit one smoke run first")
        gpu = (job.spec.get("ext", {}).get("mq-program", {}).get("params", {}).get("gpu")
               or release.spec["resources"].get("cloud_gpu", "L40S"))   # a job may name any Modal card
        if gpu not in GPUS:
            raise TaskFailed(f"unknown Modal GPU {gpu!r}; one of {', '.join(GPUS)}")
        timeout = int(job.spec.get("timeout_seconds") or 0)
        if not 60 <= timeout <= MAX_TIMEOUT:
            raise TaskFailed(f"give timeout_seconds between 60 and {MAX_TIMEOUT}; it bounds the paid sandbox")
        res = release.spec.get("resources") or {}
        hold = admission_usd(gpu, timeout, res.get("cloud_cpu"), res.get("cloud_memory_gib"))
        entry_name = p.get("entry") or next(iter(release.spec["entries"]))
        entry = release.entry(entry_name)
        try:
            runs = programs.plan_runs(release, {**p, "entry": entry_name}, set(job.inputs))
        except programs.ReleaseError as exc:
            raise TaskFailed(str(exc)) from None
        journal = self.root / f"job-{job.id}.json"
        if journal.exists():
            return self.recover(job)
        job.check()
        self.prepare_models(release, job.check, lambda m: job.progress(m, force=True))
        job.check()
        image = self.images()[image_key(release)]
        request, uploads = self.request(job, release, entry_name, entry, runs)
        fingerprint = digest_payload({"request": request, "gpu": gpu, "timeout": timeout, "image": image["image_id"]})
        self.ledger.reserve(job.id, hold, {"request_sha256": fingerprint, "gpu": gpu, "release": release.identity})
        atomic_json(journal, {"state": "submitting", "fingerprint": fingerprint, "release": release.name})
        try:
            jobs = self.modal.Volume.from_name(JOBS, environment_name=ENV, create_if_missing=True)
            with jobs.batch_upload(force=True) as batch:
                for local, remote in uploads:
                    batch.put_file(local, remote)
                batch.put_file(io.BytesIO(json.dumps(request).encode()), f"/{job.id}/request.json")
            sandbox = self.modal.Sandbox.create(
                "python3", "-I", "-c", BOOTSTRAP, f"/job/{job.id}/request.json",
                app=self.modal.App.lookup(APP, environment_name=ENV), image=self.modal.Image.from_id(image["image_id"]),
                gpu=gpu, cpu=sandbox_size(release)[0], memory=sandbox_size(release)[1], timeout=timeout, block_network=True,
                volumes={"/models": self.modal.Volume.from_name(MODELS, environment_name=ENV, create_if_missing=True).read_only(),
                         "/job": jobs})
        except Exception:
            raise Uncertain("cloud program submission outcome unknown; budget reservation retained") from None
        submitted = time.time()
        atomic_json(journal, {"state": "submitted", "fingerprint": fingerprint, "release": release.name,
                              "sandbox_id": sandbox.object_id, "local_submit": submitted})
        return self.follow(job, release, entry, runs, sandbox, submitted, gpu)

    def request(self, job, release, entry_name, entry, runs):
        base = f"/job/{job.id}"
        names = job.payload.get("input_names") or {}
        uploads, check, slot_paths = [], {}, {}
        for slot in sorted({s for r in runs for s in r["inputs"].values()}):
            local = job.input_path(slot)
            remote = f"{base}/in/{slot}/" + programs.safe_rel(names.get(slot, slot), "input name")
            uploads.append((local, remote[len("/job"):]))
            check[remote] = digest(local)
            slot_paths[slot] = remote
        for f in release.spec.get("files", []):
            remote = f"{base}/release/{relative_path(f)}"
            uploads.append((release.folder / f, remote[len("/job"):]))
            check[remote] = release.file_hashes[f]
        job_file = {"release": release.name, "identity": release.identity, "entry": entry_name, "models": f"/models/{release.name}",
                    **({"data": DATA_ROOT} if release.spec.get("data") else {}),
                    "runs": [{"id": r["id"], "args": r["args"], "out": f"{base}/out/{r['id']}",
                              "inputs": {n: slot_paths[s] for n, s in r["inputs"].items()}} for r in runs]}
        local_job = job.work_dir / "job.json"
        local_job.write_text(json.dumps(job_file))
        uploads.append((local_job, f"/{job.id}/job.json"))
        check[f"{base}/job.json"] = digest(local_job)
        cache = f"/tmp/mq-cache"
        env = {**programs.OFFLINE_ENV, "MQ_MODELS": f"/models/{release.name}", "HF_HOME": cache + "/hf",
               "TORCH_HOME": cache + "/torch", "XDG_CACHE_HOME": cache + "/xdg", "MPLCONFIGDIR": cache + "/mpl"}
        mkdirs = " ".join(r["out"] for r in job_file["runs"])
        request = {"check": check, "env": env, "cache": cache, "cwd": "/opt/program/src",
                   "argv": ["/bin/sh", "-c", f'mkdir -p {mkdirs} && exec /opt/venv/bin/python "$0" "$1"',
                            f"{base}/release/{relative_path(entry['script'])}", f"{base}/job.json"]}
        return request, uploads

    def recover(self, job):
        journal = self.root / f"job-{job.id}.json"
        if not journal.exists():
            raise Uncertain("no cloud program journal; reconcile before any retry")
        row = json.loads(journal.read_text())
        if not row.get("sandbox_id"):
            raise Uncertain("cloud program submission interrupted without a sandbox ID; never resubmitted automatically")
        release = programs.Release(self.folder / row["release"])
        entry_name = job.payload.get("entry") or next(iter(release.spec["entries"]))
        runs = programs.plan_runs(release, {**job.payload, "entry": entry_name}, set(job.inputs))
        sandbox = self.modal.Sandbox.from_id(row["sandbox_id"])
        return self.follow(job, release, release.entry(entry_name), runs, sandbox, row.get("local_submit"),
                           release.spec["resources"].get("cloud_gpu", "L40S"))

    def follow(self, job, release, entry, runs, sandbox, submitted, gpu):
        def pump():
            try:
                for line in sandbox.stdout:
                    line = line.rstrip("\n")
                    job.log(line)
                    prog = programs.progress_line(line)
                    if prog:
                        job.progress(prog.get("message", "running"), current=prog.get("current"), total=prog.get("total"), force=True)
            except Exception as exc:  # the log stream is best effort; the exit code decides
                job.log(f"[cloud-program] log stream ended: {type(exc).__name__}")
        reader = threading.Thread(target=pump, daemon=True)
        reader.start()
        while True:
            try:
                code = sandbox.poll()
            except Exception:
                raise Uncertain("cloud sandbox status unavailable; bounded remote work may still be running") from None
            if code is not None:
                break
            if job.cancelled:
                try:
                    sandbox.terminate()
                    deadline = time.monotonic() + 60
                    while sandbox.poll() is None and time.monotonic() < deadline:
                        time.sleep(2)
                    if sandbox.poll() is None:
                        raise RuntimeError
                except Exception:
                    raise Uncertain("cloud sandbox termination not confirmed; reservation retained") from None
                raise Cancelled(job.abort_reason or "cancelled")
            job.wait(5)
        reader.join(timeout=30)
        finished = time.time()
        try:
            stderr = sandbox.stderr.read()[-4000:]
        except Exception:
            stderr = ""
        if stderr:
            job.log(stderr)
        elapsed = max(0, finished - (submitted or finished))
        if code != 0:
            raise TaskFailed(f"{release.name} exited with code {code} in the cloud sandbox" + (" (integrity check)" if "MQ_INTEGRITY" in stderr else ""))
        self.download(job, entry, runs)
        reports, failed, files = programs.collect_runs(entry, [r["id"] for r in runs], job.work_dir / "out", job.work_dir)
        for path, role, mime, meta in files:
            job.artifact(path, role, mime, **meta)
        journal = self.root / f"job-{job.id}.json"
        row = json.loads(journal.read_text())
        atomic_json(journal, {**row, "retrieved_at": time.time(), "exit": code})
        record(self.root / "measurements.jsonl", job_id=job.id, release=release.name, identity=release.identity, gpu=gpu,
               runs=len(runs), wall_seconds=round(elapsed, 2), outcome="failed" if failed else "verified")
        if failed:
            raise TaskFailed("; ".join(failed)[:2000])
        return {"release": release.name, "identity": release.identity, "gpu": gpu, "run_seconds": round(elapsed, 2),
                "runs": reports, "cost_basis": "see Modal billing (python -m engines.modal_backend.billing)",
                "network_at_run_time": "blocked"}

    def download(self, job, entry, runs):
        """Copy each run's out folder from the job volume; collect_runs then checks what the entry declared."""
        jobs = self.modal.Volume.from_name(JOBS, environment_name=ENV)
        for r in runs:
            prefix = f"/{job.id}/out/{r['id']}"
            try:
                listing = jobs.listdir(prefix, recursive=True)
            except FileNotFoundError:
                continue
            for entry_ in listing:
                if getattr(entry_, "type", None) is not None and getattr(entry_.type, "name", "FILE") != "FILE":
                    continue
                rel = relative_path(entry_.path.lstrip("/")[len(prefix.lstrip("/")) + 1:])
                dest = job.work_dir / "out" / r["id"] / rel
                dest.parent.mkdir(parents=True, exist_ok=True)
                with dest.open("wb") as f:
                    for chunk in jobs.read_file(f"{prefix}/{rel}"):
                        f.write(chunk)

    def cleanup_retrieved(self, grace=3600):
        jobs = None
        for path in self.root.glob("job-*.json"):
            row = json.loads(path.read_text())
            if row.get("retrieved_at") and not row.get("cleaned_at") and time.time() - row["retrieved_at"] >= grace:
                jobs = jobs or self.modal.Volume.from_name(JOBS, environment_name=ENV)
                try:
                    jobs.remove_file("/" + path.stem[len("job-"):], recursive=True)
                except FileNotFoundError:
                    pass
                atomic_json(path, {**row, "cleaned_at": time.time()})


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    sub = ap.add_subparsers(dest="cmd", required=True)
    b = sub.add_parser("build-image")
    b.add_argument("folder", type=Path)
    b.add_argument("--state-dir", type=Path, required=True)
    b.add_argument("--data-dir", type=Path, help="folder holding the release's data files (checked by sha256)")
    e = sub.add_parser("estimate")
    e.add_argument("folder", type=Path)
    e.add_argument("--timeout", type=int, required=True)
    a = ap.parse_args()
    release = programs.Release(a.folder)
    if a.cmd == "estimate":
        gpu = release.spec["resources"].get("cloud_gpu", "L40S")
        print(json.dumps({"release": release.name, "gpu": gpu, "timeout": a.timeout,
                          "cost_cap_cents_needed": math.ceil(admission_usd(gpu, a.timeout) * 100),
                          "measured": release.measured("modal")}, indent=1))
        return
    # Safe beside the running controller: the ledger is SQLite-serialised and images.json is replaced
    # atomically; nothing here touches the deployed comfy function or its volumes.
    cloud = CloudPrograms(a.state_dir, Ledger(a.state_dir / "budget.sqlite", allowance=ALLOWANCE))
    print(json.dumps(cloud.build_image(release, a.data_dir), indent=1))


if __name__ == "__main__":
    main()
