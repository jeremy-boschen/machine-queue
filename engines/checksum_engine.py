"""File tasks on this machine's CPU pool.

file.checksum@1: a file's checksums and size, as JSON.
file.archive@1 / file.restore@1 (only where an archive root exists: MQ_ARCHIVE_ROOT, or /var/lib/machine-queue/archive when E: is
there, i.e. WORKER-GPU): verified offload of finished work from a short-of-space machine, and getting it back.
  archive  input `bundle`, a tar holding MANIFEST.json ({"files": {relpath: {"sha256", "bytes"}}}) and those files.
           Every file is extracted to a staging folder, checked against the manifest, then moved to
           <root>/<path>/<relpath> and checked again. A file already there with the same content is kept; one
           with different content fails the job before anything moves. The manifest is kept in
           <root>/<path>/.mq-archive/<manifest sha256>.json. Answers a receipt (JSON).
  restore  every archived file under <root>/<path> (or the named ones), checked against the kept manifests,
           as tar bundles (each with its MANIFEST.json) of at most BUNDLE_BYTES.
The client side is sdk/mq_archive.py.

    MQ_ENGINE_CONFIG=data/checksum.engine.json .venv/bin/python engines/checksum_engine.py           # the Mac
    MQ_ENGINE_CONFIG=data/checksum.engine.json .venv/Scripts/python.exe engines/checksum_engine.py   # WORKER-GPU

Standard library only. The answer depends on nothing but the file, so every machine's offer has the same
output class (mq-checksum/cpu) and apps need not ask where it runs: the queue picks the fastest."""
import hashlib
import io
import json
import os
import platform
import re
import shutil
import tarfile
import signal
import sys
import zlib
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "sdk"))
from mq_engine import Engine, TaskFailed, TaskType  # noqa: E402

IMPLEMENTATION = "mq-checksum"
CHUNK = 1 << 20
BUNDLE_BYTES = 1536 << 20   # under the queue's 2 GiB blob limit
SAFE_PATH = r"[A-Za-z0-9_][A-Za-z0-9 ._+-]*(/[A-Za-z0-9_][A-Za-z0-9 ._+-]*)*"
STATE = ".mq-archive"


def archive_root():
    root = os.environ.get("MQ_ARCHIVE_ROOT") or ("/var/lib/machine-queue/archive" if platform.system() == "Windows" and Path("E:/").is_dir() else "")
    return Path(root) if root else None


def facts():
    os_name = {"Darwin": "macos", "Windows": "windows", "Linux": "linux"}.get(platform.system(), platform.system().lower())
    arch = {"amd64": "x86_64", "arm64": "arm64", "aarch64": "arm64"}.get(platform.machine().lower(), platform.machine().lower())
    return {"device": "cpu", "os": os_name, "arch": arch, "provider": "local"}


def offer():
    return {"implementation": IMPLEMENTATION, "revision": 1, "facts": facts()}


def checksums(path, algorithms):
    """{algorithm: hex digest} and the size of the file at path."""
    hashers = {a: hashlib.new(a) for a in algorithms if a != "crc32"}
    crc, size = 0, 0
    with open(path, "rb") as f:
        while block := f.read(CHUNK):
            size += len(block)
            for h in hashers.values():
                h.update(block)
            if "crc32" in algorithms:
                crc = zlib.crc32(block, crc)
    out = {a: h.hexdigest() for a, h in hashers.items()}
    if "crc32" in algorithms:
        out["crc32"] = f"{crc:08x}"
    return out, size


def run(job):
    algorithms = job.payload.get("algorithms") or ["sha256"]
    digests, size = checksums(job.input_path("file"), algorithms)
    answer = {"size": size, **{a: digests[a] for a in sorted(digests)}}
    job.artifact(json.dumps(answer, sort_keys=True).encode(), "checksum", "application/json")


def safe(rel):
    """A relative path with no '..', drive or leading slash, and no part starting with a dot."""
    if not isinstance(rel, str) or not re.fullmatch(SAFE_PATH, rel) or any(p in (".", "..") for p in rel.split("/")):
        raise TaskFailed(f"unsafe path {rel!r}")
    return rel


def sha256(path):
    return checksums(path, ["sha256"])[0]["sha256"]


def archive_bundle(tar_path, root, path, stage):
    """Store one bundle under root/path. Returns the receipt."""
    dest_dir = Path(root) / safe(path)
    shutil.rmtree(stage, ignore_errors=True)
    stage = Path(stage)
    stage.mkdir(parents=True)
    with tarfile.open(tar_path) as tar:
        members = {m.name: m for m in tar.getmembers()}
        if "MANIFEST.json" not in members:
            raise TaskFailed("bundle has no MANIFEST.json")
        manifest_bytes = tar.extractfile(members.pop("MANIFEST.json")).read()
        files = json.loads(manifest_bytes)["files"]
        if set(members) != set(files):
            raise TaskFailed(f"bundle and manifest differ: {sorted(set(members) ^ set(files))[:5]}")
        for rel, m in members.items():
            safe(rel)
            if not m.isreg():
                raise TaskFailed(f"{rel}: not a regular file")
            out = stage / rel
            out.parent.mkdir(parents=True, exist_ok=True)
            with tar.extractfile(m) as src, open(out, "wb") as dst:
                shutil.copyfileobj(src, dst, CHUNK)
    for rel, want in files.items():                       # staged copies must match the caller's manifest
        got, size = checksums(stage / rel, ["sha256"])
        if got["sha256"] != want["sha256"] or size != want["bytes"]:
            raise TaskFailed(f"{rel}: content does not match the manifest")
    moves = []
    for rel, want in files.items():                       # refuse any conflict before moving anything
        target = dest_dir / rel
        if target.exists():
            if sha256(target) != want["sha256"]:
                raise TaskFailed(f"{path}/{rel} is already archived with different content")
        else:
            moves.append(rel)
    for rel in moves:
        target = dest_dir / rel
        target.parent.mkdir(parents=True, exist_ok=True)
        shutil.move(str(stage / rel), str(target))
    for rel, want in files.items():                       # and check the archived copies once more
        if sha256(dest_dir / rel) != want["sha256"]:
            raise TaskFailed(f"{path}/{rel}: archived copy does not match")
    manifest_sha = hashlib.sha256(manifest_bytes).hexdigest()
    (dest_dir / STATE).mkdir(parents=True, exist_ok=True)
    (dest_dir / STATE / f"{manifest_sha}.json").write_bytes(manifest_bytes)
    shutil.rmtree(stage, ignore_errors=True)
    return {"path": path, "root": str(root), "manifest_sha256": manifest_sha, "files": len(files),
            "bytes": sum(f["bytes"] for f in files.values()), "stored": len(moves), "already_there": len(files) - len(moves),
            "verified": True}


def archived(root, path):
    """{relpath: {"sha256", "bytes"}} from every kept manifest under root/path."""
    known = {}
    for m in sorted((Path(root) / safe(path) / STATE).glob("*.json")):
        known.update(json.loads(m.read_text(encoding="utf-8"))["files"])
    return known


def restore_bundles(root, path, wanted, out_dir, limit=BUNDLE_BYTES):
    """Write tar bundles of the archived files (all, or `wanted`) to out_dir after checking each. Returns paths."""
    known, base = archived(root, path), Path(root) / safe(path)
    if not known:
        raise TaskFailed(f"nothing archived at {path}")
    names = sorted(known) if not wanted else [safe(w) for w in wanted]
    missing = [n for n in names if n not in known]
    if missing:
        raise TaskFailed(f"not archived at {path}: {missing[:5]}")
    for n in names:
        if sha256(base / n) != known[n]["sha256"]:
            raise TaskFailed(f"{path}/{n}: archived copy no longer matches its manifest")
    groups, size = [[]], 0
    for n in names:
        if groups[-1] and size + known[n]["bytes"] > limit:
            groups.append([]); size = 0
        groups[-1].append(n); size += known[n]["bytes"]
    out_dir = Path(out_dir)
    out_dir.mkdir(parents=True, exist_ok=True)
    paths = []
    for i, group in enumerate(groups):
        tar_path = out_dir / f"restore-{i:03d}.tar"
        manifest = json.dumps({"files": {n: known[n] for n in group}}, sort_keys=True, indent=1).encode()
        with tarfile.open(tar_path, "w") as tar:
            info = tarfile.TarInfo("MANIFEST.json"); info.size = len(manifest)
            tar.addfile(info, io.BytesIO(manifest))
            for n in group:
                tar.add(base / n, arcname=n, recursive=False)
        paths.append(tar_path)
    return paths


def run_archive(job):
    path = job.payload["path"]
    stage = archive_root() / ".staging" / job.id.replace(":", "-")   # same drive: the final move is a rename
    receipt = archive_bundle(job.input_path("bundle"), archive_root(), path, stage)
    job.artifact(json.dumps(receipt, sort_keys=True).encode(), "receipt", "application/json")


def run_restore(job):
    paths = restore_bundles(archive_root(), job.payload["path"], job.payload.get("files"), job.work_dir / "restore")
    for p in paths:
        job.artifact(p, "bundle", "application/x-tar", filename=p.name)


PATH_SCHEMA = {"type": "string", "pattern": f"^{SAFE_PATH}$", "maxLength": 400,
               "description": "Where under the archive root, e.g. example-app/trials/job-01/out."}
ARCHIVE_SCHEMA = {"type": "object", "required": ["path"], "additionalProperties": False, "properties": {"path": PATH_SCHEMA}}
RESTORE_SCHEMA = {"type": "object", "required": ["path"], "additionalProperties": False,
                  "properties": {"path": PATH_SCHEMA,
                                 "files": {"type": "array", "items": {"type": "string"}, "maxItems": 100000,
                                           "description": "Only these files (relative to path); omit for all."}}}


def task_types():
    types = [TaskType("file.checksum@1", "Checksums (SHA-256 and others) and size of a file.", None, run,
                      resources="background", offer=offer)]
    if archive_root():
        types += [TaskType("file.archive@1", "Store a tar bundle of files (with MANIFEST.json) in this machine's archive, "
                           "checked file by file; input `bundle`. Use sdk/mq_archive.py.", ARCHIVE_SCHEMA, run_archive,
                           resources="background"),
                  TaskType("file.restore@1", "Archived files back as checked tar bundles. Use sdk/mq_archive.py.",
                           RESTORE_SCHEMA, run_restore, resources="background")]
    return types


def main():
    engine = Engine(task_types(), version="1.0", concurrency=2)
    signal.signal(signal.SIGINT, lambda *_: engine.shutdown())
    signal.signal(signal.SIGTERM, lambda *_: engine.shutdown())
    engine.run()


if __name__ == "__main__":
    main()
