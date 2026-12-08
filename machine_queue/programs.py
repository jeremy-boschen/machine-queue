"""Program releases for program.run@1 (docs/PROGRAMS.md).

A release is a reviewed folder `programs/<name>/` holding `release.json` and the files it names: entry
scripts, patches and one hashed lockfile per target. Its identity is the SHA-256 of release.json and every
named file, so a changed script, patch or lock is a new identity that needs its own review record
(`reviews/<identity>.json`) before any engine offers it. Model files are pinned by path, bytes and SHA-256
and fetched only at build or staging time; nothing is installed or downloaded while a job runs.

Engines call an entry the same way everywhere: `<python> <entry script> <job.json>` from the release's source
folder, with HF/telemetry offline variables set and MQ_MODELS pointing at the verified model folder.
job.json holds {"release", "identity", "entry", "models", "runs": [{"id", "args", "inputs": {name: path},
"out": dir}]}. Each run writes its declared outputs into its own `out` folder. A stdout line
{"mq": "progress", "message", "current", "total"} becomes queue progress; every other line goes to the log.

    python -m machine_queue.programs review programs/example-program
    python -m machine_queue.programs approve programs/example-program --reviewer NAME --note "..."
    python -m machine_queue.programs build programs/example-program --target windows-x86_64 \\
        --root /srv/ai/apps/programs --models-root /srv/ai/models/programs
"""
import argparse
import hashlib
import json
import os
import re
import shutil
import subprocess
import sys
import tarfile
import time
import urllib.request
from pathlib import Path, PurePosixPath

PROGRAMS = Path(__file__).resolve().parent.parent / "programs"
NAME = r"[a-z0-9][a-z0-9._-]{0,63}"
SHA = r"[0-9a-f]{64}"
TARGETS = ("windows-x86_64", "linux-x86_64")
GPUS = ("T4", "L4", "A10G", "L40S", "A100-40GB", "A100-80GB", "RTX-PRO-6000", "H100", "H200", "B200", "B300")  # Modal's CUDA cards
TOOLS = ("ffmpeg",)   # host programs an entry may call; each machine says where its copy is
OFFLINE_ENV = {"HF_HUB_OFFLINE": "1", "TRANSFORMERS_OFFLINE": "1", "HF_DATASETS_OFFLINE": "1",
               "HF_HUB_DISABLE_TELEMETRY": "1", "DO_NOT_TRACK": "1", "PYTHONUNBUFFERED": "1",
               "PYTHONUTF8": "1", "PYTHONIOENCODING": "utf-8"}
BUILD_HOSTS = {"github.com", "huggingface.co", "pypi.org", "files.pythonhosted.org", "download.pytorch.org"}
BUNDLE_BYTES = 1536 << 20   # under the queue's 2 GiB blob limit


class ReleaseError(ValueError):
    pass


def safe_rel(value, what="path"):
    p = PurePosixPath(value) if isinstance(value, str) else None
    if p is None or not value or p.is_absolute() or ".." in p.parts or "\\" in value or ":" in value:
        raise ReleaseError(f"unsafe {what} {value!r}")
    return str(p)


def sha256_file(path):
    h = hashlib.sha256()
    with open(path, "rb") as f:
        for block in iter(lambda: f.read(8 << 20), b""):
            h.update(block)
    return h.hexdigest()


def canonical(value):
    return json.dumps(value, sort_keys=True, separators=(",", ":"))


DATA_MAX_BYTES = 40 * 10**9   # one image layer set; keeps cloud image builds and pulls bounded


def validate(spec):
    """Check a release.json; returns it. Raises ReleaseError naming the first problem."""
    def need(cond, msg):
        if not cond:
            raise ReleaseError(msg)
    need(spec.get("version") == 1, "release version must be 1")
    need(re.fullmatch(NAME, spec.get("name", "")), "name: lowercase letters, digits, . _ -")
    if "source" in spec:   # optional: a release made only of its own files has no repo to check out
        src = spec.get("source") or {}
        need(isinstance(src.get("repo"), str) and src["repo"].startswith("https://github.com/"), "source.repo: an https://github.com/ URL")
        need(re.fullmatch(r"[0-9a-f]{40}", src.get("commit", "")), "source.commit: a full 40-character commit")
    need(re.fullmatch(r"3\.\d{1,2}", spec.get("python", "")), "python: e.g. \"3.10\"")
    for key in ("patches", "files"):
        need(isinstance(spec.get(key, []), list), f"{key} must be a list")
        for f in spec.get(key, []):
            safe_rel(f, key)
    targets = spec.get("targets") or {}
    need(targets and set(targets) <= set(TARGETS), f"targets: one or more of {TARGETS}")
    for name, t in targets.items():
        safe_rel(t.get("lock", ""), f"targets.{name}.lock")
        need(isinstance(t.get("source_builds", []), list), f"targets.{name}.source_builds must be a list")
        if name == "linux-x86_64" and "base_image" in t:
            need(re.fullmatch(r"[a-z0-9./_-]+:[\w.-]+@sha256:" + SHA, t["base_image"]), "base_image must be pinned by digest")
    for url in spec.get("indexes", []):
        need(url.startswith("https://") and url.split("/")[2] in BUILD_HOSTS, f"index {url}: not an allowed build host")
    seen = set()
    for m in spec.get("models", []):
        path = safe_rel(m.get("path", ""), "model path")
        need(path not in seen, f"model {path} listed twice")
        seen.add(path)
        need(isinstance(m.get("bytes"), int) and m["bytes"] > 0 and re.fullmatch(SHA, m.get("sha256", "")), f"model {path}: bytes and sha256")
        need(re.fullmatch(r"https://huggingface\.co/[^/?#]+/[^/?#]+/resolve/[0-9a-f]{40}/[^?#]+", m.get("url", "")),
             f"model {path}: url must pin a Hugging Face commit")
    # data: private files (a training set) baked into the cloud image at build time from the operator's own copy,
    # each checked against its bytes and sha256; never downloaded at run time. Mounted read-only at /opt/program/data.
    need(isinstance(spec.get("data", []), list), "data must be a list")
    if spec.get("data"):
        need(set(targets) == {"linux-x86_64"}, "data: only the linux-x86_64 (cloud) target carries data")
    for d in spec.get("data", []):
        path = safe_rel(d.get("path", ""), "data path")
        need(path not in seen, f"data {path} listed twice")
        seen.add(path)
        need(isinstance(d.get("bytes"), int) and d["bytes"] > 0 and re.fullmatch(SHA, d.get("sha256", "")), f"data {path}: bytes and sha256")
    need(sum(d["bytes"] for d in spec.get("data", [])) <= DATA_MAX_BYTES, f"data: at most {DATA_MAX_BYTES / 1e9:.0f} GB in all")
    need(isinstance(spec.get("tools", []), list) and set(spec.get("tools", [])) <= set(TOOLS), f"tools: some of {TOOLS}")
    res = spec.get("resources") or {}
    need(res.get("device") in ("cuda", "cpu"), "resources.device: cuda or cpu")
    need(res.get("cloud_gpu", "L40S") in GPUS, f"resources.cloud_gpu: one of {GPUS}")
    for k, hi in (("cloud_cpu", 32), ("cloud_memory_gib", 256)):   # optional: a larger cloud sandbox than the default
        need(k not in res or (isinstance(res[k], int) and not isinstance(res[k], bool) and 1 <= res[k] <= hi), f"resources.{k}: integer 1-{hi}")
    entries = spec.get("entries") or {}
    need(entries, "at least one entry")
    for ename, e in entries.items():
        need(re.fullmatch(NAME, ename), f"entry name {ename!r}")
        need(e.get("script") in spec.get("files", []), f"entry {ename}: script must be one of files")
        need(isinstance(e.get("args", {}), dict), f"entry {ename}: args is a JSON Schema object")
        for iname, i in (e.get("inputs") or {}).items():
            need(re.fullmatch(r"[a-z][a-z0-9_]{0,31}", iname) and isinstance(i.get("mime", []), list), f"entry {ename}: input {iname}")
        outs = e.get("outputs") or {}
        need(outs, f"entry {ename}: at least one output")
        for oname, o in outs.items():
            need(re.fullmatch(r"[a-z][a-z0-9_]{0,31}", oname), f"entry {ename}: output name {oname}")
            need(("file" in o) != ("dir" in o), f"entry {ename}.{oname}: give file or dir")
            safe_rel(o.get("file") or o.get("dir"), "output")
            need(isinstance(o.get("mime", ""), str), f"entry {ename}.{oname}: mime")
            need(not o.get("report") or "file" in o, f"entry {ename}.{oname}: a report is a file")
        need(isinstance(e.get("max_runs", 1), int) and 1 <= e.get("max_runs", 1) <= 64, f"entry {ename}: max_runs 1-64")
    return spec


def referenced(spec):
    """Every release-owned file whose bytes are part of the identity."""
    files = list(spec.get("patches", [])) + list(spec.get("files", []))
    files += [t["lock"] for t in spec["targets"].values()]
    return sorted(set(files))


class Release:
    def __init__(self, folder):
        self.folder = Path(folder)
        raw = (self.folder / "release.json").read_text(encoding="utf-8")
        self.spec = validate(json.loads(raw))
        self.name = self.spec["name"]
        if self.folder.name != self.name:
            raise ReleaseError(f"folder {self.folder.name} differs from release name {self.name}")
        self.file_hashes = {}
        for rel in referenced(self.spec):
            path = self.folder / rel
            if not path.is_file():
                raise ReleaseError(f"{rel} is named but missing")
            self.file_hashes[rel] = sha256_file(path)
        self.identity = hashlib.sha256(canonical({"release": json.loads(raw), "files": self.file_hashes}).encode()).hexdigest()

    @property
    def short(self):
        return self.identity[:12]

    def entry(self, name):
        try:
            return self.spec["entries"][name]
        except KeyError:
            raise ReleaseError(f"{self.name} has no entry {name!r} ({', '.join(self.spec['entries'])})") from None

    def env_key(self, target):
        """Same lock and Python -> same environment; a script-only change reuses it."""
        lock = self.spec["targets"][target]["lock"]
        return hashlib.sha256(canonical({"python": self.spec["python"], "lock": self.file_hashes[lock],
                                         "indexes": self.spec.get("indexes", []),
                                         "source_builds": self.spec["targets"][target].get("source_builds", [])}).encode()).hexdigest()[:16]

    def review(self):
        path = self.folder / "reviews" / f"{self.identity}.json"
        return json.loads(path.read_text(encoding="utf-8")) if path.is_file() else None

    def reviewed(self):
        r = self.review()
        return bool(r and r.get("identity") == self.identity and r.get("verdict") == "pass")

    def measurements(self):
        path = self.folder / "measurements.jsonl"
        if not path.is_file():
            return []
        return [json.loads(line) for line in path.read_text(encoding="utf-8").splitlines() if line.strip()]

    def measured(self, pool_kind):
        """Smoke measurements of this identity on a pool kind ("local" or "modal")."""
        return [m for m in self.measurements() if m.get("identity") == self.identity and m.get("pool_kind") == pool_kind
                and m.get("outcome") == "verified"]


def releases(folder=PROGRAMS):
    out, errors = {}, {}
    for d in sorted(Path(folder).glob("*/release.json")):
        try:
            r = Release(d.parent)
            out[r.name] = r
        except (ReleaseError, OSError, ValueError) as exc:
            errors[d.parent.name] = str(exc)
    return out, errors


# ---- the review step -------------------------------------------------------------------------------------

def lock_packages(text):
    """[(name, version, hash count)] from a `uv pip compile --generate-hashes` lockfile; refuses anything else."""
    out, current = [], None
    for raw in text.splitlines():
        line = raw.split("#", 1)[0].rstrip().rstrip("\\").strip()
        if not line:
            continue
        if line.startswith("--hash=sha256:"):
            if current is None or not re.fullmatch(SHA, line.split(":", 1)[1]):
                raise ReleaseError(f"bad hash line {raw!r}")
            current[2] += 1
            continue
        if line.startswith("-") or "://" in line or " @ " in line or line.startswith((".", "/")):
            raise ReleaseError(f"lock line {raw!r}: only name==version pins with hashes are allowed")
        m = re.fullmatch(r"([A-Za-z0-9][A-Za-z0-9._-]*)(\[[^\]]*\])?==([^\s;]+)(\s*;.*)?", line)
        if not m:
            raise ReleaseError(f"lock line {raw!r}: not an exact pin")
        current = [m.group(1).lower().replace("_", "-"), m.group(3), 0]
        out.append(current)
    missing = [p[0] for p in out if p[2] == 0]
    if missing:
        raise ReleaseError(f"lock has packages without hashes: {', '.join(missing[:10])}")
    return [tuple(p) for p in out]


NETWORK_HINTS = re.compile(r"\b(urllib\.request|requests\.|http\.client|socket\.|hf_hub_download|snapshot_download|"
                           r"from_pretrained\(\s*['\"][A-Za-z0-9-]+/|torch\.hub\.|wget|curl)\b")


def review_facts(release):
    """What the release executes and reaches, for a reviewer to read. No judgement is made here."""
    spec = release.spec
    facts = {"release": release.name, "identity": release.identity, "source": spec.get("source"),
             "build": [], "run": {}, "models": {}, "patches": {}, "warnings": []}
    if spec.get("source"):
        facts["build"].append(f"git fetch {spec['source']['repo']} {spec['source']['commit']} (github.com) and check out that commit")
    else:
        facts["build"].append("no source repo: the release's own files only")
    if spec.get("data"):
        facts["data"] = [f"{d['path']} ({d['bytes'] / 1e9:.2f} GB, sha256 {d['sha256'][:12]})" for d in spec["data"]]
        facts["build"].append(f"bake {len(spec['data'])} data files ({sum(d['bytes'] for d in spec['data']) / 1e9:.2f} GB) into the "
                              "image from the operator's --data-dir, each checked by sha256; read-only data, no code")
    for p in spec.get("patches", []):
        text = (release.folder / p).read_text(encoding="utf-8", errors="replace")
        touched = sorted(set(re.findall(r"^\+\+\+ b/(\S+)", text, re.M)))
        facts["patches"][p] = touched
        facts["build"].append(f"git apply {p} (touches {', '.join(touched) or 'nothing'})")
    for target, t in spec["targets"].items():
        pkgs = lock_packages((release.folder / t["lock"]).read_text(encoding="utf-8"))
        names = {p[0] for p in pkgs}
        unknown = sorted(set(n.lower() for n in t.get("source_builds", [])) - names)
        if unknown:
            facts["warnings"].append(f"{target}: source_builds not in lock: {unknown}")
        facts["build"].append(f"{target}: uv venv --python {spec['python']}; uv pip install --require-hashes --no-deps "
                              f"{len(pkgs)} pinned packages from pypi.org" + "".join(f", {u}" for u in spec.get("indexes", []))
                              + f"; packages allowed to build from source (run their setup code): {t.get('source_builds') or 'none'}")
        if target == "linux-x86_64":
            facts["build"].append(f"linux image: {t.get('base_image', 'NOT PINNED')} + apt {t.get('apt', [])}")
    for tool in spec.get("tools", []):
        facts["build"].append(f"host tool {tool}: not pinned by the release; each machine names its copy "
                              "(--tool on a local engine, apt in the Linux image)")
    total = 0
    for m in spec.get("models", []):
        host = m["url"].split("/")[2]
        facts["models"].setdefault(host, []).append(f"{m['path']} ({m['bytes'] / 1e9:.2f} GB, sha256 {m['sha256'][:12]})")
        total += m["bytes"]
    facts["models_total_gb"] = round(total / 1e9, 2)
    for ename, e in spec["entries"].items():
        script = (release.folder / e["script"]).read_text(encoding="utf-8", errors="replace")
        hits = sorted(set(m.group(0) for m in NETWORK_HINTS.finditer(script)))
        facts["run"][ename] = {"executes": f"<venv python> {e['script']} <job.json> in the repo checkout",
                               "network_hints_in_script": hits, "inputs": sorted(e.get("inputs", {})),
                               "outputs": sorted(e["outputs"])}
        if hits:
            facts["warnings"].append(f"entry {ename}: script mentions network calls {hits}; confirm they cannot run")
    facts["run_network"] = ("modal-render: blocked (block_network); local pools: not blockable, offline variables "
                            + ", ".join(sorted(OFFLINE_ENV)) + " only")
    return facts


def approve(release, reviewer, note, verdict="pass"):
    facts = review_facts(release)
    record = {"identity": release.identity, "release": release.name, "verdict": verdict, "reviewer": reviewer,
              "reviewed_at": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()), "note": note, "facts": facts}
    path = release.folder / "reviews" / f"{release.identity}.json"
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(record, indent=1, sort_keys=True) + "\n", encoding="utf-8")
    return path


# ---- calls --------------------------------------------------------------------------------------------------

def plan_runs(release, payload, slots):
    """The runs a call asks for: [{"id", "args", "inputs": {entry input: slot}}]. Raises ReleaseError."""
    from jsonschema import Draft202012Validator
    entry = release.entry(payload.get("entry", "main"))
    runs = payload.get("runs") or [{"id": "run", "args": {}, "inputs": payload.get("inputs") or {}}]
    if len(runs) > entry.get("max_runs", 1):
        raise ReleaseError(f"{len(runs)} runs; entry allows {entry.get('max_runs', 1)}")
    schema = {"type": "object", **(entry.get("args") or {})}
    declared = entry.get("inputs") or {}
    out, ids = [], set()
    for i, run in enumerate(runs):
        rid = run.get("id") or f"run{i + 1}"
        if not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9._-]{0,63}", rid) or rid in ids:
            raise ReleaseError(f"run id {rid!r}: unique, letters/digits/._-")
        ids.add(rid)
        args = {**(payload.get("args") or {}), **(run.get("args") or {})}
        errors = sorted(Draft202012Validator(schema).iter_errors(args), key=lambda e: list(e.path))
        if errors:
            raise ReleaseError(f"run {rid}: " + "; ".join(e.message for e in errors[:3]))
        inputs = {**(payload.get("inputs") or {}), **(run.get("inputs") or {})}
        for name, slot in inputs.items():
            if name not in declared:
                raise ReleaseError(f"run {rid}: entry has no input {name!r}")
            if slot not in slots:
                raise ReleaseError(f"run {rid}: input {name} names slot {slot!r}, which the job did not upload")
        missing = [n for n, d in declared.items() if d.get("required", True) and n not in inputs]
        if missing:
            raise ReleaseError(f"run {rid}: missing inputs {missing}")
        out.append({"id": rid, "args": args, "inputs": inputs})
    return out


def write_job_file(path, release, entry_name, runs, slot_paths, models_dir, out_root):
    job = {"release": release.name, "identity": release.identity, "entry": entry_name, "models": str(models_dir),
           "runs": [{"id": r["id"], "args": r["args"], "out": str(Path(out_root) / r["id"]),
                     "inputs": {name: str(slot_paths[slot]) for name, slot in r["inputs"].items()}} for r in runs]}
    for r in job["runs"]:
        Path(r["out"]).mkdir(parents=True, exist_ok=True)
    Path(path).write_text(json.dumps(job, indent=1), encoding="utf-8")
    return job


def progress_line(line):
    """The progress dict of a {"mq": "progress"} line, else None."""
    if not line.startswith("{") or '"mq"' not in line:
        return None
    try:
        value = json.loads(line)
    except ValueError:
        return None
    if not isinstance(value, dict) or value.get("mq") != "progress":
        return None
    return {k: value[k] for k in ("message", "current", "total") if k in value}


def collect_outputs(entry, run_id, out_dir, work_dir):
    """[(path, role, mime, meta)] for one finished run. A missing declared file fails the job; a `dir` output
    becomes tar bundles (each with MANIFEST.json of sha256 and bytes) of at most BUNDLE_BYTES."""
    found = []
    for oname, o in entry["outputs"].items():
        if "file" in o:
            path = Path(out_dir) / o["file"]
            if not path.is_file():
                if o.get("required", True):
                    raise ReleaseError(f"run {run_id} produced no {o['file']}")
                continue
            found.append((path, oname, o.get("mime") or "application/octet-stream",
                          {"run": run_id, "filename": f"{run_id}-{path.name}", "sha256": sha256_file(path)}))
        else:
            folder = Path(out_dir) / o["dir"]
            files = sorted(p for p in folder.rglob("*") if p.is_file()) if folder.is_dir() else []
            if not files and o.get("required", True):
                raise ReleaseError(f"run {run_id} produced nothing in {o['dir']}/")
            for i, bundle in enumerate(bundle_dir(folder, files, Path(work_dir) / "bundles" / run_id / oname)):
                found.append((bundle, oname, "application/x-tar",
                              {"run": run_id, "filename": f"{run_id}-{oname}-{i:03d}.tar", "sha256": sha256_file(bundle)}))
    return found


def collect_runs(entry, run_ids, out_root, work_dir):
    """(reports, failures, files) for finished runs. A run whose report says ok false returns only what it wrote
    (no required outputs); any other run must have every required output."""
    report_outputs = [o for o in entry["outputs"].values() if o.get("report")]
    reports, failed, files = {}, [], []
    for rid in run_ids:
        out = Path(out_root) / rid
        report = None
        for o in report_outputs:
            try:
                report = json.loads((out / o["file"]).read_text(encoding="utf-8"))
            except (OSError, ValueError):
                pass
        if report is not None:
            reports[rid] = report
        if report is not None and report.get("ok") is False:
            failed.append(f"{rid}: {report.get('error') or 'the program reported a failed run'}")
            partial = {n: {**o, "required": False} for n, o in entry["outputs"].items()}
            files += collect_outputs({**entry, "outputs": partial}, rid, out, work_dir)
            continue
        try:
            files += collect_outputs(entry, rid, out, work_dir)
        except ReleaseError as exc:
            failed.append(f"{rid}: {exc}")
    return reports, failed, files


def bundle_dir(folder, files, dest, limit=BUNDLE_BYTES):
    """Write files under folder as tar bundles (the mq_archive format: MANIFEST.json first). Returns paths."""
    import io
    dest.mkdir(parents=True, exist_ok=True)
    groups, size = [[]], 0
    for f in files:
        n = f.stat().st_size
        if groups[-1] and size + n > limit:
            groups.append([]); size = 0
        groups[-1].append(f); size += n
    paths = []
    for i, group in enumerate(g for g in groups if g):
        manifest = {"files": {f.relative_to(folder).as_posix(): {"sha256": sha256_file(f), "bytes": f.stat().st_size}
                              for f in group}}
        data = json.dumps(manifest, sort_keys=True, indent=1).encode()
        path = dest / f"{i:03d}.tar"
        with tarfile.open(path, "w") as tar:
            info = tarfile.TarInfo("MANIFEST.json"); info.size = len(data)
            tar.addfile(info, io.BytesIO(data))
            for f in group:
                tar.add(f, arcname=f.relative_to(folder).as_posix(), recursive=False)
        paths.append(path)
    return paths


# ---- building on a machine ----------------------------------------------------------------------------------

def log(*parts):
    print(*parts, flush=True)


def run(argv, **kw):
    log("$", " ".join(str(a) for a in argv))
    subprocess.run([str(a) for a in argv], check=True, **kw)


def fetch_model(entry, dest):
    """Download one pinned model file to dest, checking its size and SHA-256 before it takes its name."""
    dest.parent.mkdir(parents=True, exist_ok=True)
    partial = dest.with_name(dest.name + ".partial")
    h, size, last = hashlib.sha256(), 0, 0
    with urllib.request.urlopen(entry["url"], timeout=60) as response, open(partial, "wb") as out:
        while block := response.read(8 << 20):
            size += len(block)
            if size > entry["bytes"]:
                raise ReleaseError(f"{entry['path']}: larger than declared")
            out.write(block); h.update(block)
            if size - last >= 1 << 30:
                log(f"  {entry['path']}: {size / 1e9:.1f} of {entry['bytes'] / 1e9:.1f} GB"); last = size
    if size != entry["bytes"] or h.hexdigest() != entry["sha256"]:
        partial.unlink(missing_ok=True)
        raise ReleaseError(f"{entry['path']}: downloaded bytes differ from the release")
    os.replace(partial, dest)


def place_models(release, models_dir, reuse=()):
    """Every model at models_dir/<path>, verified. A matching file under a --reuse folder is hard-linked
    (or copied across drives) instead of downloaded. Writes models_dir/.verified.json."""
    models_dir = Path(models_dir)
    for m in release.spec.get("models", []):
        dest = models_dir / m["path"]
        if dest.is_file() and dest.stat().st_size == m["bytes"] and sha256_file(dest) == m["sha256"]:
            log(f"model {m['path']}: present and verified")
            continue
        if dest.exists():
            raise ReleaseError(f"{dest} exists with different content; remove it yourself after checking")
        for root in reuse:
            src = Path(root) / m["path"]
            if src.is_file() and src.stat().st_size == m["bytes"] and sha256_file(src) == m["sha256"]:
                dest.parent.mkdir(parents=True, exist_ok=True)
                try:
                    os.link(src, dest)
                except OSError:
                    shutil.copy2(src, dest)
                log(f"model {m['path']}: reused from {root}")
                break
        else:
            log(f"model {m['path']}: downloading {m['bytes'] / 1e9:.2f} GB")
            fetch_model(m, dest)
    receipt = {m["path"]: m["sha256"] for m in release.spec.get("models", [])}
    (models_dir / ".verified.json").write_text(json.dumps(receipt, sort_keys=True), encoding="utf-8")


def models_verified(release, models_dir):
    path = Path(models_dir) / ".verified.json"
    try:
        return json.loads(path.read_text(encoding="utf-8")) == {m["path"]: m["sha256"] for m in release.spec.get("models", [])}
    except (OSError, ValueError):
        return False


def layout(release, target, root, models_root):
    root = Path(root)
    return {"source": root / release.name / release.short / "src",
            "built": root / release.name / release.short / "built.json",
            "env": root / "envs" / f"{target}-py{release.spec['python']}-{release.env_key(target)}",
            "git": root / "git" / (hashlib.sha256(release.spec["source"]["repo"].encode()).hexdigest()[:16] + ".git"),
            "models": Path(models_root) / release.name}


def venv_python(env):
    win = Path(env) / "Scripts" / "python.exe"
    return win if os.name == "nt" else Path(env) / "bin" / "python"


def build(release, target, root, models_root, reuse=()):
    """Build a reviewed release on this machine: environment from the lock, source at the commit plus patches
    and release files, verified models. Network use: the git host, the package indexes and the model URLs."""
    if not release.reviewed():
        raise ReleaseError(f"{release.name} {release.short} has no passing review record; run review and approve first")
    if target not in release.spec["targets"]:
        raise ReleaseError(f"{release.name} has no lock for {target}")
    t, paths = release.spec["targets"][target], layout(release, target, root, models_root)
    lock_pkgs = lock_packages((release.folder / t["lock"]).read_text(encoding="utf-8"))
    log(f"building {release.name} {release.short} for {target}")
    env = paths["env"]
    if not (env / ".mq-env-ready").is_file():
        shutil.rmtree(env, ignore_errors=True)
        run(["uv", "venv", "--python", release.spec["python"], env])
        cmd = ["uv", "pip", "install", "--python", venv_python(env), "--require-hashes", "--no-deps",
               "-r", release.folder / t["lock"]]
        for url in release.spec.get("indexes", []):
            cmd += ["--extra-index-url", url]
        cmd += ["--index-strategy", "unsafe-best-match"]
        allowed = {n.lower() for n in t.get("source_builds", [])}
        if not allowed:
            cmd += ["--only-binary", ":all:"]
        for name, _, _ in lock_pkgs:
            if allowed and name not in allowed:
                cmd += ["--only-binary", name]
        run(cmd)
        (env / ".mq-env-ready").write_text(release.env_key(target), encoding="utf-8")
    else:
        log(f"environment {env.name}: already built")
    git = paths["git"]
    if not git.is_dir():
        run(["git", "init", "--bare", "-q", git])
    run(["git", "-C", git, "fetch", "-q", "--depth", "1", release.spec["source"]["repo"], release.spec["source"]["commit"]])
    src = paths["source"]
    shutil.rmtree(src, ignore_errors=True)
    src.parent.mkdir(parents=True, exist_ok=True)
    run(["git", "-C", git, "worktree", "prune"])
    run(["git", "--git-dir", git, "worktree", "add", "-f", "--detach", src, release.spec["source"]["commit"]])
    for p in release.spec.get("patches", []):
        run(["git", "-C", src, "apply", "--whitespace=nowarn", (release.folder / p).resolve()])
    for f in release.spec.get("files", []):
        dest = src / ".mq" / f
        dest.parent.mkdir(parents=True, exist_ok=True)
        shutil.copyfile(release.folder / f, dest)
        if sha256_file(dest) != release.file_hashes[f]:
            raise ReleaseError(f"{f}: copied bytes differ")
    place_models(release, paths["models"], reuse)
    record = {"release": release.name, "identity": release.identity, "target": target, "python": str(venv_python(env)),
              "source": str(src), "models": str(paths["models"]), "built_at": time.time()}
    paths["built"].write_text(json.dumps(record, indent=1), encoding="utf-8")
    log(f"BUILD_OK {release.name} {release.short} {target}")
    return record


def built(release, target, root, models_root):
    """The build record if this exact identity is built here with verified models, else None."""
    paths = layout(release, target, root, models_root)
    try:
        record = json.loads(paths["built"].read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return None
    if record.get("identity") != release.identity or not Path(record["python"]).is_file():
        return None
    for f, h in release.file_hashes.items():
        if f in release.spec.get("files", []) and sha256_file(paths["source"] / ".mq" / f) != h:
            return None
    return record if models_verified(release, paths["models"]) else None


def main(argv=None):
    ap = argparse.ArgumentParser(prog="python -m machine_queue.programs", description=__doc__,
                                 formatter_class=argparse.RawDescriptionHelpFormatter)
    sub = ap.add_subparsers(dest="cmd", required=True)
    for name in ("review", "identity"):
        s = sub.add_parser(name)
        s.add_argument("folder", type=Path)
    s = sub.add_parser("approve")
    s.add_argument("folder", type=Path)
    s.add_argument("--reviewer", required=True)
    s.add_argument("--note", required=True)
    s.add_argument("--verdict", choices=["pass", "fail"], default="pass")
    s = sub.add_parser("build")
    s.add_argument("folder", type=Path)
    s.add_argument("--target", choices=TARGETS, required=True)
    s.add_argument("--root", required=True, help="where environments and sources go")
    s.add_argument("--models-root", required=True, help="where model files go (<root>/<release>/)")
    s.add_argument("--reuse", action="append", default=[], help="a folder holding matching model files to link")
    sub.add_parser("list")
    a = ap.parse_args(argv)
    if a.cmd == "list":
        found, errors = releases()
        for name, r in found.items():
            print(f"{name} {r.short} reviewed={r.reviewed()} targets={','.join(r.spec['targets'])}")
        for name, err in errors.items():
            print(f"{name}: INVALID {err}")
        return
    release = Release(a.folder)
    if a.cmd == "identity":
        print(release.identity)
    elif a.cmd == "review":
        print(json.dumps(review_facts(release), indent=1))
    elif a.cmd == "approve":
        print(approve(release, a.reviewer, a.note, a.verdict))
    elif a.cmd == "build":
        build(release, a.target, a.root, a.models_root, a.reuse)


if __name__ == "__main__":
    sys.exit(main())
