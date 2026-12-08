"""Execution contract gate for ComfyUI-backed engines (render-run skill, adapter API 1).

A call may carry, under its implementation's ext params, a ``contract``::

    {"sha256": "<64 hex>", "runtime": {"comfyui_version": "...", ...}, "models": {"<name in graph>": "<64 hex>"}}

Immediately before the graph is submitted, while the engine holds the ComfyUI lease, the gate
re-derives the digest from the graph it is about to run, the inputs, the model files it finds and
the runtime ComfyUI reports, and refuses the job on any difference. Nothing is rendered on a
mismatch. The job's recipe records what was observed. The gate proves the bytes and versions at
execution; it does not judge whether they are the right ones (that is the contract author's record).
"""
import hashlib
import json
import re
import time
from pathlib import Path

from mq_engine import TaskFailed

MODEL_SUFFIXES = (".safetensors", ".ckpt", ".pt", ".pth", ".bin", ".gguf", ".onnx", ".sft")
HEX64 = re.compile(r"^[0-9a-f]{64}$")
RUNTIME_KEYS = ("comfyui_version", "python_version", "pytorch_version", "os", "device_type", "device_name")


def digest(value):
    data = json.dumps(value, sort_keys=True, separators=(",", ":"), ensure_ascii=False, allow_nan=False)
    return hashlib.sha256(data.encode("utf-8")).hexdigest()


def gate_digest(graph, inputs, models, runtime):
    """The digest the contract and the gate both compute: graph as submitted (placeholders intact),
    named inputs as blob references, model name -> sha256, runtime key -> value."""
    return digest({"graph": graph, "inputs": dict(inputs or {}), "models": dict(models), "runtime": dict(runtime)})


def params_digest(params, inputs, models, runtime):
    """For engines that build their graph from a parameter set (example-app): the digest over the resolved
    parameters as the engine sees them before machine-local substitutions, inputs, models and runtime."""
    return digest({"params": params, "inputs": dict(inputs or {}), "models": dict(models), "runtime": dict(runtime)})


def model_names(graph):
    """Every string in a node input that names a weight file (by extension)."""
    found = set()

    def walk(value):
        if isinstance(value, dict):
            for v in value.values():
                walk(v)
        elif isinstance(value, list):
            for v in value:
                walk(v)
        elif isinstance(value, str) and value.lower().endswith(MODEL_SUFFIXES) and "{{input:" not in value:
            found.add(value)

    for node in (graph or {}).values():
        if isinstance(node, dict):
            walk(node.get("inputs"))
    return found


def runtime(comfy):
    """What ComfyUI reports about itself; the keys a contract may pin."""
    stats = comfy.get_json("/system_stats")
    system, device = stats.get("system") or {}, (stats.get("devices") or [{}])[0]
    out = {"comfyui_version": system.get("comfyui_version"), "python_version": system.get("python_version"),
           "pytorch_version": system.get("pytorch_version"), "os": system.get("os"),
           "device_type": device.get("type"), "device_name": device.get("name")}
    return {k: v for k, v in out.items() if v is not None}


def _norm(name):
    return name.replace("\\", "/").lower()


def load_runtime(path):
    """The runtime an engine last observed, kept across restarts so a gated job can be accepted before the
    engine's first render; {} when nothing was recorded."""
    try:
        data = json.loads(Path(path).read_text(encoding="utf-8")) if path else {}
    except (OSError, ValueError):
        return {}
    return data if isinstance(data, dict) and all(isinstance(v, str) for v in data.values()) else {}


def save_runtime(path, runtime):
    if not path or not runtime:
        return
    try:
        Path(path).parent.mkdir(parents=True, exist_ok=True)
        tmp = Path(path).with_suffix(".tmp")
        tmp.write_text(json.dumps(runtime, sort_keys=True), encoding="utf-8")
        tmp.replace(Path(path))
    except OSError:
        pass


class ModelHashes:
    """Finds weight files by their ComfyUI name under the given roots and hashes them, with a cache on
    (path, size, mtime) so an unchanged 20 GB file is hashed once; a touched file is hashed again."""

    def __init__(self, roots, cache_file=None):
        self.roots = [Path(r) for r in roots]
        self.cache_file = Path(cache_file) if cache_file else None
        self.cache = {}
        if self.cache_file and self.cache_file.exists():
            try:
                self.cache = json.loads(self.cache_file.read_text(encoding="utf-8"))
            except (OSError, ValueError):
                self.cache = {}

    def locate(self, name):
        target = _norm(name)
        hits = []
        for root in self.roots:
            if not root.is_dir():
                continue
            for path in root.rglob(Path(name.replace("\\", "/")).name):
                if path.is_file() and _norm(str(path)).endswith("/" + target):
                    hits.append(path)
        if not hits:
            raise TaskFailed(f"contract model {name!r} not found under {', '.join(map(str, self.roots)) or 'no model roots (engine started without --model-roots)'}")
        if len(set(h.resolve() for h in hits)) > 1:
            raise TaskFailed(f"contract model {name!r} is ambiguous: " + ", ".join(sorted(map(str, hits))))
        return hits[0]

    def sha256(self, path):
        path = Path(path)
        stat = path.stat()
        key = str(path.resolve())
        entry = self.cache.get(key)
        if entry and entry.get("size") == stat.st_size and entry.get("mtime_ns") == stat.st_mtime_ns:
            return entry["sha256"]
        h = hashlib.sha256()
        with path.open("rb") as handle:
            for block in iter(lambda: handle.read(1 << 20), b""):
                h.update(block)
        self.cache[key] = {"size": stat.st_size, "mtime_ns": stat.st_mtime_ns, "sha256": h.hexdigest(), "at": time.time()}
        if self.cache_file:
            try:
                self.cache_file.parent.mkdir(parents=True, exist_ok=True)
                self.cache_file.write_text(json.dumps(self.cache, indent=1), encoding="utf-8")
            except OSError:
                pass
        return self.cache[key]["sha256"]


def check_shape(contract, allowed=RUNTIME_KEYS):
    """The contract's shape; allowed: the runtime keys this engine can observe and compare."""
    if not isinstance(contract, dict) or set(contract) != {"sha256", "runtime", "models"}:
        raise TaskFailed("contract takes exactly sha256, runtime and models")
    if not isinstance(contract["sha256"], str) or not HEX64.match(contract["sha256"]):
        raise TaskFailed("contract.sha256 must be 64 lowercase hex characters")
    if not isinstance(contract["runtime"], dict) or not contract["runtime"] or \
            any(k not in allowed or not isinstance(v, str) or not v for k, v in contract["runtime"].items()):
        raise TaskFailed(f"contract.runtime pins string values for some of {', '.join(allowed)}")
    if not isinstance(contract["models"], dict) or \
            any(not isinstance(k, str) or not isinstance(v, str) or not HEX64.match(v) for k, v in contract["models"].items()):
        raise TaskFailed("contract.models maps each weight name in the graph to its SHA-256")


WIDGET_TYPES = {"INT", "FLOAT", "STRING", "BOOLEAN", "COMBO"}  # value inputs ComfyUI fills with a default when absent


def complete_inputs(comfy, graph):
    """Every input ComfyUI knows for each node must be given explicitly: no silent defaults."""
    for nid, node in graph.items():
        cls = node.get("class_type") if isinstance(node, dict) else None
        if not cls:
            raise TaskFailed(f"node {nid}: class_type required")
        try:
            info = comfy.get_json(f"/object_info/{cls}").get(cls)
        except (OSError, ValueError) as exc:
            raise TaskFailed(f"node {nid}: cannot read ComfyUI's schema for {cls}: {exc}") from None
        if not info:
            raise TaskFailed(f"node {nid}: ComfyUI has no node class {cls}")
        declared = info.get("input") or {}
        given = set((node.get("inputs") or {}))
        wanted = set()
        for section in ("required", "optional"):
            for name, typed in (declared.get(section) or {}).items():
                kind = typed[0] if isinstance(typed, (list, tuple)) and typed else typed
                if isinstance(kind, str) and kind.startswith("COMFY_"):
                    continue  # dynamic (autogrow/dynamic group) inputs expand per graph as name.child keys
                if section == "optional" and isinstance(kind, str) and kind not in WIDGET_TYPES:
                    continue  # an unconnected optional socket (VAE, IMAGE, ...) is explicit in the graph, not a hidden default
                wanted.add(name)
        missing = sorted(wanted - given)
        if missing:
            raise TaskFailed(f"node {nid} ({cls}) leaves ComfyUI defaults for: {', '.join(missing)}; the contract must set them")


def enforce(contract, graph, inputs, comfy, hashes, expected_digest=None):
    """Verify the contract against what will actually run; return recipe fields. Raises TaskFailed.
    expected_digest: the digest the engine computed over its own resolved request (params_digest) when the
    graph is built by the engine rather than sent by the caller; default: gate_digest over the graph."""
    check_shape(contract)
    names = model_names(graph)
    pinned = set(contract["models"])
    if names - pinned:
        raise TaskFailed("graph names weights the contract does not pin: " + ", ".join(sorted(names - pinned)))
    if pinned - names:
        raise TaskFailed("contract pins weights the graph does not use: " + ", ".join(sorted(pinned - names)))
    observed_runtime = runtime(comfy)
    for key, value in contract["runtime"].items():
        if observed_runtime.get(key) != value:
            raise TaskFailed(f"runtime {key}: contract {value!r}, ComfyUI reports {observed_runtime.get(key)!r}")
    complete_inputs(comfy, graph)
    models = []
    for name in sorted(names):
        path = hashes.locate(name)
        actual = hashes.sha256(path)
        if actual != contract["models"][name]:
            raise TaskFailed(f"model {name}: contract {contract['models'][name][:12]}…, file {actual[:12]}… at {path}")
        models.append({"name": name, "path": str(path), "sha256": actual})
    actual_digest = expected_digest or gate_digest(graph, inputs, contract["models"], contract["runtime"])
    if actual_digest != contract["sha256"]:
        raise TaskFailed(f"contract digest {contract['sha256'][:12]}… does not match the graph, inputs, models and runtime about to run ({actual_digest[:12]}…)")
    return {"contract": {"sha256": contract["sha256"], "verified_at": time.time(), "runtime": observed_runtime, "models": models}}
