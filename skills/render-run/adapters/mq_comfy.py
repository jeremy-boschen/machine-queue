"""render-run adapter (API 1) for Machine Queue task comfy.workflow@1 on a pinned pool.

What it observes itself: the gateway's registry (which engine serves the task on the pinned pool,
its offer facts, its last observed ComfyUI runtime and model roots, whether the contract gate is
live), the local adapter and SDK code bytes, the graph's structure and links, and the gate digest.
What it cannot observe from here: the weight bytes on the worker and ComfyUI's node defaults. Those
are verified at execution by the comfy engine's contract gate (machine-queue
docs/ENGINES.md, "Execution contracts"); this adapter refuses to submit unless the registry says
that gate is live on the pinned pool. Nothing here rewrites a spec; mismatches raise.
"""
import copy
import hashlib
import json
import re
import sys
from pathlib import Path

API_VERSION = 1
TASK = "comfy.workflow@1"
TOOL = "comfy_workflow"
IMPLEMENTATION = "mq-comfy"
REPO = Path(__file__).resolve().parents[3]  # the machine-queue checkout; sibling checkouts hold the engines
MQ_SDK = REPO / "sdk"
SPEC_KEYS = ("ext", "revision", "inputs", "idempotency_key", "priority_hint", "client_ref", "requires", "pool", "held",
             "timeout_seconds", "output_timeout_seconds", "cost_estimate_cents", "cost_cap_cents")
SEND_KEYS = ("name", "purpose", "payload", "ext", "revision", "inputs", "client_ref", "pool", "timeout_seconds",
             "output_timeout_seconds")
PLACEHOLDER = re.compile(r"\{\{input:(input[1-8])\}\}")


class AdapterError(ValueError):
    pass


def need(ok, message):
    if not ok:
        raise AdapterError(message)


def digest(value):
    return hashlib.sha256(json.dumps(value, sort_keys=True, separators=(",", ":"), ensure_ascii=False,
                                     allow_nan=False).encode("utf-8")).hexdigest()


def file_sha256(path):
    h = hashlib.sha256()
    with open(path, "rb") as handle:
        for block in iter(lambda: handle.read(1 << 20), b""):
            h.update(block)
    return h.hexdigest()


def pinned_module(contract, role_id, module_name):
    """Import a code dependency only after its bytes match the contract's pinned hash."""
    item = contract["execution"]["artifacts"].get(role_id)
    need(item is not None and item["role"] == "code", f"artifact {role_id!r} (role code) must pin {module_name}")
    need(file_sha256(item["path"]) == item["sha256"], f"{module_name} at {item['path']} does not match its pinned hash")
    if str(MQ_SDK) not in sys.path:
        sys.path.insert(0, str(MQ_SDK))
    module = __import__(module_name, fromlist=["*"])
    need(Path(module.__file__).resolve() == Path(item["path"]).resolve(), f"{module_name} imported from {module.__file__}, not the pinned path")
    return module


def determinism_from_graph(graph):
    """Generation controls the graph itself fixes; the contract's runtime.determinism must equal this."""
    seeds, attention, dtypes, caches = {}, {}, {}, {}
    for nid, node in graph.items():
        inputs = node.get("inputs") or {}
        for key, value in inputs.items():
            if "seed" in key.lower():
                seeds[f"{nid}.{key}"] = value
            if key == "attention":
                attention[nid] = value
            if key == "weight_dtype":
                dtypes[nid] = value
        if node.get("class_type") == "EasyCache":
            caches[nid] = {k: v for k, v in inputs.items() if not isinstance(v, list)}
    return {"seeds": seeds, "attention": attention, "weight_dtype": dtypes, "easycache": caches}


def check_graph(graph, inputs):
    need(isinstance(graph, dict) and graph, "payload.graph must be a nonempty object")
    used = set()
    for nid, node in graph.items():
        need(isinstance(node, dict) and set(node) <= {"class_type", "inputs", "_meta"} and isinstance(node.get("class_type"), str)
             and node["class_type"] and isinstance(node.get("inputs"), dict), f"node {nid}: class_type and inputs object required")
        for key, value in node["inputs"].items():
            if isinstance(value, list):
                need(len(value) == 2 and isinstance(value[0], str) and type(value[1]) is int and value[0] in graph,
                     f"node {nid}.{key}: link must be [existing node id, output index]")
            elif isinstance(value, str):
                for slot in PLACEHOLDER.findall(value):
                    need(slot in inputs, f"node {nid}.{key} names {slot} but spec.inputs has no such input")
                    used.add(slot)
            else:
                need(value is None or type(value) in (str, int, float, bool), f"node {nid}.{key}: scalar or link required")
    need(set(inputs) == used, f"spec.inputs {sorted(inputs)} must be exactly the slots the graph names {sorted(used)}")


def registry_engine(queue, pool):
    """The one engine serving the task on the pool, from the gateway's merged registry."""
    entries = queue.machines.gateway.call("GET", "/api/registry") if queue.machines.gateway else queue.machines.own.call("GET", "/api/registry")
    tasks = [t for t in entries if t.get("task") == TASK]
    need(len(tasks) == 1, f"registry lists {len(tasks)} entries for {TASK}")
    engines = [e for e in tasks[0]["engines"] if e.get("pool") == pool]
    need(len(engines) == 1, f"{len(engines)} engines serve {TASK} on {pool}; exactly one must")
    return engines[0], tasks[0].get("contract") or {}


def prepare(contract, queue=None):
    ex = contract["execution"]
    spec = copy.deepcopy(ex["spec"])
    need(spec.get("version") == 2 and spec.get("kind") == "task" and spec.get("task") == TASK, f"spec must be a v2 task call for {TASK}")
    need(set(spec) == {"version", "kind", "task", "engine", *SEND_KEYS}, f"spec keys must be exactly version, kind, task, engine, {', '.join(SEND_KEYS)}")
    need(spec["engine"] == "comfy", "spec.engine must be the comfy engine")
    need(type(spec["revision"]) is int and spec["revision"] >= 1, "spec.revision must pin the task revision")
    payload, inputs = spec["payload"], spec["inputs"]
    need(set(payload) <= {"graph", "input_names", "outputs", "keep_save_nodes"} and "graph" in payload, "payload takes graph, input_names, outputs, keep_save_nodes")
    need(isinstance(inputs, dict) and all(re.fullmatch(r"sha256:[0-9a-f]{64}", v or "") for v in inputs.values()), "spec.inputs must map slots to sha256:<hex> blob references")
    check_graph(payload["graph"], inputs)
    gate = pinned_module(contract, "mq_contract_gate", "mq_engine_comfy.contract")

    artifacts = ex["artifacts"]
    model_hashes = {}
    for name in sorted(gate.model_names(payload["graph"])):
        matches = [a for a in artifacts.values() if a["role"] == "model" and a["path"].replace("\\", "/").lower().endswith("/" + name.replace("\\", "/").lower())]
        need(len(matches) == 1, f"weight {name!r} in the graph needs exactly one role=model artifact whose path ends with it (found {len(matches)})")
        model_hashes[name] = matches[0]["sha256"]
    need({a["sha256"] for a in artifacts.values() if a["role"] == "model"} == set(model_hashes.values()), "every role=model artifact must be used by the graph")
    input_hashes = {a["sha256"] for a in artifacts.values() if a["role"] == "input"}
    need({v.split(":", 1)[1] for v in inputs.values()} == input_hashes, "spec.inputs must equal the role=input artifacts' hashes")

    ext = spec["ext"]
    need(set(ext) == {IMPLEMENTATION} and set(ext[IMPLEMENTATION]) == {"v", "params"} and ext[IMPLEMENTATION]["v"] == 1
         and set(ext[IMPLEMENTATION]["params"]) == {"contract"}, f"spec.ext must be exactly {{{IMPLEMENTATION}: {{v: 1, params: {{contract}}}}}}")
    pinned = ext[IMPLEMENTATION]["params"]["contract"]
    gate.check_shape(pinned)
    need(pinned["models"] == model_hashes, "ext contract.models must equal the graph's weights and their artifact hashes")
    software = ex["runtime"]["software"]
    need(all(software.get(k) == v for k, v in pinned["runtime"].items()), "ext contract.runtime must repeat runtime.software values")
    need({"comfyui_version", "pytorch_version", "python_version"} <= set(pinned["runtime"]), "ext contract.runtime must pin comfyui_version, pytorch_version and python_version")
    expected_gate = gate.gate_digest(payload["graph"], inputs, pinned["models"], pinned["runtime"])
    need(pinned["sha256"] == expected_gate, f"ext contract.sha256 must be the gate digest {expected_gate} ($RENDER_RUN/adapters/draft.py fills it)")
    need(ex["runtime"]["determinism"] == determinism_from_graph(payload["graph"]), "runtime.determinism must equal what the graph fixes (draft.py fills it)")

    if queue is None:
        sys.path.insert(0, str(MQ_SDK))
        from mq_client import connect
        queue = connect()
    engine, task_contract = registry_engine(queue, spec["pool"])
    need(engine.get("online") is True, f"comfy engine on {spec['pool']} is offline")
    need(engine.get("engine") == spec["engine"], f"{spec['pool']} serves {TASK} with engine {engine.get('engine')!r}, not {spec['engine']!r}")
    need(task_contract.get("revision") == spec["revision"], f"task revision is {task_contract.get('revision')}, contract pins {spec['revision']}")
    offer = engine.get("offer") or {}
    need(offer.get("implementation") == IMPLEMENTATION and (offer.get("ext") or {}).get(IMPLEMENTATION, 0) >= 1, f"the engine on {spec['pool']} does not take ext {IMPLEMENTATION}: contract gate not deployed there")
    caps = engine.get("capabilities") or {}
    need("mq-comfy:1" in (caps.get("contract_gate") or []) and caps.get("model_roots"), f"contract gate not live on {spec['pool']} (capabilities: {sorted(caps)})")
    observed_software = {k: caps[k][0] for k in ("comfyui_version", "pytorch_version", "python_version") if caps.get(k)}
    need(len(observed_software) == 3, f"the engine on {spec['pool']} has not yet observed ComfyUI's versions (it reports after its first run); cannot verify runtime")
    roots = [r.replace("\\", "/").lower().rstrip("/") for r in caps["model_roots"]]
    for name, item in artifacts.items():
        if item["role"] == "model":
            need(any(item["path"].replace("\\", "/").lower().startswith(r + "/") for r in roots), f"model artifact {name} is outside the engine's model roots {caps['model_roots']}")

    runtime = {"machine": engine.get("host") or engine.get("machine"), "hardware": dict(offer.get("facts") or {}),
               "software": {**{k: v for k, v in software.items() if k not in observed_software}, **observed_software},
               "determinism": determinism_from_graph(payload["graph"])}
    local = {}
    for name, item in artifacts.items():
        if item["role"] in ("adapter", "code"):
            local[name] = {**item, "sha256": file_sha256(item["path"])}
        else:
            local[name] = dict(item)  # worker bytes: attested by the engine's gate at execution, not measured here
    return {"spec": spec, "runtime": runtime, "artifacts": local,
            "enforcement": {"contract_sha256": digest(contract), "atomic_worker_gate": True}}


def submit(spec, enforcement, queue=None):
    if queue is None:
        sys.path.insert(0, str(MQ_SDK))
        from mq_client import connect
        queue = connect()
    arguments = {k: spec[k] for k in SEND_KEYS if k != "payload"}
    job = queue.submit(TOOL, spec["payload"], **arguments)
    record = queue.job(job["id"])
    accepted = record.get("spec") or {}
    for key in SEND_KEYS:
        need(accepted.get(key) == spec[key], f"accepted job {job['id']} differs from the submitted spec at {key}")
    need(accepted.get("task") == TASK, f"accepted job {job['id']} is not a {TASK} job")
    return {"job_id": job["id"], "contract_sha256": enforcement["contract_sha256"], "spec": copy.deepcopy(spec), "record": record}
