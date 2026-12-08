"""comfy.workflow@1: run a ComfyUI workflow (API format) on this machine's ComfyUI and return its outputs.

    MQ_ENGINE_CONFIG=data/comfy.engine.json .venv/Scripts/python.exe engines/comfy_engine.py \\
        --comfy-manager http://127.0.0.1:8791 --comfy-manager-token data/comfy-manager.token [--comfy-install comfyui]

For workflows no task type covers (custom scenes, music, experiments). ComfyUI belongs to the machine's
ComfyUI manager: this engine leases the install for its stack ("comfy"), so the queue hands the GPU between
it, image engines and other stacks, and the manager starts ComfyUI fresh when the stack changes.
Input files are uploaded to ComfyUI's input folder and named in the graph as "{{input:input1}}"; every file
the graph outputs (images, video, audio) and every text output come back as artifacts (role "output").
A workflow whose ComfyUI was restarted under it (crash, hang) runs once more on the new instance.
A call may pin an execution contract in ext["mq-comfy"].params.contract (sdk/mq_engine_comfy/contract.py):
the engine then verifies the graph, inputs, weight files (by SHA-256 under --model-roots) and ComfyUI's
reported runtime immediately before submitting, refuses on any difference, and records what it saw.
"""
import argparse
import hashlib
import json
import mimetypes
import platform
import re
import signal
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / "sdk"))
from mq_engine import Engine, TaskFailed, TaskType  # noqa: E402
from mq_engine_comfy import ComfyClient, run_graph, wait_prompt  # noqa: E402
from mq_engine_comfy.manager import ManagerClient, SharedComfy  # noqa: E402
from mq_engine_comfy import contract as gate  # noqa: E402

IMPLEMENTATION = "mq-comfy"
PLACEHOLDER = re.compile(r"\{\{input:(input[1-8])\}\}")


def substitute(value, names):
    """The graph with every "{{input:inputN}}" replaced by the uploaded file's name."""
    if isinstance(value, dict):
        return {k: substitute(v, names) for k, v in value.items()}
    if isinstance(value, list):
        return [substitute(v, names) for v in value]
    if isinstance(value, str):
        missing = [m for m in PLACEHOLDER.findall(value) if m not in names]
        if missing:
            raise TaskFailed(f"the graph names {', '.join(missing)} but the call has no such input")
        return PLACEHOLDER.sub(lambda m: names[m.group(1)], value)
    return value


def upload_name(slot, data, input_names):
    """A content-addressed name keeping the caller's extension (ComfyUI loaders filter by it)."""
    suffix = Path(input_names.get(slot) or f"{slot}.png").suffix.lower() or ".png"
    return "mq-" + hashlib.sha256(data).hexdigest()[:24] + suffix


def facts(comfy):
    try:
        device = (comfy.get_json("/system_stats").get("devices") or [{}])[0]
    except (OSError, ValueError):
        device = {}
    system = {"darwin": "macos"}.get(platform.system().lower(), platform.system().lower())
    arch = {"amd64": "x86_64", "aarch64": "arm64"}.get(platform.machine().lower(), platform.machine().lower())
    name = (device.get("name") or "").split(" : ")[0]
    out = {"device": device.get("type"), "accelerator": name.split(" ", 1)[1] if " " in name else name or None,
           "vram_gib": round(device["vram_total"] / 2 ** 30) if device.get("vram_total") else None,
           "os": system, "arch": arch, "provider": "local"}
    return {k: v for k, v in out.items() if v}


class Workflows:
    def __init__(self, comfy, shared, hashes=None, runtime_file=None):
        self.comfy, self.shared, self.hashes = comfy, shared, hashes
        self.verified = {}  # job id -> recipe fields from the contract gate
        self.runtime_file = runtime_file
        # ComfyUI's reported versions at the last job, for the capabilities; kept on disk across restarts
        self.last_runtime = gate.load_runtime(runtime_file) or None

    def run(self, job):
        return self.shared.run(job, job.stack, lambda: self._run(job))

    def _run(self, job):
        p = job.payload
        input_names = p.get("input_names") or {}
        names = {}
        for slot in sorted(job.inputs):
            data = job.input_bytes(slot)
            names[slot] = self.comfy.upload_image(data, upload_name(slot, data, input_names))
        contract = job.ext_params(IMPLEMENTATION, 1).get("contract")
        if contract is not None:
            job.progress("Verifying execution contract", force=True)
            self.verified[job.id] = gate.enforce(contract, p["graph"], job.inputs, self.comfy,
                                                 self.hashes or gate.ModelHashes([]))
        graph = substitute(p["graph"], names)
        try:
            job.progress("Queued in ComfyUI", force=True)
            out = run_graph(job, self.comfy, graph, temp_outputs=not p.get("keep_save_nodes"))
        finally:
            self.comfy.cleanup_inputs(names.values())
        return self.finish(job, p, out)

    def recover(self, job):
        if not self.shared.ready():
            raise TaskFailed("ComfyUI was not running after the engine restarted; the workflow did not complete")
        return self.finish(job, job.payload, wait_prompt(job, self.comfy, job.id))

    def finish(self, job, p, out):
        wanted = set(p.get("outputs") or [])
        files, texts = [], []
        for o in out["outputs"]:
            if wanted and o["node"] not in wanted:
                continue
            if o.get("kind") == "text":
                job.artifact(o["text"].encode("utf-8"), "output", "text/plain", node=o["node"], kind="text")
                texts.append(o["text"])
            else:
                mime = mimetypes.guess_type(o["filename"])[0] or "application/octet-stream"
                job.artifact(o["data"], "output", mime, node=o["node"], kind=o["kind"], filename=o["filename"])
                files.append(o["filename"])
        if not files and not texts:
            raise TaskFailed("the workflow produced no output" + (f" from nodes {', '.join(sorted(wanted))}" if wanted else ""))
        recipe = {"gen_seconds": out["gen_seconds"], "prompt_id": out["prompt_id"], "files": files}
        recipe.update(self.verified.pop(getattr(job, "id", None), {}))
        try:
            recipe["runtime"] = self.last_runtime = gate.runtime(self.comfy)
            gate.save_runtime(self.runtime_file, self.last_runtime)
        except (OSError, ValueError, AttributeError):
            pass
        if texts:
            recipe["text"] = texts[0] if len(texts) == 1 else "\n".join(texts)
        return recipe


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--comfy-manager", required=True)
    ap.add_argument("--comfy-manager-token", required=True)
    ap.add_argument("--comfy-install", default="comfyui")
    ap.add_argument("--comfy-input-dir", help="ComfyUI's input folder here; uploaded inputs are removed after each job")
    ap.add_argument("--model-roots", nargs="*", default=[], help="Folders holding ComfyUI's weights (models/ and extra_model_paths); contracts need them")
    ap.add_argument("--hash-cache", help="JSON file caching weight hashes by path, size and mtime")
    ap.add_argument("--config", help="Engine credential file (default: MQ_ENGINE_CONFIG)")
    a = ap.parse_args()
    manager = ManagerClient(a.comfy_manager, token_file=a.comfy_manager_token)
    shared = SharedComfy(manager, a.comfy_install, client="comfy-engine")
    comfy = ComfyClient(manager.status()["installs"][a.comfy_install]["url"], input_dir=a.comfy_input_dir)
    runtime_file = Path(a.hash_cache).with_name("comfy-runtime.json") if a.hash_cache else None
    workflows = Workflows(comfy, shared, gate.ModelHashes(a.model_roots, a.hash_cache), runtime_file)
    cached = {}

    def capabilities():
        if shared.ready():  # last observed versions stay registered while ComfyUI is idle-stopped
            try:
                workflows.last_runtime = gate.runtime(comfy)
                cached["runtime"] = {k: [v] for k, v in workflows.last_runtime.items()}
                gate.save_runtime(runtime_file, workflows.last_runtime)
            except (OSError, ValueError):
                pass
        elif workflows.last_runtime:
            cached["runtime"] = {k: [v] for k, v in workflows.last_runtime.items()}
        return dict(cached.get("runtime") or {}, model_roots=[str(r) for r in a.model_roots], contract_gate=["mq-comfy:1"])

    def offer():
        if shared.ready() or not cached:  # facts read from ComfyUI only while it runs; never started for them
            cached["facts"] = facts(comfy) if shared.ready() else {"provider": "local"}
        return {"implementation": IMPLEMENTATION, "revision": 1, "facts": cached["facts"], "ext": {IMPLEMENTATION: 1},
                "inputs": [f"input{i}" for i in range(1, 9)]}

    task = TaskType("comfy.workflow@1", "Run a ComfyUI workflow on this machine's ComfyUI; outputs come back as files.",
                    None, workflows.run, stack="comfy", offer=offer)
    engine = Engine([task], version="1.0", config=a.config, on_idle=shared.idle, on_release=shared.release,
                    pids=shared.pids, recover=workflows.recover, idle_seconds=120, capabilities=capabilities,
                    refresh_seconds=60)
    signal.signal(signal.SIGINT, lambda *_: engine.shutdown())
    signal.signal(signal.SIGTERM, lambda *_: engine.shutdown())
    print(f"comfy-engine on install {a.comfy_install} ({json.dumps(manager.status()['installs'][a.comfy_install]['url'])})", flush=True)
    engine.run()


if __name__ == "__main__":
    main()
