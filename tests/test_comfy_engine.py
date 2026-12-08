"""engines/comfy_engine.py: placeholders, upload names and output collection."""
import sys
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parent.parent
sys.path[:0] = [str(ROOT / "sdk"), str(ROOT / "engines")]

import comfy_engine as eng  # noqa: E402
from mq_engine import TaskFailed  # noqa: E402


class FakeJob:
    def __init__(self):
        self.artifacts = []

    def artifact(self, source, role, mime, **meta):
        self.artifacts.append((role, mime, meta))


def test_should_replace_input_placeholders_anywhere_in_the_graph():
    graph = {"1": {"class_type": "LoadImage", "inputs": {"image": "{{input:input1}}"}},
             "2": {"class_type": "X", "inputs": {"list": ["a {{input:input2}} b", 3]}}}
    out = eng.substitute(graph, {"input1": "mq-a.png", "input2": "mq-b.mp4"})
    assert out["1"]["inputs"]["image"] == "mq-a.png" and out["2"]["inputs"]["list"] == ["a mq-b.mp4 b", 3]


def test_should_refuse_a_placeholder_for_an_input_the_call_lacks():
    with pytest.raises(TaskFailed, match="input3"):
        eng.substitute({"1": {"inputs": {"image": "{{input:input3}}"}}}, {})


def test_should_keep_the_callers_extension_in_upload_names():
    assert eng.upload_name("input1", b"x", {"input1": "Clip.MP4"}).endswith(".mp4")
    assert eng.upload_name("input2", b"x", {}).endswith(".png")


def test_should_return_files_and_text_as_outputs_and_honour_the_node_filter():
    out = {"outputs": [{"node": "9", "kind": "images", "filename": "a.png", "data": b"png"},
                       {"node": "12", "kind": "gifs", "filename": "v.mp4", "data": b"mp4"},
                       {"node": "20", "kind": "text", "text": "hello"}], "gen_seconds": 1.5, "prompt_id": "p"}
    job = FakeJob()
    recipe = eng.Workflows(None, None).finish(job, {}, out)
    assert [(r, m) for r, m, _ in job.artifacts] == [("output", "image/png"), ("output", "video/mp4"), ("output", "text/plain")]
    assert recipe["files"] == ["a.png", "v.mp4"] and recipe["text"] == "hello"
    job = FakeJob()
    eng.Workflows(None, None).finish(job, {"outputs": ["12"]}, out)
    assert [meta["filename"] for _, _, meta in job.artifacts] == ["v.mp4"]


def test_should_fail_when_nothing_was_output():
    with pytest.raises(TaskFailed, match="no output"):
        eng.Workflows(None, None).finish(FakeJob(), {}, {"outputs": [], "gen_seconds": None, "prompt_id": "p"})


# --- execution contract gate (ext mq-comfy params.contract) ---------------------------------
from mq_engine_comfy import contract as gate  # noqa: E402

STATS = {"system": {"comfyui_version": "0.38.0", "python_version": "3.12.4", "pytorch_version": "2.14.0+cu130", "os": "nt"},
         "devices": [{"name": "cuda:0 NVIDIA GeForce RTX 4070 : cudaMallocAsync", "type": "cuda", "vram_total": 12 * 2 ** 30}]}


class FakeComfy:
    def __init__(self, stats=STATS, schema=None):
        self.stats, self.schema = stats, schema if schema is not None else {
            "UNETLoader": {"required": {"unet_name": {}, "weight_dtype": {}}},
            "KSampler": {"required": {"model": {}, "seed": {}, "steps": {}}, "optional": {"denoise": {}, "images": ["COMFY_AUTOGROW_V3", {}]}}}

    def get_json(self, path):
        if path == "/system_stats":
            return self.stats
        cls = path.rsplit("/", 1)[1]
        return {cls: {"input": self.schema[cls]}} if cls in self.schema else {}


def graph_and_models(tmp_path):
    root = tmp_path / "models"
    (root / "diffusion_models").mkdir(parents=True)
    weight = root / "diffusion_models" / "example-diffusion.safetensors"
    weight.write_bytes(b"frozen weights")
    graph = {"unet": {"class_type": "UNETLoader", "inputs": {"unet_name": "example-diffusion.safetensors", "weight_dtype": "default"}},
             "s": {"class_type": "KSampler", "inputs": {"model": ["unet", 0], "seed": 7, "steps": 4, "denoise": 1}}}
    hashes = gate.ModelHashes([root], tmp_path / "cache.json")
    models = {"example-diffusion.safetensors": hashes.sha256(weight)}
    return graph, models, hashes, weight


def contract_for(graph, models, inputs=None, runtime=None):
    runtime = runtime or {"comfyui_version": "0.38.0", "pytorch_version": "2.14.0+cu130"}
    return {"sha256": gate.gate_digest(graph, inputs or {}, models, runtime), "runtime": runtime, "models": models}


def test_should_verify_a_matching_contract_and_record_what_it_saw(tmp_path):
    graph, models, hashes, weight = graph_and_models(tmp_path)
    recipe = gate.enforce(contract_for(graph, models), graph, {}, FakeComfy(), hashes)
    assert recipe["contract"]["models"] == [{"name": "example-diffusion.safetensors", "path": str(weight), "sha256": models["example-diffusion.safetensors"]}]
    assert recipe["contract"]["runtime"]["device_type"] == "cuda"


def test_should_refuse_every_kind_of_drift(tmp_path):
    graph, models, hashes, weight = graph_and_models(tmp_path)
    c = contract_for(graph, models)
    with pytest.raises(TaskFailed, match="ComfyUI reports"):
        gate.enforce(c, graph, {}, FakeComfy({"system": {"comfyui_version": "0.39.0", "pytorch_version": "2.14.0+cu130"}, "devices": []}), hashes)
    weight.write_bytes(b"replaced weights")
    with pytest.raises(TaskFailed, match="model example-diffusion.safetensors"):
        gate.enforce(c, graph, {}, FakeComfy(), hashes)
    weight.write_bytes(b"frozen weights")
    changed = {**graph, "s": {"class_type": "KSampler", "inputs": {**graph["s"]["inputs"], "seed": 8}}}
    with pytest.raises(TaskFailed, match="digest"):
        gate.enforce(c, changed, {}, FakeComfy(), hashes)
    with pytest.raises(TaskFailed, match="digest"):
        gate.enforce(c, graph, {"input1": "sha256:" + "0" * 64}, FakeComfy(), hashes)
    defaults = {**graph, "s": {"class_type": "KSampler", "inputs": {"model": ["unet", 0], "seed": 7, "steps": 4}}}
    with pytest.raises(TaskFailed, match="leaves ComfyUI defaults for: denoise"):
        gate.enforce(contract_for(defaults, models), defaults, {}, FakeComfy(), hashes)
    extra = {**graph, "l": {"class_type": "UNETLoader", "inputs": {"unet_name": "other.safetensors", "weight_dtype": "default"}}}
    with pytest.raises(TaskFailed, match="does not pin: other.safetensors"):
        gate.enforce(contract_for(extra, models), extra, {}, FakeComfy(), hashes)
    with pytest.raises(TaskFailed, match="not found"):
        gate.enforce(contract_for(graph, models), graph, {}, FakeComfy(), gate.ModelHashes([]))
    with pytest.raises(TaskFailed, match="takes exactly"):
        gate.enforce({"sha256": c["sha256"]}, graph, {}, FakeComfy(), hashes)


def test_should_rehash_a_touched_file_and_reuse_the_cache_otherwise(tmp_path):
    graph, models, hashes, weight = graph_and_models(tmp_path)
    first = hashes.sha256(weight)
    assert gate.ModelHashes([weight.parent.parent], tmp_path / "cache.json").sha256(weight) == first
    weight.write_bytes(b"different")
    assert hashes.sha256(weight) != first


def test_engine_should_gate_before_submitting_and_pass_through_without_a_contract(tmp_path):
    graph, models, hashes, weight = graph_and_models(tmp_path)
    submitted = []

    class Comfy(FakeComfy):
        def upload_image(self, data, name):
            return name

        def cleanup_inputs(self, names):
            pass

    class Job:
        id, inputs, stack = "j1", {}, "comfy"

        def __init__(self, ext):
            self.ext, self.payload, self.artifacts = ext, {"graph": graph}, []

        def ext_params(self, implementation, version=1):
            return dict((self.ext.get(implementation) or {}).get("params") or {})

        def progress(self, *a, **k):
            pass

        def artifact(self, source, role, mime, **meta):
            self.artifacts.append(meta)

    class Shared:
        def run(self, job, stack, fn):
            return fn()

    def fake_run_graph(job, comfy, g, temp_outputs=True):
        submitted.append(g)
        return {"outputs": [{"node": "x", "kind": "images", "filename": "a.png", "data": b"png"}], "gen_seconds": 1, "prompt_id": job.id}

    eng.run_graph = fake_run_graph
    wf = eng.Workflows(Comfy(), Shared(), hashes)
    bad = {"mq-comfy": {"v": 1, "params": {"contract": {**contract_for(graph, models), "sha256": "0" * 64}}}}
    with pytest.raises(TaskFailed, match="digest"):
        wf.run(Job(bad))
    assert submitted == []
    good = {"mq-comfy": {"v": 1, "params": {"contract": contract_for(graph, models)}}}
    recipe = wf.run(Job(good))
    assert submitted == [graph] and recipe["contract"]["sha256"] == good["mq-comfy"]["params"]["contract"]["sha256"]
    assert recipe["runtime"]["comfyui_version"] == "0.38.0"
    assert "contract" not in wf.run(Job({})) and len(submitted) == 2


def test_should_demand_optional_widgets_but_not_unconnected_optional_sockets(tmp_path):
    graph, models, hashes, _ = graph_and_models(tmp_path)
    schema = {"UNETLoader": {"required": {"unet_name": {}, "weight_dtype": {}}},
              "KSampler": {"required": {"model": {}, "seed": {}, "steps": {}},
                           "optional": {"denoise": ["FLOAT", {"default": 1.0}], "vae": ["VAE", {}], "device": [["default", "cpu"], {}]}}}
    with pytest.raises(TaskFailed, match="defaults for: device"):
        gate.complete_inputs(FakeComfy(schema=schema), graph)
    graph["s"]["inputs"]["device"] = "default"
    gate.complete_inputs(FakeComfy(schema=schema), graph)  # the unconnected VAE socket is fine


def test_should_keep_the_observed_runtime_across_restarts(tmp_path):
    runtime_file = tmp_path / "comfy-runtime.json"
    gate.save_runtime(runtime_file, {"comfyui_version": "0.38.0", "pytorch_version": "2.14.0"})
    assert gate.load_runtime(runtime_file) == {"comfyui_version": "0.38.0", "pytorch_version": "2.14.0"}
    assert gate.load_runtime(tmp_path / "missing.json") == {}
    runtime_file.write_text('{"comfyui_version": 1}')  # a malformed file is ignored, never trusted
    assert gate.load_runtime(runtime_file) == {}
    import comfy_engine
    w = comfy_engine.Workflows(None, None, None, tmp_path / "missing.json")
    assert w.last_runtime is None
