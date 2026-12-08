"""Adapter tests with a fake gateway; no queue, no GPU. Run: python3 -B -m unittest $RENDER_RUN/adapters/test_mq_comfy.py"""
import copy
import json
import sys
import unittest
from pathlib import Path

HERE = Path(__file__).resolve().parent
SKILL = HERE.parent
sys.path[:0] = [str(HERE), str(SKILL)]
import mq_comfy  # noqa: E402
import check  # noqa: E402
import run  # noqa: E402

SDK_GATE = mq_comfy.MQ_SDK / "mq_engine_comfy/contract.py"
GRAPH = {"unet": {"class_type": "UNETLoader", "inputs": {"unet_name": "example-diffusion.safetensors", "weight_dtype": "default"}},
         "load": {"class_type": "LoadImage", "inputs": {"image": "{{input:input1}}"}},
         "s": {"class_type": "KSampler", "inputs": {"model": ["unet", 0], "seed": 7, "steps": 4, "denoise": 1.0}}}
SOFTWARE = {"comfyui_version": "0.38.0", "pytorch_version": "2.14.0", "python_version": "3.12.15", "comfy_engine": "1.0"}


class FakeQueue:
    def __init__(self, caps=None, online=True, ext=True):
        caps = caps if caps is not None else {**{k: [v] for k, v in SOFTWARE.items() if k != "comfy_engine"},
                                              "model_roots": ["/srv/ai/models"], "contract_gate": ["mq-comfy:1"]}
        self.engine = {"engine": "comfy", "pool": "worker-gpu", "host": "worker-gpu-host", "online": online, "capabilities": caps,
                       "offer": {"implementation": "mq-comfy", "ext": {"mq-comfy": 1} if ext else {}, "facts": {"device": "cuda", "accelerator": "RTX 4070"}}}
        self.submitted, self.records = [], {}
        self.machines = type("M", (), {})()
        self.machines.gateway = type("G", (), {"call": lambda _s, m, p: [{"task": "comfy.workflow@1", "engines": [self.engine], "contract": {"revision": 1}}]})()

    def submit(self, tool, payload, **fields):
        self.submitted.append((tool, payload, fields))
        self.records["worker-gpu:j1"] = {"id": "worker-gpu:j1", "task": "comfy.workflow@1", "state": "queued",
                                         "spec": {**fields, "payload": payload, "task": "comfy.workflow@1", "engine": None, "requires": {}}}
        return {"id": "worker-gpu:j1"}

    def job(self, job_id):
        return self.records[job_id]


class Adapter(unittest.TestCase):
    def setUp(self):
        root = HERE.parents[2]  # the checkout stands in for a project root
        self.c = {"schema_version": 2, "name": "t", "version": 1, "purpose": "adapter test", "modalities": ["image"],
                  "project_root": str(root),
                  "execution": {"spec": {"version": 2, "kind": "task", "task": "comfy.workflow@1", "engine": "comfy", "name": "t", "purpose": "adapter test",
                                         "pool": "worker-gpu", "revision": 1, "client_ref": "t-1", "timeout_seconds": 600, "output_timeout_seconds": 300,
                                         "payload": {"graph": GRAPH, "input_names": {"input1": "anchor.png"}}, "inputs": {"input1": "sha256:" + "a" * 64}, "ext": {}},
                                "runtime": {"machine": "worker-gpu-host", "hardware": {"device": "cuda", "accelerator": "RTX 4070"}, "software": dict(SOFTWARE), "determinism": {}},
                                "artifacts": {"adapter": {"role": "adapter", "path": str(HERE / "mq_comfy.py"), "sha256": check.file_hash(HERE / "mq_comfy.py")},
                                              "mq_contract_gate": {"role": "code", "path": str(SDK_GATE), "sha256": check.file_hash(SDK_GATE)},
                                              "example-diffusion": {"role": "model", "path": "/srv/ai/models/diffusion_models/example-diffusion.safetensors", "sha256": "b" * 64},
                                              "anchor": {"role": "input", "path": "/var/lib/machine-queue/blobs/aa/anchor", "sha256": "a" * 64}},
                                "adapter": "adapter"},
                  "verification": {"image": "decoded_pixels_exact"}}
        self.fill()

    def fill(self):
        gate = mq_comfy.pinned_module(self.c, "mq_contract_gate", "mq_engine_comfy.contract")
        spec = self.c["execution"]["spec"]
        rt = {k: SOFTWARE[k] for k in ("comfyui_version", "pytorch_version", "python_version")}
        models = {"example-diffusion.safetensors": "b" * 64}
        spec["ext"] = {"mq-comfy": {"v": 1, "params": {"contract": {"sha256": gate.gate_digest(GRAPH, spec["inputs"], models, rt), "runtime": rt, "models": models}}}}
        self.c["execution"]["runtime"]["determinism"] = mq_comfy.determinism_from_graph(GRAPH)

    def dispatch(self, queue):
        b = check.seal(self.c)
        records = []
        loader = lambda c: type("A", (), {"prepare": staticmethod(lambda c: mq_comfy.prepare(c, queue)),
                                           "submit": staticmethod(lambda s, e: mq_comfy.submit(s, e, queue))})()
        return run.dispatch(b, b["sha256"], records.append, loader), records

    def test_full_dispatch_submits_exact_spec(self):
        q = FakeQueue()
        result, records = self.dispatch(q)
        self.assertEqual(result["state"], "accepted")
        tool, payload, fields = q.submitted[0]
        self.assertEqual((tool, payload), ("comfy_workflow", self.c["execution"]["spec"]["payload"]))
        self.assertEqual(fields["ext"], self.c["execution"]["spec"]["ext"])
        self.assertNotIn("engine", fields)

    def test_refuses_when_gate_not_deployed_or_engine_offline(self):
        for q in (FakeQueue(caps={}), FakeQueue(ext=False), FakeQueue(online=False),
                  FakeQueue(caps={"comfyui_version": ["0.39.0"], "pytorch_version": ["2.14.0"], "python_version": ["3.12.15"],
                                  "model_roots": ["/srv/ai/models"], "contract_gate": ["mq-comfy:1"]})):
            with self.assertRaises((mq_comfy.AdapterError, check.ContractError)):
                self.dispatch(q)
            self.assertEqual(q.submitted, [])

    def test_refuses_stale_digest_unpinned_weight_and_bad_links(self):
        spec = self.c["execution"]["spec"]
        for mutate in (lambda: spec["payload"]["graph"]["s"]["inputs"].update(seed=8),
                       lambda: spec["payload"]["graph"].update(extra={"class_type": "VAELoader", "inputs": {"vae_name": "v.safetensors"}}),
                       lambda: spec["payload"]["graph"]["s"]["inputs"].update(model=["nope", 0]),
                       lambda: spec["inputs"].update(input2="sha256:" + "c" * 64),
                       lambda: self.c["execution"]["artifacts"]["example-diffusion"].update(path="C:/elsewhere/example-diffusion.safetensors")):
            self.setUp()
            mutate()
            q = FakeQueue()
            with self.assertRaises((mq_comfy.AdapterError, check.ContractError)):
                self.dispatch(q)
            self.assertEqual(q.submitted, [])

    def test_accepted_record_must_match(self):
        q = FakeQueue()
        real = q.submit
        def tampered(tool, payload, **fields):
            out = real(tool, payload, **fields)
            q.records[out["id"]]["spec"]["payload"] = {"graph": {}}
            return out
        q.submit = tampered
        with self.assertRaises(mq_comfy.AdapterError):
            self.dispatch(q)


if __name__ == "__main__":
    unittest.main()
