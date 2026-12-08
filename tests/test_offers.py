"""Generic contracts and per-engine offers: matching, reasons, ext, and routing by what each offer takes."""
import pytest
from fastapi.testclient import TestClient

from machine_queue.gateway import Gateway, create_gateway_app
from machine_queue.models import EngineRegistration, TaskSpec
from machine_queue.offers import check_ext, contracts
from machine_queue.server import create_app
from machine_queue.store import Store

OFFERS = {
    "worker-gpu-host": {"implementation": "example-app", "ext": {"example-app": 1},
               "narrow": {"properties": {"model": {"enum": ["example-diffusion", "example-model"]}}},
               "facts": {"device": "cuda", "accelerator": "NVIDIA GeForce RTX 4070", "vram_gib": 12, "os": "windows",
                         "arch": "x86_64", "provider": "local"}},
    "worker-mac": {"implementation": "example-app", "ext": {"example-app": 1},
                  "narrow": {"properties": {"model": {"enum": ["example-diffusion"]}, "num_images": {"maximum": 1}}},
                  "facts": {"device": "mps", "os": "macos", "arch": "arm64", "provider": "local"}},
}


def host(tmp_path, name, offer=None, tasks=("image.generate@1", "image.edit@1")):
    store = Store(tmp_path / name / "q.sqlite", {"blob_dir": tmp_path / name / "blobs"})
    store.add_machine(name, {"cpu": 4, "gpu": 1})
    store.heartbeat(name, {"gpu_blockers": [], "gpu_contexts": []})
    store.add_engine("example-app", f"{name}-gpu")
    store.register_engine("example-app", EngineRegistration(version="2", tasks=[
        {"task": t, "description": t, "offer": offer or OFFERS[name], "resources": "gpu"} for t in tasks]))
    return store, TestClient(create_app(store), headers={"Authorization": "Bearer " + store.token("gw", "operator")})


@pytest.fixture
def net(tmp_path):
    gpu_host, gpu_host_client = host(tmp_path, "worker-gpu-host")
    mac_host, mac_host_client = host(tmp_path, "worker-mac")
    cfg = {"host": "worker-mac", "hosts": {"worker-mac": {"token": "x"}, "worker-gpu-host": {"token": "x"}}}
    gw = Gateway(cfg, tmp_path, {"worker-gpu-host": gpu_host_client, "worker-mac": mac_host_client})
    return {"worker-gpu-host": gpu_host, "worker-mac": mac_host, "gw": gw,
            "client": TestClient(create_gateway_app(gw, "t", mcp=False), headers={"Authorization": "Bearer t"})}


def test_contracts_should_be_open_schemas_with_named_slots():
    found = contracts()
    assert set(found) >= {"image.generate@1", "image.edit@1", "image.upscale@1", "audio.song@1"}
    edit = found["image.edit@1"]
    assert edit["inputs"]["image"] == {"mime": ["image/*"], "required": True}
    assert "additionalProperties" not in edit["input_schema"]  # open: implementation extras go in ext
    assert found["image.generate@1"]["input_schema"]["properties"]["aspect_ratio"]["pattern"]


def test_two_engines_should_register_different_offers_for_one_tool(tmp_path):
    store, _ = host(tmp_path, "worker-gpu-host")
    store.add_engine("other", "worker-gpu-host-gpu")
    store.register_engine("other", EngineRegistration(version="1", tasks=[
        {"task": "image.generate@1", "description": "x", "offer": {"implementation": "comfy-custom"}, "resources": "gpu"}]))
    entry = next(t for t in store.registry() if t["task"] == "image.generate@1")
    assert [e["offer"]["implementation"] for e in entry["engines"]] == ["example-app", "comfy-custom"]
    assert entry["input_schema"] == contracts()["image.generate@1"]["input_schema"]


def test_offer_should_need_a_contract_and_known_facts():
    with pytest.raises(ValueError, match="no contract"):
        EngineRegistration(version="1", tasks=[{"task": "video.generate@1", "description": "x",
                                                "offer": {"implementation": "x"}, "resources": "gpu"}])
    with pytest.raises(ValueError, match="unknown facts"):
        EngineRegistration(version="1", tasks=[{"task": "image.generate@1", "description": "x",
                                                "offer": {"implementation": "x", "facts": {"colour": "red"}}, "resources": "gpu"}])


def test_targets_should_name_the_machine_that_cannot_serve_and_why(net):
    body = {"payload": {"prompt": "a cat", "model": "example-model", "num_images": 2}}
    found = {t["pool"]: t for t in net["client"].post("/api/tools/image_generate/targets", json=body).json()}
    assert found["worker-gpu-host-gpu"]["fits"] and found["worker-gpu-host-gpu"]["offers"][0]["facts"]["device"] == "cuda"
    mac = found["worker-mac-gpu"]
    assert not mac["fits"] and mac["host"] == "worker-mac"
    assert any("model" in r and "example-model" in r for r in mac["reasons"]) and any("num_images" in r for r in mac["reasons"])


def test_should_route_to_the_pool_whose_offer_takes_the_call(net):
    job = net["client"].post("/api/tools/image_generate", json={"payload": {"prompt": "a cat", "model": "example-model"}}).json()
    assert job["id"].startswith("worker-gpu-host-gpu:")  # the Mac's own pool would be first, but its offer lacks example-model
    job = net["client"].post("/api/tools/image_generate", json={"payload": {"prompt": "a cat"}}).json()
    assert job["id"].startswith("worker-mac-gpu:")
    r = net["client"].post("/api/tools/image_generate", json={"payload": {"prompt": "x", "model": "sdxl"}})
    assert r.status_code == 400 and "worker-mac-gpu:" in r.json()["detail"] and "worker-gpu-host-gpu:" in r.json()["detail"]


def test_requires_should_match_offer_facts(net):
    body = {"payload": {"prompt": "x"}, "requires": {"device": ["cuda"]}}
    job = net["client"].post("/api/tools/image_generate", json=body).json()
    assert job["id"].startswith("worker-gpu-host-gpu:")


def test_ext_should_go_only_to_its_implementation_unless_optional(tmp_path, net):
    other, other_client = host(tmp_path, "spare", {"implementation": "comfy-custom"}, ("image.generate@1",))
    found = {t["pool"]: t for t in other_client.post("/api/tools/image_generate/targets", json={
        "payload": {"prompt": "x"}, "ext": {"example-app": {"v": 1, "params": {"sampler": "euler"}}}}).json()}
    assert found["spare-gpu"]["reasons"] == ["ext example-app: comfy-custom does not take it"]
    found = {t["pool"]: t for t in other_client.post("/api/tools/image_generate/targets", json={
        "payload": {"prompt": "x"}, "ext": {"example-app": {"v": 1, "optional": True}}}).json()}
    assert found["spare-gpu"]["fits"]
    found = {t["pool"]: t for t in net["client"].post("/api/tools/image_generate/targets", json={
        "payload": {"prompt": "x"}, "ext": {"example-app": {"v": 2}}}).json()}
    assert found["worker-gpu-host-gpu"]["reasons"] == ["ext example-app: version 2; example-app takes up to 1"]
    job = net["client"].post("/api/tools/image_generate", json={"payload": {"prompt": "x"}, "pool": "worker-gpu-host-gpu",
                                                                "ext": {"example-app": {"v": 1, "params": {"sampler": "euler"}}}}).json()
    claimed = net["worker-gpu-host"].claim_task("example-app")
    assert claimed["spec"]["ext"] == {"example-app": {"v": 1, "params": {"sampler": "euler"}}} and job["id"].endswith(claimed["id"])


def test_malformed_ext_should_be_refused():
    for bad in ({"Bad Name": {"v": 1}}, {"example-app": {"params": {}}}, {"example-app": {"v": 1, "extra": 1}}, ["example-app"]):
        with pytest.raises(ValueError):
            check_ext(bad)
    with pytest.raises(ValueError):
        TaskSpec(task="image.generate@1", name="x", purpose="exercise ext", ext={"example-app": {"v": 0}})


def test_input_slots_should_follow_the_contract(net, tmp_path):
    found = net["client"].post("/api/tools/image_edit/targets", json={"payload": {"prompt": "make it blue"}}).json()
    assert all("input image: required" in t["reasons"] for t in found)
    source = tmp_path / "in.png"
    source.write_bytes(b"png")
    found = net["client"].post("/api/tools/image_edit/targets", json={"payload": {"prompt": "make it blue"},
                                                                      "input_files": {"image": str(source)}}).json()
    assert all(t["fits"] for t in found)
    job = net["client"].post("/api/tools/image_edit", json={"payload": {"prompt": "make it blue"},
                                                            "input_files": {"image": str(source)}}).json()
    assert job["spec"]["inputs"]["image"].startswith("sha256:")


def test_revision_should_skip_older_offers(net):
    found = net["client"].post("/api/tools/image_generate/targets", json={"payload": {"prompt": "x"}, "revision": 2}).json()
    assert all("needs revision 2; example-app has revision 1" in t["reasons"] for t in found)


def test_queue_should_refuse_a_call_no_offer_takes_and_engines_should_skip_what_theirs_cannot(tmp_path):
    store, client = host(tmp_path, "worker-mac")
    r = client.post("/api/tools/image_generate", json={"payload": {"prompt": "x", "num_images": 3}})
    assert r.status_code == 400 and "example-app: payload (here).num_images" in r.json()["detail"]
    store.add_engine("big", "worker-mac-gpu")
    store.register_engine("big", EngineRegistration(version="1", tasks=[
        {"task": "image.generate@1", "description": "x", "offer": {"implementation": "comfy-custom"}, "resources": "gpu"}]))
    job = client.post("/api/tools/image_generate", json={"payload": {"prompt": "x", "num_images": 3}}).json()
    assert store.claim_task("example-app") is None
    assert store.claim_task("big")["id"] == job["id"]


def test_offer_should_refuse_input_slots_it_does_not_take(tmp_path):
    store, client = host(tmp_path, "spare", {"implementation": "example-app", "inputs": ["image", "reference"]}, ("image.edit@1",))
    found = client.post("/api/tools/image_edit/targets", json={"payload": {"prompt": "x"}, "inputs": {
        "image": "sha256:" + "0" * 64, "mask": "sha256:" + "1" * 64}}).json()
    assert found[0]["reasons"] == ["input mask: example-app does not take it"]


def test_estimate_should_weight_recent_runs_most():
    from machine_queue.offers import estimate
    assert estimate([]) is None
    e = estimate([10.0] * 5 + [100.0] * 25)  # five recent fast runs outweigh many old slow ones
    assert e["typical"] == 10.0 and e["high"] == 100.0 and e["runs"] == 30


def test_offers_should_get_output_classes_by_implementation_and_device(net):
    found = {t["pool"]: t for t in net["client"].get("/api/tools/image_generate/targets").json()}
    assert found["worker-gpu-host-gpu"]["output_class"] == "example-app/cuda" and found["worker-mac-gpu"]["output_class"] == "example-app/mps"
    body = net["client"].get("/api/tools/image_generate/targets", params={"choice": 1}).json()
    assert body["choice"]["show"] and body["choice"]["classes"] == ["example-app/cuda", "example-app/mps"]


def test_timings_should_become_estimates_on_targets(net):
    import time
    store = net["worker-gpu-host"]
    for seconds in (4, 6):
        net["client"].post("/api/tools/image_generate", json={"payload": {"prompt": "x"}, "pool": "worker-gpu-host-gpu"})
        job = store.claim_task("example-app")
        with store.tx() as db:
            db.execute("UPDATE jobs SET started=? WHERE id=?", (time.time() - seconds, job["id"]))
        store.finish_task("example-app", job["id"], job["lease"], "succeeded", {})
    net["gw"]._cache.clear()
    found = {t["pool"]: t for t in net["client"].get("/api/tools/image_generate/targets").json()}
    assert found["worker-gpu-host-gpu"]["estimate"]["runs"] == 2 and 5.5 < found["worker-gpu-host-gpu"]["estimate"]["typical"] < 6.5
    assert found["worker-mac-gpu"]["estimate"] is None


def test_choice_should_be_hidden_when_every_fit_gives_the_same_output_and_route_to_the_fastest(tmp_path):
    from pathlib import Path
    from unittest.mock import patch
    shared = {"implementation": "convert", "output_class": "convert/v1"}
    _, a_client = host(tmp_path, "worker-mac", shared, ("image.upscale@1",))
    _, b_client = host(tmp_path, "worker-gpu-host", shared, ("image.upscale@1",))
    gw = Gateway({"host": "worker-mac", "hosts": {"worker-mac": {"token": "x"}, "worker-gpu-host": {"token": "x"}}}, tmp_path,
                 {"worker-mac": a_client, "worker-gpu-host": b_client})
    client = TestClient(create_gateway_app(gw, "t", mcp=False), headers={"Authorization": "Bearer t"})
    source = tmp_path / "in.png"
    source.write_bytes(b"png")
    call = {"payload": {}, "input_files": {"image": str(source)}}
    body = client.post("/api/tools/image_upscale/targets?choice=1", json=call).json()
    assert not body["choice"]["show"] and body["choice"]["classes"] == ["convert/v1"]
    assert client.post("/api/tools/image_upscale", json=call).json()["id"].startswith("worker-mac-gpu:")  # no timings: own
    seconds = {"worker-gpu-host": 2.0, "worker-mac": 9.0}
    with patch.object(Store, "_estimate", lambda self, db, task, engine: {
            "typical": seconds[Path(self.path).parent.name], "low": 1.0, "high": 10.0, "runs": 5}):
        gw._cache.clear()
        assert client.post("/api/tools/image_upscale", json=call).json()["id"].startswith("worker-gpu-host-gpu:")  # the fastest


def test_route_should_name_the_pool_a_whole_call_would_run_in(net):
    assert net["client"].post("/api/tools/image_generate/route", json={"payload": {"prompt": "x", "model": "example-model"}}).json() == \
        {"pool": "worker-gpu-host-gpu", "host": "worker-gpu-host"}


def test_choice_should_ignore_run_time_gaps_under_a_second():
    from machine_queue.offers import choice

    def fit(pool, seconds):
        return {"pool": pool, "fits": True, "online": True, "paid": False, "output_class": "mq-checksum/cpu",
                "estimate": {"typical": seconds}}
    assert not choice([fit("a-cpu", 0.0), fit("b-cpu", 0.1)])["show"]
    assert choice([fit("a-cpu", 2.0), fit("b-cpu", 9.0)])["show"]
    assert choice([fit("a-cpu", 0.0), fit("b-cpu", 0.1)])["pick"] == "a-cpu"
