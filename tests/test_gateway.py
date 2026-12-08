"""The gateway: one place for agents and apps to reach every host's pools."""
import hashlib
import json

import pytest
from fastapi.testclient import TestClient

from machine_queue.aggregator import Unreachable
from machine_queue.gateway import Gateway, create_gateway_app
from machine_queue.mcp_server import Bridge
from machine_queue.models import EngineRegistration, TaskSpec
from machine_queue.server import create_app
from machine_queue.store import Store

SCHEMA = {"type": "object", "properties": {"prompt": {"type": "string"}}, "required": ["prompt"]}


CAPS = {"worker-gpu-host": {"devices": ["cpu", "cuda"], "profiles": ["official"]},
        "worker-mac": {"devices": ["cpu", "mps"], "profiles": ["official", "mps-v1"], "features": ["continuation:mps-v1"]}}


def host(tmp_path, name, tasks):
    store = Store(tmp_path / name / "q.sqlite", {"blob_dir": tmp_path / name / "blobs"})
    store.add_machine(name, {"cpu": 4, "gpu": 1})
    store.heartbeat(name, {"gpu_blockers": [], "gpu_contexts": []})
    store.add_engine("engine", f"{name}-gpu")
    store.register_engine("engine", EngineRegistration(version="1", capabilities=CAPS[name], tasks=[
        {"task": t, "description": f"{t} on {name}", "input_schema": SCHEMA, "resources": "gpu"} for t in tasks]))
    client = TestClient(create_app(store), headers={"Authorization": "Bearer " + store.token("gateway", "operator")})
    return store, client


@pytest.fixture
def net(tmp_path):
    gpu_host, gpu_host_client = host(tmp_path, "worker-gpu-host", ["image.generate@1", "video.generate@1"])
    mac_host, mac_host_client = host(tmp_path, "worker-mac", ["image.generate@1"])
    cfg = {"host": "worker-mac", "defaults": {"video_generate": "worker-gpu-host-gpu"},
           "hosts": {"worker-mac": {"token": "x"}, "worker-gpu-host": {"token": "x"}}}
    gw = Gateway(cfg, tmp_path, {"worker-gpu-host": gpu_host_client, "worker-mac": mac_host_client})
    client = TestClient(create_gateway_app(gw, "gw-token"), headers={"Authorization": "Bearer gw-token"})
    return {"worker-gpu-host": gpu_host, "worker-mac": mac_host, "gw": gw, "client": client}


def task(name="image.generate@1", **kw):
    return {"version": 2, "task": name, "name": "t", "purpose": "Exercise the gateway", "payload": {"prompt": "x"}, **kw}


def finish(store, data=b"image-bytes"):
    job = store.claim_task("engine")
    w = store.blobs.writer()
    w.write(data)
    ref, size = w.commit()
    store.add_blob(ref, size, "engine")
    store.finish_task("engine", job["id"], job["lease"], "succeeded", {"artifacts": [{"blob": ref, "role": "image", "mime": "image/png"}]})
    return ref


def test_should_list_every_hosts_pools(net):
    pools = {p["id"]: p["host"] for p in net["client"].get("/api/pools").json()["pools"]}
    assert pools == {"worker-gpu-host-cpu": "worker-gpu-host", "worker-gpu-host-gpu": "worker-gpu-host", "worker-mac-cpu": "worker-mac", "worker-mac-gpu": "worker-mac"}


def test_should_run_task_on_own_host_by_default(net):
    job = net["client"].post("/api/jobs", json=task()).json()
    assert job["id"].startswith("worker-mac-gpu:") and job["host"] == "worker-mac"
    assert net["worker-mac"].claim_task("engine") and net["worker-gpu-host"].claim_task("engine") is None


def test_should_run_task_on_named_pool(net):
    job = net["client"].post("/api/jobs", json=task(pool="worker-gpu-host-gpu")).json()
    assert job["id"].startswith("worker-gpu-host-gpu:")
    assert net["worker-gpu-host"].claim_task("engine")["id"] == job["id"].split(":", 1)[1]


def test_should_use_tool_default_when_own_host_cannot_serve(net):
    job = net["client"].post("/api/jobs", json=task("video.generate@1")).json()
    assert job["id"].startswith("worker-gpu-host-gpu:")


def test_should_refuse_pool_without_the_task(net):
    r = net["client"].post("/api/jobs", json=task("video.generate@1", pool="worker-mac-gpu"))
    assert r.status_code == 400 and "worker-gpu-host-gpu" in r.json()["detail"]


def test_should_follow_pool_prefixed_job_ids(net):
    job = net["client"].post("/api/jobs", json=task(pool="worker-gpu-host-gpu")).json()
    ref = finish(net["worker-gpu-host"])
    got = net["client"].get(f"/api/jobs/{job['id']}").json()
    assert got["state"] == "succeeded" and got["id"] == job["id"]
    artifact = got["result"]["artifacts"][0]
    assert artifact["locations"]["http"].endswith(f"/api/blobs/{ref}?pool=worker-gpu-host-gpu")
    assert net["client"].get(f"/api/blobs/{ref}", params={"pool": "worker-gpu-host-gpu"}).content == b"image-bytes"
    assert net["client"].post(f"/api/jobs/{job['id']}/ack").json()["acked"]


def test_should_deliver_verified_outputs_to_folder(net, tmp_path):
    job = net["client"].post("/api/jobs", json=task(pool="worker-gpu-host-gpu")).json()
    finish(net["worker-gpu-host"], b"\x89PNG-worker-gpu-host")
    out = net["client"].post(f"/api/jobs/{job['id']}/deliver", json={"folder": str(tmp_path / "out")}).json()
    path = out["delivered"][0]["path"]
    assert path.endswith("-0-image.png") and open(path, "rb").read() == b"\x89PNG-worker-gpu-host"
    assert out["delivered"][0]["blob"] == "sha256:" + hashlib.sha256(b"\x89PNG-worker-gpu-host").hexdigest()


def test_should_send_command_jobs_to_own_host_without_pool(net):
    spec = {"version": 1, "name": "t", "purpose": "Exercise the gateway", "argv": ["python", "x.py"], "profile": "background"}
    assert net["client"].post("/api/jobs", json=spec).json()["id"].startswith("worker-mac-cpu:")
    assert net["client"].post("/api/jobs", json={**spec, "pool": "worker-gpu-host-cpu"}).json()["id"].startswith("worker-gpu-host-cpu:")


def test_should_pause_one_pool_on_its_host(net):
    assert net["client"].post("/api/pause", json={"paused": True, "pool": "worker-gpu-host-gpu"}).json()["ok"]
    pools = {p["id"]: p for p in net["worker-gpu-host"].pools()}
    assert pools["worker-gpu-host-gpu"]["paused"] and not pools["worker-gpu-host-cpu"]["paused"]


def test_should_require_its_token(net):
    assert TestClient(net["client"].app).get("/api/pools").status_code == 401


def test_should_report_unreachable_host_without_failing(net):
    class Down:
        def request(self, *a, **k):
            import httpx
            raise httpx.ConnectError("refused")
    net["gw"].hosts["worker-gpu-host"].client = Down()
    body = net["client"].get("/api/pools").json()
    assert {p["host"] for p in body["pools"]} == {"worker-mac"} and "worker-gpu-host" in body["unreachable"]
    assert not net["client"].get("/api/state").json()["hosts"]["worker-gpu-host"]["online"]


def test_should_say_host_did_not_answer_when_its_registry_fails(net):
    net["gw"].pools()  # the pool list is still cached when the host stops answering
    real = net["gw"].hosts["worker-gpu-host"].client

    class RegistryDown:
        def request(self, method, path, **k):
            import httpx
            if path == "/api/registry":
                raise httpx.ConnectError("refused")
            return real.request(method, path, **k)
    net["gw"].hosts["worker-gpu-host"].client = RegistryDown()
    r = net["client"].post("/api/jobs", json=task(pool="worker-gpu-host-gpu"))
    assert r.status_code == 503 and "worker-gpu-host" in r.json()["detail"] and "no engine" not in r.json()["detail"]


def test_should_answer_unavailable_not_unknown_for_a_pool_whose_host_stopped_answering(net, tmp_path):
    gid = net["client"].post("/api/jobs", json=task(pool="worker-gpu-host-gpu")).json()["id"]

    class Down:
        def request(self, *a, **k):
            import httpx
            raise httpx.ConnectTimeout("timed out")
    net["gw"].hosts["worker-gpu-host"].client = Down()
    net["gw"]._cache.clear()
    r = net["client"].get(f"/api/jobs/{gid}")
    assert r.status_code == 503 and "worker-gpu-host" in r.json()["detail"]
    assert net["client"].get("/api/jobs/nowhere-gpu:x").status_code == 404
    # a gateway started while the host is down still knows the pool from its last answer
    restarted = Gateway({"host": "worker-mac", "hosts": {"worker-mac": {"token": "x"}, "worker-gpu-host": {"token": "x"}}},
                        tmp_path, {"worker-gpu-host": Down(), "worker-mac": net["gw"].hosts["worker-mac"].client})
    with pytest.raises(Unreachable):
        restarted.get(gid)


def test_should_report_a_host_that_answers_too_slowly_as_unreachable(net):
    class Slow:
        def request(self, *a, **k):
            import httpx
            raise httpx.ReadTimeout("The read operation timed out")
    net["gw"].hosts["worker-gpu-host"].client = Slow()
    body = net["client"].get("/api/pools").json()
    assert "worker-gpu-host" in body["unreachable"] and "no answer in time" in body["unreachable"]["worker-gpu-host"]


def test_should_log_once_when_a_host_stops_answering_and_once_when_it_is_back(net, caplog):
    host = net["gw"].hosts["worker-gpu-host"]
    real = host.client

    class Down:
        def request(self, *a, **k):
            import httpx
            raise httpx.ReadTimeout("The read operation timed out")
    host.client = Down()
    with caplog.at_level("WARNING", logger="machine_queue.gateway"):
        for _ in range(3):
            with pytest.raises(Unreachable):
                host.request("GET", "/api/pools")
        host.client = real
        host.request("GET", "/api/pools")
        host.request("GET", "/api/pools")
    lines = [r.getMessage() for r in caplog.records]
    assert len(lines) == 2 and "worker-gpu-host stopped answering (GET /api/pools)" in lines[0] and "worker-gpu-host answering again" in lines[1]


def test_server_logs_should_carry_timestamps():
    from machine_queue.config import log_config
    cfg = log_config()
    assert all(f["fmt"].startswith("%(asctime)s") for f in cfg["formatters"].values())
    assert "machine_queue" in cfg["loggers"]


def test_should_retry_a_read_once_on_a_dropped_connection(net):
    real = net["gw"].hosts["worker-gpu-host"].client
    calls = []

    class Stale:
        def request(self, method, path, **k):
            import httpx
            calls.append(method)
            if len(calls) == 1:
                raise httpx.RemoteProtocolError("Server disconnected without sending a response.")
            return real.request(method, path, **k)
    net["gw"].hosts["worker-gpu-host"].client = Stale()
    assert net["gw"].hosts["worker-gpu-host"].request("GET", "/api/pools").status_code == 200 and calls == ["GET", "GET"]
    calls.clear()
    with pytest.raises(Unreachable):
        net["gw"].hosts["worker-gpu-host"].request("POST", "/api/jobs", json=task())  # a write is never resent
    assert calls == ["POST"]


def test_mcp_tools_should_offer_pools_and_deliver(net, tmp_path):
    bridge = Bridge(net["client"], gateway=True)
    tools = {t.name: t for t in bridge.tools()}
    assert tools["image_generate"].inputSchema["properties"]["pool"]["enum"] == ["worker-gpu-host-gpu", "worker-mac-gpu"]
    assert "deliver_to" in tools["get_job"].inputSchema["properties"]
    source = tmp_path / "control.png"
    source.write_bytes(b"control-image")
    content, job = bridge.handle("image_generate", {"payload": {"prompt": "x"}, "pool": "worker-gpu-host-gpu",
                                                    "input_files": {"control": str(source)}})
    assert job["id"].startswith("worker-gpu-host-gpu:") and job["spec"]["inputs"]["control"].startswith("sha256:")
    finish(net["worker-gpu-host"])
    content, done = bridge.handle("get_job", {"job_id": job["id"], "deliver_to": str(tmp_path / "out")})
    assert done["delivery"]["delivered"][0]["path"].startswith(str(tmp_path / "out"))


def test_should_never_default_to_paid_pool_but_take_it_when_named(net):
    net["worker-gpu-host"].add_pool("replicate", {"concurrent": 2, "budget": 1000})
    net["worker-gpu-host"].add_engine("cloud", "replicate")
    net["worker-gpu-host"].register_engine("cloud", EngineRegistration(version="1", tasks=[
        {"task": "audio.song@1", "description": "Cloud songs", "input_schema": SCHEMA, "resources": "remote"}]))
    net["gw"]._cache.clear()
    r = net["client"].post("/api/jobs", json=task("audio.song@1"))
    assert r.status_code == 400 and "replicate" in r.json()["detail"]
    named = net["client"].post("/api/jobs", json=task("audio.song@1", pool="replicate"))   # no cap needed
    assert named.status_code == 201 and named.json()["id"].startswith("replicate:")
    ok = net["client"].post("/api/jobs", json=task("audio.song@1", pool="replicate", cost_estimate_cents=20, cost_cap_cents=50))
    assert ok.status_code == 201 and ok.json()["id"].startswith("replicate:")


def test_should_follow_jobs_without_pool_by_host(net):
    job = net["worker-gpu-host"].submit(TaskSpec(task="image.generate@1", name="old", purpose="A job from before pools", payload={"prompt": "x"}), "agent")
    with net["worker-gpu-host"].tx() as db:
        db.execute("UPDATE jobs SET pool=NULL WHERE id=?", (job["id"],))
    listed = [j["id"] for j in net["client"].get("/api/state").json()["jobs"]]
    assert f"worker-gpu-host:{job['id']}" in listed
    got = net["client"].get(f"/api/jobs/worker-gpu-host:{job['id']}").json()
    assert got["id"] == f"worker-gpu-host:{job['id']}" and got["host"] == "worker-gpu-host"
    assert net["client"].post(f"/api/jobs/worker-gpu-host:{job['id']}/control", json={"action": "cancel"}).json()["state"] == "cancelled"


def test_state_should_count_waiting_jobs_and_list_only_newest(net):
    net["gw"].hosts["worker-gpu-host"].client.post("/api/pause", json={"paused": True})
    for i in range(8):
        net["client"].post("/api/jobs", json={**task(pool="worker-gpu-host-gpu"), "name": f"w{i}"})
    state = net["client"].get("/api/state").json()
    assert state["waiting"]["worker-gpu-host"]["listed"] == 5 and sum(v for k, v in state["waiting"]["worker-gpu-host"].items() if k != "listed") == 8
    assert [j["name"] for j in state["jobs"] if j["host"] == "worker-gpu-host"] == [f"w{i}" for i in range(7, 2, -1)]


def test_tools_should_be_the_same_list_mcp_offers(net):
    tools = {t["name"]: t for t in net["client"].get("/api/tools").json()}
    assert tools["image_generate"]["task"] == "image.generate@1"
    assert tools["image_generate"]["inputSchema"]["properties"]["pool"]["enum"] == ["worker-gpu-host-gpu", "worker-mac-gpu"]
    bridge = Bridge(net["client"], gateway=True)
    assert {t.name for t in bridge.tools()} >= set(tools)


def test_targets_should_say_which_pools_have_what_a_job_requires(net):
    req = json.dumps({"devices": ["cuda"]})
    found = net["client"].get("/api/tools/image_generate/targets", params={"requires": req}).json()
    assert [(t["pool"], t["host"], t["fits"]) for t in found] == [("worker-mac-gpu", "worker-mac", False), ("worker-gpu-host-gpu", "worker-gpu-host", True)]
    assert found[0]["missing"] == {"devices": ["cuda"]} and found[1]["online"]


def test_default_route_should_skip_own_pool_lacking_requirement(net):
    job = net["client"].post("/api/tools/image_generate", json={"payload": {"prompt": "x"}, "requires": {"devices": ["cuda"]}}).json()
    assert job["id"].startswith("worker-gpu-host-gpu:")
    job = net["client"].post("/api/tools/image_generate", json={"payload": {"prompt": "x"}, "requires": {"profiles": ["mps-v1"]}}).json()
    assert job["id"].startswith("worker-mac-gpu:")


def test_named_pool_lacking_requirement_should_be_refused(net):
    r = net["client"].post("/api/tools/image_generate", json={"payload": {"prompt": "x"}, "pool": "worker-gpu-host-gpu",
                                                               "requires": {"features": ["continuation:mps-v1"]}})
    assert r.status_code == 400 and "lacks features continuation:mps-v1" in r.json()["detail"]
    r = net["client"].post("/api/tools/image_generate", json={"payload": {"prompt": "x"}, "requires": {"devices": ["tpu"]}})
    assert r.status_code == 400 and "worker-gpu-host-gpu: lacks devices tpu" in r.json()["detail"]


def test_tool_call_should_refuse_unknown_arguments_and_tools(net):
    r = net["client"].post("/api/tools/image_generate", json={"payload": {"prompt": "x"}, "machine": "worker-gpu-host"})
    assert r.status_code == 400 and "does not take machine" in r.json()["detail"]
    assert net["client"].post("/api/tools/nothing_here", json={"payload": {}}).status_code == 404


def test_tool_call_should_upload_input_files_to_its_pool(net, tmp_path):
    source = tmp_path / "control.png"
    source.write_bytes(b"control-image")
    job = net["client"].post("/api/tools/image_generate", json={"payload": {"prompt": "x"}, "pool": "worker-gpu-host-gpu", "held": True,
                                                                 "input_files": {"control": str(source)}}).json()
    ref = job["spec"]["inputs"]["control"]
    assert job["state"] == "held" and net["worker-gpu-host"].blobs.path(ref).read_bytes() == b"control-image"


def test_each_queue_should_serve_the_same_tools(net):
    gpu_client = net["gw"].hosts["worker-gpu-host"].client
    tools = {t["name"]: t for t in gpu_client.get("/api/tools").json()}
    assert set(tools) == {"image_generate", "video_generate"}
    found = gpu_client.get("/api/tools/video_generate/targets", params={"requires": json.dumps({"devices": ["mps"]})}).json()
    assert found == [{"pool": "worker-gpu-host-gpu", "host": "worker-gpu-host", "paid": False, "online": True, "fits": False,
                      "missing": {"devices": ["mps"]}, "reasons": ["lacks devices mps"],
                      "output_class": "engine:engine@worker-gpu-host-gpu", "estimate": None, "engines": ["engine"],
                      "offers": [{"engine": "engine", "implementation": None, "facts": {},
                                  "output_class": "engine:engine@worker-gpu-host-gpu", "estimate": None, "fits": False,
                                  "missing": {"devices": ["mps"]}, "reasons": ["lacks devices mps"]}]}]
    job = gpu_client.post("/api/tools/video_generate", json={"payload": {"prompt": "x"}, "timeout_seconds": 600}).json()
    assert job["spec"]["timeout_seconds"] == 600 and job["task"] == "video.generate@1"


def test_should_add_announced_hosts_and_remember_them(net, tmp_path, monkeypatch):
    import machine_queue.discovery
    import machine_queue.aggregator as aggregator
    monkeypatch.setattr(aggregator, "machine_tls", lambda data: None)
    gw = net["gw"]
    gw.discovered("added", {"id": "spare", "addresses": ["192.0.2.50"]})
    assert gw.hosts["spare"].url == "https://mq.spare.internal" and gw.hosts["spare"].token is None
    gw.discovered("removed", {"id": "spare"})
    assert "spare" in gw.hosts  # its job IDs still resolve
    assert net["client"].get("/api/state").json()["hosts"]["spare"]["lan"] == "removed"

    class Quiet:
        def __init__(self, **kw):
            pass

        def close(self):
            pass
    monkeypatch.setattr(machine_queue.discovery, "Discovery", Quiet)
    again = Gateway({"host": "worker-mac", "discovery": True, "hosts": {"worker-mac": {"token": "x"}}}, tmp_path)
    assert set(again.hosts) == {"worker-mac", "spare"}
    again.close()


def test_canonical_call_should_run_like_the_tool_call(net, tmp_path):
    source = tmp_path / "control.png"
    source.write_bytes(b"control-image")
    body = {"tool": "image.generate@1", "args": {"prompt": "x"}, "pool": "worker-gpu-host-gpu", "files": {"control": str(source)},
            "queue": {"name": "canonical", "purpose": "Exercise the canonical call"}}
    job = net["client"].post("/api/call", json=body).json()
    assert job["id"].startswith("worker-gpu-host-gpu:") and job["spec"]["name"] == "canonical"
    assert job["spec"]["inputs"]["control"].startswith("sha256:")
    assert net["client"].post("/api/call", json={**body, "colour": "red"}).status_code == 400
    assert net["client"].post("/api/call", json={**body, "tool": "nothing.here@1"}).status_code == 404


def test_tool_call_with_deliver_to_should_wait_and_deliver(net, tmp_path):
    import threading
    threading.Timer(0.5, finish, (net["worker-mac"],)).start()
    job = net["client"].post("/api/tools/image_generate", json={"payload": {"prompt": "x"}, "wait_seconds": 10,
                                                                 "deliver_to": str(tmp_path / "out")}).json()
    assert job["state"] == "succeeded" and job["delivery"]["delivered"][0]["bytes"] == len(b"image-bytes")


def test_mcp_face_should_serve_tools_over_streamable_http(net, tmp_path):
    import socket
    import threading
    import time

    import anyio
    import httpx
    import uvicorn
    from mcp import ClientSession
    from mcp.client.streamable_http import streamable_http_client

    app = create_gateway_app(net["gw"], "gw-token")
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        port = s.getsockname()[1]
    server = uvicorn.Server(uvicorn.Config(app, host="127.0.0.1", port=port, log_level="warning"))
    thread = threading.Thread(target=server.run, daemon=True)
    thread.start()
    while not server.started:
        time.sleep(0.05)
    try:
        assert httpx.post(f"http://127.0.0.1:{port}/mcp", json={}).status_code == 401

        async def main():
            headers = {"Authorization": "Bearer gw-token"}
            async with httpx.AsyncClient(headers=headers, timeout=30) as http, \
                    streamable_http_client(f"http://127.0.0.1:{port}/mcp", http_client=http) as (read, write, _), \
                    ClientSession(read, write) as session:
                init = await session.initialize()
                assert init.capabilities.tools.listChanged
                tools = {t.name for t in (await session.list_tools()).tools}
                assert {"image_generate", "video_generate", "queue_status", "get_job"} <= tools
                threading.Timer(0.5, finish, (net["worker-gpu-host"],)).start()
                result = await session.call_tool("image_generate", {"payload": {"prompt": "x"}, "pool": "worker-gpu-host-gpu",
                                                                    "wait_seconds": 10, "deliver_to": str(tmp_path / "out")})
                assert not result.isError, result.content
                return json.loads(result.content[0].text)
        job = anyio.run(main)
        assert job["id"].startswith("worker-gpu-host-gpu:") and job["state"] == "succeeded"
        assert job["delivery"]["delivered"][0]["path"].startswith(str(tmp_path / "out"))
    finally:
        server.should_exit = True
        thread.join(10)


def test_should_hide_the_choice_for_a_tool_whose_output_is_the_same_everywhere(net):
    for name, device in (("worker-gpu-host", "cuda"), ("worker-mac", "mps")):
        store = net[name]
        store.add_engine("sum", f"{name}-cpu")
        store.register_engine("sum", EngineRegistration(version="1", tasks=[
            {"task": "file.checksum@1", "description": "Checksums", "resources": "background",
             "offer": {"implementation": "mq-checksum", "facts": {"device": "cpu"}}}]))
        store.add_engine("art", f"{name}-gpu")
        store.register_engine("art", EngineRegistration(version="1", tasks=[
            {"task": "image.edit@1", "description": "Edits", "resources": "gpu",
             "offer": {"implementation": "example-app", "facts": {"device": device}}}]))
    net["gw"]._cache.clear()
    same = net["client"].get("/api/tools/file_checksum/targets?choice=1").json()
    assert {t["pool"] for t in same["targets"]} == {"worker-gpu-host-cpu", "worker-mac-cpu"}
    assert same["choice"]["classes"] == ["mq-checksum/cpu"] and not same["choice"]["show"]
    differ = net["client"].get("/api/tools/image_edit/targets?choice=1").json()
    assert differ["choice"]["classes"] == ["example-app/cuda", "example-app/mps"] and differ["choice"]["show"]


def test_should_try_a_failed_name_lookup_again_before_calling_the_host_down(net, monkeypatch):
    import socket
    import httpx
    from machine_queue import aggregator
    monkeypatch.setattr(aggregator, "LOOKUP_RETRY_SECONDS", 0)
    real = net["gw"].hosts["worker-gpu-host"].client
    calls = []

    class FlakyDNS:
        def request(self, method, path, **k):
            calls.append(path)
            if len(calls) == 1:
                try:
                    raise socket.gaierror(11001, "getaddrinfo failed")
                except socket.gaierror as exc:
                    raise httpx.ConnectError(str(exc)) from exc
            return real.request(method, path, **k)
    net["gw"].hosts["worker-gpu-host"].client = FlakyDNS()
    assert net["gw"].hosts["worker-gpu-host"].request("GET", "/api/pools").status_code == 200 and len(calls) == 2
    calls.clear()

    class Refused:
        def request(self, method, path, **k):
            calls.append(path)
            raise httpx.ConnectError("refused")
    net["gw"].hosts["worker-gpu-host"].client = Refused()
    with pytest.raises(Unreachable):
        net["gw"].hosts["worker-gpu-host"].request("GET", "/api/pools")
    assert len(calls) == 1  # a refused connection is not a lookup: the host is down


def test_should_restart_a_hosts_service_through_its_sync_service_not_ssh(net, tmp_path, monkeypatch):
    from machine_queue import sync
    data = tmp_path / "sync-data"
    data.mkdir()
    for name in ("DATA", "NOW", "STATE", "REQUESTS", "CONFIG"):
        monkeypatch.setattr(sync, name, data / name.lower())
    sync.CONFIG.write_text(json.dumps({"repos": [], "actions": {"svc:machine-queue": {"kind": "service", "path": "x"}}}))
    c = net["client"]
    r = c.post("/api/services/restart", json={"service": "svc:machine-queue", "host": "worker-gpu-host"})
    assert r.status_code == 202 and r.json()["pending"]
    assert c.get("/api/services", params={"host": "worker-gpu-host"}).json()["requested"] == ["svc:machine-queue"]
    bad = c.post("/api/services/restart", json={"service": "svc:other", "host": "worker-gpu-host"})
    assert bad.status_code == 400 and "svc:machine-queue" in bad.text
    assert c.post("/api/services/restart", json={"service": "svc:machine-queue"}).status_code == 400  # host required
    viewer = TestClient(create_app(net["worker-gpu-host"]), headers={"Authorization": "Bearer " + net["worker-gpu-host"].token("v", "viewer")})
    assert viewer.post("/api/services/restart", json={"service": "svc:machine-queue"}).status_code == 403


def test_direct_cable_used_only_while_this_machine_holds_its_address(tmp_path, monkeypatch):
    from machine_queue import aggregator
    monkeypatch.setattr(aggregator, "machine_tls", lambda data: None)
    held = {"198.51.100.1": True}
    monkeypatch.setattr(aggregator, "holds_address", lambda address: held[address])
    host = aggregator.Host("worker-gpu-host", {"url": "https://mq.worker-gpu-host.internal",
                                      "direct": {"address": "198.51.100.2", "when_local": "198.51.100.1"}}, tmp_path)
    client = host.http()
    assert str(client.base_url).rstrip("/") == "https://198.51.100.2"
    assert client.headers["Host"] == "mq.worker-gpu-host.internal"
    request = client.build_request("GET", "/api/registry")
    for hook in client.event_hooks["request"]:
        hook(request)
    assert request.extensions["sni_hostname"] == "mq.worker-gpu-host.internal"
    held["198.51.100.1"] = False  # cable unplugged: back to the name, over the LAN
    assert str(host.http().base_url).rstrip("/") == "https://mq.worker-gpu-host.internal"
    assert "sni_hostname" not in host.http().build_request("GET", "/").extensions
