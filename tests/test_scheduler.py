import concurrent.futures
import json
import time

import pytest
from fastapi.testclient import TestClient
from machine_queue.models import JobSpec
from machine_queue.store import Store, Conflict
from machine_queue.server import create_app


@pytest.fixture
def store(tmp_path):
    s = Store(tmp_path / "test.sqlite")
    s.add_machine("worker-gpu-host", {"cpu": 4, "gpu": 1})
    s.heartbeat("worker-gpu-host", {"gpu_blockers": []})
    return s


def spec(**kw):
    return JobSpec(**{"name": "test", "purpose": "Verify scheduling behavior", "argv": ["python", "test.py"], **kw})


def test_gpu_exclusive_cpu_parallel(store):
    video = store.submit(spec(profile="video"), "agent")
    audio = store.submit(spec(profile="audio"), "agent")
    build = store.submit(spec(profile="compile"), "agent")
    assert store.claim("worker-gpu-host")["id"] == video["id"]
    assert store.claim("worker-gpu-host")["id"] == build["id"]
    assert store.claim("worker-gpu-host") is None


def test_concurrent_claims_are_atomic(store):
    for _ in range(20):
        store.submit(spec(), "agent")
    with concurrent.futures.ThreadPoolExecutor(max_workers=12) as pool:
        claims = list(pool.map(lambda _: store.claim("worker-gpu-host"), range(20)))
    assert len([x for x in claims if x]) == 1


def test_maintenance_excludes_everything(store):
    store.submit(spec(profile="maintenance"), "agent")
    store.submit(spec(profile="background"), "agent")
    assert store.claim("worker-gpu-host")["spec"]["profile"] == "maintenance"
    assert store.claim("worker-gpu-host") is None


def test_cpu_only_machine_accepts_install(store):
    store.add_machine("mac", {"cpu": 8})
    store.heartbeat("mac", {"gpu_blockers": []})
    store.submit(spec(pool="mac-cpu", profile="maintenance"), "agent")
    store.submit(spec(pool="mac-cpu", profile="background"), "agent")
    assert store.claim("mac")["spec"]["profile"] == "maintenance"
    assert store.claim("mac") is None


def test_lost_does_not_release_gpu(store):
    store.submit(spec(), "agent")
    j = store.claim("worker-gpu-host")
    with store.tx() as db:
        db.execute("UPDATE machines SET seen=?", (time.time()-100,))
    store.mark_lost()
    assert store.get(j["id"])["state"] == "lost"
    store.heartbeat("worker-gpu-host", {"gpu_blockers": []})
    store.submit(spec(), "agent")
    assert store.claim("worker-gpu-host") is None
    store.finish("worker-gpu-host", j["id"], j["lease"], "succeeded", {}, "done")
    assert store.claim("worker-gpu-host") is not None


def test_pause_hold_reorder_cancel(store):
    a = store.submit(spec(held=True), "agent")
    b = store.submit(spec(), "agent")
    store.pause(True, "owner")
    assert store.claim("worker-gpu-host") is None
    store.pause(False, "owner")
    store.control(a["id"], "resume", "owner")
    store.control(a["id"], "priority", "owner", 20)
    j = store.claim("worker-gpu-host")
    assert j["id"] == a["id"]
    store.control(j["id"], "cancel", "owner")
    assert store.claim("worker-gpu-host") is None
    store.finish("worker-gpu-host", j["id"], j["lease"], "cancelled", {}, "stopped")
    assert store.claim("worker-gpu-host")["id"] == b["id"]


def test_idempotency_conflict_and_restart(store):
    a = store.submit(spec(idempotency_key="once"), "agent")
    assert Store(store.path).submit(spec(idempotency_key="once"), "agent")["id"] == a["id"]
    with pytest.raises(Conflict):
        store.submit(spec(idempotency_key="once", name="different"), "agent")


def test_dependencies_wait_for_success(store):
    a = store.submit(spec(), "agent")
    store.submit(spec(depends_on=[a["id"]], profile="background", priority=100), "agent")
    j = store.claim("worker-gpu-host")
    assert j["id"] == a["id"]
    assert store.claim("worker-gpu-host") is None
    store.finish("worker-gpu-host", j["id"], j["lease"], "succeeded", {}, "done")
    assert store.claim("worker-gpu-host") is not None


def test_blocker_and_unknown_probe_fail_closed(store):
    store.submit(spec(), "agent")
    store.heartbeat("worker-gpu-host", {})
    assert store.claim("worker-gpu-host") is None
    store.heartbeat("worker-gpu-host", {"gpu_blockers": ["External render"]})
    assert store.claim("worker-gpu-host") is None


def test_fenced_worker_cannot_finish_another_job(store):
    store.submit(spec(), "agent")
    j = store.claim("worker-gpu-host")
    with pytest.raises(Conflict):
        store.finish("worker-gpu-host", j["id"], "wrong", "succeeded", {}, "")
    with pytest.raises(Conflict):
        store.finish("other", j["id"], j["lease"], "succeeded", {}, "")


def test_auth_origin_and_roles(store):
    viewer = store.token("v", "viewer")
    worker = store.token("w", "worker", "worker-gpu-host")
    operator = store.token("o", "operator")
    with TestClient(create_app(store)) as c:
        assert c.get("/api/state").status_code == 401
        assert c.get("/api/state", headers={"Authorization": "Bearer "+viewer}).status_code == 200
        assert c.post("/api/jobs", json=spec().model_dump(), headers={"Authorization": "Bearer "+viewer}).status_code == 403
        assert c.get("/api/state", headers={"Authorization": "Bearer "+worker}).status_code == 403
        assert c.post("/api/worker/claim", headers={"Authorization": "Bearer "+operator}).status_code == 403
        assert c.get("/api/state", headers={"Authorization": "Bearer "+operator,"Origin": "https://evil.example"}).status_code == 403
        assert c.get("/health", headers={"Host": "evil.example"}).status_code == 400
        assert c.post("/api/jobs", json=spec().model_dump(), headers={"Authorization": "Bearer "+operator}).status_code == 201


def test_pairing_single_use_expiry_and_local_only_creation(store):
    code = store.pair("laptop", "viewer")
    with TestClient(create_app(store)) as c:
        r = c.post("/pair", json={"code": code})
        assert r.status_code == 200
        assert store.authenticate(r.json()["token"])["role"] == "viewer"
        assert c.post("/pair", json={"code": code}).status_code == 409
        assert c.post("/api/pair").status_code == 401
        expired = store.pair("expired", "operator")
        with store.tx() as db:
            db.execute("UPDATE pairing SET expires=0")
        assert c.post("/pair", json={"code": expired}).status_code == 409


def test_reconcile_invalidates_old_lease(store):
    store.submit(spec(), "agent")
    j = store.claim("worker-gpu-host")
    store.finish("worker-gpu-host", j["id"], j["lease"], "uncertain", {}, "")
    store.reconcile(j["id"], "admin", "Verified process tree no longer exists")
    with pytest.raises(Conflict):
        store.finish("worker-gpu-host", j["id"], j["lease"], "succeeded", {}, "")


def test_progress_is_parsed_without_interpreting_output(store):
    store.submit(spec(), "agent")
    j = store.claim("worker-gpu-host")
    store.append_log("worker-gpu-host", j["id"], j["lease"], 'plain text\n{"mq":"progress","message":"Installing packages","current":2,"total":4}\n[]\npartial')
    assert store.get(j["id"])["progress"]["current"] == 2


def test_remote_worker_identity_cannot_claim_local_job(store):
    store.add_machine("remote", {"cpu": 4, "gpu": 1})
    token=store.token("remote", "worker", "remote")
    store.submit(spec(pool="worker-gpu-host-gpu"), "owner")
    with TestClient(create_app(store)) as c:
        c.headers["Authorization"]="Bearer "+token
        assert c.post("/api/worker/heartbeat",json={"machine":"worker-gpu-host","gpu_blockers":[]}).status_code==200
        assert c.post("/api/worker/claim",json={"machine":"worker-gpu-host"}).json() is None
    assert store.claim("worker-gpu-host") is not None


def test_fleet_snapshot_omits_large_logs_and_workflows(store):
    job=store.submit(spec(kind="comfy", workflow={"1":{"class_type":"test"}}), "owner")
    listing=store.snapshot()["jobs"][0]
    assert "log" not in listing and "result" not in listing
    assert "workflow" not in listing["spec"]
    assert store.get(job["id"])["spec"]["workflow"]
