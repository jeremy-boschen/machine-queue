"""Scheduled dispatch: not_before keeps a job waiting, holding nothing, until its time."""
import datetime
import time

import pytest
from fastapi.testclient import TestClient
from pydantic import ValidationError

from machine_queue.gateway import Gateway, create_gateway_app
from machine_queue.models import EngineRegistration, JobSpec, TaskSpec, not_before_epoch
from machine_queue.server import create_app
from machine_queue.store import Store

SCHEMA = {"type": "object", "properties": {"prompt": {"type": "string"}}, "required": ["prompt"]}


def iso(offset_seconds, zone=datetime.timezone(datetime.timedelta(hours=-4))):
    """A time offset_seconds from now, written with a -04:00 offset (as an EDT caller would)."""
    return datetime.datetime.fromtimestamp(time.time() + offset_seconds, zone).isoformat(timespec="seconds")


def v1(**kw):
    return JobSpec(**{"name": "v1", "purpose": "Verify scheduled dispatch", "argv": ["python", "x.py"], **kw})


def task(**kw):
    return TaskSpec(**{"task": "image.generate@1", "name": "t", "purpose": "Verify scheduled dispatch",
                       "payload": {"prompt": "a cat"}, **kw})


@pytest.fixture
def store(tmp_path):
    s = Store(tmp_path / "q.sqlite", {"blob_dir": tmp_path / "blobs"})
    s.add_machine("worker-gpu-host", {"cpu": 4, "gpu": 1})
    s.heartbeat("worker-gpu-host", {"gpu_blockers": [], "gpu_contexts": []})
    s.add_engine("example-app", "worker-gpu-host-gpu")
    s.register_engine("example-app", EngineRegistration(version="1", tasks=[
        {"task": "image.generate@1", "description": "Make an image", "input_schema": SCHEMA, "resources": "gpu"}]))
    return s


@pytest.fixture
def clock(monkeypatch):
    """Move the queue's clock forward; machines and engines then report again, as they would."""
    real = time.time
    shift = [0.0]
    monkeypatch.setattr(time, "time", lambda: real() + shift[0])

    def advance(seconds, store=None):
        shift[0] += seconds
        if store is not None:
            store.heartbeat("worker-gpu-host", {"gpu_blockers": [], "gpu_contexts": []})
            store.engine_heartbeat("example-app")
    return advance


# -- validation -----------------------------------------------------------------

def test_should_refuse_a_time_without_an_offset():
    for make in (v1, task):
        with pytest.raises(ValidationError, match="UTC offset"):
            make(not_before="2000-01-01T14:45:00")
        with pytest.raises(ValidationError, match="ISO-8601"):
            make(not_before="tomorrow at noon")


def test_should_accept_an_offset_or_z_and_mean_the_same_instant():
    assert not_before_epoch("2000-01-01T14:45:00-05:00") == not_before_epoch("2000-01-01T19:45:00Z")
    assert v1(not_before="2000-01-01T19:45:00Z").not_before == "2000-01-01T19:45:00Z"


def test_http_should_answer_400_for_a_naive_time(store):
    client = TestClient(create_app(store), headers={"Authorization": "Bearer " + store.token("agent", "operator")})
    body = {"version": 1, "name": "v1", "purpose": "Verify scheduled dispatch", "argv": ["python", "x.py"],
            "pool": "worker-gpu-host-gpu", "not_before": "2000-01-01T14:45:00"}
    r = client.post("/api/jobs", json=body)
    assert r.status_code == 400 and "offset" in r.text


def test_a_past_time_should_dispatch_at_once(store):
    job = store.submit(v1(not_before=iso(-60)), "agent")
    assert job["waiting"] is None
    assert store.claim("worker-gpu-host")["id"] == job["id"]
    t = store.submit(task(pool="worker-gpu-host-gpu", not_before=iso(-1)), "agent")
    assert store.claim_task("example-app") is None  # the v1 job has the GPU; the due task job waits only for the slot
    assert store.get(t["id"])["waiting"] == "worker-gpu-host-gpu full (gpu 1/1 in use)"


# -- waiting without a reservation ------------------------------------------------

def test_should_not_dispatch_early_or_hold_a_slot_while_waiting(store, clock):
    later = store.submit(v1(not_before=iso(3600)), "agent")
    now = store.submit(v1(), "agent")
    first = store.claim("worker-gpu-host")
    assert first["id"] == now["id"]  # the scheduled job, older, neither starts nor blocks the GPU
    got = store.get(later["id"])
    assert got["state"] == "queued" and got["waiting"].startswith("scheduled for ")
    assert got["waiting"].endswith(f"({later['spec']['not_before']})")
    assert got["not_before"] == pytest.approx(not_before_epoch(later["spec"]["not_before"]))
    store.finish("worker-gpu-host", first["id"], first["lease"], "succeeded", {}, "done")
    assert store.claim("worker-gpu-host") is None
    assert {p["id"]: p["used"] for p in store.pools()}["worker-gpu-host-gpu"] == {}
    clock(3601, store)
    started = store.claim("worker-gpu-host")
    assert started["id"] == later["id"] and started["state"] == "running"


def test_task_job_should_wait_out_of_fair_scheduling_until_due(store, clock):
    later = store.submit(task(not_before=iso(600)), "agent")
    assert store.claim_task("example-app") is None
    with store.tx() as db:
        state = store._fair_state(db, "worker-gpu-host-gpu")
    assert later["id"] not in state["ready"] and state["selected"] is None  # no eligible-wait credit, no selection
    other = store.submit(task(), "agent")
    assert store.claim_task("example-app")["id"] == other["id"]
    clock(601, store)
    store.finish_task("example-app", other["id"], _lease(store, other["id"]), "succeeded", {"artifacts": []})
    assert store.claim_task("example-app")["id"] == later["id"]


def _lease(store, jid):
    with store.tx() as db:
        return db.execute("SELECT lease FROM jobs WHERE id=?", (jid,)).fetchone()[0]


def test_after_its_time_it_should_keep_its_creation_order(store, clock):
    scheduled = store.submit(v1(pool="worker-gpu-host-cpu", profile="background", not_before=iso(60)), "agent")
    plain = store.submit(v1(pool="worker-gpu-host-cpu", profile="background"), "agent")
    clock(61, store)
    assert store.claim("worker-gpu-host")["id"] == scheduled["id"]
    assert store.claim("worker-gpu-host")["id"] == plain["id"]


# -- controls ----------------------------------------------------------------------

def test_should_cancel_a_scheduled_job(store):
    job = store.submit(task(not_before=iso(3600)), "agent")
    assert store.control(job["id"], "cancel", "owner")["state"] == "cancelled"
    assert store.get(job["id"])["waiting"] is None


def test_held_job_should_need_resume_and_still_respect_its_time(store, clock):
    job = store.submit(v1(held=True, not_before=iso(600)), "agent")
    got = store.get(job["id"])
    assert got["state"] == "held" and got["waiting"].startswith("held until resumed; then scheduled for ")
    assert store.control(job["id"], "resume", "owner")["waiting"].startswith("scheduled for ")
    assert store.claim("worker-gpu-host") is None
    store.control(job["id"], "priority", "owner", 50)
    clock(601, store)
    assert store.claim("worker-gpu-host")["id"] == job["id"]


def test_held_job_past_its_time_should_wait_only_for_resume(store, clock):
    job = store.submit(v1(held=True, not_before=iso(60)), "agent")
    clock(61, store)
    assert store.claim("worker-gpu-host") is None
    store.control(job["id"], "resume", "owner")
    assert store.claim("worker-gpu-host")["id"] == job["id"]


# -- status and migration --------------------------------------------------------------

def test_status_should_show_the_scheduled_reason(store):
    job = store.submit(task(not_before=iso(3600)), "agent")
    listed = next(j for j in store.snapshot()["jobs"] if j["id"] == job["id"])
    assert listed["waiting"].startswith("scheduled for ") and listed["spec"]["not_before"] == job["spec"]["not_before"]


def test_old_database_should_gain_the_column_and_keep_its_jobs(tmp_path):
    path = tmp_path / "q.sqlite"
    s = Store(path)
    s.add_machine("worker-gpu-host", {"cpu": 4, "gpu": 1})
    old = s.submit(v1(pool="worker-gpu-host-gpu"), "agent")
    with s.tx() as db:
        db.execute("ALTER TABLE jobs DROP COLUMN not_before")
    s = Store(path)
    s.heartbeat("worker-gpu-host", {"gpu_blockers": []})
    assert s.get(old["id"])["not_before"] is None
    assert s.claim("worker-gpu-host")["id"] == old["id"]


# -- gateway and tools ----------------------------------------------------------------

def host(tmp_path, name):
    s = Store(tmp_path / name / "q.sqlite", {"blob_dir": tmp_path / name / "blobs"})
    s.add_machine(name, {"cpu": 4, "gpu": 1})
    s.heartbeat(name, {"gpu_blockers": [], "gpu_contexts": []})
    s.add_engine("engine", f"{name}-gpu")
    s.register_engine("engine", EngineRegistration(version="1", tasks=[
        {"task": "image.generate@1", "description": f"image on {name}", "input_schema": SCHEMA, "resources": "gpu"}]))
    return s, TestClient(create_app(s), headers={"Authorization": "Bearer " + s.token("gateway", "operator")})


def test_gateway_should_carry_not_before_to_the_pools_host(tmp_path):
    gpu_host, gpu_host_client = host(tmp_path, "worker-gpu-host")
    mac_host, mac_host_client = host(tmp_path, "worker-mac")
    gw = Gateway({"host": "worker-mac", "hosts": {"worker-mac": {"token": "x"}, "worker-gpu-host": {"token": "x"}}}, tmp_path,
                 {"worker-gpu-host": gpu_host_client, "worker-mac": mac_host_client})
    client = TestClient(create_gateway_app(gw, "gw-token"), headers={"Authorization": "Bearer gw-token"})
    when = iso(3600)
    tool = next(t for t in client.get("/api/tools").json() if t["name"] == "image_generate")
    assert "not_before" in tool["inputSchema"]["properties"]
    raw = client.post("/api/jobs", json={"version": 2, "task": "image.generate@1", "name": "t", "purpose": "Exercise the gateway",
                                         "payload": {"prompt": "x"}, "pool": "worker-gpu-host-gpu", "not_before": when}).json()
    called = client.post("/api/tools/image_generate", json={"payload": {"prompt": "x"}, "pool": "worker-gpu-host-gpu", "not_before": when}).json()
    for job in (raw, called):
        assert job["id"].startswith("worker-gpu-host-gpu:")
        stored = gpu_host.get(job["id"].split(":", 1)[1])
        assert stored["spec"]["not_before"] == when and stored["not_before"] == pytest.approx(not_before_epoch(when))
    assert gpu_host.claim_task("engine") is None
    naive = client.post("/api/tools/image_generate", json={"payload": {"prompt": "x"}, "pool": "worker-gpu-host-gpu",
                                                           "not_before": "2000-01-01T14:45:00"})
    assert naive.status_code == 400
    listed = [j for j in client.get("/api/state").json()["jobs"] if j["host"] == "worker-gpu-host"]
    assert listed and all(j["waiting"].startswith("scheduled for ") for j in listed)
