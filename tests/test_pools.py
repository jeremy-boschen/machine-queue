"""Resource pools: every job reserves from a pool on its host; pools keep their own typed limits."""
import json
import sqlite3
import sys

import pytest

from machine_queue import cli
from machine_queue.models import EngineRegistration, JobSpec, TaskSpec
from machine_queue.store import Store


@pytest.fixture
def store(tmp_path):
    s = Store(tmp_path / "q.sqlite")
    s.add_machine("worker-gpu-host", {"cpu": 4, "gpu": 1})
    s.heartbeat("worker-gpu-host", {"gpu_blockers": [], "gpu_contexts": []})
    return s


def spec(**kw):
    return JobSpec(**{"name": "t", "purpose": "Verify pool scheduling", "argv": ["python", "x.py"], **kw})


def task(name="text.complete@1", **kw):
    return TaskSpec(task=name, name="t", purpose="Verify pool scheduling", payload={}, **kw)


def remote_engine(store, name="replicate-engine", pool="replicate", concurrency=8):
    store.add_engine(name, pool)
    store.register_engine(name, EngineRegistration(version="1", concurrency=concurrency, tasks=[
        {"task": "text.complete@1", "description": "Call a cloud API", "input_schema": {"type": "object"}, "resources": "remote"}]))


def test_should_create_standard_pools_for_machine(store):
    pools = {p["id"]: p for p in store.snapshot()["pools"]}
    assert pools["worker-gpu-host-gpu"]["limits"] == {"gpu": 1} and pools["worker-gpu-host-cpu"]["limits"] == {"cpu": 4}
    assert pools["worker-gpu-host-gpu"]["machine"] == "worker-gpu-host"


def test_should_run_gpu_and_cpu_pools_independently(store):
    store.submit(spec(profile="video"), "agent")
    store.submit(spec(profile="audio"), "agent")
    for _ in range(4):
        store.submit(spec(profile="background"), "agent")
    claimed = [store.claim("worker-gpu-host") for _ in range(6)]
    assert [j["spec"]["profile"] for j in claimed if j] == ["video", "background", "background", "background", "background"]
    used = {p["id"]: p["used"] for p in store.snapshot()["pools"]}
    assert used == {"worker-gpu-host-gpu": {"gpu": 1}, "worker-gpu-host-cpu": {"cpu": 4}}


def test_should_default_to_only_pool_with_needed_slots(store):
    assert store.submit(spec(profile="gpu"), "agent")["pool"] == "worker-gpu-host-gpu"
    assert store.submit(spec(profile="compile"), "agent")["pool"] == "worker-gpu-host-cpu"
    store.add_machine("mac", {"cpu": 8, "gpu": 1})
    with pytest.raises(ValueError, match="name a pool"):
        store.submit(spec(profile="gpu"), "agent")
    assert store.submit(spec(profile="gpu", pool="mac-gpu"), "agent")["machine"] == "mac"


def test_should_reject_profile_its_pool_cannot_satisfy(store):
    with pytest.raises(ValueError, match="cannot satisfy"):
        store.submit(spec(profile="gpu", pool="worker-gpu-host-cpu"), "agent")
    with pytest.raises(ValueError, match="unknown pool"):
        store.submit(spec(pool="nowhere"), "agent")


def test_should_hold_dispatch_for_paused_pool_only(store):
    store.submit(spec(profile="gpu"), "agent")
    store.submit(spec(profile="background"), "agent")
    store.pause(True, "op", pool="worker-gpu-host-gpu")
    assert store.claim("worker-gpu-host")["spec"]["profile"] == "background"
    assert store.claim("worker-gpu-host") is None
    store.pause(False, "op", pool="worker-gpu-host-gpu")
    assert store.claim("worker-gpu-host")["spec"]["profile"] == "gpu"


def test_should_block_maintenance_while_any_pool_on_machine_is_busy(store):
    store.submit(spec(profile="gpu"), "agent")
    assert store.claim("worker-gpu-host")
    store.submit(spec(profile="maintenance"), "agent")
    assert store.claim("worker-gpu-host") is None


def test_should_cap_pool_without_machine_at_concurrent_limit(store):
    store.add_pool("replicate", {"concurrent": 2})
    remote_engine(store)
    for _ in range(3):
        store.submit(task(), "agent")
    first, second = store.claim_task("replicate-engine"), store.claim_task("replicate-engine")
    assert first["pool"] == second["pool"] == "replicate"
    assert store.claim_task("replicate-engine") is None
    assert {p["id"]: p["used"] for p in store.snapshot()["pools"]}["replicate"] == {"concurrent": 2}


def test_should_route_task_pinned_to_pool_only_to_that_pools_engine(store):
    store.add_pool("replicate", {"concurrent": 2})
    store.add_pool("fal", {"concurrent": 2})
    remote_engine(store)
    remote_engine(store, "fal-engine", "fal")
    pinned = store.submit(task(pool="fal"), "agent")
    assert store.claim_task("replicate-engine") is None
    assert store.claim_task("fal-engine")["id"] == pinned["id"]


def test_should_validate_pool_limits(store):
    with pytest.raises(ValueError, match="belong to a machine"):
        store.add_pool("loose-gpu", {"gpu": 1})
    with pytest.raises(ValueError, match="limits"):
        store.add_pool("cloud", {"dollars": 10})
    with pytest.raises(ValueError, match="limits"):
        store.add_pool("cloud", {"concurrent": 0})


def test_should_reject_local_task_on_pool_without_its_slots(store):
    store.add_engine("example-app", "worker-gpu-host-cpu")
    with pytest.raises(ValueError, match="cannot satisfy gpu"):
        store.register_engine("example-app", EngineRegistration(version="1", tasks=[
            {"task": "image.generate@1", "description": "Make an image", "input_schema": {"type": "object"}, "resources": "gpu"}]))


def test_should_migrate_machine_capacities_to_pools_keeping_reservations(tmp_path):
    path = tmp_path / "old.sqlite"
    db = sqlite3.connect(path)
    db.executescript('''
        CREATE TABLE machines(id TEXT PRIMARY KEY, capacities TEXT, paused INTEGER DEFAULT 0, seen REAL DEFAULT 0, report TEXT DEFAULT '{}');
        CREATE TABLE jobs(id TEXT PRIMARY KEY, spec TEXT NOT NULL, state TEXT NOT NULL, machine TEXT NOT NULL, priority INTEGER NOT NULL,
            created REAL, updated REAL, owner TEXT, idem TEXT UNIQUE, lease TEXT, result TEXT, log TEXT DEFAULT '',
            task TEXT, engine TEXT, resources TEXT);
        CREATE TABLE engines(id TEXT PRIMARY KEY, machine TEXT, registration TEXT, seen REAL DEFAULT 0, registered REAL);
    ''')
    db.execute("INSERT INTO machines(id,capacities) VALUES('worker-gpu-host', ?)", (json.dumps({"cpu": 4, "gpu": 1}),))
    db.execute("INSERT INTO engines(id,machine) VALUES('example-app','worker-gpu-host')")
    old_v1 = json.dumps({"version": 1, "name": "x", "purpose": "an older install", "machine": "worker-gpu-host", "profile": "background",
                         "kind": "command", "argv": ["x"], "depends_on": []})
    db.execute("INSERT INTO jobs(id,spec,state,machine,priority,task,engine,resources) VALUES('a','{}','uncertain','worker-gpu-host',0,'image.generate@1','example-app','gpu')")
    db.execute("INSERT INTO jobs(id,spec,state,machine,priority) VALUES('b',?,'lost','worker-gpu-host',0)", (old_v1,))
    db.commit()
    db.close()
    s = Store(path)
    pools = {p["id"]: p for p in s.snapshot()["pools"]}
    assert pools["worker-gpu-host-gpu"]["used"] == {"gpu": 1} and pools["worker-gpu-host-cpu"]["used"] == {"cpu": 1}
    assert s.snapshot()["engines"][0]["pool"] == "worker-gpu-host-gpu"
    Store(path)  # migrating again changes nothing
    assert len(Store(path).snapshot()["pools"]) == 2


def test_init_should_create_host_pools_and_config(tmp_path, monkeypatch):
    monkeypatch.setattr(cli, "DATA", tmp_path)
    monkeypatch.setattr(sys, "argv", ["machine-queue", "init", "--host", "worker-mac", "--cpu", "8", "--no-nvidia-probe"])
    cli.main()
    assert json.loads((tmp_path / "config.json").read_text())["host"] == "worker-mac"
    assert json.loads((tmp_path / "worker.json").read_text())["nvidia_probe"] is False
    pools = {p["id"]: p["limits"] for p in Store(tmp_path / "queue.sqlite3").snapshot()["pools"]}
    assert pools == {"worker-mac-gpu": {"gpu": 1}, "worker-mac-cpu": {"cpu": 8}}


def test_should_remove_idle_machine_with_its_pools_and_credential(store):
    store.add_machine("mac", {"cpu": 8, "gpu": 1})
    worker = store.token("mac-worker", "worker", "mac")
    store.add_engine("example-app-mac", "mac-gpu")
    job = store.submit(spec(pool="mac-gpu"), "agent")
    with pytest.raises(Exception, match="unfinished jobs"):
        store.remove_machine("mac")
    store.control(job["id"], "cancel", "op")
    with pytest.raises(Exception, match="engines still use"):
        store.remove_machine("mac")
    store.remove_engine("example-app-mac")
    assert sorted(store.remove_machine("mac")) == ["mac-cpu", "mac-gpu"]
    assert store.authenticate(worker) is None
    assert {p["id"] for p in store.snapshot()["pools"]} == {"worker-gpu-host-gpu", "worker-gpu-host-cpu"}


def test_public_url_should_follow_configured_host(tmp_path, monkeypatch):
    from machine_queue import config
    monkeypatch.setattr(config, "DATA", tmp_path)
    assert config.public_url() == "https://machine-queue.worker-gpu-host.internal"
    (tmp_path / "config.json").write_text(json.dumps({"host": "worker-mac"}))
    assert config.public_url() == "https://machine-queue.worker-mac.internal"


def paid_engine(store, name="replicate-engine", pool="replicate"):
    store.add_engine(name, pool)
    store.register_engine(name, EngineRegistration(version="1", concurrency=8, tasks=[
        {"task": "video.generate@1", "description": "Cloud video", "input_schema": {"type": "object"}, "resources": "remote"}]))


def paid(cap, estimate=None, **kw):
    return TaskSpec(task="video.generate@1", name="t", purpose="Verify paid pool budgets", payload={}, pool="replicate",
                    cost_estimate_cents=cap if estimate is None else estimate, cost_cap_cents=cap, **kw)


def test_paid_pool_takes_jobs_without_a_cap_but_a_given_cap_must_fit(store):
    store.add_pool("replicate", {"concurrent": 4, "budget": 1000})
    store.submit(TaskSpec(task="video.generate@1", name="t", purpose="Verify paid pool budgets", payload={}, pool="replicate"), "agent")
    with pytest.raises(ValueError, match="exceeds"):
        store.submit(paid(1500), "agent")


def test_should_admit_paid_jobs_only_within_monthly_budget(store):
    store.add_pool("replicate", {"concurrent": 4, "budget": 1000})
    paid_engine(store)
    first = store.submit(paid(600), "agent")
    store.submit(paid(600), "agent")
    job = store.claim_task("replicate-engine")
    assert job["id"] == first["id"] and store.claim_task("replicate-engine") is None  # 600 held + 600 > 1000
    store.finish_task("replicate-engine", job["id"], job["lease"], "succeeded", {"cost_cents": 250})
    assert store.claim_task("replicate-engine")  # 250 spent + 600 held fits
    assert {p["id"]: p["used"] for p in store.pools()}["replicate"]["budget"] == 850


def test_should_charge_cap_when_paid_job_reports_no_cost(store):
    store.add_pool("replicate", {"concurrent": 4, "budget": 1000})
    paid_engine(store)
    store.submit(paid(700), "agent")
    job = store.claim_task("replicate-engine")
    store.finish_task("replicate-engine", job["id"], job["lease"], "failed", {"error": "provider error"})
    store.submit(paid(400), "agent")
    assert store.claim_task("replicate-engine") is None  # 700 counted as spent


def test_paid_pool_should_never_run_unpinned_jobs(store):
    store.add_pool("replicate", {"concurrent": 4, "budget": 1000})
    paid_engine(store)
    store.submit(TaskSpec(task="video.generate@1", name="t", purpose="Verify paid pool budgets", payload={}), "agent")
    assert store.claim_task("replicate-engine") is None
