import base64
import hashlib
import threading
import time

import pytest
from fastapi.testclient import TestClient

from machine_queue.models import EngineRegistration, JobSpec, TaskSpec
from machine_queue.server import create_app
from machine_queue.store import Conflict, Store

IMAGE_SCHEMA = {"type": "object", "properties": {"prompt": {"type": "string", "minLength": 1}},
                "required": ["prompt"], "additionalProperties": False}


@pytest.fixture
def store(tmp_path):
    s = Store(tmp_path / "q.sqlite", {"blob_dir": tmp_path / "blobs", "ssh_target": "operator@worker-gpu.example.internal"})
    s.add_machine("worker-gpu-host", {"cpu": 4, "gpu": 1})
    s.heartbeat("worker-gpu-host", {"gpu_blockers": [], "gpu_contexts": []})
    return s


def registration(task="image.generate@1", resources="gpu", schema=IMAGE_SCHEMA, **kw):
    return EngineRegistration(version="1.0", tasks=[{"task": task, "description": "Make an image", "input_schema": schema,
                                                     "resources": resources}], **kw)


def task(name="image.generate@1", payload=None, **kw):
    return TaskSpec(task=name, name="t", purpose="Verify engine scheduling", payload=payload or {"prompt": "a cat"}, **kw)


def v1(**kw):
    return JobSpec(**{"name": "v1", "purpose": "Verify shared scheduling", "argv": ["python", "x.py"], **kw})


def engine(store, name="example-app", pool="worker-gpu-host-gpu", **kw):
    store.add_engine(name, pool)
    store.register_engine(name, registration(**kw))
    return name


def blob(store, data=b"png-bytes"):
    w = store.blobs.writer()
    w.write(data)
    ref, size = w.commit()
    store.add_blob(ref, size, "test")
    return ref


# -- registration -------------------------------------------------------------

def test_should_list_registered_task_in_registry(store):
    engine(store)
    reg = store.registry()
    assert [t["task"] for t in reg] == ["image.generate@1"]
    assert reg[0]["engines"][0]["engine"] == "example-app" and reg[0]["engines"][0]["online"]


def test_should_accept_second_engine_with_different_schema(store):
    engine(store)
    store.add_engine("other", "worker-gpu-host-gpu")
    store.register_engine("other", registration(schema={"type": "object"}))
    assert len(store.registry()[0]["engines"]) == 2


def test_should_accept_second_engine_with_identical_schema(store):
    engine(store)
    engine(store, "other")
    assert len(store.registry()[0]["engines"]) == 2


def test_should_reject_local_resources_for_engine_without_machine(store):
    store.add_engine("cloud", None)
    with pytest.raises(ValueError):
        store.register_engine("cloud", registration())


def test_should_reject_invalid_json_schema():
    with pytest.raises(ValueError):
        registration(schema={"type": "not-a-type"})


# -- submission ---------------------------------------------------------------

def test_should_reject_payload_that_violates_registered_schema(store):
    engine(store)
    with pytest.raises(ValueError, match="payload"):
        store.submit(task(payload={"prompt": ""}), "agent")


def test_should_accept_unknown_task_type_and_leave_it_waiting(store):
    job = store.submit(task("video.generate@1", payload={"anything": 1}), "agent")
    assert job["state"] == "queued" and job["task"] == "video.generate@1"


def test_should_reject_input_blob_that_was_not_uploaded(store):
    engine(store)
    with pytest.raises(ValueError, match="not been uploaded"):
        store.submit(task(inputs={"control": "sha256:" + "0" * 64}), "agent")


def test_should_return_original_job_for_repeated_idempotency_key(store):
    engine(store)
    a = store.submit(task(idempotency_key="k"), "agent")
    assert store.submit(task(idempotency_key="k"), "agent")["id"] == a["id"]
    with pytest.raises(Conflict):
        store.submit(task(idempotency_key="k", payload={"prompt": "dog"}), "agent")


# -- claiming -----------------------------------------------------------------

def test_should_claim_in_fifo_order_ignoring_priority_hint(store):
    engine(store)
    first = store.submit(task(priority_hint=-5), "agent")
    store.submit(task(priority_hint=900), "agent")
    job = store.claim_task("example-app")
    assert job["id"] == first["id"] and job["lease"] and job["inputs"] == {}


def test_should_honor_operator_reorder(store):
    engine(store, pool="worker-gpu-host-cpu", concurrency=2, resources="background")
    store.submit(task(), "agent")
    second = store.submit(task(), "agent")
    store.control(second["id"], "priority", "owner", 5)
    assert store.claim_task("example-app")["id"] == second["id"]


def test_should_not_claim_beyond_engine_concurrency(store):
    engine(store, pool="worker-gpu-host-cpu", resources="background")
    store.submit(task(), "agent")
    store.submit(task(), "agent")
    assert store.claim_task("example-app")
    assert store.claim_task("example-app") is None


def test_should_share_gpu_slot_between_v1_jobs_and_engines(store):
    engine(store)
    store.submit(v1(), "agent")
    store.submit(task(), "agent")
    assert store.claim("worker-gpu-host")["spec"]["kind"] == "command"
    assert store.claim_task("example-app") is None


def test_should_block_v1_gpu_jobs_while_engine_holds_gpu(store):
    engine(store)
    store.submit(task(), "agent")
    assert store.claim_task("example-app")
    store.submit(v1(), "agent")
    assert store.claim("worker-gpu-host") is None


def test_should_let_engine_past_its_own_warm_gpu_context_only(store):
    engine(store, pids=[4242])
    engine(store, "other", pids=[777])
    store.heartbeat("worker-gpu-host", {"gpu_blockers": [], "gpu_contexts": [{"pid": 4242, "name": "python.exe"}]})
    other = store.submit(task(engine="other"), "agent")
    worker = store.submit(v1(), "agent")
    assert store.claim_task("other") is None
    assert store.claim("worker-gpu-host") is None
    own = store.submit(task(engine="example-app"), "agent")
    assert store.claim_task("example-app") is None  # cannot jump the coordinator-selected older job
    store.control(other["id"], "cancel", "test")
    store.control(worker["id"], "cancel", "test")
    assert store.claim_task("example-app")["id"] == own["id"]


def test_gpu_contexts_no_engine_owns_never_block(store):
    engine(store, pids=[4242])
    store.heartbeat("worker-gpu-host", {"gpu_blockers": [], "gpu_contexts": [
        {"pid": 13160, "name": "explorer.exe"}, {"pid": 9999, "name": "game.exe"}]})
    job = store.submit(task(), "agent")
    assert store.claim_task("example-app")["id"] == job["id"]


def test_should_not_claim_local_work_without_fresh_worker_probe(store):
    engine(store)
    store.submit(task(), "agent")
    with store.tx() as db:
        db.execute("UPDATE machines SET seen=?", (time.time() - 60,))
    assert store.claim_task("example-app") is None


def test_should_run_remote_work_without_machine_slots(store):
    store.add_engine("router", None)
    store.register_engine("router", registration("text.complete@1", "remote", {"type": "object"}, concurrency=2))
    store.submit(v1(), "agent")
    assert store.claim("worker-gpu-host")
    store.submit(task("text.complete@1"), "agent")
    store.submit(task("text.complete@1"), "agent")
    store.submit(task("text.complete@1"), "agent")
    assert store.claim_task("router") and store.claim_task("router")
    assert store.claim_task("router") is None


def test_should_respect_pool_and_engine_pins(store):
    engine(store)
    engine(store, "other")
    store.add_machine("mac", {"cpu": 8, "gpu": 1})
    store.submit(task(pool="mac-gpu"), "agent")
    pinned = store.submit(task(engine="other"), "agent")
    assert store.claim_task("example-app") is None
    assert store.claim_task("other")["id"] == pinned["id"]


def test_should_fail_unvalidated_payload_at_claim(store):
    bad = store.submit(task(payload={"wrong": True}), "agent")
    engine(store)
    assert store.claim_task("example-app") is None
    job = store.get(bad["id"])
    assert job["state"] == "failed" and "schema" in job["result"]["error"]


def test_should_wait_for_dependencies(store):
    engine(store, pool="worker-gpu-host-cpu", concurrency=2, resources="background")
    first = store.submit(task(), "agent")
    store.submit(task(depends_on=[first["id"]]), "agent")
    a = store.claim_task("example-app")
    assert store.claim_task("example-app") is None
    store.finish_task("example-app", a["id"], a["lease"], "succeeded", {})
    assert store.claim_task("example-app")


def test_should_not_dispatch_while_paused(store):
    engine(store)
    store.submit(task(), "agent")
    store.pause(True, "owner")
    assert store.claim_task("example-app") is None


# -- running ------------------------------------------------------------------

def test_should_deliver_cancel_through_heartbeat(store):
    engine(store)
    store.submit(task(), "agent")
    job = store.claim_task("example-app")
    store.control(job["id"], "cancel", "owner")
    assert store.engine_heartbeat("example-app") == {"jobs": {job["id"]: "cancelling"}, "release": None}
    store.finish_task("example-app", job["id"], job["lease"], "cancelled", {})
    assert store.get(job["id"])["state"] == "cancelled"


def test_should_reject_finish_with_wrong_lease_or_engine(store):
    engine(store)
    engine(store, "other")
    store.submit(task(), "agent")
    job = store.claim_task("example-app")
    with pytest.raises(Conflict):
        store.finish_task("example-app", job["id"], "stale", "succeeded", {})
    with pytest.raises(Conflict):
        store.finish_task("other", job["id"], job["lease"], "succeeded", {})


def test_should_mark_silent_engine_lost_and_keep_reservation(store):
    engine(store)
    store.submit(task(), "agent")
    job = store.claim_task("example-app")
    with store.tx() as db:
        db.execute("UPDATE engines SET seen=?", (time.time() - 100,))
    store.mark_lost()
    assert store.get(job["id"])["state"] == "lost"
    store.submit(v1(), "agent")
    assert store.claim("worker-gpu-host") is None
    store.reconcile(job["id"], "admin", "Verified ComfyUI history shows nothing running")
    assert store.claim("worker-gpu-host")


def test_should_record_progress(store):
    engine(store)
    store.submit(task(), "agent")
    job = store.claim_task("example-app")
    store.task_progress("example-app", job["id"], job["lease"], {"message": "step 3", "current": 3, "total": 25})
    assert store.get(job["id"])["progress"]["current"] == 3


def test_should_require_uploaded_artifacts(store):
    engine(store)
    store.submit(task(), "agent")
    job = store.claim_task("example-app")
    with pytest.raises(ValueError, match="not been uploaded"):
        store.finish_task("example-app", job["id"], job["lease"], "succeeded",
                          {"artifacts": [{"blob": "sha256:" + "1" * 64, "role": "image", "mime": "image/png"}]})


def test_should_return_locations_and_inline_content(store):
    engine(store)
    store.submit(task(), "agent")
    job = store.claim_task("example-app")
    ref = blob(store)
    store.finish_task("example-app", job["id"], job["lease"], "succeeded",
                      {"artifacts": [{"blob": ref, "role": "image", "mime": "image/png", "width": 8}], "recipe": {"seed": 1}})
    a = store.get(job["id"])["result"]["artifacts"][0]
    assert a["width"] == 8 and a["available"] and a["bytes"] == 9
    assert a["locations"]["http"].endswith("/api/blobs/" + ref)
    assert a["locations"]["ssh"].startswith("operator@worker-gpu.example.internal:") and a["locations"]["ssh"].endswith(ref[7:])
    assert base64.b64decode(a["inline_base64"]) == b"png-bytes"


# -- retention ----------------------------------------------------------------

def finished_job(store, retention=None, data=b"x"):
    engine_name = "example-app"
    if not store.registry():
        engine(store, pool="worker-gpu-host-cpu", resources="background", concurrency=64)
    kw = {"retention": retention} if retention else {}
    submitted = store.submit(task(**kw), "agent")
    job = store.claim_task(engine_name)
    assert job["id"] == submitted["id"]
    ref = blob(store, data)
    store.finish_task(engine_name, job["id"], job["lease"], "succeeded", {"artifacts": [{"blob": ref, "role": "out", "mime": "text/plain"}]})
    return job["id"], ref


def test_should_keep_outputs_until_retention_expires(store):
    jid, ref = finished_job(store, {"mode": "duration", "seconds": 60})
    assert store.prune(now=time.time() + 30, free_bytes=10 ** 12)["deleted"] == 0
    store.prune(now=time.time() + 120, free_bytes=10 ** 12)
    job = store.get(jid)
    assert job["pruned"] and not job["result"]["artifacts"][0]["available"] and not store.blobs.exists(ref)


def test_should_cap_retention_at_configured_maximum(store):
    jid, _ = finished_job(store, {"mode": "duration", "seconds": 10 ** 7})
    assert store.get(jid)["expires"] <= time.time() + 7 * 86400 + 5


def test_should_release_until_ack_outputs_only_after_ack(store):
    jid, ref = finished_job(store, {"mode": "until_ack", "max_seconds": 3600})
    store.prune(free_bytes=10 ** 12)
    assert store.blobs.exists(ref)
    store.ack(jid, "agent")
    store.prune(free_bytes=10 ** 12)
    assert not store.blobs.exists(ref)


def test_should_prune_oldest_outputs_first_when_over_budget(store):
    store.settings["budget_max_bytes"] = 15
    old, old_ref = finished_job(store, data=b"a" * 10)
    new, new_ref = finished_job(store, data=b"b" * 10)
    store.prune(free_bytes=10 ** 12)
    assert not store.blobs.exists(old_ref) and store.blobs.exists(new_ref)
    assert store.get(old)["pruned"] and not store.get(new)["pruned"]


def test_should_never_prune_inputs_of_active_jobs(store):
    engine(store)
    ref = blob(store, b"control image")
    store.submit(task(inputs={"control": ref}), "agent")
    store.settings["budget_max_bytes"] = 1
    store.prune(now=time.time() + 10 ** 6, free_bytes=10 ** 12)
    assert store.blobs.exists(ref)


def test_should_keep_fresh_unreferenced_uploads_for_grace_period(store):
    ref = blob(store)
    store.prune(free_bytes=10 ** 12)
    assert store.blobs.exists(ref)
    store.prune(now=time.time() + 7200, free_bytes=10 ** 12)
    assert not store.blobs.exists(ref)


def test_should_keep_a_fresh_reupload_for_grace_period_when_a_finished_job_used_it(store):
    # A second pass re-uploading an input used by a finished job must keep its grace period across prune.
    engine(store)
    ref = blob(store, b"caption image")
    store.submit(task(inputs={"image": ref}), "agent")
    job = store.claim_task("example-app")
    store.finish_task("example-app", job["id"], job["lease"], "succeeded", {})
    blob(store, b"caption image")
    store.prune(free_bytes=10 ** 12)
    assert store.blobs.exists(ref)


def test_should_keep_a_fresh_output_identical_to_an_acked_jobs_output(store):
    # Two jobs producing an identical output must keep the shared blob if re-uploaded before prune.
    jid, ref = finished_job(store, {"mode": "until_ack", "max_seconds": 3600})
    store.ack(jid, "agent")
    time.sleep(0.01)
    store.blobs.path(ref).parent.mkdir(parents=True, exist_ok=True)
    store.blobs.path(ref).write_bytes(store.blobs.read(ref))
    store.add_blob(ref, 1, "example-app")
    store.prune(free_bytes=10 ** 12)
    assert store.blob_known(ref) and store.blobs.exists(ref)


def test_should_not_ack_running_job(store):
    engine(store)
    store.submit(task(), "agent")
    job = store.claim_task("example-app")
    with pytest.raises(Conflict):
        store.ack(job["id"], "agent")


# -- HTTP ---------------------------------------------------------------------

@pytest.fixture
def http(store):
    store.add_engine("example-app", "worker-gpu-host-gpu")
    tokens = {"op": store.token("op", "operator"), "eng": store.token("example-app-engine", "engine", "example-app"),
              "view": store.token("v", "viewer"), "worker": store.token("w", "worker", "worker-gpu-host")}
    with TestClient(create_app(store)) as client:
        def call(who, method, path, **kw):
            return client.request(method, path, headers={"Authorization": "Bearer " + tokens[who], **kw.pop("headers", {})}, **kw)
        yield call


def test_should_separate_engine_and_operator_apis(http):
    assert http("eng", "GET", "/api/state").status_code == 403
    assert http("op", "POST", "/api/engine/claim").status_code == 403
    assert http("worker", "POST", "/api/engine/claim").status_code == 403
    assert http("eng", "POST", "/api/worker/claim").status_code == 403


def test_should_run_task_end_to_end_over_http(http):
    reg = registration().model_dump()
    assert http("eng", "POST", "/api/engine/register", json=reg).status_code == 200
    up = http("op", "POST", "/api/blobs", content=b"control").json()
    assert up == {"blob": "sha256:" + hashlib.sha256(b"control").hexdigest(), "bytes": 7}
    r = http("op", "POST", "/api/jobs", json={"version": 2, "kind": "task", "task": "image.generate@1", "name": "cat",
                                              "purpose": "Generate a test image", "payload": {"prompt": "cat"},
                                              "inputs": {"control": up["blob"]}, "retention": {"mode": "until_ack"}})
    assert r.status_code == 201, r.text
    jid = r.json()["id"]
    job = http("eng", "POST", "/api/engine/claim").json()
    assert job["id"] == jid and job["inputs"] == {"control": up["blob"]}
    assert http("eng", "GET", "/api/blobs/" + up["blob"]).content == b"control"
    out = http("eng", "POST", "/api/blobs", content=b"image").json()
    assert http("eng", "POST", f"/api/engine/jobs/{jid}/progress", json={"lease": job["lease"], "progress": {"message": "half"}}).status_code == 200
    done = http("eng", "POST", f"/api/engine/jobs/{jid}/finish",
                json={"lease": job["lease"], "state": "succeeded", "result": {"artifacts": [{"blob": out["blob"], "role": "image", "mime": "image/png"}]}})
    assert done.status_code == 200, done.text
    result = http("op", "GET", f"/api/jobs/{jid}").json()
    assert result["state"] == "succeeded" and result["result"]["artifacts"][0]["available"]
    assert http("op", "POST", f"/api/jobs/{jid}/ack").json()["acked"]
    assert [t["task"] for t in http("view", "GET", "/api/registry").json()] == ["image.generate@1"]


def test_should_reject_invalid_v2_payload_over_http(http):
    http("eng", "POST", "/api/engine/register", json=registration().model_dump())
    r = http("op", "POST", "/api/jobs", json={"version": 2, "task": "image.generate@1", "name": "x",
                                              "purpose": "Verify validation", "payload": {"prompt": 3}})
    assert r.status_code == 400 and "payload.prompt" in r.json()["detail"]


def test_should_reject_viewer_blob_upload(http):
    assert http("view", "POST", "/api/blobs", content=b"x").status_code == 403


def test_should_enforce_blob_size_limit(http, store):
    store.blobs.max_bytes = 4
    assert http("op", "POST", "/api/blobs", content=b"too large").status_code == 413


def test_should_return_claim_as_soon_as_work_arrives(http, store):
    http("eng", "POST", "/api/engine/register", json=registration().model_dump())
    threading.Timer(0.5, lambda: store.submit(task(), "agent")).start()
    start = time.monotonic()
    job = http("eng", "POST", "/api/engine/claim?wait=10").json()
    elapsed = time.monotonic() - start
    assert job and job["task"] == "image.generate@1"
    assert 0.4 < elapsed < 3


def test_should_time_out_empty_long_poll(http):
    http("eng", "POST", "/api/engine/register", json=registration().model_dump())
    start = time.monotonic()
    assert http("eng", "POST", "/api/engine/claim?wait=1").json() is None
    assert time.monotonic() - start >= 0.9


# -- capability matching --------------------------------------------------------

def test_should_route_job_only_to_engine_with_required_capabilities(store):
    engine(store, "worker-gpu-host-engine", pool="worker-gpu-host-cpu", capabilities={"profiles": ["official"], "adapters": ["a.safetensors"]}, resources="background")
    store.add_machine("mac", {"cpu": 8, "gpu": 1})
    store.heartbeat("mac", {"gpu_blockers": [], "gpu_contexts": []})
    engine(store, "mac-engine", pool="mac-cpu", capabilities={"profiles": ["official", "mps-v1"]}, resources="background")
    mps = store.submit(task(requires={"profiles": ["mps-v1"]}), "agent")
    adapter = store.submit(task(requires={"adapters": ["a.safetensors"]}), "agent")
    assert store.claim_task("worker-gpu-host-engine")["id"] == adapter["id"]
    assert store.claim_task("mac-engine")["id"] == mps["id"]


def test_should_let_any_engine_run_job_without_requirements(store):
    engine(store, capabilities={"profiles": ["official"]})
    store.submit(task(), "agent")
    assert store.claim_task("example-app")


def test_should_leave_unmatched_job_waiting(store):
    engine(store, capabilities={"adapters": ["a.safetensors"]})
    job = store.submit(task(requires={"adapters": ["a.safetensors", "b.safetensors"]}), "agent")
    assert store.claim_task("example-app") is None
    assert store.get(job["id"])["state"] == "queued"


def test_should_reject_malformed_requirements():
    with pytest.raises(ValueError):
        task(requires={"Bad Key": ["x"]})
    with pytest.raises(ValueError):
        task(requires={"adapters": [""]})


def test_should_publish_engine_capabilities_in_registry(store):
    engine(store, capabilities={"models": ["example-diffusion"]})
    assert store.registry()[0]["engines"][0]["capabilities"] == {"models": ["example-diffusion"]}
