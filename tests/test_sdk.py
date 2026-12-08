import json
import socket
import sys
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

import psutil
import pytest
import uvicorn

ROOT = Path(__file__).resolve().parent.parent
sys.path[:0] = [str(ROOT / "sdk"), str(ROOT / "examples")]

import fake_engine  # noqa: E402
from mq_engine import Cancelled, Engine, Job, TaskFailed, Uncertain  # noqa: E402
from mq_engine import conformance  # noqa: E402
from mq_engine.client import CoordinatorError  # noqa: E402
from mq_engine_comfy import ComfyClient, run_graph, to_temp_outputs  # noqa: E402
from mq_engine_process import run_process  # noqa: E402

from machine_queue.server import create_app  # noqa: E402
from machine_queue.store import Store  # noqa: E402


def free_port():
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


@pytest.fixture
def coordinator(tmp_path):
    store = Store(tmp_path / "q.sqlite", {"blob_dir": tmp_path / "blobs", "inline_max_bytes": 1024})
    store.add_machine("worker-gpu-host", {"cpu": 4, "gpu": 1})
    store.add_engine("echo", "worker-gpu-host-cpu")
    port = free_port()
    server = uvicorn.Server(uvicorn.Config(create_app(store), host="127.0.0.1", port=port, log_level="warning"))
    thread = threading.Thread(target=server.run, daemon=True)
    thread.start()
    while not server.started:
        time.sleep(0.05)
    beat = threading.Event()

    def worker_probe():  # stands in for WORKER-GPU's worker heartbeat
        while not beat.is_set():
            store.heartbeat("worker-gpu-host", {"gpu_blockers": [], "gpu_contexts": []})
            beat.wait(1)
    store.heartbeat("worker-gpu-host", {"gpu_blockers": [], "gpu_contexts": []})
    threading.Thread(target=worker_probe, daemon=True).start()
    url = f"http://127.0.0.1:{port}"
    yield {"store": store, "url": url, "operator": store.token("op", "operator"),
           "engine_cfg": {"server": url, "token": store.token("echo-engine", "engine", "echo"), "engine": "echo"},
           "tmp": tmp_path}
    beat.set()
    server.should_exit = True
    thread.join(timeout=10)


def start_engine(c, **kw):
    engine = Engine(fake_engine.task_types(), version="1.0", config=c["engine_cfg"], state_dir=c["tmp"] / "engine",
                    claim_wait=1, heartbeat_seconds=0.2, **kw)
    thread = threading.Thread(target=engine.run, daemon=True)
    thread.start()
    deadline = time.monotonic() + 10
    while not c["store"].registry() and time.monotonic() < deadline:
        time.sleep(0.05)
    return engine, thread


def stop_engine(engine, thread):
    engine.shutdown()
    thread.join(timeout=15)
    assert not thread.is_alive()


def submit(c, payload, **extra):
    from machine_queue.models import TaskSpec
    return c["store"].submit(TaskSpec(task="test.echo@1", name="t", purpose="SDK behaviour test", payload=payload, **extra), "op")


def wait_state(c, jid, states, timeout=20):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        job = c["store"].get(jid)
        if job["state"] in states:
            return job
        time.sleep(0.1)
    raise AssertionError(f"{jid} stuck in {job['state']}")


def test_should_pass_conformance_suite(coordinator):
    engine, thread = start_engine(coordinator)
    try:
        results = conformance.run(coordinator["url"], coordinator["operator"], "test.echo@1", {"text": "hello"},
                                  {"text": "slow", "delay_seconds": 30}, timeout=30)
        assert all(ok for _, ok, _ in results), results
    finally:
        stop_engine(engine, thread)


def test_should_deliver_large_artifact_by_link_and_small_inline(coordinator):
    engine, thread = start_engine(coordinator)
    try:
        job = submit(coordinator, {"text": "hi", "large_bytes": 3 * 1024 * 1024})
        done = wait_state(coordinator, job["id"], {"succeeded", "failed"})
        text, data = done["result"]["artifacts"]
        assert text["inline_base64"] and "inline_base64" not in data
        assert data["bytes"] == 3 * 1024 * 1024 and data["locations"]["http"]
        assert done["result"]["recipe"]["payload"]["large_bytes"] == 3 * 1024 * 1024
    finally:
        stop_engine(engine, thread)


def test_should_report_handler_failure(coordinator):
    engine, thread = start_engine(coordinator)
    try:
        job = submit(coordinator, {"text": "x", "fail": True})
        done = wait_state(coordinator, job["id"], {"succeeded", "failed"})
        assert done["state"] == "failed" and "requested" in done["result"]["error"]
    finally:
        stop_engine(engine, thread)


def test_should_fail_job_that_exceeds_timeout(coordinator):
    engine, thread = start_engine(coordinator)
    try:
        job = submit(coordinator, {"text": "x", "delay_seconds": 30}, timeout_seconds=1)
        done = wait_state(coordinator, job["id"], {"succeeded", "failed", "cancelled"})
        assert done["state"] == "failed" and done["result"]["error"] == "timeout"
    finally:
        stop_engine(engine, thread)


def test_should_report_interrupted_job_as_uncertain_after_restart(coordinator):
    store = coordinator["store"]
    store.register_engine("echo", __import__("machine_queue.models", fromlist=["EngineRegistration"]).EngineRegistration(
        version="1.0", tasks=[t.registration() for t in fake_engine.task_types()], concurrency=2))
    job = submit(coordinator, {"text": "x"})
    record = store.claim_task("echo")
    journal = coordinator["tmp"] / "engine" / "journal"
    journal.mkdir(parents=True)
    (journal / f"{record['id']}.json").write_text(json.dumps({"job": record}))
    engine, thread = start_engine(coordinator)
    try:
        done = wait_state(coordinator, job["id"], {"uncertain", "succeeded", "failed"})
        assert done["state"] == "uncertain" and "restarted" in done["result"]["error"]
        assert not list(journal.glob("*.json"))
    finally:
        stop_engine(engine, thread)


def test_should_resend_journalled_completion_after_restart(coordinator):
    store = coordinator["store"]
    store.register_engine("echo", __import__("machine_queue.models", fromlist=["EngineRegistration"]).EngineRegistration(
        version="1.0", tasks=[t.registration() for t in fake_engine.task_types()]))
    job = submit(coordinator, {"text": "x"})
    record = store.claim_task("echo")
    journal = coordinator["tmp"] / "engine" / "journal"
    journal.mkdir(parents=True)
    completion = {"state": "succeeded", "result": {"artifacts": [], "recipe": {"task": "test.echo@1"}}, "log": "done"}
    (journal / f"{record['id']}.json").write_text(json.dumps({"job": record, "completion": completion}))
    engine, thread = start_engine(coordinator)
    try:
        assert wait_state(coordinator, job["id"], {"succeeded"})["log"] == "done"
    finally:
        stop_engine(engine, thread)


def test_should_stop_handler_when_job_is_reconciled_away(coordinator):
    engine, thread = start_engine(coordinator)
    try:
        job = submit(coordinator, {"text": "x", "delay_seconds": 60})
        wait_state(coordinator, job["id"], {"running"})
        with coordinator["store"].tx() as db:
            db.execute("UPDATE jobs SET state='uncertain' WHERE id=?", (job["id"],))
        coordinator["store"].reconcile(job["id"], "admin", "Verified by test that nothing is running")
        deadline = time.monotonic() + 10
        while engine.active and time.monotonic() < deadline:
            time.sleep(0.1)
        assert not engine.active
        assert coordinator["store"].get(job["id"])["state"] == "failed"
    finally:
        stop_engine(engine, thread)


def test_should_release_backend_once_when_idle_after_start_and_after_work(coordinator):
    calls = []
    engine, thread = start_engine(coordinator, idle_seconds=0.5, on_idle=lambda: calls.append(time.monotonic()))
    try:
        time.sleep(1.5)
        assert len(calls) == 1  # whatever the backend held at start
        job = submit(coordinator, {"text": "x"})
        wait_state(coordinator, job["id"], {"succeeded"})
        time.sleep(1.5)
        assert len(calls) == 2
    finally:
        stop_engine(engine, thread)


# -- process helper -------------------------------------------------------------

class FakeJob:
    def __init__(self):
        self.lines, self._cancelled, self.abort_reason = [], False, None

    @property
    def cancelled(self):
        return self._cancelled

    def log(self, line):
        self.lines.append(line)


def test_should_stream_process_output_and_return_exit_code():
    job = FakeJob()
    code = run_process(job, [sys.executable, "-c", "print('one'); print('two'); raise SystemExit(3)"])
    assert code == 3 and job.lines == ["one", "two"]


def test_should_kill_whole_process_tree_on_cancel(tmp_path):
    marker = tmp_path / "child.pid"
    script = ("import subprocess,sys,time;"
              f"p=subprocess.Popen([sys.executable,'-c','import time; time.sleep(120)']);open(r'{marker}','w').write(str(p.pid));"
              "print('started',flush=True);time.sleep(120)")
    job = FakeJob()
    def cancel_once_child_runs():  # a fixed delay lost the race on a busy Windows machine
        deadline = time.monotonic() + 60
        while not (marker.exists() and marker.read_text()) and time.monotonic() < deadline:
            time.sleep(0.1)
        job._cancelled = True
    threading.Thread(target=cancel_once_child_runs, daemon=True).start()
    with pytest.raises(Cancelled):
        run_process(job, [sys.executable, "-c", script])
    child = int(marker.read_text())
    time.sleep(0.5)
    assert not psutil.pid_exists(child) or psutil.Process(child).status() == psutil.STATUS_ZOMBIE


# -- ComfyUI helper ---------------------------------------------------------------

class FakeComfy:
    def __init__(self, outcome="success"):
        self.outcome, self.prompts, self.interrupted, self.deleted = outcome, {}, [], []
        fake = self

        class Handler(BaseHTTPRequestHandler):
            def log_message(self, *a):
                pass

            def send(self, body, ctype="application/json"):
                data = body if isinstance(body, bytes) else json.dumps(body).encode()
                self.send_response(200)
                self.send_header("Content-Type", ctype)
                self.send_header("Content-Length", str(len(data)))
                self.end_headers()
                self.wfile.write(data)

            def body(self):
                return json.loads(self.rfile.read(int(self.headers.get("Content-Length", 0))) or b"{}")

            def do_GET(self):
                if self.path == "/queue":
                    running = [[0, pid] for pid, p in fake.prompts.items() if p["state"] == "running"]
                    return self.send({"queue_running": running, "queue_pending": []})
                if self.path.startswith("/history/"):
                    pid = self.path.rsplit("/", 1)[1]
                    p = fake.prompts.get(pid)
                    if not p or p["state"] == "running":
                        return self.send({})
                    if p["state"] == "gone":
                        return self.send({})
                    if p["state"] == "error":
                        return self.send({pid: {"status": {"status_str": "error", "messages": [["execution_error", {"node_type": "KSampler", "exception_message": "out of memory"}]]}, "outputs": {}}})
                    return self.send({pid: {"status": {"status_str": "success", "messages": [["execution_start", {"timestamp": 1000}], ["execution_success", {"timestamp": 8400}]]},
                                            "outputs": {"9": {"images": [{"filename": "a.png", "subfolder": "", "type": "temp"}]}}}})
                if self.path.startswith("/view?"):
                    return self.send(b"PNGDATA", "image/png")
                self.send_error(404)

            def do_POST(self):
                body = self.body() if self.path != "/upload/image" else self.rfile.read(int(self.headers["Content-Length"]))
                if self.path == "/prompt":
                    pid = body["prompt_id"]
                    fake.prompts[pid] = {"state": "running", "graph": body["prompt"]}
                    threading.Timer(0.5, fake.finish, [pid]).start()
                    return self.send({"prompt_id": pid, "number": 1})
                if self.path == "/interrupt":
                    fake.interrupted.append(body.get("prompt_id"))
                    fake.prompts[body["prompt_id"]]["state"] = "interrupted"
                    return self.send({})
                if self.path == "/queue":
                    fake.deleted += body.get("delete", [])
                    return self.send({})
                if self.path == "/upload/image":
                    return self.send({"name": "mq-x.png", "subfolder": "", "type": "input"})
                if self.path == "/free":
                    return self.send({})
                self.send_error(404)

        self.server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        threading.Thread(target=self.server.serve_forever, daemon=True).start()
        self.url = f"http://127.0.0.1:{self.server.server_address[1]}"

    def finish(self, pid):
        p = self.prompts[pid]
        if p["state"] == "running":
            p["state"] = {"success": "done", "error": "error", "vanish": "gone", "hang": "running"}[self.outcome]


class ComfyJob(FakeJob):
    def __init__(self):
        super().__init__()
        self.id = "4f1e8a52-1111-4222-8333-944455556666"
        self.reports = []

    def progress(self, message, **kw):
        self.reports.append(message)

    def cancel(self):
        self._cancelled = True


GRAPH = {"9": {"class_type": "SaveImage", "inputs": {"images": ["8", 0], "filename_prefix": "example-app"}}}


def test_should_run_graph_with_job_uuid_and_temp_outputs():
    comfy = FakeComfy()
    job = ComfyJob()
    out = run_graph(job, ComfyClient(comfy.url), GRAPH, poll=0.1)
    assert out["outputs"][0]["data"] == b"PNGDATA" and out["gen_seconds"] == 7.4
    assert comfy.prompts[job.id]["graph"]["9"] == {"class_type": "PreviewImage", "inputs": {"images": ["8", 0]}}


def test_should_raise_task_failed_on_comfy_error():
    job = ComfyJob()
    with pytest.raises(TaskFailed, match="out of memory"):
        run_graph(job, ComfyClient(FakeComfy("error").url), GRAPH, poll=0.1)


def test_should_interrupt_only_this_prompt_on_cancel():
    comfy = FakeComfy("hang")
    job = ComfyJob()
    threading.Timer(0.3, job.cancel).start()
    with pytest.raises(Cancelled):
        run_graph(job, ComfyClient(comfy.url), GRAPH, poll=0.1)
    assert comfy.interrupted == [job.id] and comfy.deleted == [job.id]


def test_should_report_uncertain_when_prompt_vanishes():
    with pytest.raises(Uncertain):
        run_graph(ComfyJob(), ComfyClient(FakeComfy("vanish").url), GRAPH, poll=0.1)


def test_should_leave_original_graph_untouched():
    converted = to_temp_outputs(GRAPH)
    assert GRAPH["9"]["class_type"] == "SaveImage" and converted["9"]["class_type"] == "PreviewImage"


# -- journal robustness (regression: Windows sharing violation killed a job thread) ----------------

def make_engine(tmp_path):
    return Engine(fake_engine.task_types(), version="1.0",
                  config={"server": "http://127.0.0.1:9", "token": "t", "engine": "echo"}, state_dir=tmp_path / "engine")


def test_should_retry_journal_replace_on_sharing_violation(tmp_path, monkeypatch):
    engine = make_engine(tmp_path)
    real, calls = Path.replace, []

    def flaky(self, target):
        calls.append(target)
        if len(calls) < 3:
            raise PermissionError(5, "Access is denied")
        return real(self, target)
    monkeypatch.setattr(Path, "replace", flaky)
    engine._save("job-1", {"job": {"id": "job-1"}})
    assert len(calls) == 3 and json.loads((engine.journal / "job-1.json").read_text())["job"]["id"] == "job-1"


def test_should_not_open_journals_of_running_jobs_when_flushing(tmp_path):
    engine = make_engine(tmp_path)
    (engine.journal / "running-job.json").write_text("{ being rewritten")
    engine.active["running-job"] = object()
    engine._flush_pending()  # would raise JSONDecodeError if it read the running job's journal


def missing_blob_engine(tmp_path, monkeypatch, upload=None):
    engine = make_engine(tmp_path)
    finishes = []

    def finish(jid, lease, state, result, log=""):
        finishes.append((state, result))
        if len(finishes) == 1:
            raise CoordinatorError(400, "artifact blob has not been uploaded: sha256:" + "a" * 64)
    monkeypatch.setattr(engine.client, "finish", finish)
    monkeypatch.setattr(engine.client, "upload", upload or (lambda source: "sha256:" + "a" * 64))
    return engine, finishes


def test_should_upload_a_lost_output_again_instead_of_retrying_forever(tmp_path, monkeypatch):
    uploads = []
    engine, finishes = missing_blob_engine(tmp_path, monkeypatch, lambda source: uploads.append(source) or "sha256:" + "a" * 64)
    job = Job(engine, {"id": "job-1", "task": "t.x@1", "spec": {}, "lease": "l"}, tmp_path / "work")
    entry = job.artifact(b"answer", "text", "text/plain")
    completion = {"state": "succeeded", "result": {"artifacts": [entry]}, "log": "", "artifact_sources": job.artifact_sources}
    assert engine._deliver(job.record, completion)
    assert [state for state, _ in finishes] == ["succeeded", "succeeded"]
    assert Path(uploads[-1]).read_bytes() == b"answer"


def test_should_end_a_job_whose_lost_output_cannot_be_restored(tmp_path, monkeypatch):
    engine, finishes = missing_blob_engine(tmp_path, monkeypatch)
    record = {"id": "job-1", "lease": "l"}
    artifact = {"blob": "sha256:" + "a" * 64, "role": "text", "mime": "text/plain"}
    assert engine._deliver(record, {"state": "succeeded", "result": {"artifacts": [artifact]}, "log": ""})
    assert finishes[-1][0] == "failed" and finishes[-1][1]["artifacts"] == [] and "lost" in finishes[-1][1]["error"]


def test_should_retry_later_when_restoring_a_lost_output_cannot_reach_the_queue(tmp_path, monkeypatch):
    def offline(source):
        raise OSError("queue unreachable")
    engine, finishes = missing_blob_engine(tmp_path, monkeypatch, offline)
    source = tmp_path / "out.bin"
    source.write_bytes(b"x")
    ref = "sha256:" + "a" * 64
    completion = {"state": "succeeded", "result": {"artifacts": [{"blob": ref, "role": "image", "mime": "image/png"}]},
                  "log": "", "artifact_sources": {ref: str(source)}}
    assert not engine._deliver({"id": "job-1", "lease": "l"}, completion)
    assert len(finishes) == 1


def test_should_reregister_when_computed_capabilities_change(coordinator):
    adapters = ["a.safetensors"]
    engine, thread = start_engine(coordinator, capabilities=lambda: {"adapters": list(adapters)}, refresh_seconds=0.3)
    try:
        caps = lambda: coordinator["store"].registry()[0]["engines"][0]["capabilities"]
        assert caps() == {"adapters": ["a.safetensors"]}
        adapters.append("b.safetensors")
        deadline = time.monotonic() + 10
        while caps() != {"adapters": ["a.safetensors", "b.safetensors"]} and time.monotonic() < deadline:
            time.sleep(0.1)
        assert caps() == {"adapters": ["a.safetensors", "b.safetensors"]}
    finally:
        stop_engine(engine, thread)


def test_should_keep_a_mac_awake_only_while_jobs_run(tmp_path, monkeypatch):
    import mq_engine.engine as engine_module
    started = []

    class Caffeinate:
        def __init__(self, argv):
            started.append(argv)
            self.stopped = False

        def terminate(self):
            self.stopped = True
    monkeypatch.setattr(engine_module.sys, "platform", "darwin")
    monkeypatch.setattr(engine_module.subprocess, "Popen", Caffeinate)
    engine = make_engine(tmp_path)
    engine.active["job"] = object()
    engine._keep_awake()
    engine._keep_awake()
    held = engine._caffeinate
    assert len(started) == 1 and started[0][:3] == ["caffeinate", "-i", "-w"]
    engine.active.clear()
    engine._keep_awake()
    assert held.stopped and engine._caffeinate is None


def test_task_type_should_register_an_offer_and_jobs_should_read_ext(tmp_path):
    from mq_engine.engine import Job, TaskFailed, TaskType
    offer = {"implementation": "example-app", "ext": {"example-app": 1}, "facts": {"device": "cuda"}}
    reg = TaskType("image.generate@1", "x", None, lambda job: None, offer=lambda: offer).registration()
    assert reg == {"task": "image.generate@1", "description": "x", "resources": "gpu", "offer": offer}
    from machine_queue.models import EngineRegistration
    EngineRegistration(version="1", tasks=[reg])  # the queue accepts it
    record = {"id": "j", "task": "image.generate@1", "lease": "l",
              "spec": {"payload": {"prompt": "x"}, "ext": {"example-app": {"v": 1, "params": {"sampler": "euler"}}}}}
    job = Job(None, record, tmp_path / "w")
    assert job.ext_params("example-app") == {"sampler": "euler"} and job.ext_params("other") == {}
    job.ext["example-app"]["v"] = 2
    with pytest.raises(TaskFailed):
        job.ext_params("example-app")


def test_checksum_engine_should_answer_a_files_checksums(coordinator):
    import hashlib
    import zlib
    sys.path.insert(0, str(ROOT / "engines"))
    import checksum_engine
    from machine_queue.models import TaskSpec
    data = b"the same bytes on every machine\n" * 1000
    w = coordinator["store"].blobs.writer()
    w.write(data)
    ref, size = w.commit()
    coordinator["store"].add_blob(ref, size, "op")
    engine = Engine(checksum_engine.task_types(), version="1.0", config=coordinator["engine_cfg"],
                    state_dir=coordinator["tmp"] / "engine", claim_wait=1, heartbeat_seconds=0.2)
    thread = threading.Thread(target=engine.run, daemon=True)
    thread.start()
    try:
        job = coordinator["store"].submit(TaskSpec(task="file.checksum@1", name="t", purpose="SDK behaviour test",
                                                   payload={"algorithms": ["sha256", "crc32"]}, inputs={"file": ref}), "op")
        done = wait_state(coordinator, job["id"], {"succeeded", "failed"})
        assert done["state"] == "succeeded", done
        answer = {"size": len(data), "sha256": hashlib.sha256(data).hexdigest(), "crc32": f"{zlib.crc32(data):08x}"}
        import base64
        artifact, = done["result"]["artifacts"]
        assert artifact["role"] == "checksum" and json.loads(base64.b64decode(artifact["inline_base64"])) == answer
        checksum = next(t for t in coordinator["store"].registry() if t["task"] == "file.checksum@1")
        offer = checksum["engines"][0]["offer"]
        assert offer["output_class"] == "mq-checksum/cpu"
    finally:
        stop_engine(engine, thread)


def test_archive_tasks_should_store_and_restore_through_the_queue(coordinator, monkeypatch):
    import base64
    import io
    import tarfile
    sys.path.insert(0, str(ROOT / "engines"))
    import checksum_engine
    from machine_queue.models import TaskSpec
    monkeypatch.setenv("MQ_ARCHIVE_ROOT", str(coordinator["tmp"] / "archive"))
    body = b"frames" * 5000
    manifest = json.dumps({"files": {"clip.mp4": {"sha256": __import__("hashlib").sha256(body).hexdigest(), "bytes": len(body)}}}).encode()
    buf = io.BytesIO()
    with tarfile.open(fileobj=buf, mode="w") as tar:
        for name, data in (("MANIFEST.json", manifest), ("clip.mp4", body)):
            info = tarfile.TarInfo(name); info.size = len(data); tar.addfile(info, io.BytesIO(data))
    w = coordinator["store"].blobs.writer()
    w.write(buf.getvalue())
    ref, size = w.commit()
    coordinator["store"].add_blob(ref, size, "op")
    engine = Engine(checksum_engine.task_types(), version="1.0", config=coordinator["engine_cfg"],
                    state_dir=coordinator["tmp"] / "engine", claim_wait=1, heartbeat_seconds=0.2)
    thread = threading.Thread(target=engine.run, daemon=True)
    thread.start()
    try:
        job = coordinator["store"].submit(TaskSpec(task="file.archive@1", name="t", purpose="SDK behaviour test",
                                                   payload={"path": "proj/out"}, inputs={"bundle": ref}), "op")
        done = wait_state(coordinator, job["id"], {"succeeded", "failed"})
        assert done["state"] == "succeeded", done
        receipt = json.loads(base64.b64decode(done["result"]["artifacts"][0]["inline_base64"]))
        assert receipt["verified"] and receipt["files"] == 1
        assert (coordinator["tmp"] / "archive/proj/out/clip.mp4").read_bytes() == body
        job = coordinator["store"].submit(TaskSpec(task="file.restore@1", name="t", purpose="SDK behaviour test",
                                                   payload={"path": "proj/out"}), "op")
        done = wait_state(coordinator, job["id"], {"succeeded", "failed"})
        assert done["state"] == "succeeded", done
        artifact, = done["result"]["artifacts"]
        assert artifact["role"] == "bundle" and artifact["filename"] == "restore-000.tar"
        with tarfile.open(fileobj=io.BytesIO(coordinator["store"].blobs.read(artifact["blob"]))) as tar:
            assert tar.extractfile("clip.mp4").read() == body
    finally:
        stop_engine(engine, thread)


def test_release_requires_explicit_hook_success_and_token(tmp_path):
    engine = make_engine(tmp_path)
    engine.remote_busy = False
    engine.on_idle = lambda: True
    request = {"for": "next", "by": "audio", "at": "now", "token": "unique", "next_stack": "audio"}
    engine._handle_release(request)
    assert engine.release_report["ok"] is False
    engine.on_release = lambda req: None
    engine._handle_release(request)
    assert engine.release_report["ok"] is False
    seen = []
    engine.on_release = lambda req: seen.append(req["next_stack"]) or True
    engine._handle_release(request)
    engine._handle_release(request)
    assert seen == ["audio"]
    assert engine.release_report == {"token": "unique", "ok": True, "detail": "released"}


def test_should_still_run_the_idle_hook_after_an_idle_period_when_the_gpu_was_released(tmp_path):
    # An on-demand engine that released the GPU to another stack must still run its idle hook
    # (which exits it) after the idle period rather than staying up until its next job.
    engine = make_engine(tmp_path)
    engine.remote_busy = False
    engine.idle_seconds = 0
    idled = []
    engine.on_release = lambda req: True
    engine.on_idle = lambda: idled.append(1) or True
    engine._handle_release({"for": "next", "token": "t1", "next_stack": "audio"})
    engine._maybe_idle()
    assert idled == [1]


def test_release_preserves_active_uncertain_and_journalled_work(tmp_path):
    engine = make_engine(tmp_path)
    calls = []
    engine.on_release = lambda req: calls.append(req) or True
    assert engine._release({})[0] is False  # heartbeat unknown at startup
    engine.remote_busy = False
    engine.active["active"] = object()
    assert engine._release({})[0] is False
    engine.active.clear()
    (engine.journal / "uncertain.json").write_text('{}')
    assert engine._release({})[0] is False
    assert calls == []


def test_release_serializes_job_activation(tmp_path):
    engine = make_engine(tmp_path)
    engine.remote_busy = False
    entered, resume, activated = threading.Event(), threading.Event(), threading.Event()
    def release(req):
        entered.set()
        assert resume.wait(3)
        return True
    engine.on_release = release
    t = threading.Thread(target=lambda: engine._release({}))
    t.start()
    assert entered.wait(3)
    engine._keep_awake = lambda: None
    engine._execute = lambda *args: activated.set()
    record = {"id": "j", "task": "test.echo@1", "lease": "l", "spec": {"payload": {}}}
    starter = threading.Thread(target=lambda: engine._start(record, lambda job: None))
    starter.start()
    assert not activated.wait(.05)
    resume.set()
    t.join(3)
    starter.join(3)
    assert activated.wait(3)


def test_registration_declares_only_persistent_stacks(tmp_path):
    engine = make_engine(tmp_path)
    assert engine.registration()["keeps_stack"] is False
    engine.on_idle = lambda: True
    assert engine.registration()["keeps_stack"] is False
    engine.on_idle = None
    engine.on_release = lambda request: True
    assert engine.registration()["keeps_stack"] is True


def test_should_finish_running_jobs_then_exit_when_a_restart_is_requested(coordinator):
    engine, thread = start_engine(coordinator)
    job = submit(coordinator, {"text": "slow", "delay_seconds": 3})
    wait_state(coordinator, job["id"], {"running"})
    engine.restart_file().touch()
    thread.join(timeout=30)
    assert not thread.is_alive()
    assert coordinator["store"].get(job["id"])["state"] == "succeeded"
    assert not engine.restart_file().exists()


@pytest.mark.parametrize("uncertain", [False, True])
def test_completed_cost_reaches_queue_but_uncertain_keeps_cap(coordinator, uncertain):
    from mq_engine import TaskType, Uncertain
    from machine_queue.models import TaskSpec
    def handler(job):
        job.report_cost(12)
        if uncertain:
            raise Uncertain("provider state unavailable")
        return {"cost_basis": "test fixture"}
    engine = Engine([TaskType("test.cost@1", "Cost reporting", {"type": "object"}, handler,
                              resources="background")], version="1", config=coordinator["engine_cfg"],
                    state_dir=coordinator["tmp"] / "engine", claim_wait=1, heartbeat_seconds=0.2)
    thread = threading.Thread(target=engine.run, daemon=True)
    thread.start()
    try:
        deadline = time.monotonic()+10
        while not coordinator["store"].registry() and time.monotonic()<deadline:
            time.sleep(.05)
        job = coordinator["store"].submit(TaskSpec(task="test.cost@1", name="cost", purpose="SDK cost reporting test", payload={}), "op")
        done = wait_state(coordinator, job["id"], {"succeeded", "uncertain", "failed"})
        assert done["state"] == ("uncertain" if uncertain else "succeeded"), done
        assert done["result"].get("cost_cents") == (None if uncertain else 12)
    finally:
        stop_engine(engine, thread)
