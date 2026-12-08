"""Engines as manager clients (sdk mq_engine_comfy.manager) against a real manager and a fake ComfyUI."""
import sys
import threading
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "sdk"))

from machine_queue import comfy_manager  # noqa: E402
from mq_engine import TaskFailed, Uncertain  # noqa: E402
from mq_engine_comfy.manager import ManagerClient, SharedComfy  # noqa: E402
from test_comfy_manager import FAKE, free_port, pid_alive, until  # noqa: E402


class FakeJob:
    def __init__(self):
        self.logs, self.notes = [], []

    def log(self, text):
        self.logs.append(text)

    def progress(self, message, **kw):
        self.notes.append(message)

    def check(self):
        pass


@pytest.fixture
def manager(tmp_path):
    port = free_port()
    control = tmp_path / "control"
    control.mkdir()
    cfg = {"token": "t", "port": 0, "installs": {"comfyui": {
        "argv": [sys.executable, FAKE, str(port), str(control)], "port": port, "startup_timeout": 60,
        "health_seconds": 0.1, "health_timeout": 0.5, "health_failures": 2, "stop_timeout": 10}}}
    box, started = {}, threading.Event()

    def ready(m, httpd):
        box.update(manager=m, httpd=httpd)
        started.set()

    threading.Thread(target=comfy_manager.serve, args=(cfg, tmp_path, ready), daemon=True).start()
    assert started.wait(10)
    client = ManagerClient(f"http://127.0.0.1:{box['httpd'].server_address[1]}", token="t")
    client.control = control
    yield client
    box["httpd"].shutdown()


def test_should_run_the_job_again_on_the_new_instance_when_comfyui_crashes_under_it(manager):
    shared = SharedComfy(manager, "comfyui", "example-app", ready_timeout=30)
    job, calls = FakeJob(), []

    def render():
        calls.append(shared.generation)
        if len(calls) == 1:
            (manager.control / "exit").write_text("9")
            until(lambda: not pid_alive(shared.pids()[0]) if shared.pids() else True)
            raise Uncertain("lost contact with ComfyUI")
        return "image"

    assert shared.run(job, "image", render) == "image"
    assert len(calls) == 2 and calls[0] != calls[1]
    assert any("was restarted while this job ran" in line for line in job.logs)


def test_should_report_the_failure_without_rerunning_when_comfyui_is_healthy(manager):
    shared = SharedComfy(manager, "comfyui", "example-app", ready_timeout=30)
    calls = []

    def render():
        calls.append(1)
        raise TaskFailed("ComfyUI rejected the graph")

    with pytest.raises(TaskFailed, match="rejected the graph"):
        shared.run(FakeJob(), "image", render)
    assert len(calls) == 1


def test_should_fail_after_the_last_attempt_when_comfyui_keeps_restarting(manager):
    shared = SharedComfy(manager, "comfyui", "example-app", ready_timeout=30)

    def render():
        (manager.control / "exit").write_text("9")
        until(lambda: manager.status()["installs"]["comfyui"]["restarts"] >= 1 + render.n)
        render.n += 1
        raise Uncertain("lost contact")
    render.n = 0

    with pytest.raises(TaskFailed, match="safe to retry"):
        shared.run(FakeJob(), "image", render)


def test_should_confirm_a_release_only_once_comfyui_is_stopped(manager):
    studio = SharedComfy(manager, "comfyui", "example-app", ready_timeout=30)
    captions = SharedComfy(manager, "comfyui", "captions", ready_timeout=30)
    studio.ensure("image")
    captions.ensure("image")
    pid = studio.pids()[0]
    assert studio.release({"for": "job-1"}) is False  # captions still holds it
    assert captions.release({"for": "job-1"}) is True
    assert not pid_alive(pid)
    studio._pids = ([], 0.0)
    assert studio.pids() == []


def test_should_answer_a_release_when_comfyui_is_not_running(manager):
    assert SharedComfy(manager, "comfyui", "example-app").release({"for": "job-1"}) is True


def test_should_start_comfyui_once_when_two_engines_need_it_at_the_same_time(manager):
    engines = [SharedComfy(manager, "comfyui", name, ready_timeout=30) for name in ("image", "video")]
    generations = []
    threads = [threading.Thread(target=lambda e=e: generations.append(e.ensure("image"))) for e in engines]
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    assert len(set(generations)) == 1
    assert len((manager.control / "starts").read_text().split()) == 1


def test_should_lease_again_after_the_idle_hook_gave_the_lease_back(manager):
    shared = SharedComfy(manager, "comfyui", "example-app", ready_timeout=30)
    first = shared.ensure("image")
    assert shared.idle() is True and shared.lease is None
    assert shared.ensure("image") == first
    assert [lease["client"] for lease in manager.status()["installs"]["comfyui"]["leases"]] == ["example-app"]


def test_should_lease_comfyui_for_a_v1_comfy_jobs_profile(manager, tmp_path):
    from types import SimpleNamespace
    from machine_queue.worker import Worker
    token = tmp_path / "manager.token"
    token.write_text("t")
    worker = SimpleNamespace(cfg={"comfy_manager": {"url": manager.url, "token_file": str(token), "install": "comfyui"}})
    shared, url = Worker.comfy_lease(worker, {"machine": "worker-gpu-host", "spec": {"profile": "video"}})
    state = manager.status()["installs"]["comfyui"]
    assert url == state["url"] and state["state"] == "ready" and state["stack"] == "video"
    assert [lease["client"] for lease in state["leases"]] == ["worker:worker-gpu-host"]
    shared.close()
    assert manager.status()["installs"]["comfyui"]["leases"] == []


def test_should_drop_the_leases_of_an_earlier_process_of_the_same_client(manager):
    earlier = SharedComfy(manager, "comfyui", "example-app-engine", ready_timeout=30)
    earlier.ensure("image")
    earlier._closed.set()  # it dies without giving its lease back
    SharedComfy(manager, "comfyui", "example-app-engine", ready_timeout=30)
    assert manager.status()["installs"]["comfyui"]["leases"] == []
    assert SharedComfy(manager, "comfyui", "other", ready_timeout=30).release({"for": "j"}) is True
