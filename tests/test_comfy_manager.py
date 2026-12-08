"""The ComfyUI manager against a fake ComfyUI: start, crash, hang, slow start, port taken, shared leases."""
import json
import os
import socket
import sys
import threading
import time
import urllib.error
import urllib.request
from pathlib import Path

import pytest

from machine_queue import comfy_manager

FAKE = str(Path(__file__).with_name("fake_comfy.py"))


def free_port():
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


def until(check, timeout=15, step=0.05):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        value = check()
        if value:
            return value
        time.sleep(step)
    raise AssertionError("condition not met in time")


def pid_alive(pid):
    if os.name == "nt":
        import ctypes
        handle = ctypes.windll.kernel32.OpenProcess(0x1000, False, pid)  # PROCESS_QUERY_LIMITED_INFORMATION
        if not handle:
            return False
        code = ctypes.c_ulong()
        ctypes.windll.kernel32.GetExitCodeProcess(handle, ctypes.byref(code))
        ctypes.windll.kernel32.CloseHandle(handle)
        return code.value == 259  # STILL_ACTIVE
    try:
        os.kill(pid, 0)
        return True
    except ProcessLookupError:
        return False


@pytest.fixture
def make(tmp_path):
    managers = []

    def build(extra_args=(), **overrides):
        control = tmp_path / f"control-{len(managers)}"
        control.mkdir()
        port = free_port()
        cfg = {"argv": [sys.executable, FAKE, str(port), str(control), *extra_args], "port": port,
               "log": str(tmp_path / f"comfy-{len(managers)}.log"), "startup_timeout": 10, "stop_timeout": 10,
               "health_seconds": 0.1, "health_timeout": 0.5, "health_failures": 2, "hang_seconds": 30,
               "idle_stop_seconds": 600, "lease_seconds": 30, **overrides}
        manager = comfy_manager.Manager({"token": "t", "installs": {"comfy": cfg}}, state_dir=tmp_path)
        manager.start()
        managers.append(manager)
        inst = manager.install("comfy")
        inst.control, inst.log_path = control, Path(cfg["log"])
        return inst

    yield build
    for m in managers:
        m.close()


def test_should_start_comfyui_and_report_it_ready_when_a_client_acquires(make):
    inst = make()
    view = inst.acquire("image", "example-app", wait=10)
    assert view["ready"] and view["generation"] and view["pid"]
    assert inst.status()["leases"][0]["client"] == "example-app"
    assert "ready" in inst.log_path.read_text(errors="replace")


def test_should_start_once_and_share_the_instance_when_two_clients_acquire_at_once(make):
    inst = make(["--slow-start", "1"])
    views = []
    threads = [threading.Thread(target=lambda c=c: views.append(inst.acquire("image", c, wait=10))) for c in ("a", "b")]
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    assert [v["ready"] for v in views] == [True, True]
    assert views[0]["generation"] == views[1]["generation"]
    assert len((inst.control / "starts").read_text().split()) == 1


def test_should_restart_with_a_new_generation_and_log_why_when_comfyui_crashes(make):
    inst = make()
    first = inst.acquire("image", "example-app", wait=10)["generation"]
    (inst.control / "exit").write_text("7")
    until(lambda: inst.status()["state"] == "ready" and inst.status()["generation"] != first)
    assert inst.status()["last_restart"]["reason"] == "exited with code 7"
    assert "exited with code 7" in inst.log_path.read_text(errors="replace")


def test_should_restart_when_comfyui_stops_answering(make):
    inst = make()
    first = inst.acquire("image", "example-app", wait=10)["generation"]
    (inst.control / "hang").touch()
    until(lambda: inst.status()["restarts"] >= 1)
    (inst.control / "hang").unlink()
    until(lambda: inst.status()["state"] == "ready" and inst.status()["generation"] != first)
    assert inst.status()["last_restart"]["reason"].startswith("hung: not answering")


def test_should_restart_when_a_running_prompt_makes_no_progress(make):
    inst = make(hang_seconds=1)
    first = inst.acquire("image", "example-app", wait=10)["generation"]
    (inst.control / "running").write_text("p1")
    until(lambda: inst.status()["restarts"] >= 1)
    (inst.control / "running").unlink()
    until(lambda: inst.status()["state"] == "ready" and inst.status()["generation"] != first)
    assert "prompt p1 made no progress" in inst.status()["last_restart"]["reason"]


def test_should_wait_for_a_slow_start(make):
    inst = make(["--slow-start", "2"])
    assert inst.acquire("image", "example-app", wait=10)["ready"]


def test_should_fail_and_stop_the_process_when_comfyui_never_answers(make):
    inst = make(["--slow-start", "60"], startup_timeout=4)
    view = inst.acquire("image", "example-app", wait=20)
    assert view["state"] == "failed" and "did not answer" in view["error"]
    pid = int((inst.control / "starts").read_text().split()[0])
    until(lambda: not pid_alive(pid))


def test_should_leave_an_unowned_listener_alone_when_the_port_is_taken(make, tmp_path):
    squatter = socket.socket()
    squatter.bind(("127.0.0.1", 0))
    squatter.listen()
    inst = make(port=squatter.getsockname()[1])
    inst.cfg["argv"][2] = str(squatter.getsockname()[1])
    view = inst.acquire("image", "example-app", wait=5)
    assert view["state"] == "blocked" and "did not start" in view["error"]
    assert not (inst.control / "starts").exists()
    socket.create_connection(squatter.getsockname(), timeout=1).close()  # still there, untouched
    squatter.close()


def test_should_stop_the_whole_process_tree(make):
    inst = make(["--child"])
    view = inst.acquire("image", "example-app", wait=10)
    child = int(until(lambda: (inst.control / "child").exists() and (inst.control / "child").read_text()))
    assert pid_alive(child)
    out = inst.release(view["lease"], stop=True)
    assert out["stopped"]
    assert not pid_alive(view["pid"]) and not pid_alive(child)


def test_should_keep_comfyui_up_when_another_client_still_holds_it(make):
    inst = make()
    a = inst.acquire("image", "example-app", wait=10)
    inst.acquire("image", "captions", wait=10)
    out = inst.release(a["lease"], stop=True)
    assert out == {"released": True, "stopped": False, "held_by": ["captions"]}
    assert inst.status()["state"] == "ready"


def test_should_stop_after_the_idle_period_without_leases(make):
    inst = make(idle_stop_seconds=0.5)
    view = inst.acquire("image", "example-app", wait=10)
    inst.release(view["lease"])
    until(lambda: inst.status()["state"] == "stopped")
    assert not pid_alive(view["pid"])


def test_should_not_stop_for_idleness_while_leased(make):
    inst = make(idle_stop_seconds=0.3)
    inst.acquire("image", "example-app", wait=10)
    time.sleep(1)
    assert inst.status()["state"] == "ready"


def test_should_start_fresh_when_an_idle_instance_is_acquired_for_another_stack(make):
    inst = make()
    view = inst.acquire("image", "example-app", wait=10)
    inst.release(view["lease"])
    video = inst.acquire("video", "media-worker", wait=10)
    assert video["ready"] and video["generation"] != view["generation"]
    assert inst.status()["last_restart"]["reason"] == "stack image -> video"


def test_should_drop_a_lease_that_is_not_renewed(make):
    inst = make(lease_seconds=0.3)
    inst.acquire("image", "example-app", wait=10)
    until(lambda: not inst.status()["leases"])


def test_should_tell_a_client_its_instance_is_healthy_or_gone(make):
    inst = make()
    gen = inst.acquire("image", "example-app", wait=10)["generation"]
    assert inst.suspect(gen, "timeout")["restarted"] is False
    (inst.control / "hang").touch()
    threading.Timer(1.5, lambda: (inst.control / "hang").unlink()).start()
    verdict = inst.suspect(gen, "timeout", wait=20)
    assert verdict["restarted"] is True and verdict["state"] == "ready" and verdict["generation"] != gen


def test_should_retry_a_failed_install_when_asked_again(make):
    inst = make(["--slow-start", "60"], startup_timeout=4)
    assert inst.acquire("image", "example-app", wait=20)["state"] == "failed"
    inst.cfg["argv"] = [a for a in inst.cfg["argv"] if a not in ("--slow-start", "60")]
    assert inst.acquire("image", "example-app", wait=20)["ready"]


def test_should_refuse_requests_without_the_token(tmp_path):
    port = free_port()
    cfg = {"token": "secret", "port": 0, "installs": {"comfy": {"argv": [sys.executable, FAKE, str(port), str(tmp_path)],
                                                                 "port": port}}}
    started = threading.Event()
    box = {}

    def ready(manager, httpd):
        box.update(manager=manager, httpd=httpd)
        started.set()

    threading.Thread(target=comfy_manager.serve, args=(cfg, tmp_path, ready), daemon=True).start()
    assert started.wait(5)
    url = f"http://127.0.0.1:{box['httpd'].server_address[1]}/status"
    opener = urllib.request.build_opener(urllib.request.ProxyHandler({}))
    with pytest.raises(urllib.error.HTTPError) as err:
        opener.open(url, timeout=5)
    assert err.value.code == 401
    req = urllib.request.Request(url, headers={"Authorization": "Bearer secret"})
    assert json.loads(opener.open(req, timeout=5).read())["installs"]["comfy"]["state"] == "stopped"
    box["httpd"].shutdown()
