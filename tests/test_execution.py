import json
import os
import sys
import threading
import time

import psutil
import pytest

from machine_queue.models import JobSpec
from machine_queue.worker import Worker


@pytest.fixture
def worker(tmp_path, monkeypatch):
    monkeypatch.setattr("machine_queue.worker.DATA", tmp_path)
    w = Worker({"server": "http://127.0.0.1:1", "token": "unused"})
    yield w
    w.client.close()
    w.pool.shutdown()


def job(code, **kw):
    return {"id": "test", "spec": JobSpec(name="execution", purpose="Test process execution contract", argv=[sys.executable,"-u","-c",code], profile="background", **kw).model_dump()}


def test_output_and_exit_status(worker, tmp_path):
    state, result = worker.command(job('print("hello"); raise SystemExit(7)'), tmp_path/"log")
    assert state == "failed" and result["exit_code"] == 7
    assert "hello" in (tmp_path/"log").read_text()


@pytest.mark.skipif(os.name != "nt", reason="Windows console behavior")
def test_command_does_not_allocate_a_console(worker, tmp_path):
    code = 'import ctypes; print("console=" + str(ctypes.windll.kernel32.GetConsoleWindow()))'
    state, result = worker.command(job(code), tmp_path / "log")
    assert state == "succeeded", result
    assert "console=0" in (tmp_path / "log").read_text()


def test_silent_success_is_contract_failure(worker, tmp_path):
    state, result = worker.command(job('pass'), tmp_path/"log")
    assert state == "failed" and "no output" in result["reason"]


def test_missing_expected_artifact_fails(worker, tmp_path):
    state, result = worker.command(job('print("done")', expected_outputs=[str(tmp_path/"missing.txt")]), tmp_path/"log")
    assert state == "failed" and result["reason"] == "Expected outputs missing"


def test_timeout(worker, tmp_path):
    state, result = worker.command(job('import time; print("starting"); time.sleep(30)', timeout_seconds=1), tmp_path/"log")
    assert state == "failed" and result["reason"] == "timeout"


def test_output_silence_kills_job(worker, tmp_path):
    state, result = worker.command(job('import time; print("starting"); time.sleep(30)', output_timeout_seconds=5), tmp_path/"log")
    assert state == "failed" and "silence" in result["reason"]


def test_cancel_terminates_descendants(worker, tmp_path):
    path = tmp_path/"log"
    code = 'import subprocess,sys,time; p=subprocess.Popen([sys.executable,"-c","import time; time.sleep(90)"]); print(p.pid,flush=True); time.sleep(90)'
    result = []
    t = threading.Thread(target=lambda: result.append(worker.command(job(code),path)))
    t.start()
    deadline = time.time()+15
    while (not path.exists() or not path.read_text().strip()) and time.time()<deadline:
        time.sleep(.1)
    pid = int(path.read_text().strip())
    assert psutil.pid_exists(pid)
    worker.states["test"] = "cancelling"
    t.join(15)
    assert not t.is_alive()
    assert result[0][0] == "cancelled"
    deadline = time.time()+5
    while psutil.pid_exists(pid) and time.time()<deadline:
        time.sleep(.1)
    assert not psutil.pid_exists(pid)


def test_worker_restart_does_not_reexecute(worker):
    j = job('print("must not execute")')
    j["lease"] = "lease"
    worker.save(j)
    calls=[]
    worker.post=lambda path,data: calls.append((path,data))
    worker.recover()
    assert calls[0][1]["state"] == "uncertain"
    assert not list(worker.journal.glob("*.json"))
