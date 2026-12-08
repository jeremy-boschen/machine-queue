"""restart=resume: a job that resumes from its own saved state is stopped before a shutdown and queued again after."""
import os
import sys
import threading
import time

import pytest

from machine_queue.models import JobSpec
from machine_queue.store import MAX_RESTARTS, Store
from machine_queue.worker import Worker


@pytest.fixture
def worker(tmp_path, monkeypatch):
    monkeypatch.setattr("machine_queue.worker.DATA", tmp_path)
    w = Worker({"server": "http://127.0.0.1:1", "token": "unused", "shutdown_grace_seconds": 2})
    yield w
    w.client.close()
    w.pool.shutdown()


@pytest.fixture
def store(tmp_path):
    s = Store(tmp_path / "q.sqlite")
    s.add_machine("worker-gpu-host", {"cpu": 4, "gpu": 1})
    s.heartbeat("worker-gpu-host", {"gpu_blockers": [], "gpu_contexts": []})
    return s


def job(code, restarts=0, **kw):
    spec = JobSpec(name="restart", purpose="Test the restart contract", argv=[sys.executable, "-u", "-c", code],
                   profile="background", **kw).model_dump()
    return {"id": "test", "spec": spec, "restarts": restarts}


# Waits for the stop file like a training loop checking between steps, then saves and exits 75.
OBEYS = ('import os,sys,time; print("restarts=" + os.environ["MQ_RESTARTS"], flush=True)\n'
         'while not os.path.exists(os.environ["MQ_STOP_FILE"]): time.sleep(.05)\n'
         'print("saved", flush=True); sys.exit(75)')


def run_then_shutdown(worker, j, path):
    """Start the job, wait until it prints (it is running, not still starting), then shut the worker down."""
    result = []
    t = threading.Thread(target=lambda: result.append(worker.command(j, path)))
    t.start()
    deadline = time.monotonic() + 30
    while (not path.exists() or not path.read_text().strip()) and time.monotonic() < deadline:
        time.sleep(.05)
    worker.shutdown()
    t.join(30)
    assert not t.is_alive()
    return result[0]


def test_should_ask_a_resume_job_to_stop_and_report_it_interrupted(worker, tmp_path):
    worker.cfg["shutdown_grace_seconds"] = 20  # a loaded machine must not turn a clean save into a forced stop
    state, result = run_then_shutdown(worker, job(OBEYS, restarts=2, restart="resume"), tmp_path / "log")
    assert state == "interrupted" and result["exit_code"] == 75, result
    log = (tmp_path / "log").read_text()
    assert "restarts=2" in log and "saved" in log and "asked the job to save and stop" in log
    assert not (tmp_path / "log.stop").exists()


def test_should_stop_a_resume_job_that_ignores_the_signal_after_the_grace(worker, tmp_path):
    code = 'import time; print("busy", flush=True); time.sleep(60)'
    start = time.monotonic()
    state, result = run_then_shutdown(worker, job(code, restart="resume"), tmp_path / "log")
    assert state == "interrupted" and "did not stop in time" in result["reason"]
    assert time.monotonic() - start < 20


def test_should_keep_a_clean_finish_during_shutdown_a_success(worker, tmp_path):
    worker.cfg["shutdown_grace_seconds"] = 20
    code = ('import os,time; print("x", flush=True)\n'
            'while not os.path.exists(os.environ["MQ_STOP_FILE"]): time.sleep(.05)\n'
            'print("finished anyway")')
    state, result = run_then_shutdown(worker, job(code, restart="resume"), tmp_path / "log")
    assert state == "succeeded", result


def test_should_report_exit_75_as_interrupted_without_a_shutdown(worker, tmp_path):
    state, _ = worker.command(job('print("x"); raise SystemExit(75)', restart="resume"), tmp_path / "log")
    assert state == "interrupted"
    state, _ = worker.command(job('print("x"); raise SystemExit(75)'), tmp_path / "log2")
    assert state == "failed"  # without restart=resume, 75 is an ordinary failure


def test_should_not_give_ordinary_jobs_the_stop_file(worker, tmp_path):
    state, _ = worker.command(job('import os; print("stop=" + str(os.environ.get("MQ_STOP_FILE")))'), tmp_path / "log")
    assert state == "succeeded" and "stop=None" in (tmp_path / "log").read_text()


@pytest.mark.parametrize("restart,claimed_before_boot,expected", [
    ("resume", True, "interrupted"),   # booted since it started: the process cannot be alive
    ("resume", False, "uncertain"),    # only the worker restarted: the process may still run
    ("never", True, "uncertain"),
])
def test_should_requeue_only_resume_jobs_the_machine_restarted_under(worker, monkeypatch, restart, claimed_before_boot, expected):
    monkeypatch.setattr("machine_queue.worker.psutil.boot_time", lambda: 1000.0)
    j = job('print("must not execute")', restart=restart)
    j["lease"] = "lease"
    worker.save(j, claimed_at=900.0 if claimed_before_boot else 1100.0)
    calls = []
    worker.post = lambda path, data: calls.append((path, data))
    worker.recover()
    assert calls[0][1]["state"] == expected
    assert not list(worker.journal.glob("*.json"))


def test_should_treat_journal_entries_without_a_claim_time_as_uncertain(worker):
    j = job('print("x")', restart="resume")
    j["lease"] = "lease"
    worker.save(j)
    calls = []
    worker.post = lambda path, data: calls.append((path, data))
    worker.recover()
    assert calls[0][1]["state"] == "uncertain"


def submit_and_claim(store, **kw):
    jid = store.submit(JobSpec(name="t", purpose="Verify restart handling", argv=["python", "x.py"], **kw), "agent")["id"]
    claimed = store.claim("worker-gpu-host")
    assert claimed and claimed["id"] == jid
    return claimed


def test_should_queue_an_interrupted_job_again_and_count_its_restarts(store):
    claimed = submit_and_claim(store, restart="resume")
    assert claimed["restarts"] == 0
    store.finish("worker-gpu-host", claimed["id"], claimed["lease"], "interrupted", {"reason": "machine shutdown"}, "log")
    j = store.get(claimed["id"])
    assert j["state"] == "queued" and j["result"] == {"interrupted": "machine shutdown", "restarts": 1}
    again = store.claim("worker-gpu-host")
    assert again["id"] == claimed["id"] and again["restarts"] == 1 and again["lease"] != claimed["lease"]
    with pytest.raises(Exception):
        store.finish("worker-gpu-host", claimed["id"], claimed["lease"], "succeeded", {}, "")  # the old lease is fenced off


def test_should_fail_a_job_interrupted_too_often(store):
    claimed = submit_and_claim(store, restart="resume")
    for _ in range(MAX_RESTARTS):
        store.finish("worker-gpu-host", claimed["id"], claimed["lease"], "interrupted", {"reason": "machine shutdown"}, "")
        claimed = store.claim("worker-gpu-host")
    store.finish("worker-gpu-host", claimed["id"], claimed["lease"], "interrupted", {"reason": "machine shutdown"}, "")
    j = store.get(claimed["id"])
    assert j["state"] == "failed" and "not restarted again" in j["result"]["reason"]


def test_should_refuse_interrupted_for_an_ordinary_job(store):
    claimed = submit_and_claim(store)
    with pytest.raises(ValueError):
        store.finish("worker-gpu-host", claimed["id"], claimed["lease"], "interrupted", {"reason": "x"}, "")
    assert store.get(claimed["id"])["state"] == "running"


def test_should_refuse_resume_for_comfy_jobs():
    with pytest.raises(ValueError):
        JobSpec(name="t", purpose="Verify restart handling", kind="comfy", workflow={"1": {}}, restart="resume")


@pytest.mark.skipif(os.name != "nt", reason="Windows end-session messages")
def test_should_begin_shutdown_on_windows_end_session_messages():
    import ctypes
    from machine_queue.shutdown_watch import WM_ENDSESSION, WM_QUERYENDSESSION, watch
    begun, idle = [], threading.Event()
    hwnd = watch(begin=lambda: begun.append(1), idle=idle.is_set, wait_seconds=3)
    assert hwnd
    user32 = ctypes.WinDLL("user32")
    user32.SendMessageW.argtypes = [ctypes.c_void_p, ctypes.c_uint, ctypes.c_size_t, ctypes.c_ssize_t]
    assert user32.SendMessageW(hwnd, WM_QUERYENDSESSION, 0, 0) == 1  # never refuses the shutdown
    assert begun == [1]
    threading.Timer(0.5, idle.set).start()
    start = time.monotonic()
    user32.SendMessageW(hwnd, WM_ENDSESSION, 1, 0)
    assert 0.3 < time.monotonic() - start < 2.5  # waited for the jobs, not the full limit
    assert begun == [1]  # begun once
