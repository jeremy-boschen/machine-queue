import sqlite3
from types import SimpleNamespace

import pytest

from machine_queue import service
from machine_queue.models import JobSpec
from machine_queue.store import Store


@pytest.fixture
def store(tmp_path, monkeypatch):
    monkeypatch.setattr(service, "DATA", tmp_path)
    return Store(tmp_path / "queue.sqlite3")


def test_stop_pauses_and_refuses_active_work(store):
    store.add_machine("worker-gpu-host", {"cpu": 4, "gpu": 1})
    store.heartbeat("worker-gpu-host", {"gpu_blockers": []})
    item = store.submit(JobSpec(name="test", purpose="Test safe service shutdown", argv=["unused"]), "test")
    claim = store.claim("worker-gpu-host")
    for state in ("running", "cancelling"):
        if state == "cancelling":
            store.control(item["id"], "cancel", "test")
        with pytest.raises(RuntimeError, match="jobs are active"):
            service.stop()
        assert store.snapshot()["paused"]
        assert not (service.DATA / "stop-service").exists()
    store.finish("worker-gpu-host", item["id"], claim["lease"], "cancelled", {}, "done")
    service.stop()
    assert (service.DATA / "stop-service").exists()
    assert store.snapshot()["paused"]


def test_start_launches_windowless_without_resuming_dispatch(store, tmp_path, monkeypatch):
    monkeypatch.setattr(service, "WINDOWS", True)
    monkeypatch.setattr(service, "ROOT", tmp_path)
    python = tmp_path / ".venv/Scripts/pythonw.exe"
    python.parent.mkdir(parents=True)
    python.touch()
    (tmp_path / "config.json").write_text("{}")
    (tmp_path / "stop-service").touch()
    store.pause(True, "test")
    calls = []
    monkeypatch.setattr(service.subprocess, "CREATE_NO_WINDOW", 0x08000000, raising=False)
    monkeypatch.setattr(service, "_in_job_object", lambda: False)
    monkeypatch.setattr(service.subprocess, "Popen", lambda *a, **kw: calls.append((a, kw)))
    service.start()
    assert not (tmp_path / "stop-service").exists()
    assert store.snapshot()["paused"]
    assert calls[0][0][0][0] == str(python)
    assert calls[0][1]["creationflags"] == 0x08000000
    assert calls[0][1]["stdin"] == service.subprocess.DEVNULL


@pytest.mark.skipif(service.os.name != "nt", reason="Windows COM integration")
def test_startup_and_firewall_use_native_windows_adapters(tmp_path, monkeypatch):
    import win32com.client

    monkeypatch.setattr(service, "ROOT", tmp_path)
    python = tmp_path / ".venv/Scripts/pythonw.exe"
    python.parent.mkdir(parents=True)
    python.touch()
    saved, removed = [], []
    shortcut = SimpleNamespace(Save=lambda: saved.append(True))
    shell = SimpleNamespace(SpecialFolders=lambda _: str(tmp_path), CreateShortcut=lambda _: shortcut)
    class Rules(list):
        def Remove(self, name):
            removed.append(name)
    rules = Rules([SimpleNamespace(Name="Unrelated rule"),
                   SimpleNamespace(Name="Machine Queue HTTPS (home subnet)")])
    monkeypatch.setattr(win32com.client, "Dispatch", lambda name:
                        shell if name == "WScript.Shell" else SimpleNamespace(Rules=rules))
    service.install_startup()
    assert saved == [True]
    assert shortcut.TargetPath == str(python)
    assert shortcut.Arguments == "-m machine_queue.supervisor"
    assert shortcut.WorkingDirectory == str(tmp_path)
    service.remove_legacy_firewall()
    assert removed == ["Machine Queue HTTPS (home subnet)"]
    rules.clear()
    service.remove_legacy_firewall()
    assert len(removed) == 1


def test_should_supervise_configured_engines_beside_serve_and_worker():
    from machine_queue.supervisor import child_commands
    commands = child_commands({"engines": [{"name": "example-app", "argv": ["python.exe", "example_app_engine.py"],
                                            "cwd": "/srv/worker-app", "env": {"MQ_ENGINE_CONFIG": "x.json"}}]})
    assert set(commands) == {"serve", "worker", "engine-example-app"}
    assert commands["engine-example-app"] == (["python.exe", "example_app_engine.py"], "/srv/worker-app", {"MQ_ENGINE_CONFIG": "x.json"})


def test_should_not_keep_on_demand_engines_running():
    from machine_queue.supervisor import child_commands, on_demand_commands
    cfg = {"engines": [{"name": "batch", "on_demand": {"tasks": ["compute.batch@1"], "start": ["schtasks", "/run", "/tn", "t"]}}]}
    assert set(child_commands(cfg)) == {"serve", "worker"}
    assert on_demand_commands(cfg) == {"batch": (["compute.batch@1"], ["schtasks", "/run", "/tn", "t"])}


def test_should_reject_malformed_on_demand_entries():
    from machine_queue.supervisor import on_demand_commands
    for bad in ({"name": "t", "on_demand": {"tasks": ["x"]}}, {"name": "t", "on_demand": {"start": ["x"]}},
                {"name": "t", "argv": ["x"], "on_demand": {"tasks": ["x"], "start": ["x"]}}):
        with pytest.raises(ValueError):
            on_demand_commands({"engines": [bad]})


def test_should_start_an_on_demand_engine_once_per_grace_period_while_its_task_waits():
    from machine_queue import supervisor
    on_demand = {"batch": (["compute.batch@1"], ["start-batch"]), "other": (["x.y@1"], ["start-other"])}
    runs, started = [], {}
    for now in (0, 30, supervisor.ON_DEMAND_GRACE_SECONDS + 1):
        supervisor.start_wanted(on_demand, lambda tasks: {"compute.batch@1"} & tasks, started, now,
                                lambda name, start: runs.append((now, name)))
    assert runs == [(0, "batch"), (supervisor.ON_DEMAND_GRACE_SECONDS + 1, "batch")]


def test_should_not_start_an_on_demand_engine_when_nothing_waits():
    from machine_queue import supervisor
    runs = []
    supervisor.start_wanted({"batch": (["compute.batch@1"], ["s"])}, lambda tasks: set(), {}, 0, lambda *a: runs.append(a))
    assert runs == []


def test_should_report_a_waiting_task_as_unserved_until_an_engine_registers_for_it(store):
    from machine_queue.models import EngineRegistration, TaskSpec
    store.add_machine("worker-gpu-host", {"gpu": 1})
    store.submit(TaskSpec(task="compute.batch@1", name="t", purpose="Test on-demand engines", payload={"name": "r"}), "worker-svc")
    assert store.unserved(["compute.batch@1", "image.generate@1"]) == {"compute.batch@1"}
    store.add_engine("batch", "worker-gpu-host-gpu")
    store.register_engine("batch", EngineRegistration(version="1", tasks=[{
        "task": "compute.batch@1", "description": "Batch", "input_schema": {"type": "object"}, "resources": "gpu"}]))
    assert store.unserved(["compute.batch@1"]) == set()


def test_should_reject_malformed_engine_entries():
    import pytest
    from machine_queue.supervisor import child_commands
    for bad in ({"name": "Bad Name", "argv": ["x"]}, {"name": "ok"}, {"name": "ok", "argv": ["x"], "env": {"A": 1}}):
        with pytest.raises(ValueError):
            child_commands({"engines": [bad]})


def test_start_on_macos_bootstraps_and_kickstarts_the_launchd_agent(store, tmp_path, monkeypatch):
    monkeypatch.setattr(service, "WINDOWS", False)
    monkeypatch.setenv("HOME", str(tmp_path))
    monkeypatch.setenv("USERPROFILE", str(tmp_path))  # expanduser's home on Windows
    monkeypatch.setattr(service.os, "getuid", lambda: 501, raising=False)
    plist = tmp_path / "Library/LaunchAgents" / f"{service.LAUNCHD_LABEL}.plist"
    plist.parent.mkdir(parents=True)
    plist.touch()
    (tmp_path / "config.json").write_text("{}")
    (tmp_path / "stop-service").touch()
    store.pause(True, "test")
    calls = []

    def run(argv, **kw):
        calls.append(argv)
        return SimpleNamespace(returncode=113 if argv[1] == "print" else 0)

    monkeypatch.setattr(service.subprocess, "run", run)
    service.start()
    assert not (tmp_path / "stop-service").exists()
    assert store.snapshot()["paused"]
    assert [c[1] for c in calls] == ["print", "bootstrap", "kickstart"]
    assert "-k" not in calls[-1]


def test_status_exit_code_follows_health(store, monkeypatch, capsys):
    monkeypatch.setattr(service, "_supervisor_pid", lambda: 4321)
    monkeypatch.setattr(service, "_healthy", lambda: True)
    assert service.status() == 0
    assert "up (supervisor pid 4321); dispatch running" in capsys.readouterr().out
    monkeypatch.setattr(service, "_healthy", lambda: False)
    monkeypatch.setattr(service, "_supervisor_pid", lambda: None)
    assert service.status() == 1
    assert "stopped" in capsys.readouterr().out



def test_a_stuck_queue_still_counts_as_running_so_code_sync_restarts_it(store, monkeypatch, capsys):
    # A queue holding its database lock must still count as running so code sync restarts it.
    monkeypatch.setattr(service, "_supervisor_pid", lambda: 4321)
    monkeypatch.setattr(service, "_healthy", lambda: False)
    def locked(self):
        raise sqlite3.OperationalError("database is locked")
    monkeypatch.setattr(Store, "snapshot", locked)
    assert service.status() == 0
    assert "not answering (supervisor pid 4321)" in capsys.readouterr().out


def test_stop_waits_out_a_busy_database(store, monkeypatch):
    real, tries = Store.pause, []
    def busy_then_free(self, *a, **k):
        tries.append(1)
        if len(tries) < 3:
            raise sqlite3.OperationalError("database is locked")
        return real(self, *a, **k)
    monkeypatch.setattr(Store, "pause", busy_then_free)
    monkeypatch.setattr(service.time, "sleep", lambda s: None)
    service.stop()
    assert len(tries) == 3 and store.snapshot()["paused"]


def test_restart_keeps_dispatch_running_when_it_was(store, monkeypatch):
    pids = iter([4321, None, None])
    monkeypatch.setattr(service, "_supervisor_pid", lambda: next(pids))
    monkeypatch.setattr(service.time, "sleep", lambda s: None)
    started = []
    monkeypatch.setattr(service, "start", lambda: started.append(store.snapshot()["paused"]))
    service.restart()
    assert started == [True]
    assert not store.snapshot()["paused"]
    assert (service.DATA / "stop-service").exists()  # start() is mocked; the real one removes it


def test_restart_refused_by_active_work_leaves_dispatch_as_it_was(store):
    store.add_machine("worker-gpu-host", {"cpu": 4, "gpu": 1})
    store.heartbeat("worker-gpu-host", {"gpu_blockers": []})
    store.submit(JobSpec(name="test", purpose="Test restart refusal", argv=["unused"]), "test")
    store.claim("worker-gpu-host")
    with pytest.raises(RuntimeError, match="jobs are active"):
        service.restart()
    assert not store.snapshot()["paused"]
    assert not (service.DATA / "stop-service").exists()


def test_start_from_inside_a_job_object_launches_the_supervisor_through_wmi(store, tmp_path, monkeypatch):
    monkeypatch.setattr(service, "WINDOWS", True)
    monkeypatch.setattr(service, "ROOT", tmp_path)
    (tmp_path / ".venv" / "Scripts").mkdir(parents=True)
    (tmp_path / ".venv" / "Scripts" / "pythonw.exe").touch()
    (tmp_path / "config.json").write_text("{}")
    monkeypatch.setattr(service, "_in_job_object", lambda: True)
    monkeypatch.setattr(service.subprocess, "CREATE_NO_WINDOW", 0x08000000, raising=False)
    monkeypatch.setattr(service.subprocess, "Popen", lambda *a, **kw: (_ for _ in ()).throw(AssertionError("not a child")))
    calls = []
    monkeypatch.setattr(service.subprocess, "run", lambda argv, **kw: calls.append(argv) or SimpleNamespace(returncode=0, stderr=""))
    service.start()
    assert calls[0][0] == "powershell.exe" and "Win32_Process" in calls[0][-1] and "machine_queue.supervisor" in calls[0][-1]
