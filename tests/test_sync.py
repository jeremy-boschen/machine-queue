"""machine_queue.sync with real git repositories: a bare "GitHub" and two machines' clones."""
import json
import subprocess
import time
from pathlib import Path

import pytest

from machine_queue import sync as sync_mod


def run(path, *args):
    return subprocess.run(["git", "-C", str(path), *args], check=True, capture_output=True, text=True).stdout.strip()


def commit(path, name, text, message="change"):
    (Path(path) / name).parent.mkdir(parents=True, exist_ok=True)
    (Path(path) / name).write_text(text)
    run(path, "add", name)
    run(path, "-c", "user.name=t", "-c", "user.email=t@t", "commit", "-q", "-m", message)


@pytest.fixture(autouse=True)
def isolated(tmp_path, monkeypatch):
    """Never this machine's data/: sync.py resolves its log and files at import."""
    for name in ("DATA", "LOG", "NOW", "STATE", "REQUESTS", "CONFIG"):
        monkeypatch.setattr(sync_mod, name, tmp_path / "data" / name.lower())
    (tmp_path / "data").mkdir()


@pytest.fixture
def machines(tmp_path):
    hub = tmp_path / "hub.git"
    subprocess.run(["git", "init", "-q", "--bare", "-b", "main", str(hub)], check=True)
    gpu_host, mac = tmp_path / "worker-gpu-host", tmp_path / "mac"
    subprocess.run(["git", "clone", "-q", str(hub), str(gpu_host)], check=True, capture_output=True)
    run(gpu_host, "checkout", "-q", "-b", "main")
    commit(gpu_host, "server.py", "v1")
    run(gpu_host, "push", "-q", "origin", "main")
    subprocess.run(["git", "clone", "-q", str(hub), str(mac)], check=True, capture_output=True)
    rules = [{"paths": ["frontend/*"], "do": ["build:web"]}, {"paths": ["*.py"], "do": ["engine:example-app", "app:example-app"]}]

    def sync_for(path, name):
        cfg = {"repos": [{"name": "worker-app", "path": str(path), "url": str(hub), "rules": rules}],
               "actions": {"build:web": {"kind": "command", "argv": ["x"]}, "app:example-app": {"kind": "command", "argv": ["x"]}}}
        return sync_mod.Sync(cfg, state_path=tmp_path / f"{name}-state.json")
    return gpu_host, mac, sync_for


def test_should_take_what_the_other_machine_pushed_and_queue_its_restarts(machines):
    gpu_host, mac, sync_for = machines
    mac_sync = sync_for(mac, "mac")
    mac_sync.check_repo(mac_sync.cfg["repos"][0])  # first pass: what runs now is deployed
    commit(gpu_host, "server.py", "v2")
    commit(gpu_host, "frontend/app.js", "ui")
    run(gpu_host, "push", "-q", "origin", "main")
    mac_sync.check_repo(mac_sync.cfg["repos"][0])
    assert run(mac, "rev-parse", "HEAD") == run(gpu_host, "rev-parse", "HEAD")
    assert mac_sync.state["pending"] == ["build:web", "engine:example-app", "app:example-app"]
    assert mac_sync.state["repos"]["worker-app"]["state"] == "synced"


def test_should_leave_a_machine_alone_while_it_has_uncommitted_work(machines):
    gpu_host, mac, sync_for = machines
    mac_sync = sync_for(mac, "mac")
    (mac / "server.py").write_text("work in progress")
    commit(gpu_host, "server.py", "v2")
    run(gpu_host, "push", "-q", "origin", "main")
    mac_sync.check_repo(mac_sync.cfg["repos"][0])
    assert (mac / "server.py").read_text() == "work in progress"
    st = mac_sync.state["repos"]["worker-app"]
    assert st["state"] == "working" and "uncommitted" in st["detail"]


def test_should_leave_a_machine_alone_while_it_has_unpushed_commits(machines):
    gpu_host, mac, sync_for = machines
    mac_sync = sync_for(mac, "mac")
    commit(mac, "notes.py", "mine")
    commit(gpu_host, "server.py", "v2")
    run(gpu_host, "push", "-q", "origin", "main")
    mac_sync.check_repo(mac_sync.cfg["repos"][0])
    assert (mac / "notes.py").exists()
    assert "not pushed" in mac_sync.state["repos"]["worker-app"]["detail"]


def test_should_follow_a_force_push_when_nothing_local_is_unpushed(machines):
    gpu_host, mac, sync_for = machines
    mac_sync = sync_for(mac, "mac")
    commit(gpu_host, "server.py", "rewritten")
    run(gpu_host, "-c", "user.name=t", "-c", "user.email=t@t", "commit", "-q", "--amend", "-m", "rewritten history")
    run(gpu_host, "push", "-q", "-f", "origin", "main")
    mac_sync.check_repo(mac_sync.cfg["repos"][0])
    assert run(mac, "rev-parse", "HEAD") == run(gpu_host, "rev-parse", "HEAD")


def test_should_restart_the_pushing_machines_own_services_once_its_work_is_pushed(machines):
    gpu_host, mac, sync_for = machines
    gpu_host_sync = sync_for(gpu_host, "worker-gpu-host")
    gpu_host_sync.check_repo(gpu_host_sync.cfg["repos"][0])
    commit(gpu_host, "server.py", "v2")
    gpu_host_sync.check_repo(gpu_host_sync.cfg["repos"][0])
    assert gpu_host_sync.state["pending"] == []  # committed but not pushed: still working on it
    run(gpu_host, "push", "-q", "origin", "main")
    gpu_host_sync.check_repo(gpu_host_sync.cfg["repos"][0])
    assert gpu_host_sync.state["pending"] == ["engine:example-app", "app:example-app"]


def test_should_ask_an_engine_to_restart_through_its_state_folder(tmp_path, monkeypatch):
    data = tmp_path / "data"
    cred = data / "example-app.engine.json"
    cred.write_text(json.dumps({"engine": "example-app", "state_dir": str(tmp_path / "state")}))
    (data / "config.json").write_text(json.dumps({"engines": [{"name": "example-app", "env": {"MQ_ENGINE_CONFIG": str(cred)}}]}))
    monkeypatch.setattr(sync_mod, "DATA", data)
    s = sync_mod.Sync({"repos": [], "actions": {}}, state_path=tmp_path / "state.json")
    assert s.do("engine:example-app") is True
    assert (tmp_path / "state" / "restart-requested").exists()


def test_should_wait_to_restart_an_app_while_the_queue_has_work(tmp_path):
    s = sync_mod.Sync({"repos": [], "actions": {"app:example-app": {"kind": "command", "argv": ["x"], "when_quiet": True}}},
                      state_path=tmp_path / "state.json")
    s.queue_jobs = lambda: [{"state": "queued"}]
    s.state["pending"] = ["app:example-app"]
    s.run_pending()
    assert s.state["pending"] == ["app:example-app"]


def test_should_not_let_a_job_scheduled_for_later_hold_back_a_restart(tmp_path):
    s = sync_mod.Sync({"repos": [], "actions": {}}, state_path=tmp_path / "state.json")
    s.queue_jobs = lambda: [{"state": "queued", "not_before": time.time() + 3600}]
    assert s.quiet(include_queued=True)
    s.queue_jobs = lambda: [{"state": "queued", "not_before": time.time() - 1}]
    assert not s.quiet(include_queued=True)


def test_should_drop_engine_restarts_when_machine_queue_itself_restarts():
    s = sync_mod.Sync.__new__(sync_mod.Sync)
    s.cfg = {"actions": {"svc:machine-queue": {"kind": "service", "restarts_engines": True}}}
    s.state = {"pending": ["engine:example-app", "svc:machine-queue"]}
    s.state_path = Path("unused")
    s.do = lambda name: False
    s.save = lambda: None
    s.run_pending()
    assert s.state["pending"] == ["svc:machine-queue"]


def test_should_mirror_code_that_lives_on_this_machine_to_the_other_ones_copy(tmp_path):
    gpu_host, mac = tmp_path / "worker-svc", tmp_path / "mac-worker-svc"
    subprocess.run(["git", "init", "-q", "-b", "main", str(gpu_host)], check=True)
    commit(gpu_host, "app.py", "v1")
    subprocess.run(["git", "clone", "-q", str(gpu_host), str(mac)], check=True, capture_output=True)
    run(mac, "config", "receive.denyCurrentBranch", "updateInstead")
    commit(gpu_host, "app.py", "v2")
    cfg = {"repos": [{"name": "worker-svc", "path": str(gpu_host), "source": "local", "push_to": str(mac),
                      "rules": [{"paths": ["*.py"], "do": ["svc:worker-svc"]}]}], "actions": {}}
    s = sync_mod.Sync(cfg, state_path=tmp_path / "state.json")
    s.state["repos"]["worker-svc"] = {"deployed": run(gpu_host, "rev-parse", "HEAD~1")}
    s.check_repo(cfg["repos"][0])
    assert (mac / "app.py").read_text() == "v2"
    assert s.state["pending"] == ["svc:worker-svc"]


def test_should_not_overwrite_the_other_copy_while_work_is_in_progress_there(tmp_path):
    gpu_host, mac = tmp_path / "worker-svc", tmp_path / "mac-worker-svc"
    subprocess.run(["git", "init", "-q", "-b", "main", str(gpu_host)], check=True)
    commit(gpu_host, "app.py", "v1")
    subprocess.run(["git", "clone", "-q", str(gpu_host), str(mac)], check=True, capture_output=True)
    run(mac, "config", "receive.denyCurrentBranch", "updateInstead")
    (mac / "app.py").write_text("editing on the Mac")
    commit(gpu_host, "app.py", "v2")
    cfg = {"repos": [{"name": "worker-svc", "path": str(gpu_host), "source": "local", "push_to": str(mac), "rules": []}],
           "actions": {}}
    s = sync_mod.Sync(cfg, state_path=tmp_path / "state.json")
    s.check_repo(cfg["repos"][0])
    assert (mac / "app.py").read_text() == "editing on the Mac"
    assert "pushed" not in s.state["repos"]["worker-svc"]


def test_should_restart_a_project_through_services_sh_only_when_it_runs_here(tmp_path):
    project = tmp_path / "proj"
    project.mkdir()
    (project / "services.sh").write_text('echo "$1" >> calls.txt; [ "$1" != status ] || [ -f running ]\n')
    s = sync_mod.Sync({"repos": [], "actions": {}}, state_path=tmp_path / "state.json")
    s.queue_jobs = lambda: []
    assert s.service_restart({"path": str(project)}) is True
    assert (project / "calls.txt").read_text().split() == ["status"]
    (project / "running").touch()
    assert s.service_restart({"path": str(project)}) is True
    assert (project / "calls.txt").read_text().split() == ["status", "status", "restart"]


def test_should_skip_files_a_rule_excepts():
    rules = [{"paths": ["machine_queue/*"], "except": ["machine_queue/sync.py"], "do": ["svc:machine-queue"]},
             {"paths": ["machine_queue/sync.py"], "do": ["self"]}]
    assert sync_mod.changed_actions(rules, ["machine_queue/sync.py"]) == ["self"]
    assert sync_mod.changed_actions(rules, ["machine_queue/store.py", "machine_queue/sync.py"]) == ["svc:machine-queue", "self"]


def test_should_run_a_restart_the_queue_filed_and_refuse_unknown_names(tmp_path):
    sync_mod.DATA.mkdir()
    (sync_mod.DATA / "config.json").write_text(json.dumps({"engines": [{"name": "media-worker"}]}))
    cfg = {"repos": [], "actions": {"svc:media-app": {"kind": "service", "path": "x"}}}
    with pytest.raises(ValueError, match="svc:media-app"):
        sync_mod.request("svc:nope", "person:op", cfg)
    sync_mod.request("svc:media-app", "person:op", cfg)
    sync_mod.request("engine:media-worker", "person:op", cfg)
    assert sync_mod.NOW.exists()  # wakes the service
    s = sync_mod.Sync(cfg, state_path=tmp_path / "state.json")
    s.do = lambda name: False  # not quiet yet: stays pending
    s.once()
    assert s.state["pending"] == ["svc:media-app", "engine:media-worker"]
    assert not list(sync_mod.REQUESTS.glob("*.json"))
