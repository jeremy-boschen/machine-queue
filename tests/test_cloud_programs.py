import io
import json
import sys
from pathlib import Path
from types import SimpleNamespace

import pytest

ROOT = Path(__file__).resolve().parent.parent
sys.path[:0] = [str(ROOT / "sdk"), str(ROOT)]
from machine_queue import programs  # noqa: E402
from mq_engine import Cancelled, TaskFailed, Uncertain  # noqa: E402
from engines.modal_backend import programs as cloud_programs  # noqa: E402
from engines.modal_backend.core import Ledger  # noqa: E402
from tests.test_programs import FakeJob, make_release  # noqa: E402


class Volume:
    files = {}

    def __init__(self, name):
        self.name = name

    def read_file(self, path):
        key = (self.name, path.lstrip("/"))
        if key not in Volume.files:
            raise FileNotFoundError(path)
        return [Volume.files[key]]

    def batch_upload(self, force=False):
        vol = self

        class Batch:
            def __enter__(self): return self
            def __exit__(self, *a): pass
            def put_file(self, src, remote):
                data = src.read() if hasattr(src, "read") else Path(src).read_bytes()
                Volume.files[(vol.name, remote.lstrip("/"))] = data
        return Batch()

    def listdir(self, prefix, recursive=False):
        p = prefix.lstrip("/") + "/"
        return [SimpleNamespace(path=k, type=SimpleNamespace(name="FILE")) for (n, k) in Volume.files if n == self.name and k.startswith(p)]

    def read_only(self):
        return self

    def reload(self):
        raise RuntimeError("reload() can only be called from within a running function")   # as Modal, outside a function

    def remove_file(self, path, recursive=False):
        for key in [k for k in Volume.files if k[0] == self.name and k[1].startswith(path.lstrip("/"))]:
            del Volume.files[key]


class Sandbox:
    created = []

    def __init__(self, argv, kw, outcome):
        self.argv, self.kw, self.outcome, self.object_id = argv, kw, outcome, f"sb-{len(Sandbox.created)}"
        self.returncode, self.terminated = None, False
        self.stdout = iter(['{"mq": "progress", "message": "Run a", "current": 0, "total": 1}\n', "hello\n"])
        self.stderr = io.StringIO("")

    def poll(self):
        if self.terminated:
            return -9
        if self.returncode is None and self.outcome != "running":
            self.finish()
        return self.returncode

    def finish(self):
        request = json.loads(Volume.files[(cloud_programs.JOBS, self.argv[4][len("/job/"):])])
        job = json.loads(Volume.files[(cloud_programs.JOBS, request["argv"][-1][len("/job/"):])])
        for run in job["runs"]:
            out = run["out"][len("/job/"):]
            if self.outcome == "ok":
                Volume.files[(cloud_programs.JOBS, out + "/out.txt")] = b"HELLO"
            Volume.files[(cloud_programs.JOBS, out + "/report.json")] = json.dumps({"ok": self.outcome == "ok", "error": "no face"}).encode()
        self.returncode = 0

    def terminate(self):
        self.terminated = True


def fake_modal(outcome="ok", fail_create=False):
    def create(*argv, **kw):
        if fail_create:
            raise ConnectionError("lost response")
        sb = Sandbox(argv, kw, outcome)
        Sandbox.created.append(sb)
        return sb
    return SimpleNamespace(
        Volume=SimpleNamespace(from_name=lambda name, **kw: Volume(name)),
        Sandbox=SimpleNamespace(create=create, from_id=lambda i: next(s for s in Sandbox.created if s.object_id == i)),
        App=SimpleNamespace(lookup=lambda *a, **kw: "app"),
        Image=SimpleNamespace(from_id=lambda i: i, debian_slim=lambda **kw: "slim"))


@pytest.fixture
def setup(tmp_path):
    Volume.files, Sandbox.created = {}, []
    folder = make_release(tmp_path)
    spec = json.loads((folder / "release.json").read_text())
    spec["targets"]["linux-x86_64"]["base_image"] = "python:3.10-slim@sha256:" + "e" * 64
    spec["models"] = []
    (folder / "release.json").write_text(json.dumps(spec))
    release = programs.Release(folder)
    programs.approve(release, "tester", "fine")
    state = tmp_path / "state"
    (state / "programs").mkdir(parents=True)
    (state / "programs" / "images.json").write_text(json.dumps({cloud_programs.image_key(release): {"image_id": "im-1"}}))
    return tmp_path, state


def cloud(state, tmp, modal):
    return cloud_programs.CloudPrograms(state, Ledger(state / "budget.sqlite", allowance=20.0), modal, folder=tmp / "programs")


def job(tmp, **spec):
    src = tmp / "input1"
    src.write_text("hello")
    work = tmp / ("work-" + str(len(Sandbox.created)))
    work.mkdir(exist_ok=True)
    j = FakeJob(work, {"release": "demo", "smoke": True, "inputs": {"text": "input1"}, "input_names": {"input1": "in.txt"}}, {"input1": src})
    j.id = "11111111-1111-1111-1111-111111111111"
    j.spec = {"pool": "modal-render", "timeout_seconds": 600, "cost_cap_cents": 200, **spec}
    j.cost = None
    j.check = lambda: None
    j.wait = lambda s: False
    j.report_cost = lambda c: setattr(j, "cost", c)
    return j


def test_paid_pool_and_timeout_are_required_but_no_agent_cap(setup):
    tmp, state = setup
    c = cloud(state, tmp, fake_modal())
    with pytest.raises(TaskFailed, match="modal-render"):
        c.run(job(tmp, pool="worker-gpu"))
    with pytest.raises(TaskFailed, match="timeout_seconds"):
        c.run(job(tmp, timeout_seconds=None))
    assert Sandbox.created == []
    c.run(job(tmp, cost_cap_cents=None))   # no agent cost caps needed
    assert len(Sandbox.created) == 1


def test_sandbox_runs_blocked_and_bounded_and_outputs_come_back_checked(setup):
    tmp, state = setup
    j = job(tmp)
    result = cloud(state, tmp, fake_modal()).run(j)
    sb = Sandbox.created[0]
    assert sb.kw["block_network"] is True and sb.kw["timeout"] == 600 and sb.kw["gpu"] == "L40S"
    assert set(sb.kw["volumes"]) == {"/models", "/job"}
    request = json.loads(Volume.files[(cloud_programs.JOBS, j.id + "/request.json")])
    assert any(p.endswith("/release/entry.py") for p in request["check"]) and any(p.endswith("/in/input1/in.txt") for p in request["check"])
    assert request["env"]["HF_HUB_OFFLINE"] == "1"
    assert result["runs"]["run"]["ok"] and result["network_at_run_time"] == "blocked"
    assert [(a[0], a[1]) for a in j.artifacts] == [("out.txt", "text"), ("report.json", "report")]
    assert j.cost is None   # no estimated cost; Modal billing is the figure
    assert ("Run a", 0, 1) in j.progress_reports


def test_lost_submission_is_uncertain_and_never_resubmitted(setup):
    tmp, state = setup
    with pytest.raises(Uncertain):
        cloud(state, tmp, fake_modal(fail_create=True)).run(job(tmp))
    with pytest.raises(Uncertain, match="never resubmitted"):
        cloud(state, tmp, fake_modal()).run(job(tmp))
    assert Sandbox.created == []
    assert Ledger(state / "budget.sqlite", allowance=20.0).summary()["reserved_usd"] > 0


def test_restart_follows_the_saved_sandbox(setup):
    tmp, state = setup
    c = cloud(state, tmp, fake_modal())
    c.run(job(tmp))
    (state / "programs" / f"job-{job(tmp).id}.json").write_text(json.dumps({"sandbox_id": "sb-0", "release": "demo", "local_submit": 1}))
    c.recover(job(tmp))
    assert len(Sandbox.created) == 1


def test_cancel_waits_for_the_sandbox_to_stop(setup):
    tmp, state = setup
    j = job(tmp)
    j.cancelled = True
    with pytest.raises(Cancelled):
        cloud(state, tmp, fake_modal(outcome="running")).run(j)
    assert Sandbox.created[0].terminated


def test_a_run_reported_failed_fails_the_job(setup):
    tmp, state = setup
    j = job(tmp)
    with pytest.raises(TaskFailed, match="no face"):
        cloud(state, tmp, fake_modal(outcome="noface")).run(j)
    assert [a[1] for a in j.artifacts] == ["report"]


def test_unmeasured_release_needs_smoke_and_unbuilt_release_is_not_offered(setup):
    tmp, state = setup
    c = cloud(state, tmp, fake_modal())
    j = job(tmp)
    j.payload.pop("smoke")
    with pytest.raises(TaskFailed, match="smoke"):
        c.run(j)
    (state / "programs" / "images.json").write_text("{}")
    assert c.offer()["narrow"]["properties"]["release"]["enum"] == ["(none built)"]


def test_cleanup_waits_an_hour_after_verified_import(setup, monkeypatch):
    tmp, state = setup
    c = cloud(state, tmp, fake_modal())
    j = job(tmp)
    c.run(j)
    c.cleanup_retrieved()
    assert any(k[1].startswith(j.id) for k in Volume.files)
    c.cleanup_retrieved(grace=0)
    assert not any(k[1].startswith(j.id) for k in Volume.files)


class FakeImage:
    def __init__(self, steps=()): self.steps = list(steps)
    def run_commands(self, *c): return FakeImage(self.steps + [("run", c)])
    def add_local_file(self, local, remote, copy=False): return FakeImage(self.steps + [("add", str(local), remote, copy)])
    def env(self, e): return FakeImage(self.steps + [("env", e)])


def data_release(tmp_path, payload=b"training data"):
    import hashlib
    folder = make_release(tmp_path)
    spec = json.loads((folder / "release.json").read_text())
    spec["targets"] = {"linux-x86_64": {**spec["targets"]["linux-x86_64"], "base_image": "python:3.10-slim@sha256:" + "e" * 64}}
    spec["models"] = []
    spec.pop("source")
    spec["data"] = [{"path": "set/small-00.npz", "bytes": len(payload), "sha256": hashlib.sha256(payload).hexdigest()}]
    (folder / "release.json").write_text(json.dumps(spec))
    data = tmp_path / "data" / "set"
    data.mkdir(parents=True)
    (data / "small-00.npz").write_bytes(payload)
    return programs.Release(folder), tmp_path / "data"


def test_data_is_baked_into_the_image_after_a_hash_check_and_named_in_the_job(tmp_path):
    release, data_dir = data_release(tmp_path)
    modal = SimpleNamespace(Image=SimpleNamespace(from_registry=lambda ref: FakeImage([("from", ref)])))
    image = cloud_programs.build_image_definition(modal, release, data_dir)
    assert ("add", str(data_dir / "set" / "small-00.npz"), "/opt/program/data/set/small-00.npz", True) in image.steps
    assert not any("git -C /opt/program/src fetch" in " ".join(s[1]) for s in image.steps if s[0] == "run")
    with pytest.raises(programs.ReleaseError, match="give --data-dir"):
        cloud_programs.build_image_definition(modal, release, None)
    (data_dir / "set" / "small-00.npz").write_bytes(b"training dat4")
    with pytest.raises(programs.ReleaseError, match="sha256 differ"):
        cloud_programs.build_image_definition(modal, release, data_dir)
    facts = programs.review_facts(release)
    assert facts["source"] is None and facts["data"] and any("bake 1 data files" in b for b in facts["build"])


def test_data_changes_the_image_key_and_is_cloud_only(tmp_path):
    release, _ = data_release(tmp_path / "a")
    other, _ = data_release(tmp_path / "b", b"other data!!!")
    assert cloud_programs.image_key(release) != cloud_programs.image_key(other)
    spec = json.loads((release.folder / "release.json").read_text())
    spec["targets"]["windows-x86_64"] = {"lock": spec["targets"]["linux-x86_64"]["lock"]}
    with pytest.raises(programs.ReleaseError, match="only the linux"):
        programs.validate(spec)


def test_a_data_release_job_file_names_the_data_folder(tmp_path):
    release, _ = data_release(tmp_path)
    programs.approve(release, "tester", "fine")
    state = tmp_path / "state"
    (state / "programs").mkdir(parents=True)
    (state / "programs" / "images.json").write_text(json.dumps({cloud_programs.image_key(release): {"image_id": "im-1"}}))
    c = cloud(state, tmp_path, fake_modal())
    j = job(tmp_path)
    request, uploads = c.request(j, release, "main", release.entry("main"),
                                 programs.plan_runs(release, {**j.payload, "entry": "main"}, set(j.inputs)))
    assert json.loads((j.work_dir / "job.json").read_text())["data"] == "/opt/program/data"


def test_a_release_may_ask_for_a_larger_sandbox_and_the_hold_prices_it(tmp_path):
    folder = make_release(tmp_path)
    spec = json.loads((folder / "release.json").read_text())
    spec["resources"].update(cloud_cpu=8, cloud_memory_gib=48)
    (folder / "release.json").write_text(json.dumps(spec))
    r = programs.Release(folder)
    assert cloud_programs.sandbox_size(r) == ((8, 8), (48 * 1024, 48 * 1024))
    assert cloud_programs.admission_usd("L40S", 3600, 8, 48) > cloud_programs.admission_usd("L40S", 3600)
    default = programs.Release(make_release(tmp_path, name="plain"))
    assert cloud_programs.sandbox_size(default) == ((2, 4), (16384, 32768))
    for bad in ({"cloud_cpu": 0}, {"cloud_cpu": 64}, {"cloud_memory_gib": "48"}, {"cloud_cpu": True}):
        spec2 = dict(spec, resources={"device": "cpu", **bad})
        (folder / "release.json").write_text(json.dumps(spec2))
        with pytest.raises(programs.ReleaseError):
            programs.Release(folder)
