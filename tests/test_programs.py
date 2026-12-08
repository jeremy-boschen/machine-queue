import json
import sys
import tarfile
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parent.parent
sys.path[:0] = [str(ROOT / "sdk"), str(ROOT), str(ROOT / "engines")]
from machine_queue import programs  # noqa: E402
from mq_engine import TaskFailed  # noqa: E402

LOCK = "tiny==1.0 \\\n    --hash=sha256:" + "a" * 64 + "\n"
ENTRY = r'''
import json, sys
job = json.load(open(sys.argv[1]))
for i, run in enumerate(job["runs"]):
    print(json.dumps({"mq": "progress", "message": "run " + run["id"], "current": i, "total": len(job["runs"])}), flush=True)
    text = open(run["inputs"]["text"]).read()
    ok = run["args"].get("word") != "fail"
    if ok:
        open(run["out"] + "/out.txt", "w").write(text.upper() + run["args"].get("word", ""))
        import os
        os.makedirs(run["out"] + "/frames", exist_ok=True)
        for f in range(3):
            open(run["out"] + "/frames/%03d.txt" % f, "w").write(str(f))
    json.dump({"ok": ok, "error": None if ok else "no face", "models": job["models"]}, open(run["out"] + "/report.json", "w"))
print("plain log line")
'''


def make_release(tmp, name="demo", entry=ENTRY):
    folder = tmp / "programs" / name
    folder.mkdir(parents=True)
    (folder / "entry.py").write_text(entry)
    (folder / "lock.txt").write_text(LOCK)
    spec = {"version": 1, "name": name, "python": "3.10",
            "source": {"repo": "https://github.com/example/demo", "commit": "b" * 40},
            "files": ["entry.py"], "targets": {"windows-x86_64": {"lock": "lock.txt"}, "linux-x86_64": {"lock": "lock.txt"}},
            "models": [{"path": "w/model.bin", "bytes": 3, "sha256": "c" * 64,
                        "url": "https://huggingface.co/org/repo/resolve/" + "d" * 40 + "/model.bin"}],
            "resources": {"device": "cpu"},
            "entries": {"main": {"script": "entry.py", "max_runs": 4,
                                 "inputs": {"text": {"mime": ["text/plain"]}},
                                 "args": {"additionalProperties": False, "properties": {"word": {"type": "string"}}},
                                 "outputs": {"text": {"file": "out.txt", "mime": "text/plain"},
                                             "frames": {"dir": "frames", "required": False},
                                             "report": {"file": "report.json", "mime": "application/json", "report": True}}}}}
    (folder / "release.json").write_text(json.dumps(spec))
    return folder


def test_release_validation_refuses_unpinned_sources(tmp_path):
    folder = make_release(tmp_path)
    spec = json.loads((folder / "release.json").read_text())
    for change, msg in [({"source": {"repo": "https://github.com/x/y", "commit": "main"}}, "commit"),
                        ({"models": [{**spec["models"][0], "url": "https://huggingface.co/o/r/resolve/main/m"}]}, "url"),
                        ({"models": [{**spec["models"][0], "path": "../escape"}]}, "unsafe"),
                        ({"indexes": ["https://evil.example/simple"]}, "allowed build host")]:
        with pytest.raises(programs.ReleaseError, match=msg):
            programs.validate({**spec, **change})


def test_lock_must_pin_with_hashes():
    assert programs.lock_packages(LOCK) == [("tiny", "1.0", 1)]
    with pytest.raises(programs.ReleaseError, match="without hashes"):
        programs.lock_packages("tiny==1.0\n")
    with pytest.raises(programs.ReleaseError, match="only name==version"):
        programs.lock_packages("git+https://github.com/x/y \\\n    --hash=sha256:" + "a" * 64)
    with pytest.raises(programs.ReleaseError, match="exact pin"):
        programs.lock_packages("tiny>=1 \\\n    --hash=sha256:" + "a" * 64)


def test_script_change_is_new_identity_but_same_environment(tmp_path):
    folder = make_release(tmp_path)
    before = programs.Release(folder)
    (folder / "entry.py").write_text(ENTRY + "\n# edited\n")
    after = programs.Release(folder)
    assert before.identity != after.identity
    assert before.env_key("linux-x86_64") == after.env_key("linux-x86_64")


def test_only_an_approved_identity_counts_as_reviewed(tmp_path):
    folder = make_release(tmp_path)
    release = programs.Release(folder)
    assert not release.reviewed()
    programs.approve(release, "tester", "fine")
    assert programs.Release(folder).reviewed()
    (folder / "entry.py").write_text(ENTRY + "\n# edited after review\n")
    assert not programs.Release(folder).reviewed()


def test_review_facts_flag_network_calls_in_entry(tmp_path):
    folder = make_release(tmp_path, entry=ENTRY + "\nimport urllib.request\nurllib.request.urlopen('x')\n")
    facts = programs.review_facts(programs.Release(folder))
    assert any("network" in w for w in facts["warnings"])
    assert "blocked" in facts["run_network"]


def test_plan_runs_merges_args_and_refuses_unknowns(tmp_path):
    release = programs.Release(make_release(tmp_path))
    runs = programs.plan_runs(release, {"entry": "main", "args": {"word": "x"}, "inputs": {"text": "input1"},
                                        "runs": [{"id": "a"}, {"id": "b", "args": {"word": "y"}}]}, {"input1"})
    assert [(r["id"], r["args"]["word"], r["inputs"]) for r in runs] == [("a", "x", {"text": "input1"}), ("b", "y", {"text": "input1"})]
    with pytest.raises(programs.ReleaseError, match="Additional properties"):
        programs.plan_runs(release, {"entry": "main", "args": {"nope": 1}, "inputs": {"text": "input1"}}, {"input1"})
    with pytest.raises(programs.ReleaseError, match="did not upload"):
        programs.plan_runs(release, {"entry": "main", "inputs": {"text": "input2"}}, {"input1"})
    with pytest.raises(programs.ReleaseError, match="missing inputs"):
        programs.plan_runs(release, {"entry": "main"}, {"input1"})
    with pytest.raises(programs.ReleaseError, match="entry allows 4"):
        programs.plan_runs(release, {"entry": "main", "inputs": {"text": "input1"}, "runs": [{"id": str(i)} for i in range(5)]}, {"input1"})


def test_progress_lines_are_recognised():
    assert programs.progress_line('{"mq": "progress", "message": "m", "current": 1, "total": 2}') == {"message": "m", "current": 1, "total": 2}
    assert programs.progress_line('{"mq": "other"}') is None
    assert programs.progress_line("not json {") is None


def test_dir_outputs_become_bundles_with_a_manifest(tmp_path):
    folder = tmp_path / "frames"
    folder.mkdir()
    for i in range(5):
        (folder / f"{i}.bin").write_bytes(bytes([i]) * 10)
    paths = programs.bundle_dir(folder, sorted(folder.iterdir()), tmp_path / "out", limit=25)
    assert len(paths) == 3
    seen = {}
    for p in paths:
        with tarfile.open(p) as tar:
            names = tar.getnames()
            assert names[0] == "MANIFEST.json"
            seen.update(json.load(tar.extractfile("MANIFEST.json"))["files"])
    assert sorted(seen) == [f"{i}.bin" for i in range(5)]


# ---- the local engine -------------------------------------------------------------------------------------

class FakeJob:
    def __init__(self, work, payload, inputs):
        self.payload, self.work_dir, self.cancelled, self.abort_reason = payload, work, False, None
        self.inputs = inputs
        self.logs, self.progress_reports, self.artifacts = [], [], []

    def input_path(self, slot):
        return self.inputs[slot]

    def log(self, line):
        self.logs.append(line)

    def log_text(self):
        return "\n".join(self.logs)

    def progress(self, message, **kw):
        self.progress_reports.append((message, kw.get("current"), kw.get("total")))

    def artifact(self, path, role, mime, **meta):
        self.artifacts.append((Path(path).name, role, mime, meta))


@pytest.fixture
def runner(tmp_path, monkeypatch):
    import program_engine
    folder = make_release(tmp_path)
    release = programs.Release(folder)
    programs.approve(release, "tester", "fine")
    paths = programs.layout(release, "linux-x86_64", tmp_path / "root", tmp_path / "models")
    (paths["source"] / ".mq").mkdir(parents=True)
    (paths["source"] / ".mq" / "entry.py").write_text(ENTRY)
    paths["models"].mkdir(parents=True)
    (paths["models"] / ".verified.json").write_text(json.dumps({"w/model.bin": "c" * 64}))
    paths["built"].write_text(json.dumps({"identity": release.identity, "python": sys.executable, "source": str(paths["source"]),
                                          "models": str(paths["models"])}))
    monkeypatch.setattr(program_engine, "gpu_facts", lambda: {})
    args = type("A", (), {"target": "linux-x86_64", "root": str(tmp_path / "root"), "models_root": str(tmp_path / "models"),
                          "releases": str(tmp_path / "programs"), "tool": []})
    return program_engine.Runner(args), folder


def job_for(tmp_path, payload):
    src = tmp_path / "input1"
    src.write_text("hello")
    work = tmp_path / "work"
    work.mkdir(exist_ok=True)
    return FakeJob(work, payload, {"input1": src})


def test_engine_offers_only_reviewed_built_releases(runner):
    r, folder = runner
    assert r.offer()["narrow"]["properties"]["release"]["enum"] == ["demo"]
    (folder / "entry.py").write_text(ENTRY + "\n# unreviewed edit\n")
    assert r.offer()["narrow"]["properties"]["release"]["enum"] == ["(none built)"]


def test_unmeasured_release_takes_only_smoke_calls(runner, tmp_path):
    r, _ = runner
    with pytest.raises(TaskFailed, match="smoke"):
        r.run(job_for(tmp_path, {"release": "demo", "inputs": {"text": "input1"}}))


def test_engine_runs_batch_streams_progress_and_returns_checked_outputs(runner, tmp_path):
    r, _ = runner
    job = job_for(tmp_path, {"release": "demo", "smoke": True, "inputs": {"text": "input1"}, "input_names": {"input1": "in.txt"},
                             "runs": [{"id": "a", "args": {"word": "!"}}, {"id": "b"}]})
    result = r.run(job)
    assert set(result["runs"]) == {"a", "b"} and result["runs"]["a"]["ok"]
    assert result["runs"]["a"]["models"].endswith("demo")
    names = [(a[0], a[1], a[3]["run"]) for a in job.artifacts]
    assert ("out.txt", "text", "a") in names and ("report.json", "report", "b") in names
    assert sum(1 for a in job.artifacts if a[1] == "frames") == 2
    assert all(len(a[3]["sha256"]) == 64 for a in job.artifacts)
    assert ("run a", 0, 2) in job.progress_reports
    assert "plain log line" in job.logs
    assert (tmp_path / "work" / "in" / "input1" / "in.txt").read_text() == "hello"


def test_a_run_reported_failed_fails_the_job_but_keeps_outputs(runner, tmp_path):
    r, _ = runner
    job = job_for(tmp_path, {"release": "demo", "smoke": True, "inputs": {"text": "input1"},
                             "runs": [{"id": "good"}, {"id": "bad", "args": {"word": "fail"}}]})
    with pytest.raises(TaskFailed, match="bad: no face"):
        r.run(job)
    assert any(a[3]["run"] == "good" and a[1] == "text" for a in job.artifacts)


def test_pinned_identity_must_match(runner, tmp_path):
    r, _ = runner
    with pytest.raises(TaskFailed, match="identity"):
        r.run(job_for(tmp_path, {"release": "demo", "smoke": True, "identity": "e" * 64, "inputs": {"text": "input1"}}))
