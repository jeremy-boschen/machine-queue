import hashlib
import io
import json
import sys
import tarfile
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parent.parent
sys.path[:0] = [str(ROOT / "engines"), str(ROOT / "sdk")]

import checksum_engine as ce  # noqa: E402
from mq_engine import TaskFailed  # noqa: E402


def bundle(path, files, manifest=None):
    manifest = manifest or {r: {"sha256": hashlib.sha256(b).hexdigest(), "bytes": len(b)} for r, b in files.items()}
    data = json.dumps({"files": manifest}, sort_keys=True).encode()
    with tarfile.open(path, "w") as tar:
        info = tarfile.TarInfo("MANIFEST.json"); info.size = len(data)
        tar.addfile(info, io.BytesIO(data))
        for r, b in files.items():
            info = tarfile.TarInfo(r); info.size = len(b)
            tar.addfile(info, io.BytesIO(b))
    return path


def test_archive_should_store_verified_files_and_restore_them(tmp_path):
    files = {"a.mp4": b"video" * 1000, "sub/b.png": b"png" * 10}
    receipt = ce.archive_bundle(bundle(tmp_path / "b.tar", files), tmp_path / "root", "proj/out", tmp_path / "stage")
    assert receipt["verified"] and receipt["files"] == 2 and receipt["stored"] == 2
    assert (tmp_path / "root/proj/out/sub/b.png").read_bytes() == files["sub/b.png"]
    assert not (tmp_path / "stage").exists()
    tars = ce.restore_bundles(tmp_path / "root", "proj/out", None, tmp_path / "back", limit=100)
    assert len(tars) == 2                                          # split by the size limit
    got = {}
    for t in tars:
        with tarfile.open(t) as tar:
            got.update({m.name: tar.extractfile(m).read() for m in tar.getmembers() if m.name != "MANIFEST.json"})
    assert got == files
    one = ce.restore_bundles(tmp_path / "root", "proj/out", ["a.mp4"], tmp_path / "one")
    with tarfile.open(one[0]) as tar:
        assert sorted(tar.getnames()) == ["MANIFEST.json", "a.mp4"]


def test_archive_should_be_repeatable_and_refuse_a_different_file(tmp_path):
    root = tmp_path / "root"
    ce.archive_bundle(bundle(tmp_path / "1.tar", {"a": b"one"}), root, "p", tmp_path / "s")
    again = ce.archive_bundle(bundle(tmp_path / "2.tar", {"a": b"one"}), root, "p", tmp_path / "s")
    assert again["already_there"] == 1 and again["stored"] == 0
    with pytest.raises(TaskFailed, match="different content"):
        ce.archive_bundle(bundle(tmp_path / "3.tar", {"a": b"two", "b": b"new"}), root, "p", tmp_path / "s")
    assert not (root / "p/b").exists()                             # nothing moved when one file conflicts


def test_archive_should_refuse_bad_bundles(tmp_path):
    root = tmp_path / "root"
    wrong = {"a": {"sha256": "0" * 64, "bytes": 3}}
    with pytest.raises(TaskFailed, match="does not match"):
        ce.archive_bundle(bundle(tmp_path / "1.tar", {"a": b"one"}, wrong), root, "p", tmp_path / "s")
    with pytest.raises(TaskFailed, match="unsafe"):
        ce.archive_bundle(bundle(tmp_path / "2.tar", {"../x": b"one"}), root, "p", tmp_path / "s")
    with pytest.raises(TaskFailed, match="unsafe"):
        ce.archive_bundle(bundle(tmp_path / "3.tar", {"a": b"one"}), root, "../p", tmp_path / "s")
    assert not (root / "p").exists()


def test_restore_should_refuse_a_damaged_archive(tmp_path):
    root = tmp_path / "root"
    ce.archive_bundle(bundle(tmp_path / "1.tar", {"a": b"one"}), root, "p", tmp_path / "s")
    (root / "p/a").write_bytes(b"rot")
    with pytest.raises(TaskFailed, match="no longer matches"):
        ce.restore_bundles(root, "p", None, tmp_path / "back")


def test_archive_tasks_should_register_only_with_an_archive_root(monkeypatch, tmp_path):
    monkeypatch.delenv("MQ_ARCHIVE_ROOT", raising=False)
    monkeypatch.setattr(ce.platform, "system", lambda: "Darwin")
    assert [t.task for t in ce.task_types()] == ["file.checksum@1"]
    monkeypatch.setenv("MQ_ARCHIVE_ROOT", str(tmp_path))
    assert [t.task for t in ce.task_types()] == ["file.checksum@1", "file.archive@1", "file.restore@1"]


class FakeQueue:
    """Runs file.archive / file.restore in-process, as WORKER-GPU's engine would."""

    def __init__(self, root, work, break_archive=False):
        self.root, self.work, self.jobs, self.acked, self.break_archive = root, work, {}, [], break_archive

    def call(self, tool, payload, files=None, wait=False, **fields):
        jid = f"fake:{len(self.jobs)}"
        out = self.work / jid.replace(":", "-")
        out.mkdir(parents=True)
        try:
            if tool == "file_archive":
                if self.break_archive:
                    raise TaskFailed("disk full")
                r = ce.archive_bundle(files["bundle"], self.root, payload["path"], out / "stage")
                (out / "receipt.json").write_text(json.dumps(r))
                arts = {"receipt": out / "receipt.json"}
            else:
                arts = {f"bundle-{i}": p for i, p in enumerate(ce.restore_bundles(self.root, payload["path"], payload.get("files"), out))}
            self.jobs[jid] = {"id": jid, "state": "succeeded", "arts": arts}
        except TaskFailed as e:
            self.jobs[jid] = {"id": jid, "state": "failed", "result": {"error": str(e)}, "arts": {}}
        return {"id": jid}

    def wait(self, jid):
        return self.jobs[jid]

    def fetch(self, state, dest, roles=None):
        import shutil
        Path(dest).mkdir(parents=True, exist_ok=True)
        saved = {}
        for k, p in state["arts"].items():
            if roles and k.split("-")[0] not in roles:
                continue
            saved[k] = Path(dest) / f"{state['id'].replace(':', '-')}-{p.name}"
            shutil.copy(p, saved[k])
        return saved

    def ack(self, jid):
        self.acked.append(jid)


def client(monkeypatch, tmp_path, **kw):
    import mq_archive
    base = tmp_path / "projects"
    monkeypatch.setattr(mq_archive, "BASE", base.resolve() if base.exists() else base)
    q = FakeQueue(tmp_path / "E-archive", tmp_path / "engine", **kw)
    monkeypatch.setattr(mq_archive.mq_client, "connect", lambda: q)
    return mq_archive, base, q


def test_client_should_archive_then_restore_a_folder(monkeypatch, tmp_path):
    base = tmp_path / "projects"
    out = base / "proj/renders/take1"
    (out / "frames").mkdir(parents=True)
    (out / "clip.mp4").write_bytes(b"v" * 5000)
    (out / "frames/f1.png").write_bytes(b"p" * 50)
    (out / ".DS_Store").write_bytes(b"x")
    mqa, base, q = client(monkeypatch, tmp_path)
    mqa.BASE = base.resolve()
    mqa.put([out])
    stub = json.loads((out / "ARCHIVED.json").read_text())
    assert sorted(stub["files"]) == ["clip.mp4", "frames/f1.png"] and stub["path"] == "proj/renders/take1"
    assert not (out / "clip.mp4").exists() and not (out / "frames").exists() and (out / ".DS_Store").exists()
    assert (tmp_path / "E-archive/proj/renders/take1/frames/f1.png").read_bytes() == b"p" * 50
    assert q.acked and not list((base / "proj/.tmp/archive").glob("*.tar"))
    mqa.get([out / "frames/f1.png"])                               # one file back
    assert (out / "frames/f1.png").read_bytes() == b"p" * 50
    assert sorted(json.loads((out / "ARCHIVED.json").read_text())["files"]) == ["clip.mp4"]
    mqa.get([base / "proj/renders"])                               # the rest, from a parent folder
    assert (out / "clip.mp4").read_bytes() == b"v" * 5000 and not (out / "ARCHIVED.json").exists()


def test_client_should_delete_nothing_when_the_archive_fails(monkeypatch, tmp_path):
    base = tmp_path / "projects"
    out = base / "proj/out"
    out.mkdir(parents=True)
    (out / "clip.mp4").write_bytes(b"v" * 500)
    mqa, base, q = client(monkeypatch, tmp_path, break_archive=True)
    mqa.BASE = base.resolve()
    mqa.put([out])
    assert (out / "clip.mp4").read_bytes() == b"v" * 500 and not (out / "ARCHIVED.json").exists() and not q.acked
