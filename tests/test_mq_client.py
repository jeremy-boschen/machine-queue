"""mq_client and the mq command line against a live coordinator with the reference echo engine."""
import json
import sys
from pathlib import Path

import pytest

sys.path[:0] = [str(Path(__file__).resolve().parent.parent / "sdk")]

import mq_client  # noqa: E402
from mq_client import __main__ as mq_cli  # noqa: E402
from test_sdk import coordinator, start_engine, stop_engine  # noqa: E402,F401


@pytest.fixture
def queue(coordinator):  # noqa: F811
    engine, thread = start_engine(coordinator)
    yield mq_client.connect({"server": coordinator["url"], "token": coordinator["operator"]}), coordinator
    stop_engine(engine, thread)


def test_should_return_text_and_saved_outputs_and_ack_when_a_call_succeeds(queue, tmp_path):
    q, c = queue
    result = q.call("test_echo", {"text": "hello there"}, dest=tmp_path, purpose="mq_client behaviour test")
    assert result.text == "hello there"
    assert result.outputs["text"].read_text() == "hello there"
    assert c["store"].get(result.id)["acked"]


def test_should_raise_job_failed_with_the_engine_error_when_the_job_fails(queue):
    q, _ = queue
    with pytest.raises(mq_client.JobFailed, match="failure requested by payload") as failed:
        q.call("test_echo", {"text": "x", "fail": True}, purpose="mq_client behaviour test")
    assert failed.value.job["state"] == "failed"


def test_should_return_the_job_without_waiting_when_asked(queue):
    q, _ = queue
    job = q.call("test_echo", {"text": "later"}, wait=False, purpose="mq_client behaviour test")
    assert q.wait(job["id"])["state"] == "succeeded"
    assert q.text(job["id"]) == "later"


def test_should_cancel_a_running_job(queue):
    q, _ = queue
    job = q.submit("test_echo", {"text": "slow", "delay_seconds": 30}, purpose="mq_client behaviour test")
    q.wait(job["id"], stop=lambda s: s["state"] == "running", timeout=20)
    assert q.cancel(job["id"], wait_seconds=30)["state"] == "cancelled"


def test_should_name_every_artifact_of_a_role_apart_when_fetching(queue, tmp_path):
    q, _ = queue
    job = q.call("test_echo", {"text": "a", "large_bytes": 2048}, keep=True, purpose="mq_client behaviour test")
    saved = q.fetch(job.id, tmp_path)
    assert set(saved) == {"text", "data"} and saved["data"].stat().st_size == 2048


def test_should_prefer_the_recipe_text_when_a_job_has_one():
    job = {"id": "j", "result": {"recipe": {"text": "from recipe"}, "artifacts": []}}
    assert mq_client.Queue(mq_client.Machines(None)).text(job) == "from recipe"


def test_should_read_the_config_file_named_by_the_environment(tmp_path, monkeypatch):
    cfg = tmp_path / "client.json"
    cfg.write_text(json.dumps({"server": "http://127.0.0.1:1", "token": "t"}))
    monkeypatch.setenv("MQ_CLIENT_CONFIG", str(cfg))
    q = mq_client.connect()
    assert q.machines.own.server == "http://127.0.0.1:1" and q.machines.gateway is None


def test_should_call_a_tool_from_the_command_line_with_typed_fields(queue, monkeypatch, capsys, tmp_path):
    q, c = queue
    cfg = tmp_path / "client.json"
    cfg.write_text(json.dumps({"server": c["url"], "token": c["operator"]}))
    monkeypatch.setenv("MQ_CLIENT_CONFIG", str(cfg))
    assert mq_cli.main(["call", "test_echo", "--field", "text=hi from the shell", "--field", "delay_seconds=0"]) == 0
    assert capsys.readouterr().out.strip() == "hi from the shell"
    assert mq_cli.main(["call", "test_echo", "--field", "text=x", "--field", "fail=true"]) == 1
