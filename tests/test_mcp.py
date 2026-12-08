import base64
import io
import json

import anyio
import pytest
from fastapi.testclient import TestClient
from mcp.shared.memory import create_connected_server_and_client_session
from PIL import Image

from machine_queue.tools import shape_job, task_tools
from machine_queue.mcp_server import Bridge, build_server, watch_registry
from machine_queue.models import EngineRegistration
from machine_queue.server import create_app
from machine_queue.store import Store

SCHEMA = {"type": "object", "properties": {"prompt": {"type": "string"}, "style": {"$ref": "#/$defs/style"}},
          "required": ["prompt"], "additionalProperties": False,
          "$defs": {"style": {"enum": ["photo", "sketch"]}}}


@pytest.fixture
def env(tmp_path):
    store = Store(tmp_path / "q.sqlite", {"blob_dir": tmp_path / "blobs", "ssh_target": "operator@worker-gpu.example.internal", "inline_max_bytes": 10})
    store.add_machine("worker-gpu-host", {"cpu": 4, "gpu": 1})
    store.heartbeat("worker-gpu-host", {"gpu_blockers": [], "gpu_contexts": []})
    store.add_engine("example-app", "worker-gpu-host-gpu")
    token = store.token("agent", "operator")
    with TestClient(create_app(store), headers={"Authorization": "Bearer " + token}) as client:
        yield store, Bridge(client)


def register(store, task="image.generate@1"):
    store.register_engine("example-app", EngineRegistration(version="1", tasks=[
        {"task": task, "description": "Generate an image", "input_schema": SCHEMA, "resources": "gpu"}]))


def png(size):
    out = io.BytesIO()
    Image.new("RGB", size, "red").save(out, "PNG")
    return out.getvalue()


def blob(store, data):
    w = store.blobs.writer()
    w.write(data)
    ref, n = w.commit()
    store.add_blob(ref, n, "engine")
    return ref


def run_session(env, body):
    store, bridge = env
    server, sessions = build_server(bridge)

    async def main():
        async with create_connected_server_and_client_session(server) as session:
            return await body(session)
    return anyio.run(main)


def test_should_list_one_tool_per_registered_task(env):
    register(env[0])
    tools = run_session(env, lambda s: s.list_tools())
    names = {t.name for t in tools.tools}
    assert {"queue_status", "get_job", "ack_job", "upload_blob", "image_generate"} <= names
    tool = next(t for t in tools.tools if t.name == "image_generate")
    assert tool.inputSchema["properties"]["payload"]["properties"]["style"] == {"$ref": "#/$defs/style"}
    assert tool.inputSchema["$defs"] == SCHEMA["$defs"]


def test_should_name_older_major_versions_with_suffix():
    registry = [{"task": t, "description": "d", "input_schema": {"type": "object"}, "engines": []}
                for t in ("image.generate@1", "image.generate@2")]
    assert [t["name"] for t in task_tools(registry)] == ["image_generate_v1", "image_generate"]


def test_should_submit_task_through_its_tool(env):
    store, _ = env
    register(store)

    async def body(session):
        await session.list_tools()
        return await session.call_tool("image_generate", {"payload": {"prompt": "cat", "style": "photo"}})
    result = run_session(env, body)
    job = result.structuredContent
    assert not result.isError and job["state"] == "queued" and job["task"] == "image.generate@1"
    assert store.get(job["id"])["spec"]["retention"]["mode"] == "until_ack"


def test_should_reject_payload_failing_tool_schema(env):
    register(env[0])

    async def body(session):
        await session.list_tools()
        return await session.call_tool("image_generate", {"payload": {"prompt": "cat", "style": "oil"}})
    assert run_session(env, body).isError


def test_should_return_image_preview_text_inline_and_locations(env):
    store, _ = env
    register(store)

    async def body(session):
        await session.list_tools()
        submitted = (await session.call_tool("image_generate", {"payload": {"prompt": "cat"}})).structuredContent
        job = store.claim_task("example-app")
        image, text, big = blob(store, png((2048, 1024))), blob(store, b'{"seed": 7}'), blob(store, b"\0" * 5000)
        store.finish_task("example-app", job["id"], job["lease"], "succeeded", {"artifacts": [
            {"blob": image, "role": "image", "mime": "image/png"},
            {"blob": text, "role": "meta", "mime": "application/json"},
            {"blob": big, "role": "latents", "mime": "application/octet-stream"}]})
        return await session.call_tool("get_job", {"job_id": submitted["id"]})
    result = run_session(env, body)
    images = [c for c in result.content if c.type == "image"]
    texts = [c.text for c in result.content if c.type == "text"]
    assert len(images) == 1 and images[0].mimeType == "image/jpeg"
    assert max(Image.open(io.BytesIO(base64.b64decode(images[0].data))).size) == 1568
    assert any('"seed": 7' in t for t in texts)
    artifacts = result.structuredContent["result"]["artifacts"]
    assert all("inline_base64" not in a for a in artifacts)
    assert artifacts[2]["locations"]["ssh"].startswith("operator@worker-gpu.example.internal:")
    assert "ack_job" in result.structuredContent["next_steps"]


def test_should_upload_blob_and_ack(env, tmp_path):
    store, _ = env
    register(store)
    path = tmp_path / "control.png"
    path.write_bytes(png((8, 8)))

    async def body(session):
        await session.list_tools()
        ref = (await session.call_tool("upload_blob", {"path": str(path)})).structuredContent["blob"]
        job = (await session.call_tool("image_generate", {"payload": {"prompt": "cat"}, "inputs": {"control": ref}})).structuredContent
        claimed = store.claim_task("example-app")
        assert claimed["inputs"] == {"control": ref}
        store.finish_task("example-app", claimed["id"], claimed["lease"], "succeeded", {})
        return await session.call_tool("ack_job", {"job_id": job["id"]})
    assert run_session(env, body).structuredContent["acked"]


def test_should_report_unknown_tool_as_error(env):
    async def body(session):
        await session.list_tools()
        return await session.call_tool("image_generate", {"payload": {"prompt": "x"}})
    assert run_session(env, body).isError


def test_should_notify_clients_when_registry_changes(env):
    store, bridge = env
    server, sessions = build_server(bridge)
    seen = []

    async def handler(message):
        if getattr(getattr(message, "root", None), "method", None) == "notifications/tools/list_changed":
            seen.append(message)

    async def main():
        async with create_connected_server_and_client_session(server, message_handler=handler) as session:
            await session.list_tools()
            async with anyio.create_task_group() as tg:
                tg.start_soon(watch_registry, bridge, sessions, 0.2)
                await anyio.sleep(0.5)
                await anyio.to_thread.run_sync(register, store)
                with anyio.fail_after(5):
                    while not seen:
                        await anyio.sleep(0.1)
                tg.cancel_scope.cancel()
    anyio.run(main)
    assert seen


def test_shape_job_leaves_v1_jobs_alone():
    blocks, job = shape_job({"state": "succeeded", "result": {"exit_code": 0}, "log": "x"}, lambda ref: b"")
    assert blocks == [] and "next_steps" not in job and "log" not in job


def test_should_serve_the_render_run_skill_as_resources_and_say_so_in_gated_tools(env):
    store, bridge = env
    register(store)

    async def body(session):
        listed = await session.list_resources()
        uris = {str(r.uri) for r in listed.resources}
        assert {"queue://agent-guide", "queue://skill/render-run", "queue://skill/render-run/contract",
                "queue://skill/render-run/executor-brief", "queue://skill/image.generate@1"} <= uris
        skill = await session.read_resource("queue://skill/image.generate@1")
        assert "contract" in skill.contents[0].text
        tools = await session.list_tools()
        tool = next(t for t in tools.tools if t.name == "image_generate")
        assert "queue://skill/image.generate@1" in tool.description
        return True
    assert run_session(env, body)
