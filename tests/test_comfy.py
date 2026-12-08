import json
import httpx
import pytest
from machine_queue.worker import Worker
from machine_queue.models import JobSpec


def test_comfy_tracks_prompt_and_unloads_only_when_idle(tmp_path, monkeypatch):
    monkeypatch.setattr("machine_queue.worker.DATA", tmp_path)
    w = Worker({"server": "http://127.0.0.1:1", "token": "test", "comfy_url": "http://comfy"})
    calls=[]
    def handler(req):
        calls.append((req.url.path, json.loads(req.content) if req.content else None))
        if req.url.path == "/queue":
            return httpx.Response(200,json={"queue_running":[],"queue_pending":[]})
        if req.url.path == "/prompt":
            return httpx.Response(200,json={"prompt_id":"prompt-1"})
        if req.url.path == "/history/prompt-1":
            return httpx.Response(200,json={"prompt-1":{"status":{"status_str":"success"},"outputs":{}}})
        return httpx.Response(200,json={})
    real_client=httpx.Client
    monkeypatch.setattr("machine_queue.worker.httpx.Client",lambda **kwargs:real_client(transport=httpx.MockTransport(handler),**kwargs))
    job={"id":"prompt-1","spec":JobSpec(name="render",purpose="Verify ComfyUI integration",kind="comfy",profile="video",workflow={"1":{}}).model_dump()}
    state,result=w.comfy(job,tmp_path/"log")
    assert state=="succeeded"
    assert ("/free",{"unload_models":True,"free_memory":True}) in calls
    assert next(x[1] for x in calls if x[0]=="/prompt")["prompt_id"]=="prompt-1"
    w.client.close();w.pool.shutdown()


def test_comfy_ambiguous_submission_keeps_reservation(tmp_path, monkeypatch):
    monkeypatch.setattr("machine_queue.worker.DATA", tmp_path)
    w=Worker({"server":"http://127.0.0.1:1","token":"test","comfy_url":"http://comfy"})
    def handler(req):
        if req.url.path=="/queue":
            return httpx.Response(200,json={"queue_running":[],"queue_pending":[]})
        raise httpx.ReadTimeout("submission response lost")
    real_client=httpx.Client
    monkeypatch.setattr("machine_queue.worker.httpx.Client",lambda **kwargs:real_client(transport=httpx.MockTransport(handler),**kwargs))
    job={"id":"prompt-1","lease":"test","spec":JobSpec(name="render",purpose="Verify ambiguous submission safety",kind="comfy",profile="video",workflow={"1":{}}).model_dump()}
    result=w.execute(job)
    assert result["state"]=="uncertain"
    assert result["result"]["prompt_id"]=="prompt-1"
    w.client.close();w.pool.shutdown()
