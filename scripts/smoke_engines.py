"""Live end-to-end check of task tools through the real MCP bridge (submits real work).

    ./.venv/Scripts/python.exe scripts/smoke_engines.py image   # one 1024x1024 render via example-app
    ./.venv/Scripts/python.exe scripts/smoke_engines.py song    # one score-only audio take via media-worker

Lists tools, calls the task tool, waits for the result, copies the main artifact with scp from its ssh
location, verifies its SHA-256 and acknowledges the job.

From another machine, MQ_BRIDGE=ssh starts the bridge the way agents do (ssh to WORKER-GPU), and
MQ_TOKEN_FILE names a queue token for the HTTP fallback.
"""
import os
import asyncio
import hashlib
import json
import subprocess
import sys
import tempfile
import uuid
from pathlib import Path

import httpx
from mcp import ClientSession, StdioServerParameters
from mcp.client.stdio import stdio_client

ROOT = Path(__file__).resolve().parent.parent

CASES = {
    "image": ("image_generate", {"payload": {"prompt": "a lighthouse on a rocky coast at dusk, film photograph", "steps": 25},
                                 "name": "Smoke test: lighthouse", "purpose": "Live end-to-end check of example-app through MCP"}),
    "song": ("audio_song", {"payload": {"id": "smoke-" + uuid.uuid4().hex[:8], "title": "Smoke test",
                                       "settings": None},
                            "name": "Smoke test: score only", "purpose": "Live end-to-end check of media-worker through MCP"}),
}


SONG = """
import json, worker_app
s = worker_app.defaults()
s.update(title='Smoke test', lyrics='[verse]\\nThe harbour lights are low tonight\\n',
         style='folk, acoustic guitar, female vocal', seed=7, stage='score', profile='official')
print(json.dumps(worker_app.validate_request(s, [])))
"""


def song_settings():
    """Checked by the audio worker itself, in its own environment: a score-only take on the official profile."""
    worker_app = Path(os.environ.get("MQ_MEDIA_WORKER", "/srv/media-worker" if os.name == "nt" else Path.home() / "dev/projects/media-worker"))
    python = next(p for p in (worker_app / ".venv/Scripts/python.exe", worker_app / ".venv/bin/python") if p.exists())
    out = subprocess.run([str(python), "-c", SONG], cwd=str(worker_app),
                         capture_output=True, text=True, check=True).stdout
    return json.loads(out.strip().splitlines()[-1])


async def main(case):
    tool, args = CASES[case]
    if case == "song":
        args["payload"]["settings"] = song_settings()
    if os.environ.get("MQ_BRIDGE") == "ssh":
        params = StdioServerParameters(command="ssh", args=["-T", "-o", "BatchMode=yes", "operator@worker-gpu.example.internal",
                                                            "/srv/machine-queue/.venv/Scripts/python.exe -m machine_queue.cli mcp"])
    else:
        params = StdioServerParameters(command=sys.executable, args=["-m", "machine_queue.cli", "mcp"], cwd=str(ROOT))
    async with stdio_client(params) as (read, write):
        async with ClientSession(read, write) as session:
            await session.initialize()
            names = [t.name for t in (await session.list_tools()).tools]
            print("tools:", names, flush=True)
            submitted = await session.call_tool(tool, {**args, "wait_seconds": 120})
            job = submitted.structuredContent
            print("submitted:", job["id"], job["state"], flush=True)
            while job["state"] not in ("succeeded", "failed", "cancelled"):
                job = (await session.call_tool("get_job", {"job_id": job["id"], "wait_seconds": 120})).structuredContent
                print("state:", job["state"], (job.get("progress") or {}).get("message"), flush=True)
            result = await session.call_tool("get_job", {"job_id": job["id"]})
            job = result.structuredContent
            print("final:", job["state"], json.dumps({k: v for k, v in (job.get("result") or {}).items() if k != "artifacts"})[:600], flush=True)
            print("content blocks:", [c.type for c in result.content], flush=True)
            if job["state"] != "succeeded":
                raise SystemExit(1)
            for artifact in job["result"]["artifacts"]:
                with tempfile.TemporaryDirectory() as tmp:
                    dest = Path(tmp) / "artifact"
                    copy = subprocess.run(["scp", "-q", "-o", "BatchMode=yes", artifact["locations"]["ssh"], str(dest)],
                                          capture_output=True, text=True)
                    how = "scp"
                    if copy.returncode != 0:
                        # e.g. this machine does not trust its own host key; the HTTP location is the fallback
                        print(f"scp unavailable here ({copy.stderr.strip().splitlines()[-1] if copy.stderr.strip() else copy.returncode}); using HTTP", flush=True)
                        token = Path(os.environ.get("MQ_TOKEN_FILE") or ROOT / "data" / "agent.token").read_text().strip()
                        dest.write_bytes(httpx.get(artifact["locations"]["http"], headers={"Authorization": "Bearer " + token},
                                                   trust_env=False, timeout=600).raise_for_status().content)
                        how = "http"
                    digest = "sha256:" + hashlib.sha256(dest.read_bytes()).hexdigest()
                    print(f"{how} {artifact['role']} ({artifact['bytes']} bytes): sha256 {'OK' if digest == artifact['blob'] else 'MISMATCH'}", flush=True)
                    if digest != artifact["blob"]:
                        raise SystemExit(1)
            acked = (await session.call_tool("ack_job", {"job_id": job["id"]})).structuredContent
            print("acked:", bool(acked.get("acked")), flush=True)


if __name__ == "__main__":
    asyncio.run(main(sys.argv[1] if len(sys.argv) > 1 else "image"))
