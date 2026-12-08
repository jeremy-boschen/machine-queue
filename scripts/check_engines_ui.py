"""Render the dashboard against an isolated coordinator seeded with engines and task jobs; save screenshots.

    ./.venv/Scripts/python.exe scripts/check_engines_ui.py <output-dir>
"""
import io
import socket
import sys
import threading
import time
from pathlib import Path

import uvicorn
from PIL import Image
from playwright.sync_api import expect, sync_playwright

from machine_queue.config import ROOT
from machine_queue.models import EngineRegistration, JobSpec, TaskSpec
from machine_queue.server import create_app
from machine_queue.store import Store


def seed(store):
    store.add_machine("worker-gpu-host", {"cpu": 4, "gpu": 1})
    store.add_pool("replicate", {"concurrent": 2})
    store.add_engine("example-app", "worker-gpu")
    store.add_engine("openrouter", None)
    store.register_engine("example-app", EngineRegistration(version="1.0", pids=[4242], tasks=[
        {"task": "image.generate@1", "description": "Generate an image", "input_schema": {"type": "object"}, "resources": "gpu"},
        {"task": "image.edit@1", "description": "Edit an image", "input_schema": {"type": "object"}, "resources": "gpu"}]))
    store.heartbeat("worker-gpu-host", {"gpu_blockers": [], "gpu_contexts": [{"pid": 4242, "name": "python.exe"}],
                               "observations": {"gpu": "NVIDIA GeForce RTX 4070, 12282, 9120, 0"}})
    done = store.submit(TaskSpec(task="image.generate@1", name="Lighthouse at dusk", purpose="Key art candidate", payload={"prompt": "lighthouse"}), "agent")
    job = store.claim_task("example-app")
    out = io.BytesIO()
    Image.new("RGB", (64, 64), "teal").save(out, "PNG")
    w = store.blobs.writer()
    w.write(out.getvalue())
    ref, n = w.commit()
    store.add_blob(ref, n, "example-app")
    store.finish_task("example-app", job["id"], job["lease"], "succeeded", {"artifacts": [{"blob": ref, "role": "image", "mime": "image/png"}], "recipe": {"seed": 7}})
    store.submit(TaskSpec(task="image.edit@1", name="Make the sky stormy", purpose="Variation for review", payload={"prompt": "storm"}), "agent")
    store.submit(JobSpec(name="Build docs", purpose="Compile the documentation site", argv=["python", "build.py"], profile="compile"), "agent")
    return done["id"]


def main(out_dir):
    out_dir = Path(out_dir)
    out_dir.mkdir(parents=True, exist_ok=True)
    tmp = ROOT / ".tmp" / f"check-engines-ui-{int(time.time())}"
    store = Store(tmp / "q.sqlite", {"blob_dir": tmp / "blobs", "ssh_target": "operator@worker-gpu.example.internal"})
    seed(store)
    token = store.token("viewer", "operator")
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        port = s.getsockname()[1]
    server = uvicorn.Server(uvicorn.Config(create_app(store), host="127.0.0.1", port=port, log_level="warning"))
    threading.Thread(target=server.run, daemon=True).start()
    while not server.started:
        time.sleep(0.05)
    with sync_playwright() as p:
        browser = p.chromium.launch(channel="msedge" if sys.platform == "win32" else "chrome", headless=True)
        page = browser.new_page(viewport={"width": 1440, "height": 1100})
        errors = []
        page.on("pageerror", lambda error: errors.append(str(error)))
        page.goto(f"http://127.0.0.1:{port}")
        page.locator("#token").fill(token)
        page.locator("#login-form button").click()
        expect(page.locator("#engines")).to_contain_text("EXAMPLE-APP")
        expect(page.locator("#engines")).to_contain_text("image.generate@1 · gpu")
        expect(page.locator("#engines")).to_contain_text("Enrolled; not registered yet.")
        expect(page.locator("#machines")).to_contain_text("held warm by example-app")
        expect(page.locator("#machines")).to_contain_text("worker-gpu GPU 0 / 1 reserved")
        expect(page.locator("#machines")).to_contain_text("REPLICATE")
        page.locator("#machines button", has_text="Pause pool").first.click()
        expect(page.locator("#machines")).to_contain_text("Resume pool")
        page.screenshot(path=str(out_dir / "engines-overview.png"), full_page=True)
        page.locator("[data-filter=all]").click()
        page.get_by_role("button", name="Lighthouse at dusk").click()
        expect(page.locator("#artifact-list")).to_contain_text("image · image/png")
        expect(page.locator("#retention")).to_contain_text("Kept until")
        page.screenshot(path=str(out_dir / "task-job-details.png"))
        page.get_by_role("button", name="Acknowledge (allow deletion)").click()
        expect(page.locator("#retention")).to_contain_text("Acknowledged", timeout=7000)
        browser.close()
    server.should_exit = True
    if errors:
        raise SystemExit("page errors: " + "; ".join(errors))
    print(f"Dashboard engine views verified; screenshots in {out_dir}")


if __name__ == "__main__":
    main(sys.argv[1] if len(sys.argv) > 1 else "test-results")
