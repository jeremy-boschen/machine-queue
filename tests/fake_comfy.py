"""A stand-in ComfyUI for manager tests: answers /system_stats and /queue, and misbehaves on request.

    python fake_comfy.py PORT CONTROL_DIR [--slow-start S] [--child]

Files in CONTROL_DIR steer it while it runs: `hang` (stop answering), `exit` (exit with the code in
it), `running` (report that prompt id as running). Every start appends a line to CONTROL_DIR/starts.
--child starts a grandchild that sleeps, to prove the whole tree is stopped (its pid goes to CONTROL_DIR/child).
"""
import json
import os
import subprocess
import sys
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

port, control = int(sys.argv[1]), Path(sys.argv[2])
args = sys.argv[3:]
with (control / "starts").open("a") as f:
    f.write(f"{os.getpid()}\n")
if "--child" in args:
    child = subprocess.Popen([sys.executable, "-c", "import time; time.sleep(600)"])
    (control / "child").write_text(str(child.pid))
if "--slow-start" in args:
    time.sleep(float(args[args.index("--slow-start") + 1]))
print("fake comfy starting", flush=True)


class Handler(BaseHTTPRequestHandler):
    def log_message(self, *a):
        pass

    def do_GET(self):
        if (control / "hang").exists():
            time.sleep(3600)
        running = (control / "running").read_text().strip() if (control / "running").exists() else None
        body = {"/system_stats": {"system": {"comfyui_version": "fake"}},
                "/queue": {"queue_running": [[0, running]] if running else [], "queue_pending": []}}.get(self.path.split("?")[0])
        data = json.dumps(body if body is not None else {}).encode()
        self.send_response(200 if body is not None else 404)
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)


def watch():
    while True:
        exit_file = control / "exit"
        if exit_file.exists():
            code = int(exit_file.read_text() or 3)
            exit_file.unlink()
            os._exit(code)
        time.sleep(0.05)


threading.Thread(target=watch, daemon=True).start()
ThreadingHTTPServer(("127.0.0.1", port), Handler).serve_forever()
