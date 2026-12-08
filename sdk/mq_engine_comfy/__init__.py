"""ComfyUI helpers for engines: upload inputs, run an API graph under the job's UUID, report per-step
progress, fetch outputs through ComfyUI's API, cancel only this prompt, and unload models when idle.

Outputs are written as ComfyUI temp previews (SaveImage becomes PreviewImage), so nothing accumulates in
ComfyUI's output folder and the engine never touches ComfyUI's filesystem."""
import base64
import hashlib
import json
import os
import re
import socket
import struct
import subprocess
import threading
import time
import urllib.error
import urllib.parse
import urllib.request
import uuid
from pathlib import Path

from mq_engine import Cancelled, TaskFailed, Uncertain


class ComfyClient:
    def __init__(self, url="http://127.0.0.1:8188", input_dir=None):
        self.url = url.rstrip("/")
        parts = urllib.parse.urlsplit(self.url)
        self.host, self.port = parts.hostname, parts.port or 80
        self.input_dir = Path(input_dir) if input_dir else None
        self.client_id = "mq-engine-" + uuid.uuid4().hex[:12]
        self.opener = urllib.request.build_opener(urllib.request.ProxyHandler({}))
        self._progress = {}
        self._progress_lock = threading.Lock()
        self._socket_started = False

    # -- HTTP ------------------------------------------------------------

    def request(self, method, path, body=None, data=None, headers=None, timeout=60):
        hdrs = dict(headers or {})
        if body is not None:
            data = json.dumps(body).encode()
            hdrs["Content-Type"] = "application/json"
        req = urllib.request.Request(self.url + path, data=data, method=method, headers=hdrs)
        with self.opener.open(req, timeout=timeout) as r:
            return r.read()

    def get_json(self, path):
        return json.loads(self.request("GET", path))

    def queue_ids(self):
        q = self.get_json("/queue")
        return [r[1] for r in q.get("queue_running", [])], [r[1] for r in q.get("queue_pending", [])]

    def busy(self):
        running, pending = self.queue_ids()
        return bool(running or pending)

    def upload_image(self, data, name=None):
        """Upload bytes for a LoadImage node; returns the name to put in the graph. Content-addressed names
        mean a repeated input is stored once."""
        name = name or "mq-" + hashlib.sha256(data).hexdigest()[:24] + ".png"
        boundary = uuid.uuid4().hex
        body = (f"--{boundary}\r\nContent-Disposition: form-data; name=\"image\"; filename=\"{name}\"\r\n"
                f"Content-Type: application/octet-stream\r\n\r\n").encode() + data + (
                f"\r\n--{boundary}\r\nContent-Disposition: form-data; name=\"overwrite\"\r\n\r\ntrue\r\n"
                f"--{boundary}--\r\n").encode()
        r = json.loads(self.request("POST", "/upload/image", data=body,
                                    headers={"Content-Type": f"multipart/form-data; boundary={boundary}"}))
        return f"{r['subfolder']}/{r['name']}" if r.get("subfolder") else r["name"]

    def cleanup_inputs(self, names):
        """Same-host only, when input_dir is configured: remove uploaded inputs after a job."""
        if not self.input_dir:
            return
        for name in names:
            path = (self.input_dir / name).resolve()
            if path.parent.is_relative_to(self.input_dir.resolve()) and path.name.startswith("mq-"):
                path.unlink(missing_ok=True)

    def submit(self, graph, prompt_id):
        try:
            r = json.loads(self.request("POST", "/prompt", {"prompt": graph, "prompt_id": prompt_id, "client_id": self.client_id}))
        except urllib.error.HTTPError as exc:
            detail = exc.read().decode("utf-8", "replace")[:4000]
            if exc.code < 500:
                raise TaskFailed(f"ComfyUI rejected the graph: {detail}") from None
            raise Uncertain(f"ComfyUI error on submission ({exc.code}); check its queue for {prompt_id}") from None
        except OSError as exc:
            raise Uncertain(f"ComfyUI unreachable during submission; check its queue for {prompt_id}: {exc}") from None
        return r["prompt_id"]

    def history(self, prompt_id):
        return self.get_json(f"/history/{prompt_id}").get(prompt_id)

    def view(self, item):
        qs = urllib.parse.urlencode({"filename": item["filename"], "subfolder": item.get("subfolder", ""),
                                     "type": item.get("type", "output")})
        return self.request("GET", "/view?" + qs, timeout=120)

    def interrupt(self, prompt_id):
        """Targeted: removes this prompt if pending, interrupts it only if it is the running one."""
        self.request("POST", "/queue", {"delete": [prompt_id]})
        self.request("POST", "/interrupt", {"prompt_id": prompt_id})

    def free(self):
        """Unload models. ComfyUI applies this between prompts, so a busy instance is left alone."""
        if self.busy():
            return False
        self.request("POST", "/free", {"unload_models": True, "free_memory": True})
        return True

    def listening_pids(self):
        return listening_pids(self.port)

    # -- per-step progress over ComfyUI's websocket -----------------------

    def progress_for(self, prompt_id):
        with self._progress_lock:
            return self._progress.get(prompt_id)

    def start_progress(self):
        if not self._socket_started:
            self._socket_started = True
            threading.Thread(target=self._listen, name="comfy-progress", daemon=True).start()

    def _listen(self):
        while True:
            try:
                sock = socket.create_connection((self.host, self.port), timeout=10)
                sock.settimeout(None)
                _ws_handshake(sock, self.host, self.port, f"/ws?clientId={self.client_id}")
                buf = b""
                while True:
                    opcode, fin, payload = _ws_recv_frame(sock)
                    if opcode == 0x9:
                        _ws_send_pong(sock, payload)
                        continue
                    if opcode == 0x8:
                        raise ConnectionError("closed")
                    if opcode not in (0x0, 0x1):
                        continue
                    buf += payload
                    if not fin:
                        continue
                    msg, buf = buf, b""
                    try:
                        evt = json.loads(msg)
                    except ValueError:
                        continue
                    data = evt.get("data") or {}
                    if evt.get("type") == "progress" and data.get("prompt_id"):
                        with self._progress_lock:
                            self._progress[data["prompt_id"]] = (data.get("value", 0), data.get("max", 0))
            except Exception:
                time.sleep(2)


def listening_pids(port):
    """PIDs listening on a local TCP port, for GPU attribution. Empty when it cannot be told."""
    try:
        if os.name == "nt":
            out = subprocess.run(["netstat", "-ano", "-p", "TCP"], capture_output=True, text=True, timeout=10,
                                 creationflags=subprocess.CREATE_NO_WINDOW).stdout
            pids = set()
            for line in out.splitlines():
                cols = line.split()
                if len(cols) >= 5 and cols[3] == "LISTENING" and re.search(rf":{port}$", cols[1]):
                    pids.add(int(cols[4]))
            return sorted(pids)
        out = subprocess.run(["lsof", "-nP", f"-iTCP:{port}", "-sTCP:LISTEN", "-t"], capture_output=True, text=True, timeout=10).stdout
        return sorted({int(p) for p in out.split()})
    except (OSError, ValueError, subprocess.TimeoutExpired):
        return []


def to_temp_outputs(graph):
    """SaveImage nodes become PreviewImage so outputs land in ComfyUI's temp folder, which it clears on start."""
    out = json.loads(json.dumps(graph))
    for node in out.values():
        if node.get("class_type") == "SaveImage":
            node["class_type"] = "PreviewImage"
            node["inputs"] = {"images": node["inputs"]["images"]}
    return out


def gen_seconds(status):
    ts = {t: d.get("timestamp") for t, d in status.get("messages", []) if isinstance(d, dict)}
    start, end = ts.get("execution_start"), ts.get("execution_success")
    return round((end - start) / 1000, 3) if start and end else None


def run_graph(job, comfy, graph, temp_outputs=True, poll=0.5):
    """Submit graph under the job's UUID and wait. Returns {"outputs": [{"node", "kind", "filename", "type", "data"}
    or {"node", "kind": "text", "text"}], "gen_seconds": float|None}. Raises Cancelled, TaskFailed or Uncertain."""
    comfy.start_progress()
    prompt_id = comfy.submit(to_temp_outputs(graph) if temp_outputs else graph, job.id)
    job.log(f"ComfyUI prompt_id={prompt_id}")
    return wait_prompt(job, comfy, prompt_id, poll)


def wait_prompt(job, comfy, prompt_id, poll=0.5):
    """Wait for a submitted prompt; also used to recover a prompt after an engine restart."""
    stopping_since = None
    last_note = 0.0
    while True:
        try:
            h = comfy.history(prompt_id)
            if h is not None:
                return _collect(comfy, h, prompt_id) if stopping_since is None else _cancelled(job)
            running, pending = comfy.queue_ids()
        except OSError as exc:
            raise Uncertain(f"lost contact with ComfyUI while {prompt_id} was queued: {exc}") from None
        if prompt_id not in running + pending:
            if stopping_since is not None:
                _cancelled(job)
            h = comfy.history(prompt_id)  # it may have finished between the two calls
            if h is not None:
                return _collect(comfy, h, prompt_id)
            raise Uncertain(f"prompt {prompt_id} disappeared from ComfyUI without history")
        if job.cancelled and stopping_since is None:
            try:
                comfy.interrupt(prompt_id)
            except OSError as exc:
                raise Uncertain(f"could not cancel {prompt_id} in ComfyUI: {exc}") from None
            stopping_since = time.monotonic()
        if stopping_since is not None and time.monotonic() - stopping_since > 60:
            raise Uncertain(f"cancellation of {prompt_id} not confirmed by ComfyUI; reservation retained")
        step = comfy.progress_for(prompt_id)
        if step and prompt_id in running:
            job.progress("Sampling", current=step[0], total=step[1])
        elif time.monotonic() - last_note > 5:
            last_note = time.monotonic()
            job.progress("ComfyUI running" if prompt_id in running else "Waiting in ComfyUI's queue", force=True)
        time.sleep(poll)


def _cancelled(job):
    raise Cancelled(job.abort_reason or "cancelled")


def _collect(comfy, h, prompt_id):
    status = h.get("status", {})
    if status.get("status_str") == "error":
        detail = "generation failed"
        for kind, data in status.get("messages", []):
            if kind == "execution_error":
                detail = f"{data.get('node_type', '?')}: {data.get('exception_message', '')}".strip()
                break
        if any(kind == "execution_interrupted" for kind, _ in status.get("messages", [])):
            raise Cancelled("interrupted")
        raise TaskFailed(detail)
    outputs = []
    for node_id, node in h.get("outputs", {}).items():
        for key, items in node.items():
            if not isinstance(items, list):
                continue
            for item in items:
                if isinstance(item, dict) and item.get("filename"):
                    outputs.append({"node": node_id, "kind": key, "filename": item["filename"], "type": item.get("type"),
                                    "data": comfy.view(item)})
                elif key == "text" and isinstance(item, str):  # PreviewAny and other text outputs
                    outputs.append({"node": node_id, "kind": "text", "text": item})
    return {"outputs": outputs, "gen_seconds": gen_seconds(status), "prompt_id": prompt_id}


# Minimal websocket client (stdlib has none): enough to read server frames and answer pings.

def _ws_handshake(sock, host, port, path):
    key = base64.b64encode(uuid.uuid4().bytes).decode()
    sock.sendall((f"GET {path} HTTP/1.1\r\nHost: {host}:{port}\r\nUpgrade: websocket\r\nConnection: Upgrade\r\n"
                  f"Sec-WebSocket-Key: {key}\r\nSec-WebSocket-Version: 13\r\n\r\n").encode())
    resp = b""
    while b"\r\n\r\n" not in resp:
        chunk = sock.recv(4096)
        if not chunk:
            raise ConnectionError("handshake closed")
        resp += chunk
    if b" 101 " not in resp.split(b"\r\n", 1)[0]:
        raise ConnectionError("websocket handshake failed")


def _ws_recv_frame(sock):
    def recvn(n):
        buf = b""
        while len(buf) < n:
            chunk = sock.recv(n - len(buf))
            if not chunk:
                raise ConnectionError("closed")
            buf += chunk
        return buf
    b1, b2 = recvn(2)
    length = b2 & 0x7F
    if length == 126:
        length = struct.unpack(">H", recvn(2))[0]
    elif length == 127:
        length = struct.unpack(">Q", recvn(8))[0]
    mask = recvn(4) if b2 & 0x80 else None
    payload = recvn(length)
    if mask:
        payload = bytes(b ^ mask[i % 4] for i, b in enumerate(payload))
    return b1 & 0x0F, bool(b1 & 0x80), payload


def _ws_send_pong(sock, payload):
    mask = uuid.uuid4().bytes[:4]
    sock.sendall(bytes([0x8A, 0x80 | len(payload)]) + mask + bytes(b ^ mask[i % 4] for i, b in enumerate(payload)))


__all__ = ["ComfyClient", "listening_pids", "run_graph", "to_temp_outputs", "wait_prompt"]
