"""engines/ollama_engine.py against a fake Ollama."""
import json
import sys
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parent.parent
sys.path[:0] = [str(ROOT / "sdk"), str(ROOT / "engines")]

import ollama_engine as eng  # noqa: E402
from mq_engine import TaskFailed  # noqa: E402


class FakeOllama:
    def __init__(self):
        self.loaded, self.requests = ["writer:4b"], []
        fake = self

        class Handler(BaseHTTPRequestHandler):
            def log_message(self, *a):
                pass

            def _send(self, body):
                data = json.dumps(body).encode()
                self.send_response(200)
                self.send_header("Content-Length", str(len(data)))
                self.end_headers()
                self.wfile.write(data)

            def do_GET(self):
                if self.path == "/api/tags":
                    return self._send({"models": [{"name": "writer:4b"}, {"name": "tiny:1b"}]})
                return self._send({"models": [{"name": n} for n in fake.loaded]})

            def do_POST(self):
                body = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
                fake.requests.append((self.path, body))
                if self.path == "/api/generate" and body.get("keep_alive") == 0:
                    fake.loaded.remove(body["model"])
                    return self._send({"done": True})
                return self._send({"message": {"content": "A rewritten prompt."}, "eval_count": 7})

        self.server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        threading.Thread(target=self.server.serve_forever, daemon=True).start()
        self.url = f"http://127.0.0.1:{self.server.server_address[1]}"


class FakeJob:
    def __init__(self, payload):
        self.payload, self.spec, self.artifacts, self.notes = payload, {"timeout_seconds": 30}, [], []

    def progress(self, message, **kw):
        self.notes.append(message)

    def artifact(self, data, role, mime, **meta):
        self.artifacts.append((data, role, mime))


@pytest.fixture
def fake():
    f = FakeOllama()
    yield f
    f.server.shutdown()


def test_should_reply_with_the_default_model_and_the_callers_options(fake):
    ollama = eng.Ollama(fake.url, "writer:4b", keep_alive=60)
    job = FakeJob({"prompt": "a cat", "system": "Rewrite.", "format": "json", "temperature": 0.3, "context_tokens": 8192})
    recipe = ollama.generate(job)
    path, body = fake.requests[-1]
    assert path == "/api/chat" and body["model"] == "writer:4b" and body["format"] == "json" and body["think"] is False
    assert body["messages"][0] == {"role": "system", "content": "Rewrite."}
    assert body["options"] == {"num_ctx": 8192, "temperature": 0.3} and body["keep_alive"] == "60s"
    assert recipe["text"] == "A rewritten prompt." and job.artifacts == [(b"A rewritten prompt.", "text", "text/plain")]


def test_should_refuse_a_model_this_machine_lacks(fake):
    with pytest.raises(TaskFailed, match="not in this machine's Ollama"):
        eng.Ollama(fake.url, "writer:4b").generate(FakeJob({"prompt": "x", "model": "huge:70b"}))


def test_should_confirm_a_release_only_once_ollama_holds_no_model(fake):
    assert eng.Ollama(fake.url, "writer:4b").unload() is True
    assert fake.loaded == [] and fake.requests[-1] == ("/api/generate", {"model": "writer:4b", "keep_alive": 0})


def test_should_count_a_stopped_ollama_as_released():
    assert eng.Ollama("http://127.0.0.1:1", "writer:4b").unload() is True


def test_should_offer_the_models_ollama_has(fake):
    assert eng.Ollama(fake.url, "writer:4b").offer()["narrow"]["properties"]["model"]["enum"] == ["tiny:1b", "writer:4b"]
