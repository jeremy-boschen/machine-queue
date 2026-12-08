"""text.generate@1 with Ollama: one reply from a local language model, through the queue.

    MQ_ENGINE_CONFIG=data/writer.engine.json .venv/Scripts/python.exe engines/ollama_engine.py \\
        --default-model example-llm:latest

Ollama keeps a model in GPU memory after a reply; on a 12 GB card that is enough to fail a render, and on
a Mac it takes unified memory from ComfyUI. So prompt writing is a queue task like any other GPU work: its
stack is "text", it keeps the model warm between replies, and when the queue hands the GPU to another
stack (or after --idle-seconds) it unloads every model Ollama holds and checks /api/ps is empty. Ollama's
processes are reported as this engine's GPU processes (attribution only; nothing is ever killed). The
Ollama service itself is the machine's (Ollama's app or `ollama serve`); this engine only talks to it.
"""
import argparse
import json
import platform
import signal
import sys
import time
import urllib.error
import urllib.request
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / "sdk"))
from mq_engine import Engine, TaskFailed, TaskType  # noqa: E402

IMPLEMENTATION = "ollama"


class Ollama:
    def __init__(self, url, default_model, keep_alive=300):
        self.url = url.rstrip("/")
        self.default_model, self.keep_alive = default_model, keep_alive
        self.opener = urllib.request.build_opener(urllib.request.ProxyHandler({}))
        self.models_cache = []

    def call(self, path, body=None, timeout=600):
        data = json.dumps(body).encode() if body is not None else None
        req = urllib.request.Request(self.url + path, data=data, headers={"Content-Type": "application/json"})
        with self.opener.open(req, timeout=timeout) as r:
            return json.loads(r.read())

    def models(self):
        try:
            self.models_cache = sorted(m["name"] for m in self.call("/api/tags", timeout=10)["models"])
        except (OSError, ValueError, KeyError):
            pass  # Ollama down: keep offering what it had
        return self.models_cache

    def loaded(self):
        return [m["name"] for m in self.call("/api/ps", timeout=10).get("models", [])]

    def unload(self):
        """Unload every model Ollama holds; True once /api/ps lists none (or Ollama is not running)."""
        try:
            for name in self.loaded():
                self.call("/api/generate", {"model": name, "keep_alive": 0}, timeout=60)
            deadline = time.monotonic() + 20
            while self.loaded() and time.monotonic() < deadline:
                time.sleep(0.5)
            return not self.loaded()
        except urllib.error.URLError as exc:
            return isinstance(exc.reason, ConnectionRefusedError)
        except (OSError, ValueError):
            return False

    def pids(self):
        """Ollama's processes (server and model runners), for the queue's GPU attribution."""
        try:
            import psutil
        except ImportError:
            return []
        out = []
        for p in psutil.process_iter(["pid", "name"]):
            if "ollama" in (p.info["name"] or "").lower():
                out.append(p.info["pid"])
        return out

    def generate(self, job):
        p = job.payload
        model = p.get("model") or self.default_model
        if model not in self.models():
            raise TaskFailed(f"model {model!r} is not in this machine's Ollama ({', '.join(self.models_cache) or 'none'})")
        options = {"num_ctx": p.get("context_tokens", 4096)}
        for key, option in (("temperature", "temperature"), ("max_tokens", "num_predict"), ("seed", "seed")):
            if key in p:
                options[option] = p[key]
        messages = ([{"role": "system", "content": p["system"]}] if p.get("system") else []) + [{"role": "user", "content": p["prompt"]}]
        body = {"model": model, "messages": messages, "stream": False, "think": bool(p.get("think", False)),
                "options": options, "keep_alive": f"{self.keep_alive}s"}
        if p.get("format") == "json":
            body["format"] = "json"
        job.progress(f"{model} writing", force=True)
        started = time.monotonic()
        try:
            data = self.call("/api/chat", body, timeout=float(job.spec.get("timeout_seconds", 600)))
        except urllib.error.HTTPError as exc:
            raise TaskFailed(f"Ollama refused the request: {exc.read().decode('utf-8', 'replace')[:2000]}") from None
        except OSError as exc:
            raise TaskFailed(f"Ollama is not reachable at {self.url}: {exc}") from None
        text = (data.get("message") or {}).get("content") or ""
        job.artifact(text.encode("utf-8"), "text", "text/plain")
        return {"text": text, "model": model, "seconds": round(time.monotonic() - started, 3),
                "eval_count": data.get("eval_count"), "prompt_eval_count": data.get("prompt_eval_count")}

    def offer(self):
        system = {"darwin": "macos"}.get(platform.system().lower(), platform.system().lower())
        models = self.models()
        narrow = {"properties": {"model": {"enum": models}}} if models else None
        out = {"implementation": IMPLEMENTATION, "revision": 1, "facts": {"os": system, "provider": "local"}, "inputs": []}
        if narrow:
            out["narrow"] = narrow
        return out


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--ollama", default="http://127.0.0.1:11434")
    ap.add_argument("--default-model", required=True)
    ap.add_argument("--keep-alive", type=int, default=300, help="Seconds Ollama keeps the model after a reply")
    ap.add_argument("--idle-seconds", type=float, default=300, help="Unload after this long without work")
    ap.add_argument("--config", help="Engine credential file (default: MQ_ENGINE_CONFIG)")
    a = ap.parse_args()
    ollama = Ollama(a.ollama, a.default_model, a.keep_alive)
    task = TaskType("text.generate@1", f"Ollama ({a.default_model} by default): one reply to a prompt.", None,
                    ollama.generate, stack="text", offer=ollama.offer)
    engine = Engine([task], version="1.0", config=a.config, idle_seconds=a.idle_seconds, on_idle=ollama.unload,
                    on_release=lambda request: ollama.unload(), pids=ollama.pids,
                    capabilities=lambda: {"text_models": ollama.models()})
    signal.signal(signal.SIGINT, lambda *_: engine.shutdown())
    signal.signal(signal.SIGTERM, lambda *_: engine.shutdown())
    print(f"ollama-engine on {a.ollama}, default {a.default_model}", flush=True)
    engine.run()


if __name__ == "__main__":
    main()
