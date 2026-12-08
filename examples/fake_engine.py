"""Reference engine for protocol v2: serves test.echo@1 on CPU.

    MQ_ENGINE_CONFIG=data/echo.engine.json PYTHONPATH=sdk ./.venv/Scripts/python.exe examples/fake_engine.py

It echoes `text` back as an inline artifact and, when `large_bytes` is set, also returns a file of that
size (delivered by link). `delay_seconds` stretches the work over ten progress steps so cancellation can
be exercised; `fail` makes it report a failure."""
import os
import signal

from mq_engine import Engine, TaskFailed, TaskType

SCHEMA = {
    "type": "object",
    "properties": {
        "text": {"type": "string", "maxLength": 10000},
        "delay_seconds": {"type": "number", "minimum": 0, "maximum": 600},
        "large_bytes": {"type": "integer", "minimum": 0, "maximum": 4294967296},
        "fail": {"type": "boolean"},
    },
    "required": ["text"],
    "additionalProperties": False,
}


def echo(job):
    p = job.payload
    steps = 10
    for i in range(steps):
        job.wait(p.get("delay_seconds", 0) / steps)
        job.check()
        job.progress(f"step {i + 1} of {steps}", current=i + 1, total=steps, force=True)
    if p.get("fail"):
        raise TaskFailed("failure requested by payload")
    job.artifact(p["text"].encode(), "text", "text/plain")
    if p.get("large_bytes"):
        path = job.work_dir / "large.bin"
        with path.open("wb") as f:
            block = os.urandom(1024 * 1024)
            remaining = p["large_bytes"]
            while remaining:
                n = min(remaining, len(block))
                f.write(block[:n])
                remaining -= n
        job.artifact(path, "data", "application/octet-stream")
    return {"text_length": len(p["text"])}


def task_types():
    return [TaskType("test.echo@1", "Echo text back (reference engine for testing the queue).", SCHEMA, echo,
                     resources="background")]


def main():
    engine = Engine(task_types(), version="1.0", concurrency=2)
    signal.signal(signal.SIGINT, lambda *_: engine.shutdown())
    signal.signal(signal.SIGTERM, lambda *_: engine.shutdown())
    engine.run()


if __name__ == "__main__":
    main()
