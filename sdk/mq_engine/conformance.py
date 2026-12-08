"""Conformance checks for an engine, run against a live coordinator with an operator credential.

    python -m mq_engine.conformance --server http://127.0.0.1:8787 --token-file data/agent.token \\
        --task test.echo@1 --payload '{"text": "hi"}' --cancel-payload '{"text": "hi", "delay_seconds": 30}'

Each check submits real work to the engine; use payloads that are cheap for it.
"""
import argparse
import hashlib
import json
import sys
import tempfile
import time
import uuid
from pathlib import Path

from .client import Client

TERMINAL = {"succeeded", "failed", "cancelled"}


class CheckFailed(AssertionError):
    pass


def _expect(condition, message):
    if not condition:
        raise CheckFailed(message)


def _wait(client, jid, states, timeout):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        job = client.call("GET", f"/api/jobs/{jid}")
        if job["state"] in states:
            return job
        time.sleep(0.5)
    raise CheckFailed(f"job {jid} did not reach {sorted(states)} within {timeout}s (last state {job['state']})")


def _submit(client, task, payload, name, **extra):
    spec = {"version": 2, "kind": "task", "task": task, "name": name, "purpose": "Engine conformance check",
            "payload": payload, "idempotency_key": f"conformance-{uuid.uuid4()}", **extra}
    return client.call("POST", "/api/jobs", spec)


def check_registered(client, task):
    entry = next((t for t in client.call("GET", "/api/registry") if t["task"] == task), None)
    _expect(entry is not None, f"{task} is not registered")
    _expect(any(e["online"] for e in entry["engines"]), f"no online engine serves {task}")
    return "registered with an online engine"


def check_success(client, task, payload, timeout):
    job = _submit(client, task, payload, "conformance: success", retention={"mode": "until_ack", "max_seconds": 3600})
    done = _wait(client, job["id"], TERMINAL, timeout)
    _expect(done["state"] == "succeeded", f"expected succeeded, got {done['state']}: {done.get('result')}")
    result = done["result"]
    recipe = result.get("recipe") or {}
    _expect(recipe.get("task") == task, "recipe.task missing or wrong")
    _expect(isinstance(recipe.get("payload"), dict), "recipe.payload missing")
    _expect("engine" in recipe, "recipe.engine missing")
    with tempfile.TemporaryDirectory() as tmp:
        for i, artifact in enumerate(result.get("artifacts", [])):
            _expect(artifact.get("available"), f"artifact {i} not available")
            dest = client.download(artifact["blob"], Path(tmp) / str(i))
            digest = "sha256:" + hashlib.sha256(dest.read_bytes()).hexdigest()
            _expect(digest == artifact["blob"], f"artifact {i} content does not match its reference")
    acked = client.call("POST", f"/api/jobs/{job['id']}/ack")
    _expect(acked.get("acked"), "acknowledgement not recorded")
    return f"succeeded with {len(result.get('artifacts', []))} verified artifact(s), recipe and ack"


def check_cancel(client, task, payload, timeout):
    job = _submit(client, task, payload, "conformance: cancel")
    _wait(client, job["id"], {"running"} | TERMINAL, timeout)
    client.call("POST", f"/api/jobs/{job['id']}/control", {"action": "cancel"})
    done = _wait(client, job["id"], TERMINAL, timeout)
    _expect(done["state"] == "cancelled", f"expected cancelled, got {done['state']}")
    return "cancelled and confirmed"


def run(server, token, task, payload, cancel_payload=None, timeout=300):
    client = Client(server, token)
    results = []
    checks = [("registered", lambda: check_registered(client, task)),
              ("success", lambda: check_success(client, task, payload, timeout))]
    if cancel_payload is not None:
        checks.append(("cancel", lambda: check_cancel(client, task, cancel_payload, timeout)))
    for name, fn in checks:
        try:
            results.append((name, True, fn()))
        except Exception as exc:
            results.append((name, False, str(exc)))
    return results


def main():
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--server", default="http://127.0.0.1:8787")
    p.add_argument("--token-file", type=Path, required=True)
    p.add_argument("--task", required=True)
    p.add_argument("--payload", required=True, help="JSON payload for the success check")
    p.add_argument("--cancel-payload", help="JSON payload that runs long enough to cancel")
    p.add_argument("--timeout", type=float, default=300)
    args = p.parse_args()
    results = run(args.server, args.token_file.read_text().strip(), args.task, json.loads(args.payload),
                  json.loads(args.cancel_payload) if args.cancel_payload else None, args.timeout)
    for name, ok, detail in results:
        print(f"{'PASS' if ok else 'FAIL'} {name}: {detail}", flush=True)
    sys.exit(0 if all(ok for _, ok, _ in results) else 1)


if __name__ == "__main__":
    main()
