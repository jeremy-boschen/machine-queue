"""Live check (submits real renders): ComfyUI crashes or hangs in the middle of a batch and the batch still
completes without a person.

    ./.venv/Scripts/python.exe scripts/check_comfy_recovery.py crash   # WORKER-GPU
    .venv/bin/python scripts/check_comfy_recovery.py hang [--renders 4] # the Mac

Submits --renders image_generate jobs to this machine's queue, waits until the second one is sampling,
then kills (crash) or freezes (hang) every process of the ComfyUI install the machine's ComfyUI manager
runs. The manager must restart ComfyUI by itself, the image engine must run the interrupted render again on
the new instance, and every job must succeed. Prints the timeline and the manager's restart reason.
"""
import argparse
import json
import sys
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / "sdk"))

import psutil  # noqa: E402

import mq_client  # noqa: E402
from mq_engine_comfy.manager import ManagerClient  # noqa: E402


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("fault", choices=["crash", "hang"])
    ap.add_argument("--renders", type=int, default=4)
    ap.add_argument("--steps", type=int, default=20)
    ap.add_argument("--install", default="comfyui")
    a = ap.parse_args()
    q = mq_client.connect({"server": "http://127.0.0.1:8787", "token_file": str(ROOT / "data" / "agent.token")})
    manager = ManagerClient("http://127.0.0.1:8791", token_file=ROOT / "data" / "comfy-manager.token")
    t0 = time.time()
    say = lambda *parts: print(f"{time.time() - t0:7.1f}s", *parts, flush=True)
    before = manager.status()["installs"][a.install]
    say("ComfyUI before:", before["state"], "restarts", before["restarts"])
    jobs = [q.submit("image_generate", {"prompt": f"a {c} ceramic vase on a wooden table, film photo", "num_inference_steps": a.steps},
                     name=f"Recovery check ({a.fault}) {i + 1}", purpose=f"Live check: ComfyUI {a.fault} mid-batch recovers")["id"]
            for i, c in enumerate(["blue", "green", "orange", "white", "black", "red"][:a.renders])]
    say("submitted", len(jobs), "renders")
    target = jobs[1]
    while True:
        job = q.job(target)
        progress = job.get("progress") or {}
        if job["state"] == "running" and progress.get("message") == "Sampling" and (progress.get("current") or 0) >= 3:
            break
        if job["state"] in mq_client.TERMINAL:
            raise SystemExit(f"render 2 ended before the fault: {job['state']}")
        time.sleep(0.5)
    state = manager.status()["installs"][a.install]
    pids, generation = state["pids"], state["generation"]
    say(f"render 2 sampling step {progress.get('current')}/{progress.get('total')}; {a.fault} ComfyUI pids {pids} (generation {generation})")
    for pid in pids:
        try:
            p = psutil.Process(pid)
            p.kill() if a.fault == "crash" else p.suspend()
        except psutil.NoSuchProcess:
            pass
    restarted_at = None
    while True:
        states = {jid: q.job(jid) for jid in jobs}
        now = manager.status()["installs"][a.install]
        if restarted_at is None and now["generation"] not in (None, generation) and now["state"] == "ready":
            restarted_at = time.time()
            say(f"ComfyUI back: generation {now['generation']}, reason: {(now['last_restart'] or {}).get('reason')}")
        if all(j["state"] in mq_client.TERMINAL for j in states.values()):
            break
        time.sleep(2)
    say("all renders ended")
    ok = True
    for i, jid in enumerate(jobs):
        j = states[jid]
        rerun = "was restarted while this job ran" in (j.get("log") or "")
        say(f"render {i + 1} {j['state']}" + (" (ran again on the new ComfyUI)" if rerun else "")
            + (f" error: {(j.get('result') or {}).get('error')}" if j["state"] != "succeeded" else ""))
        ok &= j["state"] == "succeeded"
        if j["state"] == "succeeded":
            q.ack(jid)
    print(json.dumps({"fault": a.fault, "all_succeeded": ok, "comfy_back_seconds": round(restarted_at - t0, 1) if restarted_at else None,
                      "reason": (manager.status()["installs"][a.install]["last_restart"] or {}).get("reason")}), flush=True)
    sys.exit(0 if ok else 1)


if __name__ == "__main__":
    main()
