"""Per-user service supervisor; no elevated privileges or shell windows.

Besides the coordinator and worker it keeps this machine's engines running: config.json may list
{"engines": [{"name": "example-app", "argv": [...], "cwd": "...", "env": {"MQ_ENGINE_CONFIG": "..."}}]}.
An entry with "on_demand": {"tasks": [...], "start": [...]} instead of argv is not kept running: its start
command runs when a job for those tasks waits and no online engine serves them (for an engine that runs as
another account, e.g. through a scheduled task, and exits when idle).
"""
import json
import os
import re
import subprocess
import sys
import time

from .config import DATA, ROOT
from .locking import single_instance

ON_DEMAND_CHECK_SECONDS = 10
ON_DEMAND_GRACE_SECONDS = 120  # how long a started on-demand engine has to register before it is started again


def child_commands(cfg):
    """name -> (argv, cwd, extra environment) for every process this machine supervises."""
    commands = {name: ([sys.executable, "-m", "machine_queue.cli", name], ROOT, {}) for name in ("serve", "worker")}
    if cfg.get("gateway"):  # this host also runs the gateway (data/gateway.json)
        commands["gateway"] = ([sys.executable, "-m", "machine_queue.cli", "gateway"], ROOT, {})
    for engine in cfg.get("engines", []):
        if "on_demand" in engine:
            continue
        name = engine.get("name", "")
        if not re.fullmatch(r"[a-z0-9][a-z0-9-]{0,40}", name) or not engine.get("argv"):
            raise ValueError(f"engine entries need a lowercase name and an argv array: {engine!r}")
        env = engine.get("env") or {}
        if not all(isinstance(k, str) and isinstance(v, str) for k, v in env.items()):
            raise ValueError(f"engine {name}: env values must be strings")
        commands["engine-" + name] = ([str(a) for a in engine["argv"]], engine.get("cwd") or ROOT, env)
    return commands


def on_demand_commands(cfg):
    """name -> (tasks, start argv) for every on-demand engine."""
    out = {}
    for engine in cfg.get("engines", []):
        if "on_demand" not in engine:
            continue
        name, spec = engine.get("name", ""), engine["on_demand"] or {}
        if (not re.fullmatch(r"[a-z0-9][a-z0-9-]{0,40}", name) or engine.get("argv") or not spec.get("tasks")
                or not spec.get("start")):
            raise ValueError(f"on-demand engine entries need a lowercase name, on_demand tasks and start, and no argv: {engine!r}")
        out[name] = ([str(t) for t in spec["tasks"]], [str(a) for a in spec["start"]])
    return out


def start_wanted(on_demand, unserved, started, now, run):
    """Run the start command of each on-demand engine whose tasks have a waiting job and no engine, at most once
    per grace period (the engine registers, or a second start is tried)."""
    waiting = unserved({t for tasks, _ in on_demand.values() for t in tasks})
    for name, (tasks, start) in on_demand.items():
        if waiting & set(tasks) and now - started.get(name, float("-inf")) >= ON_DEMAND_GRACE_SECONDS:
            started[name] = now
            run(name, start)


def run_start(name, start):
    """An on-demand engine's start command, logged to engine-<name>.log; a failure is logged, not raised."""
    with (DATA / f"engine-{name}.log").open("ab", buffering=0) as log:
        log.write(f"[{time.strftime('%Y-%m-%d %H:%M:%S')}] supervisor: a job waits; starting {subprocess.list2cmdline(start)}\n".encode())
        try:
            subprocess.run(start, stdout=log, stderr=log, stdin=subprocess.DEVNULL, timeout=60,
                           creationflags=subprocess.CREATE_NO_WINDOW if os.name == "nt" else 0)
        except (OSError, subprocess.SubprocessError) as exc:
            log.write(f"supervisor: the start command failed: {exc!r}\n".encode())


def main():
    with single_instance(DATA / "supervisor.lock"):
        cfg = json.loads((DATA / "config.json").read_text(encoding="utf-8"))
        commands = child_commands(cfg)
        on_demand = on_demand_commands(cfg)
        store = None
        if on_demand:
            from .store import Store
            store = Store(DATA / "queue.sqlite3")
        started, checked = {}, float("-inf")
        children = {}
        logs = {}
        flags = subprocess.CREATE_NO_WINDOW if os.name == "nt" else 0
        try:
            while not (DATA / "stop-service").exists():
                if store and time.monotonic() - checked >= ON_DEMAND_CHECK_SECONDS:
                    checked = time.monotonic()
                    try:
                        start_wanted(on_demand, store.unserved, started, checked, run_start)
                    except Exception as exc:  # the queue's database may be busy or restarting; the next check retries
                        with (DATA / "supervisor.log").open("a", encoding="utf-8") as log:
                            log.write(f"[{time.strftime('%Y-%m-%d %H:%M:%S')}] on-demand check failed: {exc!r}\n")
                for name, (argv, cwd, env) in commands.items():
                    if name not in children or children[name].poll() is not None:
                        if name in logs:
                            logs[name].close()
                        logs[name] = (DATA / (name + ".log")).open("ab", buffering=0)
                        children[name] = subprocess.Popen(argv, cwd=cwd, env={**os.environ, "PYTHONUNBUFFERED": "1", **env},
                            stdout=logs[name], stderr=logs[name], stdin=subprocess.DEVNULL, creationflags=flags)
                (DATA / "service-pids.json").write_text(json.dumps({"supervisor": os.getpid(), **{k: v.pid for k, v in children.items()}}))
                time.sleep(3)
        finally:
            for proc in children.values():
                if proc.poll() is None:
                    proc.terminate()
            for log in logs.values():
                log.close()


if __name__ == "__main__":
    main()
