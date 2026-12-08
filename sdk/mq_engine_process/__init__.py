"""Run one subprocess per job, streaming its output into the job log and stopping its whole tree on cancel."""
import os
import signal
import subprocess
import threading
import time

from mq_engine import Cancelled


def kill_tree(proc):
    """Terminate a process and every descendant. Windows: taskkill /T; POSIX: the process group."""
    if proc.poll() is not None:
        return
    if os.name == "nt":
        subprocess.run(["taskkill", "/T", "/F", "/PID", str(proc.pid)], capture_output=True,
                       creationflags=subprocess.CREATE_NO_WINDOW)
    else:
        try:
            os.killpg(proc.pid, signal.SIGTERM)
            proc.wait(timeout=5)
        except subprocess.TimeoutExpired:
            os.killpg(proc.pid, signal.SIGKILL)
        except ProcessLookupError:
            pass
    proc.wait(timeout=30)


def run_process(job, argv, cwd=None, env=None, on_line=None):
    """Run argv for a job. Every output line goes to job.log and to on_line(line) if given (e.g. to parse
    progress). Raises Cancelled after stopping the tree when the job is cancelled or exceeds a limit.
    Returns the exit code."""
    flags = subprocess.CREATE_NO_WINDOW | subprocess.CREATE_NEW_PROCESS_GROUP if os.name == "nt" else 0
    proc = subprocess.Popen(argv, cwd=cwd, env=env, stdin=subprocess.DEVNULL, stdout=subprocess.PIPE,
                            stderr=subprocess.STDOUT, creationflags=flags, start_new_session=os.name != "nt",
                            text=True, encoding="utf-8", errors="replace", bufsize=1)

    def pump():
        for line in proc.stdout:
            line = line.rstrip("\r\n")
            job.log(line)
            if on_line:
                try:
                    on_line(line)
                except Exception as exc:
                    job.log(f"[mq-engine] progress parser failed: {exc}")

    reader = threading.Thread(target=pump, daemon=True)
    reader.start()
    try:
        while proc.poll() is None:
            if job.cancelled:
                kill_tree(proc)
                reader.join(timeout=5)
                raise Cancelled(job.abort_reason or "cancelled")
            time.sleep(0.2)
        reader.join(timeout=30)
        return proc.returncode
    finally:
        if proc.poll() is None:
            kill_tree(proc)


__all__ = ["kill_tree", "run_process"]
