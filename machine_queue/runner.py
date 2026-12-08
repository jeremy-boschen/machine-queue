"""Isolated command supervisor; descendants die with this process on Windows."""
import json
import os
import subprocess
import sys


def main():
    job = None
    if os.name == "nt":
        import win32api
        import win32job
        job = win32job.CreateJobObject(None, "")
        info = win32job.QueryInformationJobObject(job, win32job.JobObjectExtendedLimitInformation)
        info["BasicLimitInformation"]["LimitFlags"] = win32job.JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE
        win32job.SetInformationJobObject(job, win32job.JobObjectExtendedLimitInformation, info)
        win32job.AssignProcessToJobObject(job, win32api.GetCurrentProcess())
    spec = json.loads(sys.stdin.readline())
    env = os.environ.copy()
    for key in list(env):
        if key.startswith("MQ_"):
            del env[key]
    env["PYTHONUNBUFFERED"] = "1"
    env.update(spec.get("mq_env") or {})  # the queue's own signals to the job (MQ_STOP_FILE, MQ_RESTARTS)
    try:
        flags = subprocess.CREATE_NO_WINDOW if os.name == "nt" else 0
        result = subprocess.run(spec["argv"], cwd=spec.get("cwd"), env=env,
                                stdin=subprocess.DEVNULL, shell=False, creationflags=flags)
        sys.stdout.flush()
        sys.stderr.flush()
        # os._exit preserves the exit status before the job object tears down descendants.
        os._exit(result.returncode if 0 <= result.returncode < 256 else 1)
    except Exception as exc:
        print(f"Launch failed: {exc}", file=sys.stderr, flush=True)
        os._exit(127)


if __name__ == "__main__":
    main()
