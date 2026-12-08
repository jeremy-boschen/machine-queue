"""Local service operations used by the Bash entry points (services.sh, scripts/*.sh).

Windows runs the supervisor as a hidden process; macOS runs it as the launchd agent
internal.machine-queue, which does not restart it after a clean exit."""
import argparse
import json
import os
import sqlite3
import subprocess
import time
import urllib.request

from .config import DATA, ROOT, config, public_url
from .store import Store

LAUNCHD_LABEL = "internal.machine-queue"
WINDOWS = os.name == "nt"


def start():
    if not WINDOWS:
        return _start_launchd()
    python = ROOT / ".venv" / "Scripts" / "pythonw.exe"
    if not python.is_file() or not (DATA / "config.json").is_file():
        raise RuntimeError("Prepare the Windows virtual environment and initialize Machine Queue first.")
    (DATA / "stop-service").unlink(missing_ok=True)
    if _in_job_object():
        # Started from a task that kills its children when it ends (reverse-proxy's launchers, which run the
        # code sync): start the supervisor through WMI, outside that job, as the boot manager's start command expects.
        command = f'"{python}" -m machine_queue.supervisor'
        script = (f"$r = Invoke-CimMethod -ClassName Win32_Process -MethodName Create -Arguments "
                  f"@{{CommandLine = '{command}'; CurrentDirectory = '{ROOT}'}}; exit $r.ReturnValue")
        out = subprocess.run(["powershell.exe", "-NoProfile", "-NonInteractive", "-Command", script],
                             capture_output=True, text=True, creationflags=subprocess.CREATE_NO_WINDOW)
        if out.returncode:
            raise RuntimeError(f"Could not start the supervisor through WMI ({out.returncode}): {out.stderr.strip()[:300]}")
    else:
        subprocess.Popen(
            [str(python), "-m", "machine_queue.supervisor"], cwd=ROOT,
            stdin=subprocess.DEVNULL, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
            creationflags=subprocess.CREATE_NO_WINDOW,
        )
    print(f"Machine Queue starting behind Reverse Proxy at {public_url()}")


def _in_job_object():
    """Windows: whether this process runs inside a job object (its children would end with that job)."""
    import ctypes
    from ctypes import wintypes
    result = wintypes.BOOL()
    kernel32 = ctypes.WinDLL("kernel32", use_last_error=True)
    kernel32.GetCurrentProcess.restype = wintypes.HANDLE
    kernel32.IsProcessInJob.argtypes = [wintypes.HANDLE, wintypes.HANDLE, ctypes.POINTER(wintypes.BOOL)]
    if not kernel32.IsProcessInJob(kernel32.GetCurrentProcess(), None, ctypes.byref(result)):
        return False
    return bool(result.value)


def _start_launchd():
    plist = os.path.expanduser(f"~/Library/LaunchAgents/{LAUNCHD_LABEL}.plist")
    if not os.path.isfile(plist) or not (DATA / "config.json").is_file():
        raise RuntimeError("Set up this Mac first: install the internal.machine-queue launchd agent.")
    (DATA / "stop-service").unlink(missing_ok=True)
    domain = f"gui/{os.getuid()}"
    if subprocess.run(["launchctl", "print", f"{domain}/{LAUNCHD_LABEL}"], capture_output=True).returncode:
        subprocess.run(["launchctl", "bootstrap", domain, plist], check=True)
    # Without -k this leaves a running supervisor alone and starts one that exited.
    subprocess.run(["launchctl", "kickstart", f"{domain}/{LAUNCHD_LABEL}"], check=True)
    print(f"Machine Queue starting under launchd ({LAUNCHD_LABEL}) at {public_url()}")


def patiently(action, seconds=180):
    """A queue that needs restarting may be holding its database for long stretches: keep trying for a while."""
    deadline = time.monotonic() + seconds
    while True:
        try:
            return action()
        except sqlite3.OperationalError as exc:
            if "locked" not in str(exc) or time.monotonic() > deadline:
                raise
            time.sleep(1)


def stop():
    if not (DATA / "queue.sqlite3").is_file():
        raise RuntimeError("Machine Queue is not initialized.")
    store = patiently(lambda: Store(DATA / "queue.sqlite3"))
    patiently(lambda: store.pause(True, "service-stop"))
    if any(job["state"] in {"running", "cancelling"} for job in patiently(store.snapshot)["jobs"]):
        raise RuntimeError("Dispatch paused, but jobs are active. Let them finish or cancel them before stopping.")
    (DATA / "stop-service").touch()
    print("Stop requested. Dispatch remains paused after restart until resumed.")


def _healthy():
    try:
        server = config().get("server") or "http://127.0.0.1:8787"
        with urllib.request.urlopen(server.rstrip("/") + "/health", timeout=3) as response:
            return response.status == 200
    except (OSError, ValueError):
        return False


def _supervisor_pid():
    """The running supervisor's pid from service-pids.json, or None once it has exited."""
    try:
        pid = int(json.loads((DATA / "service-pids.json").read_text(encoding="utf-8"))["supervisor"])
    except (OSError, ValueError, KeyError, TypeError):
        return None
    if WINDOWS:  # os.kill(pid, 0) would terminate the process on Windows
        out = subprocess.run(["tasklist", "/FI", f"PID eq {pid}", "/NH"], capture_output=True, text=True).stdout
        return pid if str(pid) in out.split() else None
    try:
        os.kill(pid, 0)
    except ProcessLookupError:
        return None
    except PermissionError:
        pass
    return pid


def status():
    """Exit 0 when Machine Queue runs here: its API answers, or its supervisor is alive but the API does not
    (starting, or stuck; code sync's restart is then what it needs). 1 when stopped."""
    pid = _supervisor_pid() if not (DATA / "stop-service").exists() else None
    up = _healthy()
    try:
        paused = (DATA / "queue.sqlite3").is_file() and Store(DATA / "queue.sqlite3").snapshot()["paused"]
    except sqlite3.OperationalError:
        paused = None   # the database is busy; that does not decide whether the queue runs
    state = "up" if up else ("starting, or not answering" if pid else "stopped")
    print(f"Machine Queue: {state}" + (f" (supervisor pid {pid})" if pid else "")
          + ("; dispatch paused" if paused else "; dispatch running" if up and paused is False else ""))
    return 0 if up or pid else 1


def restart(timeout=60):
    """Stop, wait for the supervisor to exit, start again. Dispatch ends as it was before."""
    store = patiently(lambda: Store(DATA / "queue.sqlite3")) if (DATA / "queue.sqlite3").is_file() else None
    was_paused = patiently(store.snapshot)["paused"] if store else True
    try:
        stop()
    except RuntimeError:
        if store and not was_paused:
            patiently(lambda: store.pause(False, "service-restart"))
        raise
    deadline = time.monotonic() + timeout
    while _supervisor_pid() and time.monotonic() < deadline:
        time.sleep(1)
    if _supervisor_pid():
        raise RuntimeError(f"The supervisor did not exit within {timeout} s; data/stop-service is left in place.")
    start()
    if store and not was_paused:
        patiently(lambda: store.pause(False, "service-restart"))
        print("Dispatch resumed, as it was before the restart.")


def install_startup():
    """Register Machine Queue with Reverse Proxy's boot manager (one boot task starts every registered
    service, logged in or not) and remove the old per-user Startup shortcut."""
    from pathlib import Path
    from win32com.client import Dispatch

    python = ROOT / ".venv" / "Scripts" / "python.exe"
    if not python.is_file():
        raise RuntimeError("Prepare the Windows virtual environment first.")
    registry = ROOT.parent / "reverse-proxy" / "router.windows.json"
    if not registry.is_file():
        raise RuntimeError(f"No Reverse Proxy registry at {registry}: set up reverse-proxy first.")
    cfg = json.loads(registry.read_text(encoding="utf-8-sig"))
    root = ROOT.as_posix()
    cfg.setdefault("apps", {})["machine-queue"] = {
        "cwd": root, "start": [python.as_posix(), "-m", "machine_queue.service", "start"],
        "log": f"{root}/data/service-start.log"}
    registry.write_text(json.dumps(cfg, indent=4) + "\n", encoding="utf-8")
    print(f"Registered machine-queue with Reverse Proxy's boot manager: {registry}")
    shortcut = Path(Dispatch("WScript.Shell").SpecialFolders("Startup")) / "Machine Queue.lnk"
    if shortcut.exists():
        shortcut.unlink()
        print(f"Removed the old login shortcut {shortcut}")
    print("Reverse Proxy's boot task starts it at boot: run ./app-tasks install there once (elevated).")


def remove_legacy_firewall():
    from win32com.client import Dispatch

    rules = Dispatch("HNetCfg.FwPolicy2").Rules
    name = "Machine Queue HTTPS (home subnet)"
    # Enumerate first: absence is normal, but access failures must not be hidden.
    if any(rule.Name == name for rule in rules):
        try:
            rules.Remove(name)
        except Exception as exc:
            raise RuntimeError("Removing the legacy firewall rule requires an elevated Git Bash session.") from exc
        print("Removed the legacy Machine Queue HTTPS firewall rule.")
    else:
        print("No legacy Machine Queue HTTPS firewall rule found.")
    print(f"Use {public_url()}. No Machine Queue LAN port is required.")


def main():
    actions = {"start": start, "stop": stop, "restart": restart, "status": status,
               "install-startup": install_startup, "enable-lan": remove_legacy_firewall}
    parser = argparse.ArgumentParser(description="Machine Queue service operations (Git Bash on Windows, launchd on macOS)")
    parser.add_argument("action", choices=actions)
    args = parser.parse_args()
    if not WINDOWS and args.action in {"install-startup", "enable-lan"}:
        parser.exit(1, f"{args.action} requires Windows.\n")
    try:
        parser.exit(actions[args.action]() or 0)
    except Exception as exc:
        parser.exit(1, f"{exc}\n")


if __name__ == "__main__":
    main()
