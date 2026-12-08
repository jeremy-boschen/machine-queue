"""A child process this program owns together with everything it starts, and a verified way to stop them.

Windows: the child starts suspended, joins a job object of its own (kill-on-close, so it also ends when
this program dies), then resumes; stopping terminates the job and waits until it holds no process.
POSIX: the child leads a new session; stopping signals its process group (TERM, then KILL) and waits
until no member is left. Ownership is never inferred from a port or a process name.
Standard library only.
"""
import os
import signal
import subprocess
import threading
import time

if os.name == "nt":
    import ctypes
    from ctypes import wintypes

    _kernel32 = ctypes.WinDLL("kernel32", use_last_error=True)
    _ntdll = ctypes.WinDLL("ntdll")
    _kernel32.CreateJobObjectW.restype = wintypes.HANDLE
    _kernel32.OpenProcess.restype = wintypes.HANDLE

    class _IoCounters(ctypes.Structure):
        _fields_ = [(name, ctypes.c_ulonglong) for name in (
            "ReadOperationCount", "WriteOperationCount", "OtherOperationCount",
            "ReadTransferCount", "WriteTransferCount", "OtherTransferCount")]

    class _BasicLimits(ctypes.Structure):
        _fields_ = [("PerProcessUserTimeLimit", ctypes.c_int64), ("PerJobUserTimeLimit", ctypes.c_int64),
                    ("LimitFlags", wintypes.DWORD), ("MinimumWorkingSetSize", ctypes.c_size_t),
                    ("MaximumWorkingSetSize", ctypes.c_size_t), ("ActiveProcessLimit", wintypes.DWORD),
                    ("Affinity", ctypes.c_size_t), ("PriorityClass", wintypes.DWORD),
                    ("SchedulingClass", wintypes.DWORD)]

    class _ExtendedLimits(ctypes.Structure):
        _fields_ = [("BasicLimitInformation", _BasicLimits), ("IoInfo", _IoCounters),
                    ("ProcessMemoryLimit", ctypes.c_size_t), ("JobMemoryLimit", ctypes.c_size_t),
                    ("PeakProcessMemoryUsed", ctypes.c_size_t), ("PeakJobMemoryUsed", ctypes.c_size_t)]

    class _Accounting(ctypes.Structure):
        _fields_ = [("TotalUserTime", ctypes.c_int64), ("TotalKernelTime", ctypes.c_int64),
                    ("ThisPeriodTotalUserTime", ctypes.c_int64), ("ThisPeriodTotalKernelTime", ctypes.c_int64),
                    ("TotalPageFaultCount", wintypes.DWORD), ("TotalProcesses", wintypes.DWORD),
                    ("ActiveProcesses", wintypes.DWORD), ("TotalTerminatedProcesses", wintypes.DWORD)]

    def _check(ok):
        if not ok:
            raise ctypes.WinError(ctypes.get_last_error())
        return ok


class StopNotVerified(RuntimeError):
    """The child or one of its descendants is still running after the stop."""


class OwnedProcess:
    """Start argv with its output sent to on_output(bytes) from a reader thread."""

    def __init__(self, argv, cwd=None, env=None, on_output=None):
        self.argv = list(argv)
        self._job = None
        flags = 0
        if os.name == "nt":
            flags = subprocess.CREATE_NO_WINDOW | subprocess.CREATE_NEW_PROCESS_GROUP | 0x4  # CREATE_SUSPENDED
        self.proc = subprocess.Popen(self.argv, cwd=cwd, env=env, stdin=subprocess.DEVNULL, stdout=subprocess.PIPE,
                                     stderr=subprocess.STDOUT, creationflags=flags, start_new_session=os.name != "nt")
        self.pid = self.proc.pid
        if os.name == "nt":
            try:
                self._job = _check(_kernel32.CreateJobObjectW(None, None))
                limits = _ExtendedLimits()
                limits.BasicLimitInformation.LimitFlags = 0x2000  # JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE
                _check(_kernel32.SetInformationJobObject(wintypes.HANDLE(self._job), 9, ctypes.byref(limits),
                                                         ctypes.sizeof(limits)))
                _check(_kernel32.AssignProcessToJobObject(wintypes.HANDLE(self._job), wintypes.HANDLE(int(self.proc._handle))))
            finally:
                # Resume even when the job could not be set up, so the child is never left frozen;
                # stop() then falls back to taskkill /T.
                _ntdll.NtResumeProcess(wintypes.HANDLE(int(self.proc._handle)))
        self._reader = threading.Thread(target=self._pump, args=(on_output,), name=f"output-{self.pid}", daemon=True)
        self._reader.start()

    def _pump(self, on_output):
        stream = self.proc.stdout
        while True:
            chunk = stream.read1(65536) if hasattr(stream, "read1") else stream.read(4096)
            if not chunk:
                return
            if on_output:
                try:
                    on_output(chunk)
                except Exception:
                    pass

    def poll(self):
        return self.proc.poll()

    def alive(self):
        """True while the child or any process it started is still running."""
        if os.name == "nt":
            if self._job is None:
                return self.proc.poll() is None
            info = _Accounting()
            if not _kernel32.QueryInformationJobObject(wintypes.HANDLE(self._job), 1, ctypes.byref(info),
                                                       ctypes.sizeof(info), None):
                return self.proc.poll() is None
            return info.ActiveProcesses > 0
        self.proc.poll()  # reap the leader, so a zombie does not keep the group alive
        try:
            os.killpg(self.pid, 0)
            return True
        except ProcessLookupError:
            return False
        except PermissionError:
            return True

    def pids(self):
        """Every live process of the tree: the child and what it started (a Windows venv python.exe is a
        launcher whose child is the real interpreter, so the child alone is not the process doing the work)."""
        if os.name == "nt":
            if self._job is None:
                return [self.pid] if self.proc.poll() is None else []

            class _List(ctypes.Structure):
                _fields_ = [("Assigned", wintypes.DWORD), ("InList", wintypes.DWORD),
                            ("Ids", ctypes.c_size_t * 256)]
            info = _List()
            if not _kernel32.QueryInformationJobObject(wintypes.HANDLE(self._job), 3, ctypes.byref(info),
                                                       ctypes.sizeof(info), None):
                return [self.pid] if self.proc.poll() is None else []
            return [int(info.Ids[i]) for i in range(info.InList)]
        try:
            out = subprocess.run(["pgrep", "-g", str(self.pid)], capture_output=True, text=True, timeout=5).stdout
            return sorted(int(p) for p in out.split())
        except (OSError, ValueError, subprocess.TimeoutExpired):
            return [self.pid] if self.proc.poll() is None else []

    def suspend(self):
        """Freeze the child (tests and the hang drill); the manager never does this on its own."""
        if os.name == "nt":
            _ntdll.NtSuspendProcess(wintypes.HANDLE(int(self.proc._handle)))
        else:
            os.killpg(self.pid, signal.SIGSTOP)

    def stop(self, timeout=30):
        """Stop the child and all its descendants; raise StopNotVerified if any survive the timeout."""
        deadline = time.monotonic() + timeout
        if os.name == "nt":
            if self._job is not None:
                _kernel32.TerminateJobObject(wintypes.HANDLE(self._job), 1)
            else:
                subprocess.run(["taskkill", "/T", "/F", "/PID", str(self.pid)], capture_output=True,
                               creationflags=subprocess.CREATE_NO_WINDOW)
        else:
            try:
                os.killpg(self.pid, signal.SIGCONT)  # a stopped group cannot act on TERM
                os.killpg(self.pid, signal.SIGTERM)
            except ProcessLookupError:
                pass
            grace = time.monotonic() + min(10, timeout / 2)
            while self.alive() and time.monotonic() < grace:
                time.sleep(0.1)
            if self.alive():
                try:
                    os.killpg(self.pid, signal.SIGKILL)
                except ProcessLookupError:
                    pass
        while self.alive() and time.monotonic() < deadline:
            time.sleep(0.1)
        if self.alive():
            raise StopNotVerified(f"process {self.pid} or a descendant is still running")
        try:
            self.proc.wait(timeout=max(1, deadline - time.monotonic()))
        except subprocess.TimeoutExpired:
            raise StopNotVerified(f"process {self.pid} did not exit") from None
        self._reader.join(timeout=5)
        self.close()

    def close(self):
        if os.name == "nt" and self._job is not None:
            _kernel32.CloseHandle(wintypes.HANDLE(self._job))
            self._job = None


def start_stamp(pid):
    """POSIX: the process's start time as ps prints it, recorded with its pid to recognise it later."""
    if os.name == "nt":
        return None
    try:
        return subprocess.run(["ps", "-o", "lstart=", "-p", str(pid)], capture_output=True, text=True,
                              timeout=5).stdout.strip() or None
    except (OSError, subprocess.TimeoutExpired):
        return None


def stop_recorded_group(pid, stamp, timeout=30):
    """POSIX only: stop a process group this program started in an earlier life, recorded as its leader's
    pid and start stamp. A leader that no longer matches the stamp is someone else's and is never
    signalled. Returns True when nothing of the group is left. Windows needs none of this: a job
    object dies with its owner."""
    if os.name == "nt" or not pid:
        return True
    now = start_stamp(pid)
    if now is not None and now != stamp:
        return True  # the pid now belongs to another process; a pid is not reused while its group lives
    deadline = time.monotonic() + timeout
    for sig in (signal.SIGCONT, signal.SIGTERM):
        try:
            os.killpg(pid, sig)
        except ProcessLookupError:
            return True
        except PermissionError:
            return False
    while time.monotonic() < deadline:
        try:
            os.killpg(pid, 0)
        except ProcessLookupError:
            return True
        if time.monotonic() > deadline - timeout / 2:
            try:
                os.killpg(pid, signal.SIGKILL)
            except ProcessLookupError:
                return True
        time.sleep(0.2)
    return False
