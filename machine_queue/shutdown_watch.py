"""Tell the worker when Windows is shutting down or restarting (Windows Update's restarts included).

A hidden top-level window receives WM_QUERYENDSESSION and WM_ENDSESSION, which Windows sends to every
top-level window before the session ends. On the first, begin() runs (restart=resume jobs are asked to save
and stop) and a shutdown block reason names the queue; on the second, the window waits up to wait_seconds
for idle() before returning, because Windows ends the process soon after it returns or after its own
timeout of a few seconds. Whatever happens here, a job interrupted by a restart is still recognized after
boot (worker.recover compares the boot time with the job's start).

Elsewhere SIGTERM does this (cli.py). Standard library only.
"""
import os
import threading
import time

WM_QUERYENDSESSION = 0x0011
WM_ENDSESSION = 0x0016
SHUTDOWN_LEVEL_FIRST = 0x3FF  # highest application level: told before other applications


def watch(begin, idle, wait_seconds=4.0):
    """Start the watcher on its own thread (Windows only; returns None elsewhere)."""
    if os.name != "nt":
        return None
    ready = threading.Event()
    state = {}
    thread = threading.Thread(target=_run, args=(begin, idle, wait_seconds, ready, state), name="shutdown-watch", daemon=True)
    thread.start()
    ready.wait(10)
    return state.get("hwnd")


def _run(begin, idle, wait_seconds, ready, state):
    import ctypes
    from ctypes import wintypes

    user32 = ctypes.WinDLL("user32", use_last_error=True)
    kernel32 = ctypes.WinDLL("kernel32", use_last_error=True)
    lresult = ctypes.c_ssize_t
    wndproc = ctypes.WINFUNCTYPE(lresult, wintypes.HWND, wintypes.UINT, wintypes.WPARAM, wintypes.LPARAM)

    class WndClass(ctypes.Structure):
        _fields_ = [("style", wintypes.UINT), ("lpfnWndProc", wndproc), ("cbClsExtra", ctypes.c_int),
                    ("cbWndExtra", ctypes.c_int), ("hInstance", wintypes.HINSTANCE), ("hIcon", wintypes.HICON),
                    ("hCursor", wintypes.HANDLE), ("hbrBackground", wintypes.HBRUSH),
                    ("lpszMenuName", wintypes.LPCWSTR), ("lpszClassName", wintypes.LPCWSTR)]

    user32.DefWindowProcW.argtypes = [wintypes.HWND, wintypes.UINT, wintypes.WPARAM, wintypes.LPARAM]
    user32.DefWindowProcW.restype = lresult
    user32.CreateWindowExW.argtypes = [wintypes.DWORD, wintypes.LPCWSTR, wintypes.LPCWSTR, wintypes.DWORD,
                                       ctypes.c_int, ctypes.c_int, ctypes.c_int, ctypes.c_int,
                                       wintypes.HWND, wintypes.HMENU, wintypes.HINSTANCE, wintypes.LPVOID]
    user32.CreateWindowExW.restype = wintypes.HWND
    user32.ShutdownBlockReasonCreate.argtypes = [wintypes.HWND, wintypes.LPCWSTR]
    user32.ShutdownBlockReasonDestroy.argtypes = [wintypes.HWND]
    user32.GetMessageW.argtypes = [ctypes.POINTER(wintypes.MSG), wintypes.HWND, wintypes.UINT, wintypes.UINT]
    user32.DispatchMessageW.argtypes = [ctypes.POINTER(wintypes.MSG)]
    kernel32.GetModuleHandleW.restype = wintypes.HMODULE

    started = threading.Event()

    def start():
        if not started.is_set():
            started.set()
            begin()

    def handle(hwnd, msg, wparam, lparam):
        if msg == WM_QUERYENDSESSION:
            user32.ShutdownBlockReasonCreate(hwnd, "Machine Queue is saving running jobs")
            start()
            return 1  # never refuse: the shutdown goes ahead, the jobs get the time Windows gives
        if msg == WM_ENDSESSION:
            if wparam:
                start()
                deadline = time.monotonic() + wait_seconds
                while time.monotonic() < deadline and not idle():
                    time.sleep(0.1)
            user32.ShutdownBlockReasonDestroy(hwnd)
            return 0
        return user32.DefWindowProcW(hwnd, msg, wparam, lparam)

    proc = wndproc(handle)
    state["proc"] = proc  # keep the callback alive for the window's life
    instance = kernel32.GetModuleHandleW(None)
    cls = WndClass(lpfnWndProc=proc, hInstance=instance, lpszClassName="MachineQueueShutdownWatch")
    user32.RegisterClassW(ctypes.byref(cls))
    kernel32.SetProcessShutdownParameters(SHUTDOWN_LEVEL_FIRST, 0)
    # Top-level (no parent) and never shown: message-only windows do not get end-session messages.
    hwnd = user32.CreateWindowExW(0, cls.lpszClassName, "Machine Queue", 0, 0, 0, 0, 0, None, None, instance, None)
    state["hwnd"] = hwnd
    ready.set()
    if not hwnd:
        return
    msg = wintypes.MSG()
    while user32.GetMessageW(ctypes.byref(msg), None, 0, 0) > 0:
        user32.TranslateMessage(ctypes.byref(msg))
        user32.DispatchMessageW(ctypes.byref(msg))
