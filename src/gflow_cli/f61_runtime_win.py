"""Windows 只读探针。仅对执行器树内的候选 PID 查询资源。"""

from __future__ import annotations

import ctypes as c
import sys
from ctypes import wintypes as w

from gflow_cli.f61_runtime import Monitor, Process, Snapshot


class _Entry(c.Structure):
    _fields_ = [
        ("size", w.DWORD),
        ("usage", w.DWORD),
        ("pid", w.DWORD),
        ("heap", c.c_size_t),
        ("module", w.DWORD),
        ("threads", w.DWORD),
        ("parent", w.DWORD),
        ("priority", w.LONG),
        ("flags", w.DWORD),
        ("exe", w.WCHAR * 260),
    ]


class _Memory(c.Structure):
    _fields_ = [
        ("size", w.DWORD),
        ("faults", w.DWORD),
        ("peak", c.c_size_t),
        ("rss", c.c_size_t),
        ("other", c.c_size_t * 6),
    ]


if sys.platform == "win32":
    _kernel = c.WinDLL("kernel32", use_last_error=True)
    _user = c.WinDLL("user32", use_last_error=True)
    _kernel.OpenProcess.restype = w.HANDLE
    _kernel.OpenProcess.argtypes = [w.DWORD, w.BOOL, w.DWORD]
    _kernel.CloseHandle.argtypes = [w.HANDLE]
    _kernel.CreateToolhelp32Snapshot.restype = w.HANDLE
    _kernel.GetProcessTimes.argtypes = [w.HANDLE] + [c.POINTER(c.c_uint64)] * 4
    _kernel.K32GetProcessMemoryInfo.argtypes = [w.HANDLE, c.POINTER(_Memory), w.DWORD]
    _kernel.Process32FirstW.argtypes = [w.HANDLE, c.POINTER(_Entry)]
    _kernel.Process32NextW.argtypes = [w.HANDLE, c.POINTER(_Entry)]
    _user.GetForegroundWindow.restype = w.HWND
    _user.GetWindowThreadProcessId.argtypes = [w.HWND, c.POINTER(w.DWORD)]


def read_process(pid: int) -> Process:
    if sys.platform != "win32":
        raise OSError
    handle = _kernel.OpenProcess(0x1000, False, pid)  # PROCESS_QUERY_LIMITED_INFORMATION
    if not handle:
        raise c.WinError(c.get_last_error())
    try:
        born, end, kernel, user = (c.c_uint64() for _ in range(4))
        memory = _Memory(c.sizeof(_Memory))
        if not _kernel.GetProcessTimes(handle, born, end, kernel, user):
            raise c.WinError(c.get_last_error())
        if not _kernel.K32GetProcessMemoryInfo(handle, memory, memory.size):
            raise c.WinError(c.get_last_error())
        return Process(pid, born.value, (kernel.value + user.value) / 10_000_000, memory.rss)
    finally:
        _kernel.CloseHandle(handle)


def snapshot() -> Snapshot:
    if sys.platform != "win32":
        raise OSError
    # 与进程创建时间使用同一 FILETIME 时基，拒绝快照后复用的 PID。
    captured = c.c_uint64()
    _kernel.GetSystemTimePreciseAsFileTime(c.byref(captured))
    handle = _kernel.CreateToolhelp32Snapshot(2, 0)  # TH32CS_SNAPPROCESS
    if handle == w.HANDLE(-1).value:
        raise c.WinError(c.get_last_error())
    parents: dict[int, int] = {}
    try:
        entry = _Entry(c.sizeof(_Entry))
        if not _kernel.Process32FirstW(handle, entry):
            raise c.WinError(c.get_last_error())
        while True:
            parents[entry.pid] = entry.parent
            if not _kernel.Process32NextW(handle, entry):
                if c.get_last_error() != 18:  # ERROR_NO_MORE_FILES
                    raise c.WinError(c.get_last_error())
                break
    finally:
        _kernel.CloseHandle(handle)
    fg = w.DWORD()
    window = _user.GetForegroundWindow()
    if window:
        _user.GetWindowThreadProcessId(window, fg)
    return Snapshot(parents, read_process, fg.value or None, captured.value)


def attach(run_id: str, pid: int) -> Monitor | None:
    """在执行器存活时绑定一次。无法确认身份时跳过本次监测。"""
    try:
        return Monitor(run_id, read_process(pid), snapshot)
    except Exception:
        return None
