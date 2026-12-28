"""Lightweight in-memory latency tracker: per-operation rolling samples -> count / p50 / p95 / max.

Zero dependencies, cheap (just an append to a bounded deque per call). Its point is to read REAL
latency on the live server — the only place with real accounts + a real Telegram — since every
benchmark done offline is synthetic. API requests and message delivery feed it; the owner reads it
with the bot's /perf command (and /perf reset clears the window)."""

from __future__ import annotations

import time
from collections import defaultdict, deque

_SAMPLES = 80  # per operation; a rolling window of recent samples
_MAX_AGE_S = 600.0  # expire samples older than 10 minutes so startup spikes don't stick for hours
_store: dict[str, deque[tuple[float, float]]] = defaultdict(lambda: deque(maxlen=_SAMPLES))
_traces: deque[dict] = deque(maxlen=220)
_loop_lags: deque[tuple[float, float]] = deque(maxlen=120)
_loop_stalls_200ms: int = 0
_last_loop_tick_mono: float = 0.0
_loop_tick_interval: float = 0.5


def record_trace(
    kind: str,
    name: str,
    ms: float,
    *,
    pid: int | None = None,
    profile: str = "",
    detail: str = "",
    ok: bool = True,
) -> None:
    """Append a slow-operation or error trace entry to the bounded diagnostic ring buffer."""
    _traces.append({
        "ts": round(time.time(), 3),
        "kind": str(kind),
        "name": str(name),
        "ms": round(float(ms or 0.0), 1),
        "pid": int(pid) if pid is not None else None,
        "profile": str(profile or ""),
        "detail": str(detail or "")[:240],
        "ok": bool(ok),
    })


def recent_traces(*, pid: int | None = None, limit: int = 80) -> list[dict]:
    """Return newest-first diagnostic trace entries, optionally filtered by profile ID."""
    items = list(_traces)
    if pid is not None:
        p_int = int(pid)
        items = [x for x in items if x.get("pid") == p_int]
    items.reverse()
    return items[: max(1, min(220, int(limit)))]


def record_loop_lag(lag_ms: float) -> None:
    global _loop_stalls_200ms
    val = max(0.0, float(lag_ms or 0.0))
    _loop_lags.append((time.monotonic(), val))
    if val >= 200.0:
        _loop_stalls_200ms += 1
        if val >= 350.0:
            record_trace("event_loop", "asyncio event-loop stall", val, detail=f"блокировка цикла событий на {val:.0f} мс", ok=val < 1200.0)


def loop_lag_stats() -> dict:
    vals = _fresh_vals(_loop_lags, time.monotonic())
    if not vals:
        return {"n": 0, "p50_ms": 0.0, "p95_ms": 0.0, "max_ms": 0.0, "stalls_over_200ms": _loop_stalls_200ms}
    return {
        "n": len(vals),
        "p50_ms": round(_pct(vals, 0.5), 1),
        "p95_ms": round(_pct(vals, 0.95), 1),
        "max_ms": round(vals[-1], 1),
        "stalls_over_200ms": _loop_stalls_200ms,
    }


def loop_stall_since(since_mono: float) -> float:
    """Return max event-loop stall (ms >= 200ms) observed since `since_mono` (including an active overdue
    tick when FIFO callbacks run right as the loop unfreezes before `monitor_event_loop` wakes up)."""
    best = 0.0
    for ts_m, lag_ms in list(_loop_lags):
        if ts_m >= since_mono and lag_ms >= 200.0 and lag_ms > best:
            best = lag_ms
    if _last_loop_tick_mono > 0.0:
        now_m = time.monotonic()
        overdue_ms = (now_m - _last_loop_tick_mono - _loop_tick_interval) * 1000.0
        if overdue_ms >= 200.0:
            span_ms = max(0.0, (now_m - since_mono) * 1000.0)
            cand = min(overdue_ms, span_ms) if span_ms > 0.0 else overdue_ms
            if cand >= 200.0 and cand > best:
                best = cand
    return best


async def monitor_event_loop(interval: float = 0.5) -> None:
    """Background coroutine measuring real asyncio event-loop scheduling delay every `interval` seconds."""
    import asyncio
    global _last_loop_tick_mono, _loop_tick_interval
    _loop_tick_interval = float(interval)
    while True:
        _last_loop_tick_mono = time.monotonic()
        t0 = time.perf_counter()
        await asyncio.sleep(interval)
        lag_ms = max(0.0, (time.perf_counter() - t0 - interval) * 1000.0)
        _last_loop_tick_mono = time.monotonic()
        record_loop_lag(lag_ms)


def record(op: str, ms: float) -> None:
    _store[op].append((time.monotonic(), ms))


def clear_op(op: str) -> None:
    _store.pop(op, None)


class timer:
    """Context manager that records elapsed milliseconds under ``op``. Works sync or async:
    ``with perf.timer("x"):`` or ``async with perf.timer("x"):``."""

    __slots__ = ("op", "_t")

    def __init__(self, op: str) -> None:
        self.op = op

    def __enter__(self) -> "timer":
        self._t = time.perf_counter()
        return self

    def __exit__(self, *exc: object) -> None:
        record(self.op, (time.perf_counter() - self._t) * 1000)

    async def __aenter__(self) -> "timer":
        self._t = time.perf_counter()
        return self

    async def __aexit__(self, *exc: object) -> None:
        record(self.op, (time.perf_counter() - self._t) * 1000)


def _pct(vals: list[float], p: float) -> float:
    """Linear-interpolated percentile of an already-sorted list."""
    if not vals:
        return 0.0
    k = (len(vals) - 1) * p
    f = int(k)
    if f + 1 < len(vals):
        return vals[f] + (vals[f + 1] - vals[f]) * (k - f)
    return vals[f]


def _fresh_vals(dq: deque[tuple[float, float]], now_m: float) -> list[float]:
    cutoff = now_m - _MAX_AGE_S
    while dq and dq[0][0] < cutoff:
        dq.popleft()
    return sorted(v for _, v in dq)


def stats() -> list[dict]:
    """One row per operation, worst p95 first."""
    now_m = time.monotonic()
    out: list[dict] = []
    for op, dq in list(_store.items()):
        vals = _fresh_vals(dq, now_m)
        if not vals:
            continue
        out.append({"op": op, "n": len(vals), "p50": round(_pct(vals, 0.5), 1),
                    "p95": round(_pct(vals, 0.95), 1), "max": round(vals[-1], 1)})
    out.sort(key=lambda d: d["p95"], reverse=True)
    return out


def get(op: str) -> dict | None:
    """Stats for a single operation, or None if it has no samples yet."""
    dq = _store.get(op)
    if not dq:
        return None
    vals = _fresh_vals(dq, time.monotonic())
    if not vals:
        return None
    return {"op": op, "n": len(vals), "p50": round(_pct(vals, 0.5), 1),
            "p95": round(_pct(vals, 0.95), 1), "max": round(vals[-1], 1)}


def reset() -> None:
    global _loop_stalls_200ms, _last_loop_tick_mono
    _store.clear()
    _traces.clear()
    _loop_lags.clear()
    _loop_stalls_200ms = 0
    _last_loop_tick_mono = 0.0


_START_TS = time.time()
_LAST_CPU_TIMES: tuple[int, int, int] | None = None
_LAST_CPU_AT: float = 0.0
_LAST_CPU_PCT: float = 0.0


def _win32_cpu_times() -> tuple[int, int, int] | None:
    try:
        import ctypes
        from ctypes import wintypes

        class FILETIME(ctypes.Structure):
            _fields_ = [("dwLowDateTime", wintypes.DWORD), ("dwHighDateTime", wintypes.DWORD)]

        idle, kernel, user = FILETIME(), FILETIME(), FILETIME()
        if ctypes.windll.kernel32.GetSystemTimes(ctypes.byref(idle), ctypes.byref(kernel), ctypes.byref(user)):
            i = (idle.dwHighDateTime << 32) | idle.dwLowDateTime
            k = (kernel.dwHighDateTime << 32) | kernel.dwLowDateTime
            u = (user.dwHighDateTime << 32) | user.dwLowDateTime
            return i, k, u
    except Exception:
        pass
    return None


def sample_cpu_percent(wait_if_cold: float = 0.12) -> float:
    """Return current system CPU usage percent (0..100) using Win32 GetSystemTimes or /proc/stat."""
    global _LAST_CPU_TIMES, _LAST_CPU_AT, _LAST_CPU_PCT
    import sys

    now = time.monotonic()
    if sys.platform == "win32":
        t1 = _win32_cpu_times()
        if t1 is None:
            return 0.0
        if _LAST_CPU_TIMES is None or (now - _LAST_CPU_AT) > 30.0:
            _LAST_CPU_TIMES = t1
            _LAST_CPU_AT = now
            if wait_if_cold > 0:
                time.sleep(wait_if_cold)
                t2 = _win32_cpu_times()
                if t2 is not None:
                    idle_d = t2[0] - t1[0]
                    total_d = (t2[1] - t1[1]) + (t2[2] - t1[2])
                    if total_d > 0:
                        _LAST_CPU_PCT = round(max(0.0, min(100.0, (1.0 - idle_d / total_d) * 100.0)), 1)
                    _LAST_CPU_TIMES = t2
                    _LAST_CPU_AT = time.monotonic()
            return _LAST_CPU_PCT
        if (now - _LAST_CPU_AT) < 0.8:
            return _LAST_CPU_PCT
        prev = _LAST_CPU_TIMES
        idle_d = t1[0] - prev[0]
        total_d = (t1[1] - prev[1]) + (t1[2] - prev[2])
        _LAST_CPU_TIMES = t1
        _LAST_CPU_AT = now
        if total_d > 0:
            _LAST_CPU_PCT = round(max(0.0, min(100.0, (1.0 - idle_d / total_d) * 100.0)), 1)
        return _LAST_CPU_PCT

    # Linux /proc/stat fallback
    try:
        with open("/proc/stat", encoding="utf-8") as f:
            parts = [int(x) for x in f.readline().split()[1:]]
        idle = parts[3] + (parts[4] if len(parts) > 4 else 0)
        total = sum(parts)
        if _LAST_CPU_TIMES is not None and (now - _LAST_CPU_AT) <= 30.0:
            idle_d = idle - _LAST_CPU_TIMES[0]
            total_d = total - _LAST_CPU_TIMES[1]
            if total_d > 0:
                _LAST_CPU_PCT = round(max(0.0, min(100.0, (1.0 - idle_d / total_d) * 100.0)), 1)
        _LAST_CPU_TIMES = (idle, total, 0)
        _LAST_CPU_AT = now
    except Exception:
        pass
    return _LAST_CPU_PCT


def system_metrics(data_path: str | None = None) -> dict:
    """Collect live CPU %, RAM (total/used/avail/%), Disk, Process RAM, and Server Uptime."""
    import os
    import shutil
    import sys

    cpu_pct = sample_cpu_percent(wait_if_cold=0.12)
    cpu_cores = os.cpu_count() or 1

    ram_total_gb = 0.0
    ram_avail_gb = 0.0
    ram_used_gb = 0.0
    ram_pct = 0.0
    proc_ram_mb = 0.0

    if sys.platform == "win32":
        try:
            import ctypes
            from ctypes import wintypes

            class MEMORYSTATUSEX(ctypes.Structure):
                _fields_ = [
                    ("dwLength", wintypes.DWORD),
                    ("dwMemoryLoad", wintypes.DWORD),
                    ("ullTotalPhys", ctypes.c_ulonglong),
                    ("ullAvailPhys", ctypes.c_ulonglong),
                    ("ullTotalPageFile", ctypes.c_ulonglong),
                    ("ullAvailPageFile", ctypes.c_ulonglong),
                    ("ullTotalVirtual", ctypes.c_ulonglong),
                    ("ullAvailVirtual", ctypes.c_ulonglong),
                    ("ullAvailExtendedVirtual", ctypes.c_ulonglong),
                ]

            stat = MEMORYSTATUSEX()
            stat.dwLength = ctypes.sizeof(MEMORYSTATUSEX)
            if ctypes.windll.kernel32.GlobalMemoryStatusEx(ctypes.byref(stat)):
                ram_total_gb = round(stat.ullTotalPhys / (1024 ** 3), 1)
                ram_avail_gb = round(stat.ullAvailPhys / (1024 ** 3), 1)
                ram_used_gb = round(max(0.0, (stat.ullTotalPhys - stat.ullAvailPhys) / (1024 ** 3)), 1)
                ram_pct = float(stat.dwMemoryLoad)

            class PROCESS_MEMORY_COUNTERS(ctypes.Structure):
                _fields_ = [
                    ("cb", wintypes.DWORD),
                    ("PageFaultCount", wintypes.DWORD),
                    ("PeakWorkingSetSize", ctypes.c_size_t),
                    ("WorkingSetSize", ctypes.c_size_t),
                    ("QuotaPeakPagedPoolUsage", ctypes.c_size_t),
                    ("QuotaPagedPoolUsage", ctypes.c_size_t),
                    ("QuotaPeakNonPagedPoolUsage", ctypes.c_size_t),
                    ("QuotaNonPagedPoolUsage", ctypes.c_size_t),
                    ("PagefileUsage", ctypes.c_size_t),
                    ("PeakPagefileUsage", ctypes.c_size_t),
                ]

            pmc = PROCESS_MEMORY_COUNTERS()
            pmc.cb = ctypes.sizeof(PROCESS_MEMORY_COUNTERS)
            k32 = ctypes.windll.kernel32
            k32.GetCurrentProcess.restype = wintypes.HANDLE
            k32.K32GetProcessMemoryInfo.argtypes = [wintypes.HANDLE, ctypes.c_void_p, wintypes.DWORD]
            k32.K32GetProcessMemoryInfo.restype = wintypes.BOOL
            h_proc = k32.GetCurrentProcess()
            if k32.K32GetProcessMemoryInfo(h_proc, ctypes.byref(pmc), pmc.cb):
                proc_ram_mb = round(pmc.WorkingSetSize / (1024 * 1024), 1)
        except Exception:
            pass
    else:
        try:
            meminfo = {}
            with open("/proc/meminfo", encoding="utf-8") as f:
                for line in f:
                    k, _, v = line.partition(":")
                    meminfo[k.strip()] = int(v.strip().split()[0]) * 1024
            tot = meminfo.get("MemTotal", 0)
            avail = meminfo.get("MemAvailable", meminfo.get("MemFree", 0))
            if tot > 0:
                ram_total_gb = round(tot / (1024 ** 3), 1)
                ram_avail_gb = round(avail / (1024 ** 3), 1)
                ram_used_gb = round((tot - avail) / (1024 ** 3), 1)
                ram_pct = round((tot - avail) * 100.0 / tot, 1)
        except Exception:
            pass

    disk_total_gb = 0.0
    disk_free_gb = 0.0
    disk_used_gb = 0.0
    disk_pct = 0.0
    try:
        du = shutil.disk_usage(data_path or ".")
        disk_total_gb = round(du.total / (1024 ** 3), 1)
        disk_free_gb = round(du.free / (1024 ** 3), 1)
        disk_used_gb = round((du.total - du.free) / (1024 ** 3), 1)
        disk_pct = round((du.total - du.free) * 100.0 / du.total, 1) if du.total else 0.0
    except Exception:
        pass

    uptime_s = int(max(0.0, time.time() - _START_TS))
    if cpu_pct >= 85.0 or ram_pct >= 90.0:
        level = "red"
        status_label = "🔴 Перегрузка сервера"
    elif cpu_pct >= 65.0 or ram_pct >= 80.0:
        level = "yellow"
        status_label = "🟡 Повышенная нагрузка"
    else:
        level = "green"
        status_label = "🟢 Сервер работает стабильно"

    return {
        "level": level,
        "status_label": status_label,
        "cpu_percent": cpu_pct,
        "cpu_cores": cpu_cores,
        "ram_total_gb": ram_total_gb,
        "ram_used_gb": ram_used_gb,
        "ram_avail_gb": ram_avail_gb,
        "ram_percent": ram_pct,
        "proc_ram_mb": proc_ram_mb,
        "disk_total_gb": disk_total_gb,
        "disk_free_gb": disk_free_gb,
        "disk_used_gb": disk_used_gb,
        "disk_percent": disk_pct,
        "uptime_s": uptime_s,
    }
