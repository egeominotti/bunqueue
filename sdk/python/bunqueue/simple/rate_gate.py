"""Client-side rate limiter for Simple Mode (mirror of rate-gate.ts).

Throttles job starts to ``max`` per ``duration`` ms window, optionally per
group (``group_key`` names a field of job.data). A job whose window is full
waits, holding its concurrency slot, until the window frees — the same
observable semantics as the official client's worker limiter.
"""

from __future__ import annotations

import math
import threading
import time
from typing import Any, Dict, List

from ..durations import MAX_WAIT_S
from .validation import option

MAX_TRACKED_GROUPS = 10_000


class RateGate:
    def __init__(self, options: Dict[str, Any]) -> None:
        self._max = int(options["max"])
        # 0 means 1000 ms, as in 0.2.0; a NaN or negative window never fills
        # (no limit). Bunqueue rejects an infinite one and a max below 1.
        self._duration = float(option(options, "duration", None, 1000))
        self._group_key = options.get("group_key") or options.get("groupKey")
        self._max_groups = MAX_TRACKED_GROUPS
        self._windows: Dict[str, List[float]] = {}
        self._lock = threading.Lock()
        self._stop = threading.Event()

    def group_for(self, data: Any) -> str:
        """Resolve the rate-limit group for a job's data."""
        if not self._group_key:
            return ""
        if isinstance(data, dict):
            value = data.get(self._group_key)
            if value is not None:
                return str(value)
        return ""

    def acquire(self, group: str) -> None:
        """Block until the group's window has room, then record the start."""
        if self._stop.is_set():
            raise RuntimeError("RateGate destroyed")
        if not math.isfinite(self._duration) or self._duration <= 0:
            return
        while True:
            if self._stop.is_set():
                raise RuntimeError("RateGate destroyed")
            now = time.monotonic() * 1000
            with self._lock:
                if self._stop.is_set():
                    raise RuntimeError("RateGate destroyed")
                self._prune_locked(now)
                window = [t for t in self._windows.get(group, []) if now - t < self._duration]
                if len(window) < self._max:
                    window.append(now)
                    self._record_group_locked(group, window)
                    return
                self._record_group_locked(group, window)
                oldest = window[0]
            wait_s = min(max((oldest + self._duration - now) / 1000.0, 0.01), MAX_WAIT_S)
            if self._stop.wait(wait_s):
                raise RuntimeError("RateGate destroyed")

    def _record_group_locked(self, group: str, window: List[float]) -> None:
        if group in self._windows:
            del self._windows[group]
        elif len(self._windows) >= self._max_groups:
            del self._windows[next(iter(self._windows))]
        self._windows[group] = window

    def destroy(self) -> None:
        """Unblock any waiting acquire() calls and clear recorded windows."""
        with self._lock:
            self._stop.set()
            self._windows.clear()

    def _prune_locked(self, now: float) -> None:
        """Evict fully-expired groups (high-cardinality group_key safety)."""
        if not math.isfinite(self._duration) or self._duration <= 0:
            self._windows.clear()
            return
        stale = [
            group
            for group, window in self._windows.items()
            if not window or now - window[-1] >= self._duration
        ]
        for group in stale:
            del self._windows[group]
