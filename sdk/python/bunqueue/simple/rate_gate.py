"""Client-side rate limiter for Simple Mode (mirror of rate-gate.ts).

Throttles job starts to ``max`` weight units per ``duration`` ms window,
optionally per group (``group_key`` names a field of job.data). Each job
consumes ``cost`` (its ``job.weight``, default 1) in O(1) memory per job;
oversize jobs (``cost > max``) are admitted once the group window is empty.
"""

from __future__ import annotations

from collections import deque
import math
import threading
import time
from typing import Any, Deque, Dict, Tuple

from ..durations import MAX_WAIT_S
from ..options import _MAX_SAFE_INT
from .validation import option

MAX_TRACKED_GROUPS = 10_000


def _resolve_cost(cost: Any) -> int:
    if isinstance(cost, bool) or not isinstance(cost, int):
        raise ValueError(
            f"cost must be a positive safe integer (1..{_MAX_SAFE_INT}), got {cost!r}"
        )
    if cost <= 0 or cost > _MAX_SAFE_INT:
        raise ValueError(
            f"cost must be a positive safe integer (1..{_MAX_SAFE_INT}), got {cost!r}"
        )
    return int(cost)


class _GroupWindow:
    __slots__ = ("entries", "used")

    def __init__(self) -> None:
        self.entries: Deque[Tuple[float, int]] = deque()
        self.used = 0


class RateGate:
    def __init__(self, options: Dict[str, Any]) -> None:
        self._max = int(options["max"])
        # 0 means 1000 ms, as in 0.2.0; a NaN or negative window never fills
        # (no limit). Bunqueue rejects an infinite one and a max below 1.
        self._duration = float(option(options, "duration", None, 1000))
        self._group_key = options.get("group_key") or options.get("groupKey")
        self._max_groups = MAX_TRACKED_GROUPS
        self._windows: Dict[str, _GroupWindow] = {}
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

    def try_acquire(self, group: str = "", cost: int = 1) -> bool:
        """Atomically reserve ``cost`` weight units in ``group`` if available."""
        needed = _resolve_cost(cost)
        if self._stop.is_set():
            return False
        if not math.isfinite(self._duration) or self._duration <= 0:
            return True
        now = time.monotonic() * 1000.0
        with self._lock:
            if self._stop.is_set():
                return False
            self._prune_locked(now)
            admitted, _ = self._try_admit_locked(group, needed, now)
            return admitted

    def acquire(self, group: str = "", cost: int = 1) -> None:
        """Block until the group's window can admit ``cost``, then record it."""
        if self._stop.is_set():
            raise RuntimeError("RateGate destroyed")
        needed = _resolve_cost(cost)
        if not math.isfinite(self._duration) or self._duration <= 0:
            return
        while True:
            if self._stop.is_set():
                raise RuntimeError("RateGate destroyed")
            now = time.monotonic() * 1000.0
            with self._lock:
                if self._stop.is_set():
                    raise RuntimeError("RateGate destroyed")
                self._prune_locked(now)
                admitted, wait_ms = self._try_admit_locked(group, needed, now)
                if admitted:
                    return
            wait_s = min(max(wait_ms / 1000.0, 0.01), MAX_WAIT_S)
            if self._stop.wait(wait_s):
                raise RuntimeError("RateGate destroyed")

    def _try_admit_locked(self, group: str, needed: int, now: float) -> Tuple[bool, float]:
        gw = self._windows.get(group)
        if gw is None:
            gw = _GroupWindow()
        else:
            while gw.entries and now - gw.entries[0][0] >= self._duration:
                _, expired_cost = gw.entries.popleft()
                gw.used -= expired_cost
            if not gw.entries:
                gw.used = 0

        if self._max <= 0:
            return False, self._duration

        if needed > self._max:
            if gw.used == 0:
                gw.entries.append((now, needed))
                gw.used = needed
                self._record_group_locked(group, gw)
                return True, 0.0
            self._record_group_locked(group, gw)
            return False, gw.entries[-1][0] + self._duration - now

        if gw.used + needed <= self._max:
            gw.entries.append((now, needed))
            gw.used += needed
            self._record_group_locked(group, gw)
            return True, 0.0

        self._record_group_locked(group, gw)
        excess = gw.used + needed - self._max
        freed = 0
        release_ts = gw.entries[0][0]
        for entry_ts, entry_cost in gw.entries:
            freed += entry_cost
            release_ts = entry_ts
            if freed >= excess:
                break
        return False, release_ts + self._duration - now

    def _record_group_locked(self, group: str, window: _GroupWindow) -> None:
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
            for group, gw in self._windows.items()
            if not gw.entries or now - gw.entries[-1][0] >= self._duration
        ]
        for group in stale:
            del self._windows[group]
