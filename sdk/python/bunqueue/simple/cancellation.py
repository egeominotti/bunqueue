"""Graceful job cancellation (mirror of cancellation.ts).

Python has no AbortController; :class:`CancelSignal` exposes the same
``aborted`` surface, checked cooperatively by processors and the middleware
chain.
"""

from __future__ import annotations

import math
import threading
from typing import Any, Dict, List, Optional

from ..durations import number_or_bool, wait_seconds


class CancelSignal:
    """Minimal AbortSignal equivalent: ``signal.aborted`` flips once."""

    def __init__(self) -> None:
        self._event = threading.Event()

    @property
    def aborted(self) -> bool:
        return self._event.is_set()

    def abort(self) -> None:
        self._event.set()

    def wait(self, timeout: Optional[float] = None) -> bool:
        return self._event.wait(timeout)


class CancellationManager:
    def __init__(self) -> None:
        self._signals: Dict[str, CancelSignal] = {}
        self._active_signals: Dict[str, List[CancelSignal]] = {}
        self._timers: Dict[str, threading.Timer] = {}
        self._lock = threading.Lock()

    def register(self, job_id: str) -> CancelSignal:
        signal = CancelSignal()
        with self._lock:
            self._active_signals.setdefault(job_id, []).append(signal)
            self._signals[job_id] = signal
        return signal

    def unregister(self, job_id: str, signal: Optional[CancelSignal] = None) -> None:
        timer: Optional[threading.Timer] = None
        with self._lock:
            if signal is None:
                self._active_signals.pop(job_id, None)
                self._signals.pop(job_id, None)
                timer = self._timers.pop(job_id, None)
            else:
                active = self._active_signals.get(job_id)
                if active is not None:
                    try:
                        active.remove(signal)
                    except ValueError:
                        pass
                    if active:
                        self._signals[job_id] = active[-1]
                    else:
                        self._active_signals.pop(job_id, None)
                        self._signals.pop(job_id, None)
                        timer = self._timers.pop(job_id, None)
                elif self._signals.get(job_id) is signal:
                    self._signals.pop(job_id, None)
                    timer = self._timers.pop(job_id, None)
        if timer:
            timer.cancel()

    def cancel(self, job_id: str, grace_period_ms: Any = 0) -> None:
        """Abort after ``grace_period_ms`` when it is > 0, otherwise at once."""
        with self._lock:
            active = list(self._active_signals.get(job_id, ()))
            latest = self._signals.get(job_id)
        if not active and latest is None:
            return
        targets = active if active else [latest]  # type: ignore[list-item]
        grace = number_or_bool(grace_period_ms, "grace_period_ms", "a number of milliseconds")
        if grace == math.inf:
            raise ValueError(f"grace_period_ms must be finite (got {grace_period_ms!r})")

        def abort_targets() -> None:
            for sig in targets:
                sig.abort()

        if grace > 0:
            timer = threading.Timer(wait_seconds(grace), abort_targets)
            timer.daemon = True
            prev_timer: Optional[threading.Timer] = None
            with self._lock:
                if self._signals.get(job_id) is not latest:
                    return
                prev_timer = self._timers.get(job_id)
                self._timers[job_id] = timer
                timer.start()
            if prev_timer is not None:
                prev_timer.cancel()
        else:
            with self._lock:
                prev_timer = (
                    self._timers.pop(job_id, None)
                    if self._signals.get(job_id) is latest
                    else None
                )
            if prev_timer is not None:
                prev_timer.cancel()
            abort_targets()

    def is_cancelled(self, job_id: str) -> bool:
        with self._lock:
            signal = self._signals.get(job_id)
        return signal.aborted if signal else False

    def get_signal(self, job_id: str) -> Optional[CancelSignal]:
        with self._lock:
            return self._signals.get(job_id)

    def destroy_all(self) -> None:
        with self._lock:
            signals: List[CancelSignal] = []
            for group in self._active_signals.values():
                signals.extend(group)
            for sig in self._signals.values():
                if sig not in signals:
                    signals.append(sig)
            timers = list(self._timers.values())
            self._active_signals.clear()
            self._signals.clear()
            self._timers.clear()
        for timer in timers:
            timer.cancel()
        for signal in signals:
            signal.abort()
