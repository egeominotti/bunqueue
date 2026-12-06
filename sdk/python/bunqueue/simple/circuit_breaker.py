"""Circuit breaker for worker protection (mirror of circuitBreaker.ts).

CLOSED -> failures >= threshold -> OPEN (worker paused)
                                     |
        <- success --- HALF-OPEN <- reset timeout expires
"""

from __future__ import annotations

import math
import threading
from typing import Any, Dict, Optional

from ..durations import wait_seconds
from ..worker import Worker
from .validation import option


class WorkerCircuitBreaker:
    def __init__(self, config: Dict[str, Any], worker: Worker) -> None:
        self._config = config
        self._worker = worker
        self._state = "closed"
        self._failures = 0
        self._timer: Optional[threading.Timer] = None
        self._destroyed = False
        self._lock = threading.Lock()

    @property
    def current_state(self) -> str:
        return self._state

    def is_open(self) -> bool:
        return self._state == "open"

    def on_success(self) -> None:
        with self._lock:
            if self._state == "half-open":
                self._state = "closed"
                self._failures = 0
                callback = self._config.get("on_close") or self._config.get("onClose")
            elif self._state == "closed":
                self._failures = 0
                callback = None
            else:
                callback = None
        if callback:
            callback()

    def on_failure(self) -> None:
        with self._lock:
            if self._destroyed:
                return
            self._failures += 1
            # 0.2.0 reading: 0 means 5, int() coerces; math.inf never opens.
            threshold = option(self._config, "threshold", None, 5)
            if threshold != math.inf:
                threshold = int(threshold)
            if self._state == "open":
                return
            should_open = self._state == "half-open" or self._failures >= threshold
            if not should_open:
                return
            self._state = "open"
            failures = self._failures
            if self._timer:
                self._timer.cancel()
                self._timer = None
        self._open(failures)

    def _open(self, failures: int) -> None:
        # Pause BEFORE arming half-open timer so a 0-delay timer cannot resume
        # before pause runs.
        self._worker.pause()
        on_open = self._config.get("on_open") or self._config.get("onOpen")
        if on_open:
            on_open(failures)
        reset_timeout = float(option(self._config, "reset_timeout", "resetTimeout", 30000))
        if reset_timeout != math.inf:
            delay = wait_seconds(reset_timeout) if reset_timeout > 0 else 0.0
            with self._lock:
                if self._destroyed or self._state != "open":
                    return
                self._timer = threading.Timer(delay, self._half_open)
                self._timer.daemon = True
                self._timer.start()

    def _half_open(self) -> None:
        with self._lock:
            if self._destroyed or self._state != "open":
                return
            self._state = "half-open"
            self._timer = None
        on_half_open = self._config.get("on_half_open") or self._config.get("onHalfOpen")
        if on_half_open:
            on_half_open()
        self._worker.resume()

    def reset(self) -> None:
        with self._lock:
            self._state = "closed"
            self._failures = 0
            if self._timer:
                self._timer.cancel()
                self._timer = None
        if self._worker.is_paused():
            self._worker.resume()

    def destroy(self) -> None:
        with self._lock:
            self._destroyed = True
            if self._timer:
                self._timer.cancel()
                self._timer = None
