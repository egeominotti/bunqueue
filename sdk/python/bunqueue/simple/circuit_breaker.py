"""Circuit breaker for worker protection (mirror of circuitBreaker.ts).

CLOSED -> failures >= threshold -> OPEN (worker paused)
                                     |
        <- success --- HALF-OPEN <- reset timeout expires
"""

from __future__ import annotations

import logging
import math
import threading
from typing import Any, Callable, Dict, Optional

from ..durations import wait_seconds
from ..worker import Worker
from .validation import option

logger = logging.getLogger("bunqueue")


def _invoke_callback(name: str, callback: Optional[Callable[..., Any]], *args: Any) -> None:
    if callback is None:
        return
    try:
        callback(*args)
    except Exception:  # noqa: BLE001 - callbacks are isolated from breaker/job state
        logger.warning("circuit breaker %s callback raised", name, exc_info=True)


class WorkerCircuitBreaker:
    def __init__(self, config: Dict[str, Any], worker: Worker) -> None:
        self._config = config
        self._worker = worker
        self._state = "closed"
        self._failures = 0
        self._epoch = 0
        self._timer: Optional[threading.Timer] = None
        self._destroyed = False
        self._lock = threading.Lock()

    @property
    def current_state(self) -> str:
        with self._lock:
            return self._state

    def is_open(self) -> bool:
        with self._lock:
            return self._state == "open"

    def on_success(self) -> None:
        callback: Optional[Callable[..., Any]] = None
        with self._lock:
            if self._state == "half-open":
                self._state = "closed"
                self._failures = 0
                self._epoch += 1
                callback = self._config.get("on_close") or self._config.get("onClose")
            elif self._state == "closed":
                self._failures = 0
        _invoke_callback("on_close", callback)

    def on_failure(self) -> None:
        on_open: Optional[Callable[..., Any]] = None
        failures = 0
        with self._lock:
            if self._destroyed:
                return
            self._failures += 1
            threshold = option(self._config, "threshold", None, 5)
            if threshold != math.inf:
                threshold = int(threshold)
            if self._state == "open":
                return
            if self._state != "half-open" and self._failures < threshold:
                return
            self._state = "open"
            self._epoch += 1
            epoch = self._epoch
            failures = self._failures
            if self._timer:
                self._timer.cancel()
                self._timer = None
            # Serialize pause + timer arming under self._lock so concurrent reset()
            # or half-open transitions can never invert pause/resume state.
            self._worker.pause()
            reset_timeout = float(option(self._config, "reset_timeout", "resetTimeout", 30000))
            if reset_timeout != math.inf:
                delay = wait_seconds(reset_timeout) if reset_timeout > 0 else 0.0
                timer = threading.Timer(delay, self._half_open, args=(epoch,))
                timer.daemon = True
                self._timer = timer
                timer.start()
            on_open = self._config.get("on_open") or self._config.get("onOpen")
        _invoke_callback("on_open", on_open, failures)

    def _half_open(self, expected_epoch: Optional[int] = None) -> None:
        with self._lock:
            if self._destroyed or self._state != "open":
                return
            if expected_epoch is not None and self._epoch != expected_epoch:
                return
            self._state = "half-open"
            self._epoch += 1
            self._timer = None
            self._worker.resume()
            on_half_open = self._config.get("on_half_open") or self._config.get("onHalfOpen")
        _invoke_callback("on_half_open", on_half_open)

    def reset(self) -> None:
        with self._lock:
            self._state = "closed"
            self._failures = 0
            self._epoch += 1
            if self._timer:
                self._timer.cancel()
                self._timer = None
            if self._worker.is_paused():
                self._worker.resume()

    def destroy(self) -> None:
        with self._lock:
            self._destroyed = True
            self._epoch += 1
            if self._timer:
                self._timer.cancel()
                self._timer = None
