"""Batches completed-job ACKs into ACKB round-trips for higher throughput.

Opt-in (see the Worker ``ack_batch`` option; mirrors the TypeScript SDK's
AckBatcher). Items flush when the buffer reaches ``max_size`` or after
``max_delay_ms``, whichever comes first; :meth:`flush` drains the rest on
shutdown. Each item's ``on_settled`` fires after the batch is applied, ignored,
or errored, so the worker keeps a job "active", and its lock renewed, until
the server has returned authoritative positional evidence.
"""

from __future__ import annotations

import logging
import math
import threading
from typing import Any, Callable, Dict, List, Optional

from .ack_outcome import ignored_ack_indices, transition_was_applied
from .durations import timer_delay_ms, wait_seconds
from .errors import AuthError, CommandError, ConnectionClosedError, SerializationError
from .wire import _compact
from .worker_errors import call_with_transient_retry

logger = logging.getLogger("bunqueue")

MAX_ACK_BATCH_SIZE = 10_000
DEFAULT_ACK_BATCH_SIZE = 50

SettleCallback = Callable[[Optional[BaseException], bool], None]


def _clamp_max_size(value: Any) -> int:
    if value is None:
        return DEFAULT_ACK_BATCH_SIZE
    if isinstance(value, bool):
        return 1
    num = float(value)
    if math.isnan(num) or num <= 1:
        return 1
    if num >= MAX_ACK_BATCH_SIZE:
        return MAX_ACK_BATCH_SIZE
    return int(num)


def _is_auth_error(exc: BaseException) -> bool:
    if isinstance(exc, AuthError):
        return True
    msg = str(exc).lower()
    return "not authenticated" in msg or "invalid token" in msg or "unauthorized" in msg


def _should_fallback_per_item(exc: BaseException) -> bool:
    if isinstance(exc, SerializationError):
        return True
    return isinstance(exc, CommandError) and not _is_auth_error(exc)


class AckItem:
    """One buffered ACK: job id, lock token, result, settle callback."""

    __slots__ = ("id", "token", "result", "on_settled")

    def __init__(
        self, id: str, token: str, result: Any, on_settled: SettleCallback
    ) -> None:
        self.id = id
        self.token = token
        self.result = result
        self.on_settled = on_settled


class AckBatcher:
    """Thread-safe ACK buffer flushed as a single ACKB command."""

    def __init__(self, connection: Any, max_size: Any = 50, max_delay_ms: Any = 5) -> None:
        self._connection = connection
        self._max_size = _clamp_max_size(max_size)
        delay_ms = timer_delay_ms(max_delay_ms, "ack_batch.max_delay_ms")
        self._max_delay_s = wait_seconds(delay_ms)
        self._buffer: List[AckItem] = []
        self._lock = threading.Lock()
        self._cond = threading.Condition(self._lock)
        self._timer: Optional[threading.Timer] = None
        self._in_flight = 0
        self._flushing_threads: Dict[int, int] = {}
        self._closed = False
        self._force_stop = threading.Event()

    def is_flushing_thread(self) -> bool:
        tid = threading.get_ident()
        with self._cond:
            return self._flushing_threads.get(tid, 0) > 0

    def _settle_item(self, item: AckItem, err: Optional[BaseException], applied: bool) -> None:
        try:
            item.on_settled(err, applied)
        except Exception:  # noqa: BLE001
            logger.warning("ACKB settle callback for job %s raised", item.id, exc_info=True)

    def _arm_timer_locked(self, delay_s: float) -> None:
        if self._timer is None and not self._closed:
            self._timer = threading.Timer(delay_s, self._flush_batch)
            self._timer.daemon = True
            self._timer.start()

    def add(self, item: AckItem) -> None:
        if self._force_stop.is_set():
            self._settle_item(item, ConnectionClosedError("worker force-closed"), False)
            return
        with self._cond:
            if self._force_stop.is_set():
                dropped = item
            else:
                dropped = None
                self._buffer.append(item)
                full = self._closed or len(self._buffer) >= self._max_size
                if not full:
                    self._arm_timer_locked(self._max_delay_s)
        if dropped is not None:
            self._settle_item(dropped, ConnectionClosedError("worker force-closed"), False)
            return
        if full:
            self._flush_batch()

    def _fallback_per_item(self, batch: List[AckItem]) -> None:
        for item in batch:
            if self._force_stop.is_set():
                self._settle_item(item, ConnectionClosedError("worker force-closed"), False)
                continue
            try:
                response = call_with_transient_retry(
                    self._connection,
                    {"cmd": "ACK", "id": item.id, "token": item.token, "result": item.result},
                    stop_event=self._force_stop,
                )
                applied = transition_was_applied(response)
            except BaseException as exc:  # noqa: BLE001
                self._settle_item(item, exc, False)
            else:
                self._settle_item(item, None, applied)

    def _flush_batch(self) -> bool:
        """Pop up to ``_max_size`` items and send one ACKB; return True if sent."""
        tid = threading.get_ident()
        limit = min(self._max_size, MAX_ACK_BATCH_SIZE)
        with self._cond:
            if self._timer is not None:
                self._timer.cancel()
                self._timer = None
            if self._force_stop.is_set():
                dropped, self._buffer = self._buffer, []
                batch: List[AckItem] = []
            else:
                dropped = []
                batch = self._buffer[:limit]
                del self._buffer[:limit]
                if not batch:
                    return False
                if self._buffer and not self._closed:
                    delay = 0.0 if len(self._buffer) >= limit else self._max_delay_s
                    self._arm_timer_locked(delay)
                self._in_flight += 1
                self._flushing_threads[tid] = self._flushing_threads.get(tid, 0) + 1
        if dropped:
            err = ConnectionClosedError("worker force-closed")
            for item in dropped:
                self._settle_item(item, err, False)
            return False
        try:
            try:
                response = call_with_transient_retry(
                    self._connection,
                    _compact(
                        {
                            "cmd": "ACKB",
                            "ids": [item.id for item in batch],
                            "tokens": [item.token for item in batch],
                            "results": [item.result for item in batch],
                        }
                    ),
                    stop_event=self._force_stop,
                )
            except BaseException as exc:  # noqa: BLE001 - settle every item, always
                if len(batch) > 1 and not self._force_stop.is_set() and _should_fallback_per_item(exc):
                    self._fallback_per_item(batch)
                else:
                    for item in batch:
                        self._settle_item(item, exc, False)
            else:
                try:
                    ignored_indices = ignored_ack_indices(response, [item.id for item in batch])
                except BaseException as exc:  # noqa: BLE001
                    for item in batch:
                        self._settle_item(item, exc, False)
                else:
                    for index, item in enumerate(batch):
                        self._settle_item(item, None, index not in ignored_indices)
        finally:
            with self._cond:
                self._in_flight -= 1
                remaining = self._flushing_threads.get(tid, 1) - 1
                if remaining <= 0:
                    self._flushing_threads.pop(tid, None)
                else:
                    self._flushing_threads[tid] = remaining
                self._cond.notify_all()
        return True

    def flush(self) -> None:
        """Send buffered ACKs and wait until all in-flight ACKB flushes finish."""
        tid = threading.get_ident()
        while not self._force_stop.is_set():
            if self._flush_batch():
                continue
            with self._cond:
                own = self._flushing_threads.get(tid, 0)
                if self._force_stop.is_set() or (not self._buffer and self._in_flight <= own):
                    return
                if self._in_flight > own:
                    self._cond.wait()

    def close(self, *, force: bool = False) -> None:
        """Mark closed, cancel pending timer, and drain (or abort if force=True)."""
        dropped: List[AckItem] = []
        with self._cond:
            self._closed = True
            if self._timer is not None:
                self._timer.cancel()
                self._timer = None
            if force:
                self._force_stop.set()
                dropped, self._buffer = self._buffer, []
                self._cond.notify_all()
        if force:
            err = ConnectionClosedError("worker force-closed")
            for item in dropped:
                self._settle_item(item, err, False)
            return
        self.flush()
