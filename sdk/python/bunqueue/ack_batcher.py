"""Batches completed-job ACKs into ACKB round-trips for higher throughput."""

from __future__ import annotations

import logging
import threading
import time
from typing import Any, Callable, Dict, List, Optional

from .ack_outcome import (
    DEFAULT_ACK_BATCH_SIZE,  # noqa: F401 - re-export
    MAX_ACK_BATCH_SIZE,
    AckItem,
    SettleCallback,  # noqa: F401 - re-export
    clamp_ack_batch_size as _clamp_max_size,
    join_started_thread,
    send_ack_batch,
    settle_ack_item,
    settle_force_closed,
)
from .durations import MAX_WAIT_S, timer_delay_ms, wait_seconds

logger = logging.getLogger("bunqueue")
_DEFAULT_IDLE_TIMEOUT_S = 5.0


class AckBatcher:
    """Thread-safe ACK buffer flushed as a single ACKB command."""

    def __init__(
        self,
        connection: Any,
        max_size: Any = 50,
        max_delay_ms: Any = 5,
        *,
        max_batch_size: Optional[Callable[[int], int]] = None,
        idle_timeout_s: float = _DEFAULT_IDLE_TIMEOUT_S,
    ) -> None:
        self._connection = connection
        self._max_size, self._max_batch_size = _clamp_max_size(max_size), max_batch_size
        self._max_delay_s = wait_seconds(timer_delay_ms(max_delay_ms, "ack_batch.max_delay_ms"))
        self._idle_timeout_s = max(0.0, float(idle_timeout_s))
        self._buffer: List[AckItem] = []
        self._lock = threading.Lock()
        self._cond = threading.Condition(self._lock)
        self._deadline: Optional[float] = None
        self._flusher_thread: Optional[threading.Thread] = None
        self._in_flight, self._closed = 0, False
        self._flushing_threads: Dict[int, int] = {}
        self._force_stop = threading.Event()

    def is_flushing_thread(self) -> bool:
        tid = threading.get_ident()
        with self._cond:
            return self._flushing_threads.get(tid, 0) > 0

    def _effective_max_size_locked(self) -> int:
        if self._max_batch_size is None:
            return self._max_size
        try:
            dyn = int(self._max_batch_size(len(self._buffer)))
        except Exception:  # noqa: BLE001
            return self._max_size
        return max(1, min(self._max_size, dyn))

    def _arm_deadline_locked(self, delay_s: float) -> None:
        if self._closed or self._force_stop.is_set():
            return
        due = time.monotonic() + max(0.0, delay_s)
        alive = self._flusher_thread is not None and self._flusher_thread.is_alive()
        if alive and self._deadline is not None and due >= self._deadline:
            if delay_s <= 0.0:
                self._cond.notify_all()
            return
        prev_deadline = self._deadline
        self._deadline = due
        if not alive:
            t = threading.Thread(target=self._flusher_loop, name="bunqueue-ack-flusher", daemon=True)
            try:
                t.start()
            except BaseException:
                self._deadline = prev_deadline
                raise
            self._flusher_thread = t
        else:
            self._cond.notify_all()

    def _try_arm_deadline_locked(self, delay_s: float, reason: str) -> bool:
        try:
            self._arm_deadline_locked(delay_s)
            return True
        except RuntimeError:
            logger.warning("ACKB flusher thread start failed (%s)", reason)
            return False

    def _flusher_loop(self) -> None:
        while True:
            with self._cond:
                if self._closed or self._force_stop.is_set():
                    return
                if not self._buffer or self._deadline is None:
                    self._deadline = None
                    idle_until = time.monotonic() + self._idle_timeout_s
                    while not (self._closed or self._force_stop.is_set() or (self._buffer and self._deadline is not None)):
                        rem = idle_until - time.monotonic()
                        if rem <= 0:
                            if self._flusher_thread is threading.current_thread():
                                self._flusher_thread = None
                            return
                        self._cond.wait(min(rem, MAX_WAIT_S))
                    continue
                wait_s = self._deadline - time.monotonic()
                if wait_s > 0:
                    self._cond.wait(min(wait_s, MAX_WAIT_S))
                    continue
                self._deadline = None
            self._flush_batch()

    def request_flush(self) -> None:
        """Schedule an immediate asynchronous flush on the flusher thread."""
        with self._cond:
            if not self._closed and not self._force_stop.is_set() and self._buffer:
                self._try_arm_deadline_locked(0.0, "request_flush")

    def notify_capacity_changed(self) -> None:
        sync_flush = False
        with self._cond:
            if not self._closed and not self._force_stop.is_set() and self._buffer:
                if len(self._buffer) >= self._effective_max_size_locked():
                    sync_flush = not self._try_arm_deadline_locked(0.0, "capacity_changed")
        if sync_flush:
            self._flush_batch()

    def add(self, item: AckItem) -> None:
        if self._force_stop.is_set():
            settle_force_closed([item])
            return
        with self._cond:
            if self._force_stop.is_set():
                dropped: Optional[AckItem] = item
                full = False
            else:
                dropped = None
                if item.on_queued is not None:
                    item.on_queued()
                self._buffer.append(item)
                full = self._closed or self._max_delay_s <= 0 or len(self._buffer) >= self._effective_max_size_locked()
                if not full:
                    try:
                        full = not self._try_arm_deadline_locked(self._max_delay_s, "sync_fallback")
                    except BaseException:
                        self._buffer.pop()
                        raise
        if dropped is not None:
            settle_force_closed([dropped])
            return
        if full:
            self._flush_batch()

    def _flush_batch(self) -> bool:
        """Pop up to ``_max_size`` items and send one ACKB; return True if sent."""
        tid = threading.get_ident()
        limit = min(self._max_size, MAX_ACK_BATCH_SIZE)
        sent_any = False
        while True:
            fallback_drain = False
            with self._cond:
                if self._force_stop.is_set():
                    self._deadline = None
                    dropped, self._buffer = self._buffer, []
                    batch: List[AckItem] = []
                else:
                    dropped = []
                    batch = self._buffer[:limit]
                    del self._buffer[:limit]
                    if not batch:
                        self._deadline = None
                        return sent_any
                    if self._buffer and not self._closed:
                        eff = self._effective_max_size_locked()
                        delay = 0.0 if (self._max_delay_s <= 0 or len(self._buffer) >= eff) else self._max_delay_s
                        try:
                            if not self._try_arm_deadline_locked(delay, "drain_fallback"):
                                self._deadline = None
                                fallback_drain = True
                        except BaseException:
                            self._buffer[:0] = batch
                            raise
                    else:
                        self._deadline = None
                    self._in_flight += 1
                    self._flushing_threads[tid] = self._flushing_threads.get(tid, 0) + 1
            if dropped:
                settle_force_closed(dropped)
                return sent_any
            try:
                send_ack_batch(self._connection, batch, self._force_stop, settle_ack_item)
            finally:
                with self._cond:
                    self._in_flight -= 1
                    remaining = self._flushing_threads.get(tid, 1) - 1
                    if remaining <= 0:
                        self._flushing_threads.pop(tid, None)
                    else:
                        self._flushing_threads[tid] = remaining
                    self._cond.notify_all()
            sent_any = True
            if not fallback_drain:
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
        """Mark closed, stop flusher thread, and drain (or abort if force=True)."""
        dropped: List[AckItem] = []
        with self._cond:
            self._closed = True
            self._deadline = None
            flusher = self._flusher_thread
            idle = self._in_flight == 0
            if force:
                self._force_stop.set()
                dropped, self._buffer = self._buffer, []
            self._cond.notify_all()
        if force:
            settle_force_closed(dropped)
            if idle:
                join_started_thread(flusher, 0.1)
            return
        self.flush()
        join_started_thread(flusher, 1.0)
