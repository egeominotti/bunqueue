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

from .ack_outcome import ignored_ack_indices
from .durations import timer_delay_ms, wait_seconds
from .wire import _compact
from .worker_errors import call_with_transient_retry

logger = logging.getLogger("bunqueue")

MAX_ACK_BATCH_SIZE = 10_000
DEFAULT_ACK_BATCH_SIZE = 50

# Called once the batch settles: transport/protocol error and applied outcome.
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

    def add(self, item: AckItem) -> None:
        with self._cond:
            self._buffer.append(item)
            full = self._closed or len(self._buffer) >= self._max_size
            if not full and self._timer is None:
                self._timer = threading.Timer(self._max_delay_s, self._flush_batch)
                self._timer.daemon = True  # don't keep the process alive
                self._timer.start()
        if full:
            self._flush_batch()

    def _flush_batch(self) -> bool:
        """Pop and send one buffered batch; return True if a batch was sent."""
        tid = threading.get_ident()
        with self._cond:
            if self._timer is not None:
                self._timer.cancel()
                self._timer = None
            batch, self._buffer = self._buffer, []
            if not batch:
                return False
            self._in_flight += 1
            self._flushing_threads[tid] = self._flushing_threads.get(tid, 0) + 1
        try:
            error: Optional[BaseException] = None
            ignored_indices = set()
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
                )
                ignored_indices = ignored_ack_indices(response, [item.id for item in batch])
            except BaseException as exc:  # noqa: BLE001 - settle every item, always
                error = exc
            for index, item in enumerate(batch):
                try:
                    item.on_settled(error, error is None and index not in ignored_indices)
                except Exception:  # noqa: BLE001
                    logger.warning(
                        "ACKB settle callback for job %s raised", item.id, exc_info=True
                    )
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
        while True:
            if self._flush_batch():
                continue
            with self._cond:
                own = self._flushing_threads.get(tid, 0)
                if not self._buffer and self._in_flight <= own:
                    return
                if self._in_flight > own:
                    self._cond.wait()

    def close(self) -> None:
        """Mark closed, cancel pending timer, and drain all buffered + in-flight ACKs."""
        with self._cond:
            self._closed = True
            if self._timer is not None:
                self._timer.cancel()
                self._timer = None
        self.flush()
