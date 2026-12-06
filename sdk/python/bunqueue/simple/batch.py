"""Batch processing: accumulate N jobs, process them together (mirror of
batch.ts). Each job's processor call blocks until its batch flushes, so the
worker concurrency must be >= batch size for full batches — same as the
original."""

from __future__ import annotations

import math
import threading
from collections.abc import Sequence
from typing import Any, Callable, Dict, List, Optional

from ..durations import wait_seconds
from ..job import Job
from .validation import option


class _Entry:
    __slots__ = ("job", "event", "result", "error")

    def __init__(self, job: Job) -> None:
        self.job = job
        self.event = threading.Event()
        self.result: Any = None
        self.error: Optional[BaseException] = None


class BatchAccumulator:
    def __init__(self, config: Dict[str, Any]) -> None:
        size = config["size"]
        self._size = size if size == math.inf else int(size)
        self._timeout_ms = float(option(config, "timeout", None, 5000))
        self._processor: Callable[[List[Job]], List[Any]] = config["processor"]
        self._buffer: List[_Entry] = []
        self._timer: Optional[threading.Timer] = None
        self._closed = False
        self._force_closed = False
        self._running_threads: Dict[int, int] = {}
        self._lock = threading.Lock()

    def is_batch_thread(self) -> bool:
        tid = threading.get_ident()
        with self._lock:
            return self._running_threads.get(tid, 0) > 0

    def build_processor(self) -> Callable[[Job], Any]:
        """Processor that buffers jobs; blocks each caller until flush."""

        def process(job: Job) -> Any:
            entry = _Entry(job)
            with self._lock:
                if self._force_closed:
                    raise RuntimeError("Bunqueue closed")
                self._buffer.append(entry)
                if self._closed or len(self._buffer) >= self._size:
                    self._flush_locked()
                elif self._timer is None:
                    delay = wait_seconds(self._timeout_ms) if self._timeout_ms > 0 else 0.0
                    timer = threading.Timer(delay, self.flush)
                    timer.daemon = True
                    try:
                        timer.start()
                    except BaseException:
                        if entry in self._buffer:
                            self._buffer.remove(entry)
                        raise
                    self._timer = timer
            entry.event.wait()
            if entry.error is not None:
                raise entry.error
            return entry.result

        return process

    def flush(self) -> None:
        with self._lock:
            self._flush_locked()

    def _flush_locked(self) -> None:
        if self._timer:
            self._timer.cancel()
            self._timer = None
        batch = self._buffer[:]
        self._buffer.clear()
        if not batch:
            return
        if self._force_closed:
            err = RuntimeError("Bunqueue closed")
            for entry in batch:
                entry.error = err
                entry.event.set()
            return
        thread = threading.Thread(target=self._run_batch, args=(batch,), daemon=True)
        try:
            thread.start()
        except BaseException as exc:  # noqa: BLE001 - never leave waiters hung
            for entry in batch:
                entry.error = exc
                entry.event.set()

    def _run_batch(self, batch: List[_Entry]) -> None:
        tid = threading.get_ident()
        with self._lock:
            self._running_threads[tid] = self._running_threads.get(tid, 0) + 1
        try:
            results = self._processor([entry.job for entry in batch])
            if results is not None and (
                not isinstance(results, Sequence) or isinstance(results, (str, bytes, bytearray))
            ):
                raise TypeError(
                    f"batch processor must return a sequence or None (got {type(results).__name__})"
                )
            for i, entry in enumerate(batch):
                entry.result = results[i] if results is not None and i < len(results) else None
        except BaseException as exc:  # noqa: BLE001 - every entry fails together
            for entry in batch:
                if entry.error is None:
                    entry.error = exc
        finally:
            for entry in batch:
                entry.event.set()
            with self._lock:
                rem = self._running_threads.get(tid, 1) - 1
                if rem <= 0:
                    self._running_threads.pop(tid, None)
                else:
                    self._running_threads[tid] = rem

    def destroy(self, force: bool = False) -> None:
        dropped: List[_Entry] = []
        with self._lock:
            self._closed = True
            if force:
                self._force_closed = True
            if self._timer:
                self._timer.cancel()
                self._timer = None
            if force:
                dropped = self._buffer[:]
                self._buffer.clear()
            elif self._buffer:
                self._flush_locked()
        if dropped:
            err = RuntimeError("Bunqueue closed")
            for entry in dropped:
                entry.error = err
                entry.event.set()
