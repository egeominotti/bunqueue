"""Worker: pulls jobs over TCP and runs a processor with bounded concurrency."""

from __future__ import annotations

import logging
import os
import socket as _socket
import threading
import uuid
from concurrent.futures import ThreadPoolExecutor
from typing import Any, Callable, Dict, Optional, Sequence, Tuple

from .ack_batcher import AckBatcher
from .backoff_strategy import BackoffStrategy, resolve_backoff_strategy
from .connection import Connection, TlsOption
from .events import EventEmitter, Listener
from .job import Job
from .retention import KeepJobsPolicy, normalize_keep_jobs, validate_keep_jobs
from .sdk_clamps import clamp_batch_size
from .telemetry import TelemetryHandler
from .worker_errors import report_pull_error
from .worker_options import (
    empty_pull_wait_s,
    resolve_pull_filter,
    resolve_pull_tags,
    resolve_worker_durations,
    resolve_worker_name,
)
from .worker_runtime import WorkerRuntime

logger = logging.getLogger("bunqueue")

Processor = Callable[[Job], Any]


class Worker(EventEmitter, WorkerRuntime):
    """Consumes jobs from one queue and processes them."""

    def __init__(
        self,
        queue: str,
        processor: Processor,
        *,
        host: str = "localhost",
        port: int = 6789,
        token: Optional[str] = None,
        tls: TlsOption = None,
        connection: Optional[Connection] = None,
        connect_timeout: Optional[float] = 5.0,
        command_timeout: Optional[float] = 10.0,
        concurrency: int = 4,
        batch_size: int = 10,
        poll_timeout_ms: int = 5000,
        lock_ttl_ms: Optional[int] = 30000,
        heartbeat_interval_s: float = 10.0,
        autorun: bool = True,
        name: Optional[str] = None,
        group: Optional[Dict[str, Any]] = None,
        ack_batch: Optional[Dict[str, Any]] = None,
        on_telemetry: Optional[TelemetryHandler] = None,
        min_wait_ms: int = 0,
        min_waiting: int = 0,
        tags: Optional[Sequence[str]] = None,
        remove_on_complete: Optional[KeepJobsPolicy] = None,
        remove_on_fail: Optional[KeepJobsPolicy] = None,
        backoff_strategy: Optional[BackoffStrategy] = None,
        settings: Optional[Dict[str, Any]] = None,
    ) -> None:
        super().__init__()
        if concurrency < 1:
            raise ValueError("concurrency must be >= 1")
        if group is not None and not isinstance(group, dict):
            raise TypeError(f"group must be a dict or None (got {type(group).__name__})")
        self._backoff_strategy: Optional[BackoffStrategy] = resolve_backoff_strategy(
            backoff_strategy, settings
        )
        validate_keep_jobs(remove_on_complete, "remove_on_complete", "Worker: ")
        validate_keep_jobs(remove_on_fail, "remove_on_fail", "Worker: ")
        self.remove_on_complete: Optional[KeepJobsPolicy] = (
            normalize_keep_jobs(remove_on_complete) if remove_on_complete is not None else None
        )
        self.remove_on_fail: Optional[KeepJobsPolicy] = (
            normalize_keep_jobs(remove_on_fail) if remove_on_fail is not None else None
        )
        self.queue = queue
        self.processor = processor
        self.concurrency = concurrency
        self.batch_size = clamp_batch_size(batch_size)
        self.poll_timeout_ms, self.lock_ttl_ms, self.heartbeat_interval_s = (
            resolve_worker_durations(poll_timeout_ms, lock_ttl_ms, heartbeat_interval_s)
        )
        self.min_wait_ms, self.min_waiting = resolve_pull_filter(min_wait_ms, min_waiting)
        self._tags: Optional[Tuple[str, ...]] = resolve_pull_tags(tags)
        self._custom_name: Optional[str] = resolve_worker_name(name)
        self.worker_id = f"py-{_socket.gethostname()}-{os.getpid()}-{uuid.uuid4().hex[:8]}"
        self.name = self._custom_name or self.worker_id
        self.group = dict(group) if group is not None else None

        self._owns_connection = connection is None
        self.connection = connection or Connection(
            host=host,
            port=port,
            token=token,
            tls=tls,
            connect_timeout=connect_timeout,
            command_timeout=command_timeout,
            on_telemetry=on_telemetry,
        )

        self._init_runtime_state()

        self._ack_batcher: Optional[AckBatcher] = None
        if ack_batch and ack_batch.get("enabled", True):
            self._ack_batcher = AckBatcher(
                self.connection,
                max_size=ack_batch.get("max_size", 50),
                max_delay_ms=ack_batch.get("max_delay_ms", 5),
                max_batch_size=self._dynamic_ack_ceiling,
            )

        if autorun:
            self.start()

    def on(self, event: str, listener: Listener) -> "Worker":
        """Like EventEmitter.on, but replays 'ready' to late listeners."""
        if event == "ready" and self._ready.is_set():
            try:
                listener()
            except Exception:  # noqa: BLE001
                logger.warning("replayed 'ready' listener raised", exc_info=True)
        super().on(event, listener)
        return self

    # -------------------------------------------------------------- lifecycle

    def start(self) -> None:
        """Run the worker in a background thread."""
        with self._lifecycle_lock:
            if self._closed or self._run_thread is not None or self._loop_started:
                return
            thread = threading.Thread(target=self.run, daemon=True)
            self._run_thread = thread
            try:
                thread.start()
            except BaseException:
                self._run_thread = None
                raise

    def run(self) -> None:
        """Blocking main loop; returns after :meth:`close`."""
        cur = threading.current_thread()
        with self._lifecycle_lock:
            if self._run_thread is not None and cur is not self._run_thread:
                join_thread: Optional[threading.Thread] = self._run_thread
            else:
                join_thread = None
                if self._closed or self._loop_started:
                    return
                self._loop_started = True
                self._running = True
                self._loop_thread = cur
                self._done.clear()
        if join_thread is not None:
            join_thread.join()
            return

        self._executor = ThreadPoolExecutor(
            max_workers=self.concurrency, thread_name_prefix="bunqueue-job"
        )
        failures = 0
        try:
            self._register()
            self._ready.set()
            self.emit("ready")
            self._start_heartbeat()
            if not self.connection.connected:
                cooldown = getattr(self.connection, "reconnect_delay_s", lambda: 0.0)()
                if cooldown > 0:
                    self._stop.wait(cooldown)
            while not self._stop.is_set():
                if self._paused.is_set():
                    self._stop.wait(0.05)
                    continue
                try:
                    if not self._poll_once():
                        self._stop.wait(empty_pull_wait_s(self.poll_timeout_ms))
                    failures = 0
                except Exception as exc:  # noqa: BLE001
                    if self._force_close:
                        break
                    failures += 1
                    delay = report_pull_error(self, exc, failures)
                    if delay is None:
                        raise
                    cooldown = getattr(self.connection, "reconnect_delay_s", lambda: 0.0)()
                    self._stop.wait(max(delay, cooldown) if not self.connection.connected else delay)
        finally:
            self._shutdown()

    def close(self, timeout: Optional[float] = None, *, force: bool = False) -> bool:
        """Graceful (or immediate if ``force=True``) shutdown."""
        emit_closed = False
        with self._lifecycle_lock:
            self._stop.set()
            self._slot_available.set()
            if force:
                self._force_close = True
                self._force_stop.set()
                self._heartbeat_stop.set()
            thread = self._run_thread
            loop_started = self._loop_started
            if thread is None and not loop_started:
                if not self._closed:
                    self._closed = True
                    self._done.set()
                    emit_closed = True
                not_started = True
            else:
                not_started = False

        if force:
            with self._active_lock:
                self._tasks_cond.notify_all()
            if self._ack_batcher is not None:
                self._ack_batcher.close(force=True)
            if self._owns_connection:
                self.connection.close()

        if not_started:
            if emit_closed:
                self.emit("closing", "closing queue")
            if self._owns_connection:
                self.connection.close()
            if emit_closed:
                self.emit("closed")
            return True

        if self._is_internal_thread():
            return True

        if thread is not None:
            thread.join(timeout)
            if thread.is_alive():
                return False
            with self._lifecycle_lock:
                if self._run_thread is thread:
                    self._run_thread = None
            return True
        return self._done.wait(timeout)

    stop = close

    def __enter__(self) -> "Worker":
        return self

    def __exit__(self, *exc: Any) -> None:
        self.close()
