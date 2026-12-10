"""Worker background lifecycle mixin: heartbeats, registration, shutdown, cancellation."""

from __future__ import annotations

import threading
from concurrent.futures import ThreadPoolExecutor
from typing import Any, Dict, List, Optional, Tuple

from .errors import CommandError
from .worker_errors import report_wire_failure
from .worker_protocol import build_register_command, iter_heartbeat_chunks


class WorkerLifecycle:
    """Mixin owning heartbeat loop, worker registration, shutdown, and cooperative cancel."""

    def _init_runtime_state(self) -> None:
        self._active: Dict[int, Tuple[str, str]] = {}
        self._ack_candidates: set[int] = set()
        self._delivery_seq = 0
        self._cancelled: Dict[str, Optional[str]] = {}
        self._job_threads: Dict[int, int] = {}
        self._active_lock, self._lifecycle_lock = threading.Lock(), threading.Lock()
        self._register_lock = threading.Lock()
        self._tasks_cond = threading.Condition(self._active_lock)
        self._in_flight_tasks = 0
        self._slot_available, self._stop = threading.Event(), threading.Event()
        self._force_stop, self._heartbeat_stop = threading.Event(), threading.Event()
        self._paused, self._ready, self._done = (
            threading.Event(),
            threading.Event(),
            threading.Event(),
        )
        self._closed = self._force_close = self._running = False
        self._loop_started = self._was_busy = False
        self._executor: Optional[ThreadPoolExecutor] = None
        self._run_thread: Optional[threading.Thread] = None
        self._loop_thread: Optional[threading.Thread] = None
        self._heartbeat_thread: Optional[threading.Thread] = None
        self._processed = self._failed = 0
        self._registered_generation = -1

    @property
    def tags(self) -> Optional[List[str]]:
        """Deduplicated capability tags required on pulled jobs, or None."""
        return list(self._tags) if self._tags is not None else None

    def _start_heartbeat(self) -> None:
        """Start the heartbeat thread only if the worker has not been stopped."""
        if self.heartbeat_interval_s <= 0:
            return
        hb: Optional[threading.Thread] = None
        with self._lifecycle_lock:
            if not self._stop.is_set():
                self._heartbeat_stop.clear()
                hb = threading.Thread(target=self._heartbeat_loop, daemon=True)
                self._heartbeat_thread = hb
        if hb is not None:
            try:
                hb.start()
            except BaseException:
                with self._lifecycle_lock:
                    if self._heartbeat_thread is hb:
                        self._heartbeat_thread = None
                raise

    def _heartbeat_loop(self) -> None:
        while not self._heartbeat_stop.wait(self.heartbeat_interval_s):
            with self._active_lock:
                active_items = list(self._active.values())
                processed, failed = self._processed, self._failed
            ids = [jid for jid, _ in active_items]
            tokens = [tok for _, tok in active_items]
            hb_cmd = {
                "cmd": "Heartbeat",
                "id": self.worker_id,
                "activeJobs": len(active_items),
                "processed": processed,
                "failed": failed,
            }
            try:
                self.connection.call(hb_cmd)
            except CommandError as exc:
                if "worker not found" in str(exc).lower():
                    self._register(force=True)
                else:
                    report_wire_failure(self, "swallowed Heartbeat failure", exc)
            except Exception as exc:  # noqa: BLE001
                report_wire_failure(self, "swallowed Heartbeat failure", exc)
            for chunk_ids, chunk_tokens in iter_heartbeat_chunks(ids, tokens):
                if self._heartbeat_stop.is_set():
                    break
                self._safe_call({"cmd": "JobHeartbeatB", "ids": chunk_ids, "tokens": chunk_tokens})

    def _register(self, *, force: bool = False) -> None:
        """Register the worker; stamp exact sent generation ONLY on success."""
        cmd = build_register_command(self.name, self.queue, self.concurrency, self.worker_id)
        err: Optional[Exception] = None
        with self._register_lock:
            if force:
                self._registered_generation = -1
            elif self.connection.connected and self._registered_generation == self.connection.generation:
                return
            call_with_gen = getattr(self.connection, "_call_with_generation", None)
            try:
                if callable(call_with_gen):
                    _, sent_gen = call_with_gen(cmd)
                else:
                    self.connection.call(cmd)
                    sent_gen = self.connection.generation
            except Exception as exc:  # noqa: BLE001 - must not end the loop
                err = exc
            else:
                self._registered_generation = sent_gen
        if err is not None:
            report_wire_failure(self, "RegisterWorker failed (will retry next poll)", err)

    def _safe_call(self, command: Dict[str, Any]) -> bool:
        try:
            self.connection.call(command)
            return True
        except Exception as exc:  # noqa: BLE001
            report_wire_failure(self, f"swallowed {command.get('cmd')} failure", exc)
            return False

    def _shutdown(self) -> None:
        if self._executor is not None:
            with self._active_lock:
                while not self._force_close and self._in_flight_tasks > 0:
                    self._tasks_cond.wait(timeout=0.05)
            if self._force_close:
                self._executor.shutdown(wait=False, cancel_futures=True)
            else:
                self._executor.shutdown(wait=True)
            self._executor = None
        if self._ack_batcher is not None:
            self._ack_batcher.close(force=self._force_close)
        self._heartbeat_stop.set()
        hb = self._heartbeat_thread
        self._heartbeat_thread = None
        if hb is not None and hb is not threading.current_thread():
            hb.join(timeout=0.5 if self._force_close else 5.0)
        if not self._force_close and self._registered_generation >= 0 and self.connection.connected:
            self._safe_call({"cmd": "UnregisterWorker", "workerId": self.worker_id})
        if self._owns_connection:
            self.connection.close()
        with self._lifecycle_lock:
            already_closed = self._closed
            self._running = False
            self._closed = True
        try:
            if not already_closed:
                self.emit("closed")
        finally:
            self._done.set()

    def _is_internal_thread(self) -> bool:
        cur = threading.current_thread()
        if cur is self._run_thread or cur is self._loop_thread or cur is self._heartbeat_thread:
            return True
        tid = threading.get_ident()
        with self._active_lock:
            if self._job_threads.get(tid, 0) > 0:
                return True
        return self._ack_batcher is not None and self._ack_batcher.is_flushing_thread()

    # ------------------------------------------------------ cooperative cancel

    def cancel_job(self, job_id: str, reason: Optional[str] = None) -> bool:
        """Mark a locally-active job as cancelled (cooperative, no TCP command)."""
        with self._active_lock:
            if not any(jid == job_id for jid, _ in self._active.values()):
                return False
            self._cancelled[job_id] = reason
        self.emit("cancelled", {"jobId": job_id, "reason": reason or "cancelled"})
        return True

    def cancel_all_jobs(self, reason: Optional[str] = None) -> None:
        with self._active_lock:
            active = list(dict.fromkeys(jid for jid, _ in self._active.values()))
            for job_id in active:
                self._cancelled[job_id] = reason
        for job_id in active:
            self.emit("cancelled", {"jobId": job_id, "reason": reason or "cancelled"})

    def is_job_cancelled(self, job_id: str) -> bool:
        with self._active_lock:
            return job_id in self._cancelled

    def _mark_ack_queued(self, delivery_id: int) -> None:
        with self._active_lock:
            self._ack_candidates.discard(delivery_id)

    def _retire_ack_candidate(self, delivery_id: int) -> None:
        if self._ack_batcher is None:
            return
        with self._active_lock:
            removed = delivery_id in self._ack_candidates
            if removed:
                self._ack_candidates.discard(delivery_id)
        if removed:
            self._ack_batcher.notify_capacity_changed()

    def _dynamic_ack_ceiling(self, pending_count: int) -> int:
        with self._active_lock:
            unqueued = len(self._ack_candidates)
            free = (
                0
                if (self._stop.is_set() or self._paused.is_set())
                else max(0, self.concurrency - len(self._active))
            )
        return pending_count + unqueued + free

    def pause(self) -> None:
        self._paused.set()
        if self._ack_batcher is not None:
            self._ack_batcher.request_flush()

    def resume(self) -> None:
        self._paused.clear()

    def is_running(self) -> bool:
        return (self._running or self._run_thread is not None) and not self._closed

    def is_paused(self) -> bool:
        return self._paused.is_set()

    def is_closed(self) -> bool:
        return self._closed

    def wait_until_ready(self, timeout: float = 10.0) -> None:
        if not self._ready.wait(timeout):
            raise TimeoutError("worker did not become ready in time")
