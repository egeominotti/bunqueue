"""Worker runtime mixin: poll loop body, job execution, and transitions."""

from __future__ import annotations

import threading
from typing import Any, Dict, Optional

from .ack_batcher import AckItem
from .ack_outcome import transition_was_applied
from .backoff_strategy import resolve_custom_backoff
from .errors import DelayedError
from .job import Job
from .retention import has_active_keep_jobs
from .wire import _compact
from .worker_errors import (
    MAX_STACK_LINES,  # noqa: F401 - re-export
    RECONNECT_BACKOFF_S,  # noqa: F401 - re-export
    build_fail_command,
    call_with_transient_retry,
    delayed_error_delay_ms,
    is_already_delayed_error,
    report_wire_failure,
)
from .worker_lifecycle import WorkerLifecycle
from .worker_options import MAX_POLL_TIMEOUT_MS  # noqa: F401 - re-export
from .worker_protocol import validate_pull_batch


class WorkerRuntime(WorkerLifecycle):
    """Mixin: requires the attributes initialized in ``Worker.__init__``."""

    def _poll_once(self) -> bool:
        """One PULLB; False when it returned no jobs (the caller may idle)."""
        with self._active_lock:
            free = self.concurrency - len(self._active)
        if free <= 0:
            if self._stop.is_set():
                return True
            self._slot_available.clear()
            with self._active_lock:
                free = self.concurrency - len(self._active)
            if free <= 0:
                if not self._stop.is_set():
                    self._slot_available.wait(0.05)
                return True

        if not self.connection.connected:
            connect_fn = getattr(self.connection, "connect", None)
            if callable(connect_fn):
                connect_fn()
            else:
                self._register()
        if self.connection.generation != self._registered_generation:
            self._register()

        pull_cmd: Dict[str, Any] = {
            "cmd": "PULLB",
            "queue": self.queue,
            "count": min(free, self.batch_size),
            "timeout": self.poll_timeout_ms,
            "owner": self.worker_id,
            "lockTtl": self.lock_ttl_ms,
        }
        if self.group is not None:
            pull_cmd["group"] = self.group
        if self.min_wait_ms > 0:
            pull_cmd["minWaitMs"] = self.min_wait_ms
        if self.min_waiting > 0:
            pull_cmd["minWaiting"] = self.min_waiting
        if self._tags:
            pull_cmd["tags"] = list(self._tags)
        if self._custom_name:
            pull_cmd["workerName"] = self._custom_name

        response = self.connection.call(pull_cmd, timeout=self.poll_timeout_ms / 1000 + 10)
        if self.connection.connected and self.connection.generation != self._registered_generation:
            self._register()

        entries = validate_pull_batch(response)
        if not entries:
            with self._active_lock:
                idle = not self._active
            if self._was_busy and idle:
                self._was_busy = False
                self.emit("drained")
            return False

        self._was_busy = True
        assert self._executor is not None
        for raw, job_id, tok in entries:
            with self._active_lock:
                self._delivery_seq += 1
                delivery_id = self._delivery_seq
                self._active[delivery_id] = (job_id, tok)
                if self._ack_batcher is not None:
                    self._ack_candidates.add(delivery_id)
                self._in_flight_tasks += 1
            try:
                self._executor.submit(self._run_job, raw, tok, delivery_id)
            except Exception:
                with self._active_lock:
                    self._in_flight_tasks = max(0, self._in_flight_tasks - 1)
                    self._tasks_cond.notify_all()
                self._retire_ack_candidate(delivery_id)
                self._finish_job(delivery_id)
                raise
        return True

    def _emit_progress(self, job: Job, progress: Any) -> None:
        self.emit("progress", job, progress)

    def _run_job(self, raw: Dict[str, Any], token: str, delivery_id: int) -> None:
        tid = threading.get_ident()
        with self._active_lock:
            self._job_threads[tid] = self._job_threads.get(tid, 0) + 1
        job = Job(raw, self.connection, token, on_progress=self._emit_progress)
        self.emit("active", job)
        handed_to_batcher = False
        slot_released = False

        def release_slot() -> None:
            nonlocal slot_released
            if not slot_released:
                slot_released = True
                self._finish_job(delivery_id)

        try:
            try:
                result = self.processor(job)
            except DelayedError as exc:
                self._retire_ack_candidate(delivery_id)
                if not job._externally_transitioned:
                    self._safe_delay(job.id, delayed_error_delay_ms(raw, exc), token)
                release_slot()
                return
            except BaseException as exc:  # noqa: BLE001 - fail the job, never the worker
                self._retire_ack_candidate(delivery_id)
                if job._externally_transitioned:
                    release_slot()
                    return
                cap = raw.get("stackTraceLimit")
                cap = cap if isinstance(cap, int) and cap > 0 else MAX_STACK_LINES
                retry_delay, force_unrecoverable = resolve_custom_backoff(
                    self, job, exc, getattr(self, "_backoff_strategy", None)
                )
                failure_applied = self._safe_transition(
                    build_fail_command(
                        job.id,
                        exc,
                        token=token,
                        stack_limit=cap,
                        remove_on_fail=self.remove_on_fail,
                        retry_delay=retry_delay,
                        force_unrecoverable=force_unrecoverable,
                    )
                )
                release_slot()
                if failure_applied is True:
                    with self._active_lock:
                        self._failed += 1
                    self.emit("failed", job, exc)
                return
            if job._externally_transitioned:
                self._retire_ack_candidate(delivery_id)
                release_slot()
                return
            if self._ack_batcher is not None:
                try:
                    self._ack_batcher.add(
                        AckItem(
                            id=job.id,
                            token=token,
                            result=result,
                            on_settled=lambda err, applied, j=job, r=result, did=delivery_id: (
                                self._on_ack_settled(j, r, err, applied, did)
                            ),
                            on_queued=lambda did=delivery_id: self._mark_ack_queued(did),
                            remove_on_complete=(
                                self.remove_on_complete
                                if has_active_keep_jobs(self.remove_on_complete)
                                else None
                            ),
                        )
                    )
                except Exception as exc:  # noqa: BLE001
                    self._retire_ack_candidate(delivery_id)
                    release_slot()
                    report_wire_failure(self, "ACK batch enqueue failed", exc)
                    return
                handed_to_batcher = True
                return
            ack_cmd: Dict[str, Any] = {
                "cmd": "ACK",
                "id": job.id,
                "token": token,
                "result": result,
            }
            if has_active_keep_jobs(self.remove_on_complete):
                ack_cmd["removeOnComplete"] = self.remove_on_complete
            acked = self._safe_transition(ack_cmd)
            release_slot()
            if acked is True:
                with self._active_lock:
                    self._processed += 1
                self.emit("completed", job, result)
        finally:
            if not handed_to_batcher:
                release_slot()
            with self._active_lock:
                rem = self._job_threads.get(tid, 1) - 1
                if rem <= 0:
                    self._job_threads.pop(tid, None)
                else:
                    self._job_threads[tid] = rem
                self._in_flight_tasks = max(0, self._in_flight_tasks - 1)
                self._tasks_cond.notify_all()

    def _on_ack_settled(
        self, job: Job, result: Any, err: Optional[BaseException], applied: bool, delivery_id: int
    ) -> None:
        """Settle callback for a batched ACK: free the slot, then report."""
        self._finish_job(delivery_id)
        if err is not None:
            self.emit("error", err)
        elif applied:
            with self._active_lock:
                self._processed += 1
            self.emit("completed", job, result)

    def _finish_job(self, delivery_id: int) -> None:
        with self._active_lock:
            if self._ack_candidates:
                self._ack_candidates.discard(delivery_id)
            self._lost_deliveries.discard(delivery_id)
            entry = self._active.pop(delivery_id, None)
            if entry is not None and self._cancelled:
                job_id = entry[0]
                if job_id in self._cancelled and not any(
                    jid == job_id for jid, _ in self._active.values()
                ):
                    self._cancelled.pop(job_id, None)
        self._slot_available.set()

    def _safe_transition(self, command: Dict[str, Any]) -> Optional[bool]:
        try:
            response = call_with_transient_retry(
                self.connection, command, stop_event=self._force_stop
            )
            return transition_was_applied(response)
        except Exception as exc:  # noqa: BLE001
            report_wire_failure(self, f"swallowed {command.get('cmd')} failure", exc)
            return None

    def _safe_delay(self, job_id: str, delay_ms: int, token: str) -> None:
        try:
            call_with_transient_retry(
                self.connection,
                _compact({"cmd": "MoveToDelayed", "id": job_id, "delay": delay_ms, "token": token}),
                stop_event=self._force_stop,
            )
        except Exception as exc:  # noqa: BLE001
            if not is_already_delayed_error(exc):
                report_wire_failure(self, "swallowed MoveToDelayed failure", exc)
