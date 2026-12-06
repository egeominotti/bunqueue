"""Worker runtime mixin: poll loop body, job execution, heartbeats, registry."""

from __future__ import annotations

import os
import socket as _socket
import threading
import time
from typing import Any, Dict, Optional

from .ack_batcher import AckItem
from .ack_outcome import transition_was_applied
from .errors import DelayedError
from .job import Job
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
from .worker_options import MAX_POLL_TIMEOUT_MS  # noqa: F401 - re-export


class WorkerRuntime:
    """Mixin: requires the attributes initialized in ``Worker.__init__``."""

    def _poll_once(self) -> bool:
        """One PULLB; False when it returned no jobs (the caller may idle)."""
        with self._active_lock:
            free = self.concurrency - len(self._active)
        if free <= 0:
            self._slot_available.wait(0.05)
            self._slot_available.clear()
            return True

        if self.connection.connected and self.connection.generation != self._registered_generation:
            self._register()

        response = self.connection.call(
            {
                "cmd": "PULLB",
                "queue": self.queue,
                "count": min(free, self.batch_size),
                "timeout": self.poll_timeout_ms,
                "owner": self.worker_id,
                "lockTtl": self.lock_ttl_ms,
            },
            timeout=self.poll_timeout_ms / 1000 + 10,
        )
        jobs = response.get("jobs") or []
        tokens = response.get("tokens") or []
        if not jobs:
            with self._active_lock:
                idle = not self._active
            if self._was_busy and idle:
                self._was_busy = False
                self.emit("drained")
            return False

        self._was_busy = True
        assert self._executor is not None
        for raw, tok in zip(jobs, tokens):
            job_id = str(raw.get("id"))
            with self._active_lock:
                self._delivery_seq += 1
                delivery_id = self._delivery_seq
                self._active[delivery_id] = (job_id, tok)
            try:
                self._executor.submit(self._run_job, raw, tok, delivery_id)
            except Exception:
                self._finish_job(delivery_id)
                raise
        return True

    def _run_job(self, raw: Dict[str, Any], token: str, delivery_id: int) -> None:
        job = Job(raw, self.connection, token, on_progress=lambda j, p: self.emit("progress", j, p))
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
                self._safe_delay(job.id, delayed_error_delay_ms(raw, exc), token)
                release_slot()
                return
            except BaseException as exc:  # noqa: BLE001 - fail the job, never the worker
                cap = raw.get("stackTraceLimit")
                cap = cap if isinstance(cap, int) and cap > 0 else MAX_STACK_LINES
                failure_applied = self._safe_transition(
                    build_fail_command(job.id, exc, token=token, stack_limit=cap)
                )
                release_slot()
                if failure_applied is True:
                    self._failed += 1
                    self.emit("failed", job, exc)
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
                        )
                    )
                except Exception as exc:  # noqa: BLE001
                    release_slot()
                    report_wire_failure(self, "ACK batch enqueue failed", exc)
                    return
                handed_to_batcher = True
                return
            acked = self._safe_transition(
                {"cmd": "ACK", "id": job.id, "token": token, "result": result}
            )
            release_slot()
            if acked is True:
                self._processed += 1
                self.emit("completed", job, result)
        finally:
            if not handed_to_batcher:
                release_slot()

    def _on_ack_settled(
        self, job: Job, result: Any, err: Optional[BaseException], applied: bool, delivery_id: int
    ) -> None:
        """Settle callback for a batched ACK: free the slot, then report."""
        self._finish_job(delivery_id)
        if err is not None:
            self.emit("error", err)
        elif applied:
            self._processed += 1
            self.emit("completed", job, result)

    def _finish_job(self, delivery_id: int) -> None:
        with self._active_lock:
            entry = self._active.pop(delivery_id, None)
            if entry is not None:
                job_id = entry[0]
                if not any(jid == job_id for jid, _ in self._active.values()):
                    self._cancelled.pop(job_id, None)
        self._slot_available.set()

    def _heartbeat_loop(self) -> None:
        while not self._heartbeat_stop.wait(self.heartbeat_interval_s):
            with self._active_lock:
                active_items = list(self._active.values())
            ids = [jid for jid, _ in active_items]
            tokens = [tok for _, tok in active_items]
            self._safe_call(
                {
                    "cmd": "Heartbeat",
                    "id": self.worker_id,
                    "activeJobs": len(active_items),
                    "processed": self._processed,
                    "failed": self._failed,
                }
            )
            if ids:
                self._safe_call({"cmd": "JobHeartbeatB", "ids": ids, "tokens": tokens})

    def _register(self) -> None:
        """Register the worker; mark the generation ONLY on success."""
        generation = self.connection.generation
        try:
            self.connection.call(
                {
                    "cmd": "RegisterWorker",
                    "name": self.name,
                    "queues": [self.queue],
                    "concurrency": self.concurrency,
                    "workerId": self.worker_id,
                    "hostname": _socket.gethostname(),
                    "pid": os.getpid(),
                    "startedAt": int(time.time() * 1000),
                }
            )
        except Exception as exc:  # noqa: BLE001 - must not end the loop
            report_wire_failure(self, "RegisterWorker failed (will retry next poll)", exc)
            return
        self._registered_generation = generation

    def _safe_call(self, command: Dict[str, Any]) -> bool:
        """Fire a command, swallowing wire failures into an 'error' event."""
        try:
            self.connection.call(command)
            return True
        except Exception as exc:  # noqa: BLE001 - never kill the heartbeat/loop thread
            report_wire_failure(self, f"swallowed {command.get('cmd')} failure", exc)
            return False

    def _safe_transition(self, command: Dict[str, Any]) -> Optional[bool]:
        """Send ACK/FAIL with bounded transient retry."""
        try:
            response = call_with_transient_retry(self.connection, command)
            return transition_was_applied(response)
        except Exception as exc:  # noqa: BLE001 - the job slot must still be released
            report_wire_failure(self, f"swallowed {command.get('cmd')} failure", exc)
            return None

    def _safe_delay(self, job_id: str, delay_ms: int, token: str) -> None:
        """Move job back to delayed after DelayedError (suppresses already-delayed)."""
        try:
            call_with_transient_retry(
                self.connection,
                _compact({"cmd": "MoveToDelayed", "id": job_id, "delay": delay_ms, "token": token}),
            )
        except Exception as exc:  # noqa: BLE001
            if not is_already_delayed_error(exc):
                report_wire_failure(self, "swallowed MoveToDelayed failure", exc)

    def _shutdown(self) -> None:
        if self._executor is not None:
            self._executor.shutdown(wait=True)
            self._executor = None
        if self._ack_batcher is not None:
            self._ack_batcher.close()
        self._heartbeat_stop.set()
        hb = self._heartbeat_thread
        self._heartbeat_thread = None
        if hb is not None and hb is not threading.current_thread():
            hb.join(timeout=5.0)
        self._safe_call({"cmd": "UnregisterWorker", "workerId": self.worker_id})
        self.connection.close()
        already_closed = self._closed
        self._running = False
        self._closed = True
        try:
            if not already_closed:
                self.emit("closed")
        finally:
            self._done.set()
