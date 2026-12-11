"""Worker background lifecycle mixin: heartbeats, registration, shutdown, cancellation."""

from __future__ import annotations

import threading
from concurrent.futures import ThreadPoolExecutor
from typing import Any, Dict, List, Optional, Tuple

from .errors import CommandError
from .worker_errors import report_wire_failure
from .worker_protocol import build_register_command, iter_heartbeat_chunks

_LEASE_REJECTION_MARKERS = (
    "job not found",
    "not active",
    "invalid token",
    "invalid lock",
    "lock expired",
    "lock not found",
)


def _is_definitive_lease_rejection(exc: CommandError) -> bool:
    msg = str(exc).lower()
    return any(marker in msg for marker in _LEASE_REJECTION_MARKERS)


def _partition_unique_job_chunks(
    dids: List[int], ids: List[str], tokens: List[str]
) -> List[Tuple[List[int], List[str], List[str]]]:
    batches: List[Tuple[List[int], List[str], List[str]]] = []
    cur_dids: List[int] = []
    cur_ids: List[str] = []
    cur_toks: List[str] = []
    seen: set[str] = set()
    for did, jid, tok in zip(dids, ids, tokens):
        if jid in seen:
            batches.append((cur_dids, cur_ids, cur_toks))
            cur_dids, cur_ids, cur_toks, seen = [], [], [], set()
        cur_dids.append(did)
        cur_ids.append(jid)
        cur_toks.append(tok)
        seen.add(jid)
    if cur_dids:
        batches.append((cur_dids, cur_ids, cur_toks))
    return batches


class WorkerLifecycle:
    """Mixin owning heartbeat loop, worker registration, shutdown, and cooperative cancel."""

    def _init_runtime_state(self) -> None:
        self._active: Dict[int, Tuple[str, str]] = {}
        self._lost_deliveries: set[int] = set()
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
    def id(self) -> str:
        """Unique worker identifier."""
        return self.worker_id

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
                active_count = len(self._active)
                renewable = [
                    (did, jid, tok)
                    for did, (jid, tok) in self._active.items()
                    if did not in self._lost_deliveries
                ]
                processed, failed = self._processed, self._failed
            hb_cmd = {
                "cmd": "Heartbeat",
                "id": self.worker_id,
                "activeJobs": active_count,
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
            dids = [did for did, _, _ in renewable]
            ids = [jid for _, jid, _ in renewable]
            tokens = [tok for _, _, tok in renewable]
            offset = 0
            for chunk_ids, chunk_tokens in iter_heartbeat_chunks(ids, tokens):
                chunk_dids = dids[offset : offset + len(chunk_ids)]
                offset += len(chunk_ids)
                if self._heartbeat_stop.is_set():
                    break
                self._renew_heartbeat_chunk(chunk_dids, chunk_ids, chunk_tokens)

    def _renew_heartbeat_chunk(
        self, chunk_dids: List[int], chunk_ids: List[str], chunk_tokens: List[str]
    ) -> None:
        for sub_dids, sub_ids, sub_tokens in _partition_unique_job_chunks(
            chunk_dids, chunk_ids, chunk_tokens
        ):
            if self._heartbeat_stop.is_set():
                return
            self._renew_unique_heartbeat_chunk(sub_dids, sub_ids, sub_tokens)

    def _renew_unique_heartbeat_chunk(
        self, chunk_dids: List[int], chunk_ids: List[str], chunk_tokens: List[str]
    ) -> None:
        try:
            res = self.connection.call(
                {"cmd": "JobHeartbeatB", "ids": chunk_ids, "tokens": chunk_tokens}
            )
        except Exception as exc:  # noqa: BLE001
            report_wire_failure(self, "swallowed JobHeartbeatB failure", exc)
            return
        payload = res.get("data") if isinstance(res, dict) and isinstance(res.get("data"), dict) else res
        stale_raw = payload.get("stale") if isinstance(payload, dict) else None
        stale_ids: set[str]
        if isinstance(stale_raw, list):
            stale_ids = {str(x) for x in stale_raw}
        else:
            count = payload.get("count") if isinstance(payload, dict) else None
            if not isinstance(count, bool) and isinstance(count, int) and count < len(chunk_ids):
                stale_ids = set()
                for jid, tok in zip(chunk_ids, chunk_tokens):
                    if self._heartbeat_stop.is_set():
                        return
                    try:
                        self.connection.call({"cmd": "JobHeartbeat", "id": jid, "token": tok})
                    except CommandError as exc:
                        if _is_definitive_lease_rejection(exc):
                            stale_ids.add(jid)
                        else:
                            report_wire_failure(self, "swallowed JobHeartbeat failure", exc)
                            return
                    except Exception as exc:  # noqa: BLE001
                        report_wire_failure(self, "swallowed JobHeartbeat failure", exc)
                        return
            else:
                stale_ids = set()
        failed_ids: List[str] = []
        renewed_ids: List[str] = []
        with self._active_lock:
            for did, jid in zip(chunk_dids, chunk_ids):
                if did not in self._active or did in self._lost_deliveries:
                    continue
                if jid in stale_ids:
                    self._lost_deliveries.add(did)
                    failed_ids.append(jid)
                else:
                    renewed_ids.append(jid)
        if failed_ids:
            self.emit("lockRenewalFailed", failed_ids)
        if renewed_ids:
            self.emit("locksRenewed", {"count": len(renewed_ids), "jobIds": renewed_ids})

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
        self.emit("closing", "closing queue")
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
        if self._closed:
            return
        was_paused = self._paused.is_set()
        self._paused.set()
        if self._ack_batcher is not None:
            self._ack_batcher.request_flush()
        if not was_paused:
            self.emit("paused")

    def resume(self) -> None:
        if self._closed:
            return
        was_paused = self._paused.is_set()
        self._paused.clear()
        if was_paused:
            self.emit("resumed")

    def is_running(self) -> bool:
        return (self._running or self._run_thread is not None) and not self._closed

    def is_paused(self) -> bool:
        return self._paused.is_set()

    def is_closed(self) -> bool:
        return self._closed

    def wait_until_ready(self, timeout: float = 10.0) -> None:
        if not self._ready.wait(timeout):
            raise TimeoutError("worker did not become ready in time")
