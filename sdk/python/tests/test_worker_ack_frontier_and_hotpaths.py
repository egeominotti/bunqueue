"""RED->GREEN tests for AckBatcher dynamic frontier, thread-start safety, and _poll_once."""

from __future__ import annotations

import threading
import time
from typing import Any, Dict, List, Optional

from worker_fakes import job, wait_until

from bunqueue import Worker
from bunqueue.ack_batcher import AckBatcher, AckItem


class BatchPullConnection:
    """Thread-safe connection double serving up to ``count`` jobs per PULLB."""

    def __init__(self, jobs: List[Dict[str, Any]]) -> None:
        self._jobs = list(jobs)
        self._lock = threading.Lock()
        self.commands: List[Dict[str, Any]] = []
        self.connected = True
        self.generation = 1

    def call(self, command: Dict[str, Any], timeout: Optional[float] = None) -> Dict[str, Any]:
        del timeout
        cmd = command["cmd"]
        with self._lock:
            self.commands.append(command)
            if cmd == "PULLB":
                count = max(1, int(command.get("count", 1)))
                batch = self._jobs[:count]
                del self._jobs[:count]
                return {
                    "ok": True,
                    "jobs": batch,
                    "tokens": [f"tok-{entry['id']}" for entry in batch],
                }
        return {"ok": True}

    def sent(self, cmd: str) -> List[Dict[str, Any]]:
        with self._lock:
            return [c for c in self.commands if c["cmd"] == cmd]

    def close(self) -> None:
        self.connected = False


def test_ack_batcher_dynamic_frontier_no_stall_and_single_flusher_thread() -> None:
    """concurrency=4 < max_size=50 with max_delay_ms=500 must flush each 4-job wave
    immediately (<400ms for 40 jobs instead of 10 * 500ms = 5,000ms) with <=1 flusher thread."""
    total_jobs = 40
    conn = BatchPullConnection([job(f"j-{i}") for i in range(total_jobs)])
    completed: List[str] = []
    spawned_timers: List[threading.Thread] = []
    spawned_flushers: List[threading.Thread] = []
    orig_thread_start = threading.Thread.start

    def tracking_start(self: threading.Thread) -> None:
        if isinstance(self, threading.Timer):
            spawned_timers.append(self)
        elif "ack-flusher" in self.name:
            spawned_flushers.append(self)
        orig_thread_start(self)

    worker = Worker(
        "q-frontier", lambda j: f"done-{j.id}", connection=conn,  # type: ignore[arg-type]
        concurrency=4, batch_size=10, poll_timeout_ms=200, heartbeat_interval_s=0,
        ack_batch={"enabled": True, "max_size": 50, "max_delay_ms": 500}, autorun=False,
    )
    worker.on("completed", lambda j, _r: completed.append(j.id))

    threading.Thread.start = tracking_start  # type: ignore[method-assign]
    t0 = time.monotonic()
    try:
        worker.start()
        assert wait_until(lambda: len(completed) == total_jobs, 6.0), f"{len(completed)}/{total_jobs}"
        elapsed_ms = (time.monotonic() - t0) * 1000.0
    finally:
        threading.Thread.start = orig_thread_start  # type: ignore[method-assign]
        assert worker.close(timeout=2.0) is True

    ackb_calls = conn.sent("ACKB")
    assert conn.sent("ACK") == []
    assert sum(len(c["ids"]) for c in ackb_calls) == total_jobs
    assert elapsed_ms < 400.0, f"dynamic frontier stalled: took {elapsed_ms:.1f}ms (>= 400ms)"
    assert spawned_timers == [], f"AckBatcher still spawned Timer threads: {len(spawned_timers)}"
    assert len(spawned_flushers) <= 1, f"expected <=1 flusher thread, got {len(spawned_flushers)}"
    for flusher in spawned_flushers:
        assert not flusher.is_alive(), "flusher thread leaked after close()"


def test_poll_once_wakeup_race_and_no_spurious_spin() -> None:
    """_poll_once must neither spin spuriously on a stale _slot_available flag while full
    nor lose a slot release occurring between the initial free==0 check and clear()."""
    # 1) Stale _slot_available while active is full: wait must block until _finish_job frees slot
    conn1 = BatchPullConnection([job("j-next")])
    w1 = Worker(
        "q-race-1", lambda _j: "ok", connection=conn1,  # type: ignore[arg-type]
        concurrency=1, heartbeat_interval_s=0, autorun=False,
    )
    try:
        w1._registered_generation = conn1.generation
        w1._active[1] = ("j-busy", "tok-busy")
        w1._slot_available.set()  # stale set from an earlier job completion
        slot_freed_at: List[float] = []

        def release_shortly() -> None:
            time.sleep(0.015)
            slot_freed_at.append(time.monotonic())
            w1._finish_job(1)

        releaser = threading.Thread(target=release_shortly, daemon=True)
        t0 = time.monotonic()
        releaser.start()
        w1._poll_once()
        returned_at = time.monotonic()
        releaser.join(1.0)
        assert slot_freed_at and returned_at >= slot_freed_at[0] - 0.002, (
            "_poll_once returned spuriously on stale Event while concurrency was still full"
        )
        assert (returned_at - t0) < 0.045, f"missed wakeup: {(returned_at - t0) * 1000:.1f}ms"
    finally:
        w1.close(timeout=1.0)

    # 2) Concurrent _finish_job occurring right before clear() must not sleep 50ms in wait()
    conn2 = BatchPullConnection([])
    w2 = Worker(
        "q-race-2", lambda _j: "ok", connection=conn2,  # type: ignore[arg-type]
        concurrency=1, heartbeat_interval_s=0, autorun=False,
    )
    try:
        w2._registered_generation = conn2.generation
        w2._active[1] = ("j-1", "tok-1")
        orig_clear, orig_wait = w2._slot_available.clear, w2._slot_available.wait
        wait_timeouts: List[Optional[float]] = []

        def clear_with_concurrent_release() -> None:
            w2._finish_job(1)
            orig_clear()

        def spy_wait(timeout: Optional[float] = None) -> bool:
            wait_timeouts.append(timeout)
            return orig_wait(timeout)

        w2._slot_available.clear = clear_with_concurrent_release  # type: ignore[method-assign]
        w2._slot_available.wait = spy_wait  # type: ignore[method-assign]
        t0 = time.monotonic()
        w2._poll_once()
        elapsed_ms = (time.monotonic() - t0) * 1000.0
        assert wait_timeouts == [], f"lost wakeup entered wait() despite free slot: {wait_timeouts}"
        assert len(conn2.sent("PULLB")) == 1, "expected immediate PULLB after concurrent release"
        assert elapsed_ms < 25.0, f"_poll_once stalled {elapsed_ms:.1f}ms after concurrent release"
    finally:
        w2.close(timeout=1.0)


def test_ack_batcher_thread_start_failure_no_crash_drop_or_double_settle() -> None:
    """Thread.start raising RuntimeError must not break close(), drop ACKB batches, or double-settle."""
    orig_start = threading.Thread.start

    def fail_flusher_start(self: threading.Thread) -> None:
        if "ack-flusher" in self.name:
            raise RuntimeError("can't start new thread")
        orig_start(self)

    threading.Thread.start = fail_flusher_start  # type: ignore[method-assign]
    try:
        # 1) add() under thread-start failure: settles once, no unstarted thread, close() succeeds
        conn1 = BatchPullConnection([])
        b1 = AckBatcher(conn1, max_size=10, max_delay_ms=5000)
        settled1: List[tuple[str, Optional[BaseException], bool]] = []
        b1.add(AckItem("j1", "t1", "ok", lambda e, a: settled1.append(("j1", e, a))))
        assert b1._flusher_thread is None
        b1.close()
        assert settled1 == [("j1", None, True)], f"expected single settle, got {settled1}"
        assert sum(len(c["ids"]) for c in conn1.sent("ACKB")) == 1

        # 2) _flush_batch() with remainder when Thread.start fails: no dropped batch or leaked slots
        conn2 = BatchPullConnection([])
        b2 = AckBatcher(conn2, max_size=2, max_delay_ms=5000)
        settled2: List[tuple[str, Optional[BaseException], bool]] = []
        for idx in range(3):
            jid = f"r-{idx}"
            b2._buffer.append(
                AckItem(jid, f"t-{idx}", idx, lambda e, a, i=jid: settled2.append((i, e, a)))
            )
        assert b2._flush_batch() is True
        assert b2._flusher_thread is None
        assert b2._buffer == []
        b2.close()
        assert settled2 == [
            ("r-0", None, True),
            ("r-1", None, True),
            ("r-2", None, True),
        ], f"dropped or double-settled batch: {settled2}"

        # 3) End-to-end Worker: jobs complete once, active slots reach 0, close() does not crash
        conn3 = BatchPullConnection([job("w1"), job("w2"), job("w3")])
        completed: List[str] = []
        errors: List[BaseException] = []
        w = Worker(
            "q-thread-fail",
            lambda j: f"res-{j.id}",
            connection=conn3,  # type: ignore[arg-type]
            concurrency=4,
            batch_size=1,
            poll_timeout_ms=100,
            heartbeat_interval_s=0,
            ack_batch={"enabled": True, "max_size": 50, "max_delay_ms": 5000},
            autorun=False,
        )
        w.on("completed", lambda j, _r: completed.append(j.id))
        w.on("error", lambda err: errors.append(err))
        try:
            w.start()
            assert wait_until(lambda: len(completed) == 3, 3.0), (completed, errors)
            assert wait_until(lambda: len(w._active) == 0, 1.0), w._active
        finally:
            assert w.close(timeout=2.0) is True
        assert sorted(completed) == ["w1", "w2", "w3"]
        assert errors == []
    finally:
        threading.Thread.start = orig_start  # type: ignore[method-assign]
