"""RED->GREEN tests for Worker.pause() async flush, _poll_once stop wake, and idle flusher exit."""

from __future__ import annotations

import threading
import time
from typing import Any, Dict, List, Optional

from worker_fakes import job, wait_until

from bunqueue import AuthError, Worker
from bunqueue.ack_batcher import AckBatcher, AckItem


class BlockingAckbConnection:
    """Connection double whose ACKB blocks on an Event or raises a scripted error."""

    def __init__(
        self,
        jobs: List[Dict[str, Any]],
        *,
        ackb_gate: Optional[threading.Event] = None,
        ackb_error: Optional[BaseException] = None,
    ) -> None:
        self._jobs = list(jobs)
        self._lock = threading.Lock()
        self._ackb_gate = ackb_gate
        self._ackb_error = ackb_error
        self.ackb_entered = threading.Event()
        self.commands: List[Dict[str, Any]] = []
        self.connected = True
        self.generation = 1

    def call(self, command: Dict[str, Any], timeout: Optional[float] = None) -> Dict[str, Any]:
        del timeout
        cmd = command["cmd"]
        with self._lock:
            self.commands.append(command)
            if cmd == "PULLB":
                batch = self._jobs[:1]
                del self._jobs[:1]
                return {
                    "ok": True,
                    "jobs": batch,
                    "tokens": [f"tok-{entry['id']}" for entry in batch],
                }
        if cmd == "ACKB":
            self.ackb_entered.set()
            if self._ackb_gate is not None:
                self._ackb_gate.wait(5.0)
            if self._ackb_error is not None:
                raise self._ackb_error
        return {"ok": True}

    def close(self) -> None:
        self.connected = False


def test_worker_pause_is_nonblocking_and_does_not_deadlock_caller_lock() -> None:
    """Worker.pause() must flush asynchronously on flusher thread, never blocking or deadlocking caller."""
    gate = threading.Event()
    conn = BlockingAckbConnection([job("j1")], ackb_gate=gate)
    caller_lock = threading.Lock()
    completed_threads: List[int] = []
    completed_ids: List[str] = []

    worker = Worker(
        "q-pause-async",
        lambda j: f"done-{j.id}",
        connection=conn,  # type: ignore[arg-type]
        concurrency=4,
        batch_size=1,
        poll_timeout_ms=100,
        heartbeat_interval_s=0,
        ack_batch={"enabled": True, "max_size": 50, "max_delay_ms": 10_000},
        autorun=False,
    )

    def on_completed(j: Any, _res: Any) -> None:
        with caller_lock:
            completed_threads.append(threading.get_ident())
            completed_ids.append(j.id)

    worker.on("completed", on_completed)
    worker.start()
    try:
        batcher = worker._ack_batcher
        assert batcher is not None
        assert wait_until(lambda: len(batcher._buffer) == 1, 2.0), "job ACK was not buffered"
        assert not conn.ackb_entered.is_set()

        # Run pause() on a dedicated caller thread while holding caller_lock so RED cannot hang pytest.
        pause_done = threading.Event()
        caller_tid: List[int] = []
        pause_elapsed: List[float] = []

        def pause_while_holding_lock() -> None:
            caller_tid.append(threading.get_ident())
            with caller_lock:
                t0 = time.monotonic()
                worker.pause()
                pause_elapsed.append(time.monotonic() - t0)
            pause_done.set()

        t = threading.Thread(target=pause_while_holding_lock, daemon=True)
        t.start()
        assert pause_done.wait(0.25), "Worker.pause() blocked on ACKB I/O or deadlocked on caller lock"
        t.join(1.0)
        assert pause_elapsed[0] < 0.1, f"pause() stalled {pause_elapsed[0] * 1000:.1f}ms"
        assert conn.ackb_entered.wait(1.0), "pause() did not trigger immediate async ACKB flush"
        assert completed_ids == []

        gate.set()
        assert wait_until(lambda: completed_ids == ["j1"], 2.0), completed_ids
        assert completed_threads == [completed_threads[0]]
        assert completed_threads[0] != caller_tid[0], "completed listener ran on pause() caller thread"
    finally:
        gate.set()
        worker.close(timeout=2.0)


def test_worker_pause_error_listener_runs_off_caller_thread() -> None:
    """When ACKB errors after pause(), error listeners must fire off the caller's thread."""
    gate = threading.Event()
    conn = BlockingAckbConnection([job("j-err")], ackb_gate=gate, ackb_error=AuthError("denied"))
    caller_lock = threading.Lock()
    err_threads: List[int] = []
    errors: List[BaseException] = []

    worker = Worker(
        "q-pause-err",
        lambda _j: "ok",
        connection=conn,  # type: ignore[arg-type]
        concurrency=4,
        batch_size=1,
        poll_timeout_ms=100,
        heartbeat_interval_s=0,
        ack_batch={"enabled": True, "max_size": 50, "max_delay_ms": 10_000},
        autorun=False,
    )

    def on_error(err: BaseException) -> None:
        with caller_lock:
            err_threads.append(threading.get_ident())
            errors.append(err)

    worker.on("error", on_error)
    worker.start()
    try:
        batcher = worker._ack_batcher
        assert batcher is not None
        assert wait_until(lambda: len(batcher._buffer) == 1, 2.0)

        pause_done = threading.Event()
        caller_tid: List[int] = []

        def call_pause() -> None:
            caller_tid.append(threading.get_ident())
            with caller_lock:
                worker.pause()
            pause_done.set()

        t = threading.Thread(target=call_pause, daemon=True)
        t.start()
        assert pause_done.wait(0.25), "Worker.pause() blocked/deadlocked with error listener"
        t.join(1.0)
        assert conn.ackb_entered.wait(1.0)
        gate.set()
        assert wait_until(lambda: len(errors) == 1, 2.0)
        assert isinstance(errors[0], AuthError)
        assert err_threads[0] != caller_tid[0]
    finally:
        gate.set()
        worker.close(timeout=2.0)


def test_poll_once_checks_stop_before_waiting_when_slots_full() -> None:
    """_poll_once() must return immediately when _stop is set, without sleeping 50ms in wait()."""
    conn = BlockingAckbConnection([])
    w = Worker(
        "q-stop-fast", lambda _j: "ok", connection=conn,  # type: ignore[arg-type]
        concurrency=1, heartbeat_interval_s=0, autorun=False,
    )
    try:
        w._registered_generation = conn.generation
        w._active[1] = ("j-busy", "tok-busy")
        wait_calls: List[Optional[float]] = []
        orig_clear, orig_wait = w._slot_available.clear, w._slot_available.wait

        def clear_with_concurrent_stop() -> None:
            w._stop.set()
            w._slot_available.set()
            orig_clear()

        def spy_wait(timeout: Optional[float] = None) -> bool:
            wait_calls.append(timeout)
            return orig_wait(timeout)

        w._slot_available.clear = clear_with_concurrent_stop  # type: ignore[method-assign]
        w._slot_available.wait = spy_wait  # type: ignore[method-assign]
        t0 = time.monotonic()
        assert w._poll_once() is True
        elapsed_ms = (time.monotonic() - t0) * 1000.0
        assert wait_calls == [], f"_poll_once entered wait() despite _stop being set: {wait_calls}"
        assert elapsed_ms < 20.0, f"_poll_once stalled {elapsed_ms:.1f}ms on stop"
    finally:
        w.close(timeout=1.0)


def test_ack_batcher_idle_flusher_thread_exits_when_unclosed_and_restarts() -> None:
    """An unclosed idle AckBatcher must let its flusher thread exit instead of leaking forever."""
    conn = BlockingAckbConnection([])
    batcher = AckBatcher(conn, max_size=10, max_delay_ms=15, idle_timeout_s=0.05)
    settled: List[str] = []
    batcher.add(AckItem("j1", "t1", None, lambda _e, _a: settled.append("j1")))
    assert wait_until(lambda: settled == ["j1"], 1.0)
    flusher1 = batcher._flusher_thread
    assert flusher1 is not None
    assert wait_until(lambda: not flusher1.is_alive(), 1.0), "idle flusher thread leaked when unclosed"
    assert batcher._flusher_thread is None

    # Adding another item later cleanly restarts a flusher thread and flushes it.
    batcher.add(AckItem("j2", "t2", None, lambda _e, _a: settled.append("j2")))
    assert wait_until(lambda: settled == ["j1", "j2"], 1.0)
    flusher2 = batcher._flusher_thread
    assert flusher2 is not None and flusher2 is not flusher1
    batcher.close()
    assert not flusher2.is_alive()
