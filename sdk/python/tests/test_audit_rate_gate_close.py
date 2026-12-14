"""Real-broker RED->GREEN regressions for RateGate.destroy() & Bunqueue.close()."""

from __future__ import annotations

import os
import sys
import threading
import time
from typing import Any, Callable, List

_SDK_ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), ".."))
if _SDK_ROOT not in sys.path:
    sys.path.insert(0, _SDK_ROOT)

from tests.real_tcp_proxy import shared_server, unique_queue

from bunqueue import Bunqueue, Queue
from bunqueue.simple.rate_gate import RateGate


def _wait_until(predicate: Callable[[], bool], timeout: float = 10.0) -> bool:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if predicate():
            return True
        time.sleep(0.01)
    return predicate()


def _raises(exc_type: Any, fn: Any, match: str = "") -> None:
    try:
        fn()
    except exc_type as exc:
        if match and match not in str(exc):
            raise AssertionError(f"{match!r} not in {str(exc)!r}") from exc
        return
    raise AssertionError(f"expected {exc_type}")


def test_rate_gate_acquire_after_destroy_and_while_waiting_raises() -> None:
    gate = RateGate({"max": 1, "duration": 30_000})
    gate.destroy()
    _raises(RuntimeError, lambda: gate.acquire(""), "RateGate destroyed")

    gate2 = RateGate({"max": 1, "duration": 30_000})
    gate2.acquire("")  # fill window
    caught: List[BaseException] = []
    entered = threading.Event()

    def waiter() -> None:
        entered.set()
        try:
            gate2.acquire("")
        except BaseException as exc:  # noqa: BLE001
            caught.append(exc)

    t = threading.Thread(target=waiter, daemon=True)
    t.start()
    assert entered.wait(2)
    time.sleep(0.03)
    t0 = time.monotonic()
    gate2.destroy()
    t.join(2)
    assert not t.is_alive() and time.monotonic() - t0 < 1.0
    assert len(caught) == 1 and isinstance(caught[0], RuntimeError)
    assert "RateGate destroyed" in str(caught[0])


def test_bunqueue_force_close_aborts_rate_limited_job_without_running_processor() -> None:
    """force=True must abort a job waiting in RateGate.acquire() and NEVER invoke
    the user processor for it."""
    srv = shared_server()
    qname = unique_queue("rg-force")
    processed: List[str] = []
    active_ids: List[str] = []
    first_done = threading.Event()
    lock = threading.Lock()

    def proc(j: Any) -> str:
        with lock:
            processed.append(j.id)
        first_done.set()
        return j.id

    app = Bunqueue(
        qname,
        host="127.0.0.1",
        port=srv.port,
        processor=proc,
        concurrency=2,
        batch_size=2,
        poll_timeout_ms=100,
        heartbeat_interval_s=0,
        rate_limit={"max": 1, "duration": 30_000},
        autorun=False,
    )
    app.worker.on("active", lambda j: active_ids.append(j.id))
    try:
        app.add("t", {"n": 1})
        app.add("t", {"n": 2})
        app.worker.start()

        assert first_done.wait(5.0)
        assert _wait_until(lambda: len(active_ids) == 2, 5.0), active_ids
        time.sleep(0.03)  # second job is now blocked inside RateGate.acquire()
        t0 = time.monotonic()
        app.close(force=True)
        assert time.monotonic() - t0 < 1.0
        time.sleep(0.05)
        assert len(processed) == 1, f"second job ran processor after force close: {processed}"
        assert app.is_closed()
        assert app.queue.connection._closed
        assert app._rate_gate is not None
        _raises(RuntimeError, lambda: app._rate_gate.acquire(""), "RateGate destroyed")
    finally:
        app.close(force=True)
        with Queue(qname, host="127.0.0.1", port=srv.port) as cleanup_q:
            cleanup_q.obliterate()


def test_bunqueue_graceful_close_drains_rate_limited_job_then_destroys_gate() -> None:
    """force=False must keep RateGate alive while worker drains so the waiting job
    acquires the next window and completes, then destroy RateGate in finally."""
    srv = shared_server()
    qname = unique_queue("rg-graceful")
    processed: List[str] = []
    active_ids: List[str] = []
    completed: List[str] = []
    failed: List[tuple] = []
    first_done = threading.Event()
    lock = threading.Lock()

    def proc(j: Any) -> str:
        with lock:
            processed.append(j.id)
        first_done.set()
        return j.id

    app = Bunqueue(
        qname,
        host="127.0.0.1",
        port=srv.port,
        processor=proc,
        concurrency=2,
        batch_size=2,
        poll_timeout_ms=100,
        heartbeat_interval_s=0,
        rate_limit={"max": 1, "duration": 150},
        autorun=False,
    )
    app.worker.on("active", lambda j: active_ids.append(j.id))
    app.worker.on("completed", lambda j, _r: completed.append(j.id))
    app.worker.on("failed", lambda j, e: failed.append((j.id, str(e))))
    try:
        j1 = app.add("t", {"n": 1})
        j2 = app.add("t", {"n": 2})
        app.worker.start()

        assert first_done.wait(5.0)
        assert _wait_until(lambda: len(active_ids) == 2, 5.0), active_ids
        time.sleep(0.02)  # second job is waiting in RateGate.acquire() for the 150ms window
        app.close(force=False)
        assert sorted(processed) == sorted([j1.id, j2.id]), processed
        assert sorted(completed) == sorted([j1.id, j2.id]), completed
        assert failed == [], failed
        assert app.is_closed()
        assert app.queue.connection._closed
        assert app._rate_gate is not None
        _raises(RuntimeError, lambda: app._rate_gate.acquire(""), "RateGate destroyed")
    finally:
        app.close(force=True)
        with Queue(qname, host="127.0.0.1", port=srv.port) as cleanup_q:
            cleanup_q.obliterate()
