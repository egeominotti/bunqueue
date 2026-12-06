"""Broker-free RED->GREEN regressions for RateGate.destroy() & Bunqueue.close()."""

from __future__ import annotations

import threading
import time
from typing import Any, List

from worker_fakes import ScriptedConnection, job, make_worker, wait_until

from bunqueue import Bunqueue
from bunqueue.simple.cancellation import CancellationManager
from bunqueue.simple.rate_gate import RateGate


def _raises(exc_type: Any, fn: Any, match: str = "") -> None:
    try:
        fn()
    except exc_type as exc:
        if match and match not in str(exc):
            raise AssertionError(f"{match!r} not in {str(exc)!r}") from exc
        return
    raise AssertionError(f"expected {exc_type}")


def _make_rate_limited_app(
    jobs: List[Any],
    processor: Any,
    *,
    duration_ms: int,
    concurrency: int = 2,
) -> tuple[Bunqueue, List[bool]]:
    app = Bunqueue.__new__(Bunqueue)
    app.name = "rg-close"
    app._middlewares = []
    app._retry_config = None
    app._ttl_checker = None
    app._cancellation = CancellationManager()
    app._base_processor = processor
    app._rate_gate = RateGate({"max": 1, "duration": duration_ms})
    app._cb = None
    app._ager = None
    app._batch_acc = None
    q_closed: List[bool] = []

    class FakeQ:
        def close(self) -> None:
            q_closed.append(True)

    conn = ScriptedConnection(jobs)
    app.queue = FakeQ()  # type: ignore[assignment]
    app.worker = make_worker(conn, app._process_job, concurrency=concurrency)
    return app, q_closed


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
    """force=True must fail a job waiting in RateGate.acquire() and NEVER invoke
    the user processor for it."""
    processed: List[str] = []
    active_ids: List[str] = []
    failed: List[tuple] = []
    j1_done = threading.Event()

    def proc(j: Any) -> str:
        processed.append(j.id)
        if j.id == "j1":
            j1_done.set()
        return j.id

    app, q_closed = _make_rate_limited_app([job("j1"), job("j2")], proc, duration_ms=30_000)
    app.worker.on("active", lambda j: active_ids.append(j.id))
    app.worker.on("failed", lambda j, e: failed.append((j.id, str(e))))
    app.worker.start()
    try:
        assert j1_done.wait(3)
        assert wait_until(lambda: "j2" in active_ids, 3), active_ids
        time.sleep(0.03)  # j2 is now blocked inside RateGate.acquire()
        t0 = time.monotonic()
        app.close(force=True)
        assert time.monotonic() - t0 < 1.0
        assert wait_until(lambda: any(jid == "j2" for jid, _ in failed), 2), failed
        assert processed == ["j1"], f"j2 ran processor after force close: {processed}"
        assert any(jid == "j2" and "RateGate destroyed" in msg for jid, msg in failed), failed
        assert q_closed == [True]
    finally:
        app.worker.close(timeout=5)


def test_bunqueue_graceful_close_drains_rate_limited_job_then_destroys_gate() -> None:
    """force=False must keep RateGate alive while worker drains so the waiting job
    acquires the next window and completes, then destroy RateGate in finally."""
    processed: List[str] = []
    active_ids: List[str] = []
    completed: List[str] = []
    failed: List[tuple] = []
    j1_done = threading.Event()

    def proc(j: Any) -> str:
        processed.append(j.id)
        if j.id == "j1":
            j1_done.set()
        return j.id

    app, q_closed = _make_rate_limited_app([job("j1"), job("j2")], proc, duration_ms=100)
    app.worker.on("active", lambda j: active_ids.append(j.id))
    app.worker.on("completed", lambda j, _r: completed.append(j.id))
    app.worker.on("failed", lambda j, e: failed.append((j.id, str(e))))
    app.worker.start()
    try:
        assert j1_done.wait(3)
        assert wait_until(lambda: "j2" in active_ids, 3), active_ids
        time.sleep(0.02)  # j2 is waiting in RateGate.acquire() for the 100ms window
        app.close(force=False)
        assert sorted(processed) == ["j1", "j2"], processed
        assert sorted(completed) == ["j1", "j2"], completed
        assert failed == [], failed
        assert q_closed == [True]
        assert app._rate_gate is not None
        _raises(RuntimeError, lambda: app._rate_gate.acquire(""), "RateGate destroyed")
    finally:
        app.worker.close(timeout=5)
