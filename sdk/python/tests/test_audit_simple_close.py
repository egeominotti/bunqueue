"""Broker-free RED->GREEN regressions for Simple Mode graceful close, DelayedError CB, and init."""

from __future__ import annotations

import threading
import time
from typing import Any, Dict, List

from worker_fakes import ScriptedConnection, job, make_worker, wait_until

from bunqueue import Bunqueue, DelayedError
from bunqueue.simple.aging import PriorityAger
from bunqueue.simple.app_api import BunqueueApi
from bunqueue.simple.cancellation import CancellationManager
from bunqueue.simple.circuit_breaker import WorkerCircuitBreaker


def _raises(exc_type: Any, fn: Any, match: str = "") -> None:
    try:
        fn()
    except exc_type as exc:
        if match and match not in str(exc):
            raise AssertionError(f"{match!r} not in {str(exc)!r}") from exc
        return
    raise AssertionError(f"expected {exc_type}")


def test_graceful_close_lets_retrying_job_drain_and_force_aborts() -> None:
    """Bunqueue.close(force=False) must NOT abort active CancelSignal before worker
    drains; force=True must abort immediately; queue.close() runs even if worker.close raises."""
    first_attempt = threading.Event()
    calls = {"n": 0}

    def retry_proc(_j: Any) -> str:
        calls["n"] += 1
        if calls["n"] == 1:
            first_attempt.set()
            raise RuntimeError("transient-retry")
        return "recovered"

    app = Bunqueue.__new__(Bunqueue)
    app.name = "graceful"
    app._middlewares = []
    app._retry_config = {"max_attempts": 3, "delay": 80, "strategy": "fixed"}
    app._ttl_checker = None
    app._cancellation = CancellationManager()
    app._base_processor = retry_proc
    app._rate_gate = None
    app._cb = None
    app._ager = None
    app._batch_acc = None

    q_closed: List[bool] = []

    class FakeQ:
        def close(self) -> None:
            q_closed.append(True)

    conn = ScriptedConnection([job("j1")])
    app.queue = FakeQ()  # type: ignore[assignment]
    app.worker = make_worker(conn, app._process_job)
    completed: List[Any] = []
    failed: List[Any] = []
    app.worker.on("completed", lambda j, r: completed.append((j.id, r)))
    app.worker.on("failed", lambda j, e: failed.append((j.id, str(e))))
    app.worker.start()
    try:
        assert first_attempt.wait(3)
        time.sleep(0.01)  # now sleeping inside execute_with_retry backoff
        app.close(force=False)
        assert completed == [("j1", "recovered")], f"completed={completed}, failed={failed}"
        assert failed == []
        assert q_closed == [True]
    finally:
        app.worker.close(timeout=5)

    # force=True aborts active CancelSignal immediately before worker.close
    sig_seen: List[bool] = []
    started2 = threading.Event()
    app2 = Bunqueue.__new__(Bunqueue)
    app2.name = "force"
    app2._middlewares = []
    app2._retry_config = {"max_attempts": 5, "delay": 30_000, "strategy": "fixed"}
    app2._ttl_checker = None
    app2._cancellation = CancellationManager()
    app2._base_processor = lambda _j: (started2.set(), (_ for _ in ()).throw(RuntimeError("boom")))
    app2._rate_gate = None
    app2._cb = None
    app2._ager = None
    app2._batch_acc = None
    app2.queue = FakeQ()  # type: ignore[assignment]
    conn2 = ScriptedConnection([job("j2")])
    app2.worker = make_worker(conn2, app2._process_job)
    app2.worker.on("failed", lambda j, e: sig_seen.append("cancelled" in str(e).lower()))
    app2.worker.start()
    try:
        assert started2.wait(3)
        time.sleep(0.02)
        t0 = time.monotonic()
        app2.close(force=True)
        assert time.monotonic() - t0 < 1.0
        assert wait_until(lambda: sig_seen == [True], 2), sig_seen
    finally:
        app2.worker.close(timeout=5)

    # queue.close() still executes if worker.close() raises
    q_closed3: List[bool] = []
    api = BunqueueApi()
    api._ager = None  # type: ignore[assignment]
    api._cb = None  # type: ignore[assignment]
    api._batch_acc = None  # type: ignore[assignment]
    api._rate_gate = None  # type: ignore[assignment]
    api._cancellation = CancellationManager()

    class BoomWorker:
        def close(self, **_kw: Any) -> bool:
            raise RuntimeError("worker close failed")

    class Q3:
        def close(self) -> None:
            q_closed3.append(True)

    api.worker = BoomWorker()  # type: ignore[assignment]
    api.queue = Q3()  # type: ignore[assignment]
    _raises(RuntimeError, api.close, "worker close failed")
    assert q_closed3 == [True], "queue.close() skipped when worker.close() raised"


def test_simple_delayed_error_does_not_trip_circuit_breaker() -> None:
    class StubWorker:
        paused = False

        def pause(self) -> None:
            self.paused = True

        def resume(self) -> None:
            self.paused = False

        def is_paused(self) -> bool:
            return self.paused

    w = StubWorker()
    app = Bunqueue.__new__(Bunqueue)
    app.name = "cb-delay"
    app._middlewares = []
    app._retry_config = None
    app._ttl_checker = None
    app._cancellation = CancellationManager()
    app._base_processor = lambda _j: (_ for _ in ()).throw(DelayedError("later", delay_ms=100))
    app._rate_gate = None
    app._cb = WorkerCircuitBreaker({"threshold": 1, "reset_timeout": 60_000}, w)  # type: ignore[arg-type]

    class StubJob:
        id = "j1"
        name = "t"
        data: Dict[str, Any] = {}
        created_at = 0

    _raises(DelayedError, lambda: app._process_job(StubJob()))  # type: ignore[arg-type]
    assert app._cb.current_state == "closed" and not w.paused
    app._cb.destroy()


def test_simple_init_failure_cleans_up_resources() -> None:
    import bunqueue.simple.app as app_mod

    events: List[str] = []

    class FailingQueue:
        def __init__(self, name: str, **_kw: Any) -> None:
            self.name = name

        def set_dlq_config(self, _cfg: Dict[str, Any]) -> None:
            raise RuntimeError("dlq setup failed")

        def close(self) -> None:
            events.append("q_close")

    class TrackWorker:
        def __init__(self, *_a: Any, **_kw: Any) -> None:
            events.append("w_init")

        def start(self) -> None:
            events.append("w_start")

        def close(self, **_kw: Any) -> bool:
            events.append("w_close")
            return True

    real_q, real_w = app_mod.Queue, app_mod.Worker
    app_mod.Queue, app_mod.Worker = FailingQueue, TrackWorker  # type: ignore[assignment,misc]
    try:
        _raises(
            RuntimeError,
            lambda: Bunqueue("q", processor=lambda j: "ok", dlq={"maxAge": 1000}),
            "dlq setup failed",
        )
        assert "w_start" not in events
        assert "w_close" in events and "q_close" in events
    finally:
        app_mod.Queue, app_mod.Worker = real_q, real_w  # type: ignore[assignment,misc]


def test_aging_concurrent_schedule_and_destroy_leaks_no_timer() -> None:
    ticks: List[int] = []

    class EmptyQueue:
        def get_waiting(self, *_a: Any) -> List[Any]:
            ticks.append(1)
            return []

        def get_jobs(self, *_a: Any) -> List[Any]:
            return []

    # Duplicate _schedule cancels previous timer
    ager = PriorityAger({"interval": 60_000}, EmptyQueue())  # type: ignore[arg-type]
    ager._schedule()
    first = ager._timer
    assert first is not None
    ager._schedule()
    assert first.finished.is_set(), "duplicate _schedule() leaked previous timer"
    ager.destroy()
    assert ager._timer is None

    # Concurrent _schedule vs destroy across threads leaves no active timer
    for _ in range(30):
        ag = PriorityAger({"interval": 50}, EmptyQueue())  # type: ignore[arg-type]
        barrier = threading.Barrier(2)
        t1 = threading.Thread(target=lambda a=ag, b=barrier: (b.wait(), a._schedule()), daemon=True)
        t2 = threading.Thread(target=lambda a=ag, b=barrier: (b.wait(), a.destroy()), daemon=True)
        t1.start()
        t2.start()
        t1.join(2)
        t2.join(2)
        assert ag._timer is None, "timer survived concurrent destroy()"
