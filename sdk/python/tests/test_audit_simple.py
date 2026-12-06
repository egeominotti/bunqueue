"""Broker-free RED->GREEN regressions for Simple Mode subsystems."""

from __future__ import annotations

import threading
import time
from typing import Any, Dict, List

from bunqueue import Bunqueue, CancellationManager, DelayedError, UnrecoverableError
from bunqueue.events import EventEmitter
from bunqueue.simple.aging import PriorityAger
from bunqueue.simple.app_api import BunqueueApi
from bunqueue.simple.batch import BatchAccumulator
from bunqueue.simple.cancellation import CancelSignal
from bunqueue.simple.circuit_breaker import WorkerCircuitBreaker
from bunqueue.simple.retry import execute_with_retry
from bunqueue.simple.triggers import TriggerManager


def _raises(exc_type: Any, fn: Any, match: str = "") -> None:
    try:
        fn()
    except exc_type as exc:
        if match and match not in str(exc):
            raise AssertionError(f"{match!r} not in {str(exc)!r}") from exc
        return
    raise AssertionError(f"expected {exc_type}")


def test_simple_init_configures_subsystems_before_starting_worker() -> None:
    import bunqueue.simple.app as app_mod

    events: List[str] = []

    class FakeQueue:
        def __init__(self, name: str, **_kw: Any) -> None:
            self.name = name

        def set_dlq_config(self, _cfg: Dict[str, Any]) -> None:
            events.append("dlq")

        def close(self) -> None:
            events.append("q_close")

    class FakeWorker:
        def __init__(self, _name: str, _proc: Any, **kw: Any) -> None:
            events.append(f"worker_init:autorun={kw.get('autorun')}")

        def start(self) -> None:
            events.append("worker_start")

        def on(self, *_a: Any) -> None:
            pass

        def close(self, **_kw: Any) -> bool:
            events.append("w_close")
            return True

    real_queue, real_worker = app_mod.Queue, app_mod.Worker
    app_mod.Queue, app_mod.Worker = FakeQueue, FakeWorker  # type: ignore[assignment,misc]
    try:
        app = Bunqueue(
            "q",
            processor=lambda j: "ok",
            dlq={"maxAge": 1000},
            rate_limit={"max": 5, "duration": 1000},
            circuit_breaker={"threshold": 2},
        )
        assert events[0] == "worker_init:autorun=False"
        assert events.index("dlq") < events.index("worker_start")
        app.close()
    finally:
        app_mod.Queue, app_mod.Worker = real_queue, real_worker  # type: ignore[assignment,misc]


def test_batch_accumulator_closed_prevents_late_timer_and_unblocks_waiters() -> None:
    seen: List[List[str]] = []
    acc = BatchAccumulator(
        {
            "size": 10,
            "timeout": 60_000,
            "processor": lambda jobs: seen.append([j.id for j in jobs]) or ["ok"] * len(jobs),
        }
    )
    proc = acc.build_processor()

    class StubJob:
        def __init__(self, jid: str) -> None:
            self.id = jid

    out: List[Any] = []
    t1 = threading.Thread(target=lambda: out.append(proc(StubJob("j1"))), daemon=True)
    t1.start()
    time.sleep(0.05)
    started = time.monotonic()
    acc.destroy()
    t1.join(3)
    assert not t1.is_alive() and out == ["ok"]
    assert proc(StubJob("j2")) == "ok"
    assert acc._timer is None and time.monotonic() - started < 2.0


def test_simple_retry_skips_unrecoverable_delayed_base_and_honors_cancel() -> None:
    for exc_type in (UnrecoverableError, DelayedError, KeyboardInterrupt, SystemExit):
        calls = {"n": 0}

        def fail(et: type = exc_type) -> None:
            calls["n"] += 1
            raise et("stop")

        _raises(exc_type, lambda: execute_with_retry(fail, {"max_attempts": 5, "delay": 10}))
        assert calls["n"] == 1

    sig = CancelSignal()
    threading.Timer(0.05, sig.abort).start()
    started = time.monotonic()
    _raises(
        RuntimeError,
        lambda: execute_with_retry(
            lambda: (_ for _ in ()).throw(RuntimeError("transient")),
            {"max_attempts": 5, "delay": 30_000},
            signal=sig,
        ),
        "cancelled",
    )
    assert time.monotonic() - started < 1.0


def test_circuit_breaker_pause_before_timer_destroyed_and_no_reentry() -> None:
    ops: List[str] = []

    class TraceWorker:
        paused = False

        def pause(self) -> None:
            self.paused = True
            ops.append("pause")

        def resume(self) -> None:
            self.paused = False
            ops.append("resume")

        def is_paused(self) -> bool:
            return self.paused

    w = TraceWorker()
    cb = WorkerCircuitBreaker({"threshold": 1, "reset_timeout": -1}, w)  # type: ignore[arg-type]
    cb.on_failure()
    time.sleep(0.05)
    assert ops == ["pause", "resume"] and not w.paused

    w2 = TraceWorker()
    opened2: List[int] = []
    cb2 = WorkerCircuitBreaker(
        {"threshold": 1, "reset_timeout": 60_000, "on_open": opened2.append}, w2  # type: ignore[arg-type]
    )
    cb2.on_failure()
    cb2.on_failure()
    assert len(opened2) == 1
    cb2.destroy()
    cb2._half_open()
    assert cb2.current_state == "open" and w2.paused


def test_cancellation_replaces_timer_and_ignores_unregistered() -> None:
    mgr = CancellationManager()
    mgr.register("j1")
    mgr.cancel("j1", 5000)
    first_timer = mgr._timers["j1"]
    mgr.cancel("j1", 5000)
    assert first_timer.finished.is_set()
    mgr.unregister("j1")
    mgr.cancel("j1", 5000)
    assert "j1" not in mgr._timers
    mgr.destroy_all()


def test_aging_lock_prevents_timer_after_destroy() -> None:
    class EmptyQueue:
        def get_waiting(self, *_a: Any) -> List[Any]:
            return []

        def get_jobs(self, *_a: Any) -> List[Any]:
            return []

    ager = PriorityAger({"interval": 60_000}, EmptyQueue())  # type: ignore[arg-type]
    ager._schedule()
    first = ager._timer
    assert first is not None
    ager._schedule()
    assert first.finished.is_set()
    ager.destroy()
    assert ager._timer is None
    for _ in range(20):
        ag = PriorityAger({"interval": 50}, EmptyQueue())  # type: ignore[arg-type]
        barrier = threading.Barrier(2)
        t1 = threading.Thread(target=lambda a=ag, b=barrier: (b.wait(), a._schedule()), daemon=True)
        t2 = threading.Thread(target=lambda a=ag, b=barrier: (b.wait(), a.destroy()), daemon=True)
        t1.start()
        t2.start()
        t1.join(2)
        t2.join(2)
        assert ag._timer is None


def test_simple_cron_forwards_all_repeat_kwargs() -> None:
    calls: List[tuple] = []

    class RecQueue:
        def upsert_job_scheduler(self, sid: str, repeat: Dict[str, Any], tmpl: Dict[str, Any]) -> None:
            calls.append((sid, repeat, tmpl))

    api = BunqueueApi()
    api.queue = RecQueue()  # type: ignore[assignment]
    kw = dict(
        limit=5,
        immediately=True,
        skip_if_no_worker=True,
        skip_missed_on_restart=True,
        prevent_overlap=True,
    )
    api.cron("s1", "0 * * * *", {"a": 1}, tz="UTC", **kw)
    api.every("s2", 1000, {"b": 2}, timezone="Europe/Rome", **kw)
    assert calls[0][1] == {"pattern": "0 * * * *", "tz": "UTC", **kw}
    assert calls[1][1] == {"every": 1000, "tz": "Europe/Rome", **kw}


def test_trigger_manager_emits_error_on_add_failure() -> None:
    class BoomQueue:
        def add(self, *_a: Any, **_kw: Any) -> None:
            raise RuntimeError("trigger add failed")

    worker = EventEmitter()
    errors: List[BaseException] = []
    worker.on("error", errors.append)
    mgr = TriggerManager(BoomQueue(), worker)  # type: ignore[arg-type]
    mgr.add({"on": "a", "create": "b", "data": lambda r, j: {}})

    class StubJob:
        name = "a"

    worker.emit("completed", StubJob(), {})
    assert len(errors) == 1 and "trigger add failed" in str(errors[0])
