"""RED->GREEN regressions for Simple Mode: Batch, CircuitBreaker, RateGate, Cancellation, Triggers, Ager, Bunqueue."""

from __future__ import annotations

import threading
import time
from typing import Any, Dict, List

from worker_fakes import wait_until

from bunqueue import CancellationManager
from bunqueue.events import EventEmitter
from bunqueue.simple.aging import PriorityAger
from bunqueue.simple.batch import BatchAccumulator
from bunqueue.simple.circuit_breaker import WorkerCircuitBreaker
from bunqueue.simple.rate_gate import RateGate
from bunqueue.simple.triggers import TriggerManager
from bunqueue.simple.validation import validate_bunqueue_options


def _raises(exc_type: Any, fn: Any, match: str = "") -> None:
    try:
        fn()
    except exc_type as exc:
        if match and match not in str(exc):
            raise AssertionError(f"{match!r} not in {str(exc)!r}") from exc
        return
    raise AssertionError(f"expected {exc_type}")


def test_batch_non_sequence_return_and_thread_start_failure_do_not_hang() -> None:
    class StubJob:
        def __init__(self, jid: str) -> None:
            self.id = jid

    for bad_ret in (123, {"a": 1}, (x for x in range(1))):
        acc = BatchAccumulator({"size": 1, "timeout": 5000, "processor": lambda _js, r=bad_ret: r})
        proc = acc.build_processor()
        out: List[BaseException] = []
        t = threading.Thread(
            target=lambda: _capture(lambda: proc(StubJob("j1")), out), daemon=True
        )
        t.start()
        t.join(2)
        assert not t.is_alive(), f"BatchAccumulator hung on return={bad_ret!r}"
        assert len(out) == 1 and isinstance(out[0], TypeError)

    # thread.start() failure fails popped entries cleanly instead of hanging
    acc2 = BatchAccumulator({"size": 1, "timeout": 5000, "processor": lambda js: ["ok"]})
    proc2 = acc2.build_processor()
    real_start = threading.Thread.start
    err2: List[BaseException] = []

    def boom_start(self_t: threading.Thread) -> None:
        if getattr(self_t, "_target", None) == acc2._run_batch:
            raise RuntimeError("can't start new thread")
        real_start(self_t)

    threading.Thread.start = boom_start  # type: ignore[method-assign]
    try:
        t2 = threading.Thread(target=lambda: _capture(lambda: proc2(StubJob("j1")), err2), daemon=True)
        t2.start()
        t2.join(1.0)
        assert not t2.is_alive(), "BatchAccumulator hung when thread.start() failed"
        assert len(err2) == 1 and "can't start" in str(err2[0])
    finally:
        threading.Thread.start = real_start  # type: ignore[method-assign]


def test_circuit_breaker_callback_isolation_validation_and_pause_resume_race() -> None:
    for bad_cb in (
        {"on_open": "not-callable"},
        {"on_half_open": 123},
        {"on_close": True},
    ):
        _raises(TypeError, lambda b=bad_cb: validate_bunqueue_options({"circuit_breaker": b}))

    class StubWorker:
        def __init__(self) -> None:
            self.paused = False

        def pause(self) -> None:
            self.paused = True

        def resume(self) -> None:
            self.paused = False

        def is_paused(self) -> bool:
            return self.paused

    w = StubWorker()
    cb = WorkerCircuitBreaker(
        {
            "threshold": 1,
            "reset_timeout": 30,
            "on_open": lambda _n: (_ for _ in ()).throw(RuntimeError("on_open boom")),
            "on_half_open": lambda: (_ for _ in ()).throw(RuntimeError("on_half_open boom")),
            "on_close": lambda: (_ for _ in ()).throw(RuntimeError("on_close boom")),
        },
        w,  # type: ignore[arg-type]
    )
    try:
        cb.on_failure()  # must not propagate on_open error and MUST arm reset timer
        assert cb.current_state == "open" and w.paused and cb._timer is not None
        assert wait_until(lambda: cb.current_state == "half-open", 2)
        assert not w.paused, "on_half_open error prevented worker.resume()"
        cb.on_success()  # must not propagate on_close error
        assert cb.current_state == "closed" and not w.paused
    finally:
        cb.destroy()

    # Concurrent on_failure / reset must never leave invariant broken
    w2 = StubWorker()
    cb2 = WorkerCircuitBreaker({"threshold": 1, "reset_timeout": 5}, w2)  # type: ignore[arg-type]
    try:
        for _ in range(50):
            t1 = threading.Thread(target=cb2.on_failure, daemon=True)
            t2 = threading.Thread(target=cb2.reset, daemon=True)
            t1.start()
            t2.start()
            t1.join(1)
            t2.join(1)
            if cb2.current_state == "closed":
                assert not w2.paused
            elif cb2.current_state == "open":
                assert w2.paused
    finally:
        cb2.destroy()


def test_rate_gate_nan_and_cardinality_cancellation_redelivery_triggers_ager() -> None:
    # 1) RateGate NaN duration leaks nothing & cardinality is capped
    g_nan = RateGate({"max": 1, "duration": float("nan"), "group_key": "k"})
    for i in range(50):
        g_nan.acquire(f"g{i}")
    assert len(g_nan._windows) == 0, f"NaN duration leaked _windows: {len(g_nan._windows)}"

    g_cap = RateGate({"max": 100, "duration": 60_000, "group_key": "k"})
    for i in range(10_500):
        g_cap.acquire(f"u{i}")
    assert len(g_cap._windows) <= 10_000

    # 2) CancellationManager redelivery does not clobber newer signal
    cm = CancellationManager()
    sig1 = cm.register("dup-job")
    sig2 = cm.register("dup-job")
    cm.unregister("dup-job", sig1)
    assert cm.get_signal("dup-job") is sig2
    cm.cancel("dup-job")
    assert sig2.aborted is True and cm.is_cancelled("dup-job") is True
    cm.unregister("dup-job", sig2)
    assert cm.get_signal("dup-job") is None

    # 3) TriggerManager isolates condition() and data() exceptions
    added: List[str] = []

    class RecQ:
        def add(self, name: str, data: Any = None, **_kw: Any) -> None:
            added.append(name)

    w = EventEmitter()
    errs: List[BaseException] = []
    w.on("error", errs.append)
    mgr = TriggerManager(RecQ(), w)  # type: ignore[arg-type]
    mgr.add({"on": "a", "create": "bad1", "condition": lambda r, j: 1 / 0, "data": lambda r, j: {}})
    mgr.add({"on": "a", "create": "bad2", "data": lambda r, j: 1 / 0})
    mgr.add({"on": "a", "create": "good", "data": lambda r, j: {"ok": True}})

    class J:
        name = "a"

    w.emit("completed", J(), {})
    assert added == ["good"] and len(errs) == 2

    # 4) PriorityAger stops mid-tick on destroy() and waits for active tick
    in_tick = threading.Event()
    release_tick = threading.Event()
    changed: List[str] = []

    class SlowQ:
        def get_waiting(self, *_a: Any) -> List[Any]:
            return [type("J", (), {"id": f"j{i}", "priority": 1, "created_at": 1})() for i in range(5)]

        def get_jobs(self, *_a: Any) -> List[Any]:
            return []

        def change_job_priority(self, jid: str, _p: int) -> None:
            changed.append(jid)
            if jid == "j0":
                in_tick.set()
                release_tick.wait(3)

    ager = PriorityAger({"interval": 60_000, "min_age": 1}, SlowQ())  # type: ignore[arg-type]
    t_tick = threading.Thread(target=ager._tick, daemon=True)
    t_tick.start()
    assert in_tick.wait(2)
    destroyer = threading.Thread(target=ager.destroy, daemon=True)
    destroyer.start()
    time.sleep(0.05)
    assert destroyer.is_alive(), "destroy() did not wait for active tick"
    release_tick.set()
    destroyer.join(2)
    t_tick.join(2)
    assert changed == ["j0"], f"ager kept boosting after destroy: {changed}"


def _capture(fn: Any, out: List[BaseException]) -> None:
    try:
        fn()
    except BaseException as exc:  # noqa: BLE001
        out.append(exc)
