"""Real-broker RED->GREEN regressions for Simple Mode: Batch, CircuitBreaker, RateGate, Cancellation, Triggers, Ager."""

from __future__ import annotations

import os
import sys
import threading
import time
from typing import Any, Callable, Dict, List

_SDK_ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), ".."))
if _SDK_ROOT not in sys.path:
    sys.path.insert(0, _SDK_ROOT)

from tests.real_tcp_proxy import RealTcpProxy, shared_server, unique_queue

from bunqueue import Bunqueue, CancellationManager, Queue, Worker
from bunqueue.simple.aging import PriorityAger
from bunqueue.simple.batch import BatchAccumulator
from bunqueue.simple.circuit_breaker import WorkerCircuitBreaker
from bunqueue.simple.rate_gate import RateGate
from bunqueue.simple.validation import validate_bunqueue_options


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


def test_batch_non_sequence_return_and_thread_start_failure_do_not_hang() -> None:
    srv = shared_server()
    qname = unique_queue("batch-nonseq")
    with Queue(qname, host="127.0.0.1", port=srv.port) as queue:
        try:
            j1 = queue.add("t", {"n": 1})
            for bad_ret in (123, {"a": 1}, (x for x in range(1))):
                acc = BatchAccumulator({"size": 1, "timeout": 5000, "processor": lambda _js, r=bad_ret: r})
                proc = acc.build_processor()
                out: List[BaseException] = []
                t = threading.Thread(
                    target=lambda: _capture(lambda: proc(j1), out), daemon=True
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
                t2 = threading.Thread(target=lambda: _capture(lambda: proc2(j1), err2), daemon=True)
                t2.start()
                t2.join(1.0)
                assert not t2.is_alive(), "BatchAccumulator hung when thread.start() failed"
                assert len(err2) == 1 and "can't start" in str(err2[0])
            finally:
                threading.Thread.start = real_start  # type: ignore[method-assign]
        finally:
            queue.obliterate()


def test_circuit_breaker_callback_isolation_validation_and_pause_resume_race() -> None:
    srv = shared_server()
    for bad_cb in (
        {"on_open": "not-callable"},
        {"on_half_open": 123},
        {"on_close": True},
    ):
        _raises(TypeError, lambda b=bad_cb: validate_bunqueue_options({"circuit_breaker": b}))

    w = Worker(unique_queue("cb-iso-1"), lambda _j: None, port=srv.port, autorun=False)
    cb = WorkerCircuitBreaker(
        {
            "threshold": 1,
            "reset_timeout": 30,
            "on_open": lambda _n: (_ for _ in ()).throw(RuntimeError("on_open boom")),
            "on_half_open": lambda: (_ for _ in ()).throw(RuntimeError("on_half_open boom")),
            "on_close": lambda: (_ for _ in ()).throw(RuntimeError("on_close boom")),
        },
        w,
    )
    try:
        cb.on_failure()  # must not propagate on_open error and MUST arm reset timer
        assert cb.current_state == "open" and w.is_paused() and cb._timer is not None
        assert _wait_until(lambda: cb.current_state == "half-open", 2)
        assert not w.is_paused(), "on_half_open error prevented worker.resume()"
        cb.on_success()  # must not propagate on_close error
        assert cb.current_state == "closed" and not w.is_paused()
    finally:
        cb.destroy()
        w.close()

    # Concurrent on_failure / reset must never leave invariant broken
    w2 = Worker(unique_queue("cb-iso-2"), lambda _j: None, port=srv.port, autorun=False)
    cb2 = WorkerCircuitBreaker({"threshold": 1, "reset_timeout": 5}, w2)
    try:
        for _ in range(50):
            t1 = threading.Thread(target=cb2.on_failure, daemon=True)
            t2 = threading.Thread(target=cb2.reset, daemon=True)
            t1.start()
            t2.start()
            t1.join(1)
            t2.join(1)
            if cb2.current_state == "closed":
                assert not w2.is_paused()
            elif cb2.current_state == "open":
                assert w2.is_paused()
    finally:
        cb2.destroy()
        w2.close()


def test_rate_gate_nan_and_cardinality_cancellation_redelivery_triggers_ager() -> None:
    srv = shared_server()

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

    # 3) TriggerManager isolates condition() and data() exceptions on real broker
    q_trig = unique_queue("trig-iso")
    good_done = threading.Event()
    errs: List[BaseException] = []
    app = Bunqueue(
        q_trig,
        host="127.0.0.1",
        port=srv.port,
        routes={
            "a": lambda _j: "ok-a",
            "good": lambda _j: (good_done.set(), "ok-good")[1],
        },
        poll_timeout_ms=100,
        heartbeat_interval_s=0,
    )
    app.on("error", errs.append)
    app.trigger({"on": "a", "create": "bad1", "condition": lambda r, j: 1 / 0, "data": lambda r, j: {}})
    app.trigger({"on": "a", "create": "bad2", "data": lambda r, j: 1 / 0})
    app.trigger({"on": "a", "create": "good", "data": lambda r, j: {"ok": True}})
    try:
        app.add("a", {})
        assert good_done.wait(5.0), "good trigger did not fire"
        assert _wait_until(lambda: len(errs) == 2, 5.0), errs
    finally:
        app.close(timeout=5.0)
        with Queue(q_trig, host="127.0.0.1", port=srv.port) as cleanup_q:
            cleanup_q.obliterate()

    # 4) PriorityAger stops mid-tick on destroy() and waits for active tick
    q_age = unique_queue("age-midtick")
    in_tick = threading.Event()
    release_tick = threading.Event()
    changed: List[str] = []

    def on_request(cmd: str, payload: Dict[str, Any]) -> Any:
        if cmd == "ChangePriority":
            changed.append(str(payload["id"]))
            if len(changed) == 1:
                in_tick.set()
                release_tick.wait(3.0)
        return "forward"

    with RealTcpProxy(srv.port, on_request=on_request) as proxy:
        with Queue(q_age, host="127.0.0.1", port=proxy.port) as q:
            ager = PriorityAger({"interval": 60_000, "min_age": -1}, q)
            try:
                for i in range(5):
                    q.add(f"j{i}", {}, priority=1)
                t_tick = threading.Thread(target=ager._tick, daemon=True)
                t_tick.start()
                assert in_tick.wait(5.0)
                destroyer = threading.Thread(target=ager.destroy, daemon=True)
                destroyer.start()
                time.sleep(0.05)
                assert destroyer.is_alive(), "destroy() did not wait for active tick"
                release_tick.set()
                destroyer.join(3.0)
                t_tick.join(3.0)
                assert len(changed) == 1, f"ager kept boosting after destroy: {changed}"
            finally:
                release_tick.set()
                ager.destroy()
                q.obliterate()


def _capture(fn: Any, out: List[BaseException]) -> None:
    try:
        fn()
    except BaseException as exc:  # noqa: BLE001
        out.append(exc)
