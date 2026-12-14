"""Real-broker RED->GREEN regressions for Simple Mode subsystems."""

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

from bunqueue import Bunqueue, CancellationManager, DelayedError, Queue, UnrecoverableError, Worker
from bunqueue.simple.aging import PriorityAger
from bunqueue.simple.batch import BatchAccumulator
from bunqueue.simple.cancellation import CancelSignal
from bunqueue.simple.circuit_breaker import WorkerCircuitBreaker
from bunqueue.simple.retry import execute_with_retry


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


def test_simple_init_configures_subsystems_before_starting_worker() -> None:
    srv = shared_server()
    qname = unique_queue("simple-init-order")
    with RealTcpProxy(srv.port) as proxy:
        app = Bunqueue(
            qname,
            host="127.0.0.1",
            port=proxy.port,
            processor=lambda j: "ok",
            dlq={"maxAge": 1000},
            rate_limit={"max": 5, "duration": 1000},
            circuit_breaker={"threshold": 2},
            poll_timeout_ms=100,
            heartbeat_interval_s=0,
        )
        try:
            app.worker.wait_until_ready(timeout=5.0)
            assert _wait_until(
                lambda: any(c.get("cmd") == "RegisterWorker" for c in proxy.commands), 5.0
            )
            cmds = [c.get("cmd") for c in proxy.commands]
            assert "SetDlqConfig" in cmds and "RegisterWorker" in cmds, cmds
            assert cmds.index("SetDlqConfig") < cmds.index("RegisterWorker"), cmds
            assert app._rate_gate is not None
            assert app._cb is not None
        finally:
            app.close(timeout=5.0)
            with Queue(qname, host="127.0.0.1", port=srv.port) as cleanup_q:
                cleanup_q.obliterate()


def test_batch_accumulator_closed_prevents_late_timer_and_unblocks_waiters() -> None:
    srv = shared_server()
    qname = unique_queue("batch-acc-close")
    seen: List[List[str]] = []
    acc = BatchAccumulator(
        {
            "size": 10,
            "timeout": 60_000,
            "processor": lambda jobs: seen.append([j.id for j in jobs]) or ["ok"] * len(jobs),
        }
    )
    proc = acc.build_processor()
    with Queue(qname, host="127.0.0.1", port=srv.port) as queue:
        try:
            j1 = queue.add("t", {"n": 1})
            j2 = queue.add("t", {"n": 2})
            out: List[Any] = []
            t1 = threading.Thread(target=lambda: out.append(proc(j1)), daemon=True)
            t1.start()
            assert _wait_until(lambda: len(acc._buffer) == 1, 2.0)
            started = time.monotonic()
            acc.destroy()
            t1.join(3)
            assert not t1.is_alive() and out == ["ok"]
            assert proc(j2) == "ok"
            assert acc._timer is None and time.monotonic() - started < 2.0
            assert seen == [[j1.id], [j2.id]]
        finally:
            acc.destroy(force=True)
            queue.obliterate()


def test_simple_retry_skips_unrecoverable_delayed_base_and_honors_cancel() -> None:
    for exc_type in (UnrecoverableError, DelayedError, KeyboardInterrupt, SystemExit):
        calls = {"n": 0}

        def fail(et: type = exc_type) -> None:
            calls["n"] += 1
            raise et("stop")

        _raises(exc_type, lambda: execute_with_retry(fail, {"max_attempts": 5, "delay": 10}))
        assert calls["n"] == 1

    sig = CancelSignal()
    timer = threading.Timer(0.05, sig.abort)
    timer.daemon = True
    timer.start()
    started = time.monotonic()
    try:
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
    finally:
        timer.cancel()


def test_circuit_breaker_pause_before_timer_destroyed_and_no_reentry() -> None:
    srv = shared_server()
    ops: List[str] = []
    w = Worker(unique_queue("cb-trace-1"), lambda _j: None, port=srv.port, autorun=False)
    w.on("paused", lambda: ops.append("pause"))
    w.on("resumed", lambda: ops.append("resume"))
    cb = WorkerCircuitBreaker({"threshold": 1, "reset_timeout": -1}, w)
    try:
        cb.on_failure()
        assert _wait_until(lambda: ops == ["pause", "resume"] and not w.is_paused(), 2.0), ops
    finally:
        cb.destroy()
        w.close()

    w2 = Worker(unique_queue("cb-trace-2"), lambda _j: None, port=srv.port, autorun=False)
    opened2: List[int] = []
    cb2 = WorkerCircuitBreaker(
        {"threshold": 1, "reset_timeout": 60_000, "on_open": opened2.append}, w2
    )
    try:
        cb2.on_failure()
        cb2.on_failure()
        assert len(opened2) == 1
        cb2.destroy()
        cb2._half_open()
        assert cb2.current_state == "open" and w2.is_paused()
    finally:
        cb2.destroy()
        w2.close()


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
    srv = shared_server()
    with Queue(unique_queue("age-empty"), host="127.0.0.1", port=srv.port) as queue:
        ager = PriorityAger({"interval": 60_000}, queue)
        ager._schedule()
        first = ager._timer
        assert first is not None
        ager._schedule()
        assert first.finished.is_set()
        ager.destroy()
        assert ager._timer is None
        for _ in range(20):
            ag = PriorityAger({"interval": 50}, queue)
            barrier = threading.Barrier(2)
            t1 = threading.Thread(target=lambda a=ag, b=barrier: (b.wait(), a._schedule()), daemon=True)
            t2 = threading.Thread(target=lambda a=ag, b=barrier: (b.wait(), a.destroy()), daemon=True)
            t1.start()
            t2.start()
            t1.join(2)
            t2.join(2)
            assert ag._timer is None


def test_simple_cron_forwards_all_repeat_kwargs() -> None:
    srv = shared_server()
    qname = unique_queue("cron-fwd")
    s1 = f"s1-{qname}"
    s2 = f"s2-{qname}"
    kw = dict(
        limit=5,
        immediately=True,
        skip_if_no_worker=True,
        skip_missed_on_restart=True,
        prevent_overlap=True,
    )
    with RealTcpProxy(srv.port) as proxy:
        app = Bunqueue(
            qname,
            host="127.0.0.1",
            port=proxy.port,
            processor=lambda _j: "ok",
            autorun=False,
        )
        try:
            app.cron(s1, "0 * * * *", {"a": 1}, tz="UTC", **kw)
            app.every(s2, 1000, {"b": 2}, timezone="Europe/Rome", **kw)
            cron_cmds = [c for c in proxy.commands if c.get("cmd") == "Cron"]
            assert len(cron_cmds) == 2, cron_cmds
            assert cron_cmds[0]["name"] == s1
            assert cron_cmds[0]["schedule"] == "0 * * * *"
            assert cron_cmds[0]["timezone"] == "UTC"
            assert cron_cmds[0]["maxLimit"] == 5
            assert cron_cmds[0]["immediately"] is True
            assert cron_cmds[0]["skipIfNoWorker"] is True
            assert cron_cmds[0]["skipMissedOnRestart"] is True
            assert cron_cmds[0]["preventOverlap"] is True

            assert cron_cmds[1]["name"] == s2
            assert cron_cmds[1]["repeatEvery"] == 1000
            assert cron_cmds[1]["timezone"] == "Europe/Rome"
            assert cron_cmds[1]["maxLimit"] == 5
            assert cron_cmds[1]["immediately"] is True
            assert cron_cmds[1]["skipIfNoWorker"] is True
            assert cron_cmds[1]["skipMissedOnRestart"] is True
            assert cron_cmds[1]["preventOverlap"] is True
        finally:
            try:
                app.remove_cron(s1)
            except Exception:  # noqa: BLE001
                pass
            try:
                app.remove_cron(s2)
            except Exception:  # noqa: BLE001
                pass
            app.queue.obliterate()
            app.close(timeout=2.0)


def test_trigger_manager_emits_error_on_add_failure() -> None:
    srv = shared_server()
    qname = unique_queue("trig-err")

    def on_request(cmd: str, payload: Dict[str, Any]) -> Any:
        if cmd == "PUSH":
            data = payload.get("data")
            job_name = payload.get("name") or (data.get("name") if isinstance(data, dict) else None)
            if job_name == "b":
                return ("reply", {"ok": False, "error": "trigger add failed"})
        return "forward"

    with RealTcpProxy(srv.port, on_request=on_request) as proxy:
        app = Bunqueue(
            qname,
            host="127.0.0.1",
            port=proxy.port,
            processor=lambda _j: "ok",
            poll_timeout_ms=100,
            heartbeat_interval_s=0,
        )
        errors: List[BaseException] = []
        app.on("error", errors.append)
        app.trigger({"on": "a", "create": "b", "data": lambda r, j: {}})
        try:
            app.add("a", {"v": 1})
            assert _wait_until(lambda: len(errors) >= 1, 5.0), errors
            assert "trigger add failed" in str(errors[0])
        finally:
            app.close(timeout=5.0)
            with Queue(qname, host="127.0.0.1", port=srv.port) as cleanup_q:
                cleanup_q.obliterate()
