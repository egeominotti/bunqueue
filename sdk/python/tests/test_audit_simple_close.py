"""Real-broker RED->GREEN regressions for Simple Mode graceful close, DelayedError CB, and init."""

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

from bunqueue import Bunqueue, CommandError, DelayedError, Queue
from bunqueue.simple.aging import PriorityAger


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


def test_graceful_close_lets_retrying_job_drain_and_force_aborts() -> None:
    """Bunqueue.close(force=False) must NOT abort active CancelSignal before worker
    drains; force=True must abort immediately; queue.close() runs even if worker.close raises."""
    srv = shared_server()

    # 1) Graceful close lets retrying job finish its retry and complete on broker.
    q1 = unique_queue("graceful-retry")
    first_attempt = threading.Event()
    calls = {"n": 0}

    def retry_proc(_j: Any) -> str:
        calls["n"] += 1
        if calls["n"] == 1:
            first_attempt.set()
            raise RuntimeError("transient-retry")
        return "recovered"

    app = Bunqueue(
        q1,
        host="127.0.0.1",
        port=srv.port,
        processor=retry_proc,
        retry={"max_attempts": 3, "delay": 80, "strategy": "fixed"},
        concurrency=1,
        poll_timeout_ms=100,
        heartbeat_interval_s=0,
        autorun=False,
    )
    completed: List[Any] = []
    failed: List[Any] = []
    app.worker.on("completed", lambda j, r: completed.append((j.id, r)))
    app.worker.on("failed", lambda j, e: failed.append((j.id, str(e))))
    try:
        j1 = app.add("t", {})
        app.worker.start()
        assert first_attempt.wait(5.0)
        time.sleep(0.01)  # now sleeping inside execute_with_retry backoff
        app.close(force=False)
        assert completed == [(j1.id, "recovered")], f"completed={completed}, failed={failed}"
        assert failed == []
        assert app.queue.connection._closed
    finally:
        app.close(force=True)
        with Queue(q1, host="127.0.0.1", port=srv.port) as cleanup_q:
            cleanup_q.obliterate()

    # 2) force=True aborts active CancelSignal immediately before worker.close
    q2 = unique_queue("force-retry")
    started2 = threading.Event()
    attempts2 = {"n": 0}

    def failing_retry_proc(_j: Any) -> str:
        attempts2["n"] += 1
        started2.set()
        raise RuntimeError("boom")

    app2 = Bunqueue(
        q2,
        host="127.0.0.1",
        port=srv.port,
        processor=failing_retry_proc,
        retry={"max_attempts": 5, "delay": 30_000, "strategy": "fixed"},
        concurrency=1,
        poll_timeout_ms=100,
        heartbeat_interval_s=0,
        autorun=False,
    )
    try:
        j2 = app2.add("t", {})
        app2.worker.start()
        assert started2.wait(5.0)
        sig = app2.get_signal(j2.id)
        assert sig is not None
        time.sleep(0.02)
        t0 = time.monotonic()
        app2.close(force=True)
        assert time.monotonic() - t0 < 1.0
        assert sig.aborted is True
        assert app2.is_closed()
        assert app2.queue.connection._closed
        assert attempts2["n"] == 1
    finally:
        app2.close(force=True)
        with Queue(q2, host="127.0.0.1", port=srv.port) as cleanup_q:
            cleanup_q.obliterate()

    # 3) queue.close() still executes if worker.close() raises
    q3 = unique_queue("close-finally")
    app3 = Bunqueue(
        q3,
        host="127.0.0.1",
        port=srv.port,
        processor=lambda _j: "ok",
        poll_timeout_ms=100,
        heartbeat_interval_s=0,
    )
    try:
        app3.worker.wait_until_ready(timeout=5.0)
        _raises(TypeError, lambda: app3.close(timeout="not-a-number"))  # type: ignore[arg-type]
        assert app3.queue.connection._closed, "queue.close() skipped when worker.close() raised"
    finally:
        app3.worker.close(timeout=5.0, force=True)
        with Queue(q3, host="127.0.0.1", port=srv.port) as cleanup_q:
            cleanup_q.obliterate()


def test_simple_delayed_error_does_not_trip_circuit_breaker() -> None:
    srv = shared_server()
    qname = unique_queue("cb-delay")
    delayed_hit = threading.Event()
    ok_done = threading.Event()

    def proc(j: Any) -> str:
        if j.data.get("delay"):
            delayed_hit.set()
            raise DelayedError("later", delay_ms=5000)
        ok_done.set()
        return "ok"

    app = Bunqueue(
        qname,
        host="127.0.0.1",
        port=srv.port,
        processor=proc,
        circuit_breaker={"threshold": 1, "reset_timeout": 60_000},
        poll_timeout_ms=100,
        heartbeat_interval_s=0,
    )
    try:
        j1 = app.add("t", {"delay": True})
        assert delayed_hit.wait(5.0)
        assert _wait_until(lambda: app.queue.get_state(j1.id) == "delayed", 5.0)
        assert app.get_circuit_state() == "closed" and not app.is_paused()

        j2 = app.add("t", {"delay": False})
        assert ok_done.wait(5.0)
        assert _wait_until(lambda: app.queue.get_state(j2.id) == "completed", 5.0)
        assert app.get_circuit_state() == "closed" and not app.is_paused()
    finally:
        app.close(timeout=5.0)
        with Queue(qname, host="127.0.0.1", port=srv.port) as cleanup_q:
            cleanup_q.obliterate()


def test_simple_init_failure_cleans_up_resources() -> None:
    srv = shared_server()
    qname = unique_queue("init-fail")

    def on_request(cmd: str, _payload: Dict[str, Any]) -> Any:
        if cmd == "SetDlqConfig":
            return ("reply", {"ok": False, "error": "dlq setup failed"})
        return "forward"

    threads_before = threading.active_count()
    with RealTcpProxy(srv.port, on_request=on_request) as proxy:
        _raises(
            CommandError,
            lambda: Bunqueue(
                qname,
                host="127.0.0.1",
                port=proxy.port,
                processor=lambda j: "ok",
                dlq={"maxAge": 1000},
            ),
            "dlq setup failed",
        )
        cmds = [c.get("cmd") for c in proxy.commands]
        assert "RegisterWorker" not in cmds and "PULLB" not in cmds, cmds
    assert _wait_until(lambda: threading.active_count() <= threads_before, 5.0)


def test_aging_concurrent_schedule_and_destroy_leaks_no_timer() -> None:
    srv = shared_server()
    with Queue(unique_queue("age-conc"), host="127.0.0.1", port=srv.port) as queue:
        ager = PriorityAger({"interval": 60_000}, queue)
        ager._schedule()
        first = ager._timer
        assert first is not None
        ager._schedule()
        assert first.finished.is_set(), "duplicate _schedule() leaked previous timer"
        ager.destroy()
        assert ager._timer is None

        for _ in range(30):
            ag = PriorityAger({"interval": 50}, queue)
            barrier = threading.Barrier(2)
            t1 = threading.Thread(target=lambda a=ag, b=barrier: (b.wait(), a._schedule()), daemon=True)
            t2 = threading.Thread(target=lambda a=ag, b=barrier: (b.wait(), a.destroy()), daemon=True)
            t1.start()
            t2.start()
            t1.join(2)
            t2.join(2)
            assert ag._timer is None, "timer survived concurrent destroy()"
