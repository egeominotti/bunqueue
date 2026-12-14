"""Real-broker RED->GREEN regressions for Simple Mode options, force close, and re-entrant close."""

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

from bunqueue import Bunqueue, Queue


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


def test_bunqueue_options_forwarding_unknown_kwargs_and_force_close() -> None:
    srv = shared_server()
    _raises(
        TypeError,
        lambda: Bunqueue("q", port=srv.port, processor=lambda j: 1, autorun=False, unknown_option_xyz=True),
        "unexpected",
    )

    events: List[Dict[str, Any]] = []
    app = Bunqueue(
        "jobs",
        host="127.0.0.1",
        port=srv.port,
        processor=lambda j: "ok",
        autorun=False,
        prefix_key="ns:",
        lock_ttl_ms=45_000,
        ack_batch={"max_size": 25, "max_delay_ms": 10},
        on_telemetry=events.append,
        command_timeout=7.5,
        connect_timeout=3.5,
    )
    try:
        assert app.queue.name == "ns:jobs" and app.worker.queue == "ns:jobs"
        assert app.worker.lock_ttl_ms == 45_000
        assert app.worker._ack_batcher is not None and app.worker._ack_batcher._max_size == 25
        assert app.queue.connection.command_timeout == 7.5
        assert app.worker.connection.command_timeout == 7.5
        assert app.queue.connection.connect_timeout == 3.5
        assert app.worker.connection.connect_timeout == 3.5
    finally:
        app.close()

    # Bunqueue.close(force=True) against a blackholed TCP link closes promptly and sets is_closed()
    accepted = threading.Event()

    def hold_all(_cmd: str, _payload: Dict[str, Any]) -> str:
        accepted.set()
        return "hold"

    with RealTcpProxy(srv.port, on_request=hold_all) as proxy:
        app2 = Bunqueue(
            unique_queue("blackhole"),
            host="127.0.0.1",
            port=proxy.port,
            poll_timeout_ms=30_000,
            processor=lambda j: "ok",
        )
        try:
            assert accepted.wait(5.0)
            time.sleep(0.05)
            t0 = time.monotonic()
            app2.close(force=True)
            assert time.monotonic() - t0 < 1.0
            assert app2.is_closed() is True
            assert not app2.worker.connection.connected
        finally:
            app2.close(force=True)


def test_bunqueue_reentrant_close_from_processor_and_batch_does_not_deadlock() -> None:
    srv = shared_server()

    # 1) Re-entrant app.close() from normal processor
    q1 = unique_queue("reent-proc")
    with RealTcpProxy(srv.port) as proxy1:
        app = Bunqueue(
            q1,
            host="127.0.0.1",
            port=proxy1.port,
            processor=lambda _j: (app.close(), "ok")[1],
            concurrency=1,
            poll_timeout_ms=100,
            heartbeat_interval_s=0,
            autorun=False,
        )
        try:
            j1 = app.add("t", {})
            app.worker.start()
            assert _wait_until(lambda: app.is_closed(), 5.0), "re-entrant Bunqueue.close() deadlocked"
            assert _wait_until(lambda: app.queue.connection._closed, 5.0), "deferred queue.close() did not run"
            acks = [c for c in proxy1.commands if c.get("cmd") == "ACK" and str(c.get("id")) == j1.id]
            assert len(acks) == 1, acks
        finally:
            app.close(force=True)
            with Queue(q1, host="127.0.0.1", port=srv.port) as cleanup_q:
                assert _wait_until(lambda: cleanup_q.get_state(j1.id) == "completed", 5.0)
                cleanup_q.obliterate()

    # 2) Re-entrant app.close() from BatchAccumulator._run_batch thread
    q2 = unique_queue("reent-batch")
    with RealTcpProxy(srv.port) as proxy2:
        app2 = Bunqueue(
            q2,
            host="127.0.0.1",
            port=proxy2.port,
            batch={"size": 1, "timeout": 5000, "processor": lambda js: (app2.close(), ["done"])[1]},
            concurrency=1,
            poll_timeout_ms=100,
            heartbeat_interval_s=0,
            autorun=False,
        )
        try:
            b1 = app2.add("t", {})
            app2.worker.start()
            assert _wait_until(lambda: app2.is_closed(), 5.0), "re-entrant batch Bunqueue.close() deadlocked"
            assert _wait_until(lambda: app2.queue.connection._closed, 5.0)
            acks2 = [c for c in proxy2.commands if c.get("cmd") == "ACK" and str(c.get("id")) == b1.id]
            assert len(acks2) == 1, acks2
        finally:
            app2.close(force=True)
            with Queue(q2, host="127.0.0.1", port=srv.port) as cleanup_q:
                assert _wait_until(lambda: cleanup_q.get_state(b1.id) == "completed", 5.0)
                cleanup_q.obliterate()
