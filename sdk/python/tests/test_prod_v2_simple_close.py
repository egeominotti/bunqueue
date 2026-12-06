"""RED->GREEN regressions for Simple Mode options, force close, and re-entrant close."""

from __future__ import annotations

import socket
import threading
import time
from typing import Any, Dict, List

from worker_fakes import ScriptedConnection, job, make_worker, wait_until

from bunqueue import Bunqueue, CancellationManager
from bunqueue.simple.batch import BatchAccumulator


def _raises(exc_type: Any, fn: Any, match: str = "") -> None:
    try:
        fn()
    except exc_type as exc:
        if match and match not in str(exc):
            raise AssertionError(f"{match!r} not in {str(exc)!r}") from exc
        return
    raise AssertionError(f"expected {exc_type}")


def test_bunqueue_options_forwarding_unknown_kwargs_and_force_close() -> None:
    _raises(
        TypeError,
        lambda: Bunqueue("q", processor=lambda j: 1, autorun=False, unknown_option_xyz=True),
        "unexpected",
    )

    events: List[Dict[str, Any]] = []
    app = Bunqueue(
        "jobs",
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

    # Bunqueue.close(force=True) against blackholed server closes promptly and sets is_closed()
    srv = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    srv.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    srv.bind(("127.0.0.1", 0))
    srv.listen(4)
    port = srv.getsockname()[1]
    peers: List[socket.socket] = []
    accepted = threading.Event()
    threading.Thread(
        target=lambda: (peers.append(srv.accept()[0]), accepted.set()), daemon=True
    ).start()
    app2 = Bunqueue(
        "blackhole", host="127.0.0.1", port=port, poll_timeout_ms=30_000, processor=lambda j: "ok"
    )
    try:
        assert accepted.wait(3)
        time.sleep(0.05)
        t0 = time.monotonic()
        app2.close(force=True)
        assert time.monotonic() - t0 < 1.0
        assert app2.is_closed() is True
        assert not app2.worker.connection.connected
    finally:
        for p in peers:
            p.close()
        srv.close()


def test_bunqueue_reentrant_close_from_processor_and_batch_does_not_deadlock() -> None:
    q_closed: List[bool] = []

    class FakeQ:
        def close(self) -> None:
            q_closed.append(True)

    # 1) Re-entrant app.close() from normal processor
    app = Bunqueue.__new__(Bunqueue)
    app.name = "reent"
    app._middlewares = []
    app._retry_config = None
    app._ttl_checker = None
    app._cancellation = CancellationManager()
    app._rate_gate = None
    app._cb = None
    app._ager = None
    app._batch_acc = None
    app._base_processor = lambda _j: (app.close(), "ok")[1]
    app.queue = FakeQ()  # type: ignore[assignment]
    conn = ScriptedConnection([job("j1")])
    app.worker = make_worker(conn, app._process_job)
    app.worker.start()
    try:
        assert wait_until(lambda: app.is_closed(), 3), "re-entrant Bunqueue.close() deadlocked"
        assert wait_until(lambda: bool(q_closed), 2), "deferred queue.close() did not run"
        assert len(conn.sent("ACK")) == 1
    finally:
        app.worker.close(timeout=2)

    # 2) Re-entrant app.close() from BatchAccumulator._run_batch thread
    q_closed2: List[bool] = []

    class FakeQ2:
        def close(self) -> None:
            q_closed2.append(True)

    app2 = Bunqueue.__new__(Bunqueue)
    app2.name = "reent-batch"
    app2._middlewares = []
    app2._retry_config = None
    app2._ttl_checker = None
    app2._cancellation = CancellationManager()
    app2._rate_gate = None
    app2._cb = None
    app2._ager = None
    app2._batch_acc = BatchAccumulator(
        {"size": 1, "timeout": 5000, "processor": lambda js: (app2.close(), ["done"])[1]}
    )
    app2._base_processor = app2._batch_acc.build_processor()
    app2.queue = FakeQ2()  # type: ignore[assignment]
    conn2 = ScriptedConnection([job("b1")])
    app2.worker = make_worker(conn2, app2._process_job)
    app2.worker.start()
    try:
        assert wait_until(lambda: app2.is_closed(), 3), "re-entrant batch Bunqueue.close() deadlocked"
        assert wait_until(lambda: bool(q_closed2), 2)
        assert len(conn2.sent("ACK")) == 1
    finally:
        app2.worker.close(timeout=2)
