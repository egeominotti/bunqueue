"""Real-broker RED->GREEN regressions for Skeptic R1 shutdown findings (#10 force escalation, #14 batch)."""

from __future__ import annotations

import os
import sys
import threading
import time
from typing import Any, Callable, List

_SDK_ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), ".."))
if _SDK_ROOT not in sys.path:
    sys.path.insert(0, _SDK_ROOT)

from tests.real_tcp_proxy import RealTcpProxy, shared_server, unique_queue

from bunqueue import Bunqueue, Queue, Worker


def _wait_until(predicate: Callable[[], bool], timeout: float = 10.0) -> bool:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if predicate():
            return True
        time.sleep(0.01)
    return predicate()


def test_mid_shutdown_escalation_to_force_close() -> None:
    """Finding #10: escalating to close(force=True) during graceful _shutdown takes effect immediately."""
    srv = shared_server()
    qname = unique_queue("skeptic-escalate")
    started, release = threading.Event(), threading.Event()

    def stuck_proc(_j: Any) -> str:
        started.set()
        release.wait(10.0)
        return "late"

    with RealTcpProxy(srv.port) as proxy:
        with Queue(qname, host="127.0.0.1", port=srv.port) as queue:
            queue.add("t", {})
            w = Worker(
                qname,
                stuck_proc,
                host="127.0.0.1",
                port=proxy.port,
                concurrency=1,
                poll_timeout_ms=100,
                heartbeat_interval_s=0,
                autorun=False,
            )
            w.start()
            try:
                assert started.wait(5.0)
                # Enter graceful _shutdown() (force=False), time out while executor waits
                assert w.close(timeout=0.05, force=False) is False
                # Escalate mid-shutdown: must return quickly and skip UnregisterWorker
                t0 = time.monotonic()
                assert w.close(timeout=2.0, force=True) is True
                elapsed = time.monotonic() - t0
                assert elapsed < 0.8, f"mid-shutdown force escalation blocked for {elapsed:.2f}s"
                assert w.is_closed()
                unregs = [c for c in proxy.commands if c.get("cmd") == "UnregisterWorker"]
                assert unregs == [], f"UnregisterWorker sent after force escalation: {unregs}"
            finally:
                release.set()
                w.close(timeout=2.0, force=True)
                queue.obliterate()


def test_bunqueue_force_close_rejects_buffered_batch_without_flush_thread() -> None:
    """Finding #14: Bunqueue.close(force=True) rejects buffered BatchAccumulator items without flush."""
    srv = shared_server()
    q1 = unique_queue("batch-force")
    batch_calls: List[List[str]] = []

    app = Bunqueue(
        q1,
        host="127.0.0.1",
        port=srv.port,
        batch={
            "size": 5,
            "timeout": 60_000,
            "processor": lambda js: (batch_calls.append([j.id for j in js]), ["ok"] * len(js))[1],
        },
        concurrency=5,
        poll_timeout_ms=100,
        heartbeat_interval_s=0,
        autorun=False,
    )
    try:
        app.add("t", {"n": 1})
        app.worker.start()
        assert app._batch_acc is not None
        assert _wait_until(lambda: len(app._batch_acc._buffer) == 1, 5.0)

        t0 = time.monotonic()
        app.close(force=True)
        assert time.monotonic() - t0 < 1.0
        time.sleep(0.05)
        assert app.is_closed()
        assert app.queue.connection._closed
        assert app._batch_acc._buffer == []
        assert batch_calls == [], f"flush spawned on force close: {batch_calls}"
    finally:
        app.close(force=True)
        with Queue(q1, host="127.0.0.1", port=srv.port) as cleanup_q:
            cleanup_q.obliterate()

    # Verify graceful close(force=False) still flushes buffered jobs and completes on broker
    q2 = unique_queue("batch-graceful")
    graceful_calls: List[List[str]] = []
    completed: List[tuple] = []
    app2 = Bunqueue(
        q2,
        host="127.0.0.1",
        port=srv.port,
        batch={
            "size": 5,
            "timeout": 60_000,
            "processor": lambda js: (graceful_calls.append([j.id for j in js]), ["done"] * len(js))[1],
        },
        concurrency=5,
        poll_timeout_ms=100,
        heartbeat_interval_s=0,
        autorun=False,
    )
    app2.on("completed", lambda j, r: completed.append((j.id, r)))
    try:
        g1 = app2.add("t", {"n": 1})
        app2.worker.start()
        assert app2._batch_acc is not None
        assert _wait_until(lambda: len(app2._batch_acc._buffer) == 1, 5.0)
        app2.close(force=False)
        assert graceful_calls == [[g1.id]], graceful_calls
        assert completed == [(g1.id, "done")], completed
    finally:
        app2.close(force=True)
        with Queue(q2, host="127.0.0.1", port=srv.port) as cleanup_q:
            assert _wait_until(lambda: cleanup_q.get_state(g1.id) == "completed", 5.0)
            cleanup_q.obliterate()
