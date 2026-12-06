"""RED->GREEN regressions for re-entrant Worker.close(), force=True close, and lifecycle locks."""

from __future__ import annotations

import socket
import threading
import time
from typing import Any, Dict, List

from worker_fakes import ScriptedConnection, job, make_worker, wait_until

from bunqueue import Connection, Worker


def test_reentrant_close_from_processor_does_not_deadlock() -> None:
    conn = ScriptedConnection([job("j1")])
    closed_ret: List[bool] = []
    worker_ref: List[Worker] = []

    def proc(_j: Any) -> str:
        closed_ret.append(worker_ref[0].close(timeout=2.0))
        return "ok"

    worker = make_worker(conn, proc)
    worker_ref.append(worker)
    worker.start()
    try:
        assert wait_until(lambda: worker.is_closed(), 3), "re-entrant close from processor deadlocked"
        assert closed_ret == [True]
        assert len(conn.sent("ACK")) == 1
    finally:
        worker.close(timeout=2)


def test_reentrant_close_from_ack_batcher_timer_and_heartbeat_listener() -> None:
    # 1) AckBatcher timer thread calls worker.close() inside 'completed' listener
    conn = ScriptedConnection([job("j1")])
    worker = make_worker(
        conn,
        lambda _j: "ok",
        ack_batch={"max_size": 10, "max_delay_ms": 20},
    )
    worker._ack_batcher._connection = conn  # type: ignore[union-attr]
    ret: List[bool] = []
    worker.on("completed", lambda _j, _r: ret.append(worker.close(timeout=2.0)))
    worker.start()
    try:
        assert wait_until(lambda: worker.is_closed(), 3), "re-entrant close from AckBatcher deadlocked"
        assert ret == [True]
    finally:
        worker.close(timeout=2)

    # 2) Heartbeat thread calls worker.close() inside 'error' listener
    conn2 = ScriptedConnection(
        [],
        failures={"Heartbeat": [RuntimeError("hb boom")]},
    )
    worker2 = make_worker(conn2, lambda _j: "ok", heartbeat_interval_s=0.02)
    ret2: List[bool] = []
    worker2.on("error", lambda _e: ret2.append(worker2.close(timeout=2.0)))
    worker2.start()
    try:
        assert wait_until(lambda: worker2.is_closed(), 3), "re-entrant close from heartbeat deadlocked"
        assert ret2 == [True]
    finally:
        worker2.close(timeout=2)


def test_external_close_still_waits_for_full_drain() -> None:
    started, release = threading.Event(), threading.Event()
    conn = ScriptedConnection([job("j1")])
    completed: List[str] = []

    def proc(j: Any) -> str:
        started.set()
        release.wait(5)
        return j.id

    worker = make_worker(conn, proc)
    worker.on("completed", lambda j, _r: completed.append(j.id))
    worker.start()
    try:
        assert started.wait(3)
        closer = threading.Thread(target=worker.close, kwargs={"timeout": 5}, daemon=True)
        closer.start()
        time.sleep(0.05)
        assert closer.is_alive(), "external close returned before in-flight job drained"
        release.set()
        closer.join(3)
        assert not closer.is_alive() and completed == ["j1"] and worker.is_closed()
    finally:
        release.set()
        worker.close(timeout=2)


def test_force_close_interrupts_blackholed_pullb_and_stuck_processor() -> None:
    # Blackhole TCP server: accepts connection, never replies to PULLB
    srv = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    srv.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    srv.bind(("127.0.0.1", 0))
    srv.listen(4)
    port = srv.getsockname()[1]
    peers: List[socket.socket] = []
    accepted = threading.Event()

    def blackhole() -> None:
        while True:
            try:
                peer, _ = srv.accept()
            except OSError:
                return
            peers.append(peer)
            accepted.set()

    threading.Thread(target=blackhole, daemon=True).start()
    worker = Worker(
        "q",
        lambda _j: "ok",
        host="127.0.0.1",
        port=port,
        poll_timeout_ms=30_000,
        heartbeat_interval_s=0,
        autorun=False,
    )
    worker.start()
    try:
        assert accepted.wait(3)
        time.sleep(0.05)
        t0 = time.monotonic()
        ok = worker.close(timeout=2.0, force=True)
        elapsed = time.monotonic() - t0
        assert ok is True and elapsed < 1.0, f"force close hung for {elapsed:.2f}s (ok={ok})"
        assert worker.is_closed() and not worker.connection.connected
    finally:
        worker.close(timeout=1, force=True)
        for p in peers:
            p.close()
        srv.close()

    # Stuck processor + buffered AckBatcher on force=True must NOT wait for processor or UnregisterWorker
    stuck = threading.Event()
    unblock = threading.Event()
    conn2 = ScriptedConnection([job("j1")])

    def hang_proc(_j: Any) -> str:
        stuck.set()
        unblock.wait(30)
        return "late"

    w2 = make_worker(conn2, hang_proc, ack_batch={"max_size": 10, "max_delay_ms": 60_000})
    w2._ack_batcher._connection = conn2  # type: ignore[union-attr]
    w2.start()
    try:
        assert stuck.wait(3)
        t0 = time.monotonic()
        assert w2.close(timeout=2.0, force=True) is True
        assert time.monotonic() - t0 < 1.0
        assert w2.is_closed()
        assert conn2.sent("UnregisterWorker") == []
    finally:
        unblock.set()


def test_worker_lifecycle_lock_single_loop_and_single_closed_event() -> None:
    conn = ScriptedConnection([])
    worker = make_worker(conn)
    closed_events: List[int] = []
    worker.on("closed", lambda: closed_events.append(1))
    barrier = threading.Barrier(4)
    threads = [
        threading.Thread(target=lambda: (barrier.wait(), worker.start()), daemon=True)
        for _ in range(4)
    ]
    for t in threads:
        t.start()
    for t in threads:
        t.join(2)
    assert worker.wait_until_ready(3) is None
    assert len(conn.sent("RegisterWorker")) == 1
    assert worker.close(timeout=3) is True
    assert worker.close(timeout=3) is True
    assert closed_events == [1], f"expected single closed event, got {closed_events}"
