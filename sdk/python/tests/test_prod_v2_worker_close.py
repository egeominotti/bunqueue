"""RED->GREEN regressions for re-entrant Worker.close(), force=True close, and lifecycle locks."""

from __future__ import annotations

import socket
import threading
import time
from typing import Any, Dict, List

from bunqueue import Queue, Worker
from tests.harness import wait_until
from tests.real_tcp_proxy import RealTcpProxy, shared_server, unique_queue


def _sent(proxy: RealTcpProxy, cmd: str) -> List[Dict[str, Any]]:
    with proxy._lock:
        return [c for c in proxy.commands if c.get("cmd") == cmd]


def test_reentrant_close_from_processor_does_not_deadlock() -> None:
    srv = shared_server()
    qname = unique_queue("v2-reent-proc")
    closed_ret: List[bool] = []
    worker_ref: List[Worker] = []

    def proc(_j: Any) -> str:
        closed_ret.append(worker_ref[0].close(timeout=2.0))
        return "ok"

    with RealTcpProxy(srv.port) as proxy:
        q = Queue(qname, host="127.0.0.1", port=srv.port)
        worker = Worker(
            qname,
            proc,
            host="127.0.0.1",
            port=proxy.port,
            concurrency=1,
            poll_timeout_ms=50,
            heartbeat_interval_s=0,
            autorun=False,
        )
        worker_ref.append(worker)
        try:
            job = q.add("j1", {"x": 1})
            worker.start()
            assert wait_until(lambda: worker.is_closed(), timeout=5.0, interval=0.01), (
                "re-entrant close from processor deadlocked"
            )
            assert closed_ret == [True]
            assert len(_sent(proxy, "ACK")) == 1
            assert q.get_state(job.id) == "completed"
        finally:
            worker.close(timeout=2)
            q.close()


def test_reentrant_close_from_ack_batcher_timer_and_heartbeat_listener() -> None:
    srv = shared_server()

    # 1) AckBatcher flusher thread calls worker.close() inside 'completed' listener
    qname1 = unique_queue("v2-reent-batcher")
    q1 = Queue(qname1, host="127.0.0.1", port=srv.port)
    worker = Worker(
        qname1,
        lambda _j: "ok",
        host="127.0.0.1",
        port=srv.port,
        concurrency=1,
        poll_timeout_ms=50,
        heartbeat_interval_s=0,
        ack_batch={"max_size": 10, "max_delay_ms": 20},
        autorun=False,
    )
    ret: List[bool] = []
    worker.on("completed", lambda _j, _r: ret.append(worker.close(timeout=2.0)))
    try:
        job = q1.add("j1", {"x": 1})
        worker.start()
        assert wait_until(lambda: worker.is_closed(), timeout=5.0, interval=0.01), (
            "re-entrant close from AckBatcher deadlocked"
        )
        assert ret == [True]
        assert q1.get_state(job.id) == "completed"
    finally:
        worker.close(timeout=2)
        q1.close()

    # 2) Heartbeat thread calls worker.close() inside 'error' listener
    qname2 = unique_queue("v2-reent-hb")
    hb_failed = {"once": False}

    def on_hb_request(cmd: str, _payload: Dict[str, Any]) -> Any:
        if cmd == "Heartbeat" and not hb_failed["once"]:
            hb_failed["once"] = True
            return ("reply", {"ok": False, "error": "hb boom"})
        return "forward"

    with RealTcpProxy(srv.port, on_request=on_hb_request) as proxy2:
        worker2 = Worker(
            qname2,
            lambda _j: "ok",
            host="127.0.0.1",
            port=proxy2.port,
            concurrency=1,
            poll_timeout_ms=50,
            heartbeat_interval_s=0.02,
            autorun=False,
        )
        ret2: List[bool] = []
        worker2.on("error", lambda _e: ret2.append(worker2.close(timeout=2.0)))
        try:
            worker2.start()
            assert wait_until(lambda: worker2.is_closed(), timeout=5.0, interval=0.01), (
                "re-entrant close from heartbeat deadlocked"
            )
            assert ret2 == [True]
        finally:
            worker2.close(timeout=2)


def test_external_close_still_waits_for_full_drain() -> None:
    srv = shared_server()
    qname = unique_queue("v2-ext-close")
    started, release = threading.Event(), threading.Event()
    completed: List[str] = []

    def proc(j: Any) -> str:
        started.set()
        release.wait(5)
        return j.id

    q = Queue(qname, host="127.0.0.1", port=srv.port)
    worker = Worker(
        qname,
        proc,
        host="127.0.0.1",
        port=srv.port,
        concurrency=1,
        poll_timeout_ms=50,
        heartbeat_interval_s=0,
        autorun=False,
    )
    worker.on("completed", lambda j, _r: completed.append(j.id))
    try:
        job = q.add("j1", {"x": 1})
        worker.start()
        assert started.wait(3)
        closer = threading.Thread(target=worker.close, kwargs={"timeout": 5}, daemon=True)
        closer.start()
        time.sleep(0.05)
        assert closer.is_alive(), "external close returned before in-flight job drained"
        release.set()
        closer.join(3)
        assert not closer.is_alive() and completed == [job.id] and worker.is_closed()
        assert q.get_state(job.id) == "completed"
    finally:
        release.set()
        worker.close(timeout=2)
        q.close()


def test_force_close_interrupts_blackholed_pullb_and_stuck_processor() -> None:
    # Blackhole TCP server: accepts connection, never replies to PULLB
    srv_sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    srv_sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    srv_sock.bind(("127.0.0.1", 0))
    srv_sock.listen(4)
    port = srv_sock.getsockname()[1]
    peers: List[socket.socket] = []
    accepted = threading.Event()

    def blackhole() -> None:
        while True:
            try:
                peer, _ = srv_sock.accept()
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
        srv_sock.close()

    # Stuck processor + buffered AckBatcher on force=True must NOT wait for processor or UnregisterWorker
    srv = shared_server()
    qname = unique_queue("v2-force-stuck")
    stuck = threading.Event()
    unblock = threading.Event()

    def hang_proc(_j: Any) -> str:
        stuck.set()
        unblock.wait(30)
        return "late"

    with RealTcpProxy(srv.port) as proxy:
        q = Queue(qname, host="127.0.0.1", port=srv.port)
        w2 = Worker(
            qname,
            hang_proc,
            host="127.0.0.1",
            port=proxy.port,
            concurrency=1,
            poll_timeout_ms=50,
            heartbeat_interval_s=0,
            ack_batch={"max_size": 10, "max_delay_ms": 60_000},
            autorun=False,
        )
        try:
            q.add("hang", {"x": 1})
            w2.start()
            assert stuck.wait(3)
            t0 = time.monotonic()
            assert w2.close(timeout=2.0, force=True) is True
            assert time.monotonic() - t0 < 1.0
            assert w2.is_closed()
            assert _sent(proxy, "UnregisterWorker") == []
        finally:
            unblock.set()
            w2.close(timeout=1, force=True)
            q.close()


def test_worker_lifecycle_lock_single_loop_and_single_closed_event() -> None:
    srv = shared_server()
    qname = unique_queue("v2-lifecycle-lock")
    with RealTcpProxy(srv.port) as proxy:
        worker = Worker(
            qname,
            lambda _j: "ok",
            host="127.0.0.1",
            port=proxy.port,
            concurrency=1,
            poll_timeout_ms=50,
            heartbeat_interval_s=0,
            autorun=False,
        )
        closed_events: List[int] = []
        worker.on("closed", lambda: closed_events.append(1))
        try:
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
            assert len(_sent(proxy, "RegisterWorker")) == 1
            assert worker.close(timeout=3) is True
            assert worker.close(timeout=3) is True
            assert closed_events == [1], f"expected single closed event, got {closed_events}"
        finally:
            worker.close(timeout=3)
