"""RED->GREEN regressions for AckBatcher drain, clamping, and retry against real broker."""

from __future__ import annotations

import threading
import time
from typing import Any, Dict, List

from bunqueue import Connection, Queue, SerializationError, Worker
from bunqueue.ack_batcher import AckBatcher, AckItem
from tests.harness import wait_until
from tests.real_tcp_proxy import RealTcpProxy, shared_server, unique_queue


def _sent(proxy: RealTcpProxy, cmd: str) -> List[Dict[str, Any]]:
    with proxy._lock:
        return [c for c in proxy.commands if c.get("cmd") == cmd]


def test_shutdown_waits_for_in_flight_ack_batcher_flush() -> None:
    """_shutdown must not close connection while an ACKB flush is still in-flight."""
    srv = shared_server()
    qname = unique_queue("audit-batch-drain")
    flush_entered = threading.Event()
    allow_finish = threading.Event()
    closed_while_in_flight: List[bool] = []
    in_flight = {"active": False}

    def on_request(cmd: str, _payload: Dict[str, Any]) -> str:
        if cmd == "ACKB":
            in_flight["active"] = True
            flush_entered.set()
            allow_finish.wait(5)
            in_flight["active"] = False
        return "forward"

    def on_telemetry(ev: Dict[str, Any]) -> None:
        if ev.get("type") == "disconnect":
            closed_while_in_flight.append(in_flight["active"])

    with RealTcpProxy(srv.port, on_request=on_request) as proxy:
        q = Queue(qname, host="127.0.0.1", port=srv.port)
        worker = Worker(
            qname,
            lambda _j: "ok",
            host="127.0.0.1",
            port=proxy.port,
            concurrency=1,
            poll_timeout_ms=50,
            heartbeat_interval_s=0,
            ack_batch={"max_size": 10, "max_delay_ms": 20},
            on_telemetry=on_telemetry,
            autorun=False,
        )
        completed: List[str] = []
        worker.on("completed", lambda j, _r: completed.append(j.id))
        try:
            job = q.add("batched", {"x": 1})
            worker.start()
            assert flush_entered.wait(3)
            closer = threading.Thread(target=worker.close, kwargs={"timeout": 5}, daemon=True)
            closer.start()
            time.sleep(0.08)
            assert not closed_while_in_flight, "connection closed while ACKB flush was in-flight"
            allow_finish.set()
            closer.join(5)
            assert closed_while_in_flight == [False] and completed == [job.id]
            assert q.get_state(job.id) == "completed"
        finally:
            allow_finish.set()
            worker.close(timeout=5)
            q.close()


def test_ackb_retries_transient_timeout() -> None:
    srv = shared_server()
    qname = unique_queue("audit-ackb-timeout")
    calls = {"n": 0}

    def on_request(cmd: str, _payload: Dict[str, Any]) -> str:
        if cmd == "ACKB":
            calls["n"] += 1
            if calls["n"] < 3:
                return "hold"
        return "forward"

    with RealTcpProxy(srv.port, on_request=on_request) as proxy:
        q = Queue(qname, host="127.0.0.1", port=srv.port)
        conn = Connection(host="127.0.0.1", port=proxy.port, command_timeout=0.15)
        batcher = AckBatcher(conn, max_size=10, max_delay_ms=5000)
        settled: List[Any] = []
        try:
            job = q.add("timeout-retry", {"x": 1})
            pulled = q.connection.call(
                {
                    "cmd": "PULLB",
                    "queue": qname,
                    "count": 1,
                    "timeout": 1000,
                    "owner": "w-ackb-to",
                    "lockTtl": 30000,
                }
            )
            tok = str(pulled["tokens"][0])
            batcher.add(AckItem(job.id, tok, None, lambda err, applied: settled.append((err, applied))))
            batcher.flush()
            assert calls["n"] == 3 and settled == [(None, True)]
            assert q.get_state(job.id) == "completed"
        finally:
            batcher.close()
            conn.close()
            q.close()


def test_ack_batcher_max_size_clamp_and_slot_release_on_add_error() -> None:
    srv = shared_server()
    conn = Connection(host="127.0.0.1", port=srv.port)
    w_nan = Worker("q", lambda j: None, host="127.0.0.1", port=srv.port, autorun=False, ack_batch={"max_size": float("nan")})
    try:
        assert AckBatcher(conn, max_size=float("nan"))._max_size == 1  # type: ignore[arg-type]
        assert AckBatcher(conn, max_size=float("inf"))._max_size == 10_000  # type: ignore[arg-type]
        assert AckBatcher(conn, max_size=float("-inf"))._max_size == 1  # type: ignore[arg-type]
        assert AckBatcher(conn, max_size=50_000)._max_size == 10_000
        assert w_nan._ack_batcher is not None and w_nan._ack_batcher._max_size == 1
    finally:
        w_nan.close()
        conn.close()

    # An unserializable processor return fails during AckBatcher enqueue/flush;
    # concurrency=1 must still release its slot and process the next job cleanly.
    qname = unique_queue("audit-slot-release")
    q = Queue(qname, host="127.0.0.1", port=srv.port)
    seen: List[str] = []
    completed: List[str] = []
    errors: List[BaseException] = []

    def proc(j: Any) -> Any:
        seen.append(j.id)
        if len(seen) == 1:
            return object()  # real SerializationError inside AckBatcher
        return "ok"

    w = Worker(
        qname,
        proc,
        host="127.0.0.1",
        port=srv.port,
        concurrency=1,
        poll_timeout_ms=50,
        heartbeat_interval_s=0,
        ack_batch={"max_size": 10, "max_delay_ms": 20},
        autorun=False,
    )
    w.on("completed", lambda j, _r: completed.append(j.id))
    w.on("error", errors.append)
    try:
        j1 = q.add("bad-res", {"n": 1})
        j2 = q.add("good-res", {"n": 2})
        w.start()
        assert wait_until(lambda: completed == [j2.id], timeout=5.0, interval=0.01), (seen, completed, errors)
        assert seen == [j1.id, j2.id]
        assert any(isinstance(e, SerializationError) for e in errors)
        assert q.get_state(j2.id) == "completed"
    finally:
        w.close(timeout=5)
        q.close()
