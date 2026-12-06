"""Broker-free RED->GREEN regressions for AckBatcher drain, clamping, and retry."""

from __future__ import annotations

import threading
import time
from typing import Any, Dict, List, Optional

from worker_fakes import ScriptedConnection, job, make_worker, wait_until

from bunqueue import CommandTimeoutError, Worker
from bunqueue.ack_batcher import AckBatcher, AckItem


def test_shutdown_waits_for_in_flight_ack_batcher_flush() -> None:
    """_shutdown must not close connection while an ACKB flush is still in-flight."""
    flush_entered = threading.Event()
    allow_finish = threading.Event()
    closed_while_in_flight: List[bool] = []
    in_flight = {"active": False}

    class SlowAckConn(ScriptedConnection):
        def call(self, command: Dict[str, Any], timeout: Optional[float] = None) -> Dict[str, Any]:
            if command["cmd"] == "ACKB":
                in_flight["active"] = True
                flush_entered.set()
                allow_finish.wait(5)
                in_flight["active"] = False
                return {"ok": True}
            return super().call(command, timeout)

        def close(self) -> None:
            closed_while_in_flight.append(in_flight["active"])
            super().close()

    conn = SlowAckConn([job("j1")])
    worker = make_worker(conn, lambda j: "ok", ack_batch={"max_size": 10, "max_delay_ms": 20})
    worker._ack_batcher._connection = conn  # type: ignore[union-attr]
    completed: List[str] = []
    worker.on("completed", lambda j, _r: completed.append(j.id))
    worker.start()
    try:
        assert flush_entered.wait(3)
        closer = threading.Thread(target=worker.close, kwargs={"timeout": 5}, daemon=True)
        closer.start()
        time.sleep(0.08)
        assert not closed_while_in_flight, "connection closed while ACKB flush was in-flight"
        allow_finish.set()
        closer.join(5)
        assert closed_while_in_flight == [False] and completed == ["j1"]
    finally:
        allow_finish.set()
        worker.close(timeout=5)


def test_ackb_retries_transient_timeout() -> None:
    calls = {"n": 0}

    class FlakyAckbConn:
        def call(self, cmd: Dict[str, Any], timeout: Any = None) -> Dict[str, Any]:
            calls["n"] += 1
            if calls["n"] < 3:
                raise CommandTimeoutError("timeout")
            return {"ok": True}

    settled: List[Any] = []
    b = AckBatcher(FlakyAckbConn(), max_size=10, max_delay_ms=5000)
    b.add(AckItem("1", "t1", None, lambda err, applied: settled.append((err, applied))))
    b.flush()
    assert calls["n"] == 3 and settled == [(None, True)]


def test_ack_batcher_max_size_clamp_and_slot_release_on_add_error() -> None:
    conn = ScriptedConnection([])
    assert AckBatcher(conn, max_size=float("nan"))._max_size == 1  # type: ignore[arg-type]
    assert AckBatcher(conn, max_size=float("inf"))._max_size == 10_000  # type: ignore[arg-type]
    assert AckBatcher(conn, max_size=float("-inf"))._max_size == 1  # type: ignore[arg-type]
    assert AckBatcher(conn, max_size=50_000)._max_size == 10_000
    w_nan = Worker("q", lambda j: None, autorun=False, ack_batch={"max_size": float("nan")})
    assert w_nan._ack_batcher is not None and w_nan._ack_batcher._max_size == 1

    conn2 = ScriptedConnection([job("j1"), job("j2")])
    w = make_worker(conn2, lambda _j: "ok", concurrency=1, ack_batch={"max_size": 10})
    w._ack_batcher._connection = conn2  # type: ignore[union-attr]
    seen: List[str] = []
    orig_add = w._ack_batcher.add  # type: ignore[union-attr]

    def boom_once(item: AckItem) -> None:
        seen.append(item.id)
        if len(seen) == 1:
            raise RuntimeError("batcher boom")
        orig_add(item)

    w._ack_batcher.add = boom_once  # type: ignore[union-attr,method-assign]
    w.start()
    try:
        assert wait_until(lambda: seen == ["j1", "j2"], 3), seen
    finally:
        w.close(timeout=5)
