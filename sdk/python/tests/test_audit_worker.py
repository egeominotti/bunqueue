"""Broker-free RED->GREEN regressions for Worker heartbeats, duplicate delivery, and run()."""

from __future__ import annotations

import threading
from typing import Any, Dict, List, Optional

from worker_fakes import ScriptedConnection, job, make_worker, wait_until

from bunqueue import CommandError, ConnectionClosedError, DelayedError


def test_graceful_close_keeps_heartbeats_alive_and_joins_thread() -> None:
    """Heartbeats must continue while an in-flight job drains during close(),
    and the heartbeat thread must be joined before the connection closes."""
    release = threading.Event()
    started = threading.Event()
    conn = ScriptedConnection([job("j1")])
    closed_after_hb_exit: List[bool] = []
    hb_thread_ref: List[Optional[threading.Thread]] = []
    orig_close = conn.close

    def check_close() -> None:
        t = hb_thread_ref[0]
        closed_after_hb_exit.append(t is None or not t.is_alive())
        orig_close()

    conn.close = check_close  # type: ignore[method-assign]

    def process(_j: Any) -> str:
        started.set()
        release.wait(5)
        return "ok"

    worker = make_worker(conn, process, heartbeat_interval_s=0.02)
    worker.start()
    try:
        assert started.wait(3)
        hb_thread_ref.append(getattr(worker, "_heartbeat_thread", None))
        assert hb_thread_ref[0] is not None
        before_close_hb = len(conn.sent("JobHeartbeatB"))
        closer = threading.Thread(target=worker.close, kwargs={"timeout": 5}, daemon=True)
        closer.start()
        assert wait_until(lambda: worker._stop.is_set(), 2)
        assert wait_until(lambda: len(conn.sent("JobHeartbeatB")) >= before_close_hb + 2, 2)
        release.set()
        closer.join(5)
        assert not closer.is_alive()
        assert closed_after_hb_exit == [True]
    finally:
        release.set()
        worker.close(timeout=5)


def test_duplicate_delivery_active_tracking_does_not_collide() -> None:
    """Re-delivering the same job_id with a new token must not overwrite or lose
    the second delivery's concurrency slot or heartbeat when delivery 1 ends."""
    gate1, gate2 = threading.Event(), threading.Event()
    entered: List[str] = []

    class DupConn(ScriptedConnection):
        def __init__(self) -> None:
            super().__init__([])
            self._n = 0

        def call(self, command: Dict[str, Any], timeout: Optional[float] = None) -> Dict[str, Any]:
            if command["cmd"] == "PULLB":
                with self._lock:
                    self.commands.append(command)
                    self._n += 1
                    n = self._n
                if n <= 2:
                    return {"ok": True, "jobs": [job("same")], "tokens": [f"tok-{n}"]}
                return {"ok": True, "jobs": [], "tokens": []}
            return super().call(command, timeout)

    def proc(j: Any) -> str:
        entered.append(j.token)
        (gate1 if j.token == "tok-1" else gate2).wait(5)
        return j.token

    conn = DupConn()
    worker = make_worker(conn, proc, concurrency=2, heartbeat_interval_s=0.02)
    worker.start()
    try:
        assert wait_until(lambda: len(entered) == 2, 3)
        gate1.set()
        assert wait_until(lambda: len(conn.sent("ACK")) == 1, 3)
        before = len(conn.sent("JobHeartbeatB"))
        assert wait_until(
            lambda: any("tok-2" in hb["tokens"] for hb in conn.sent("JobHeartbeatB")[before:]), 2
        )
        assert len(worker._active) == 1
        gate2.set()
        assert wait_until(lambda: len(conn.sent("ACK")) == 2, 3)
    finally:
        gate1.set()
        gate2.set()
        worker.close(timeout=5)


def test_transient_retry_on_ack_and_fail_fast_on_permanent() -> None:
    conn = ScriptedConnection(
        [job("j1")],
        failures={
            "ACK": [
                CommandError("PostgreSQL operation queue is saturated"),
                ConnectionClosedError("lost"),
            ]
        },
    )
    worker = make_worker(conn, lambda _j: None)
    completed: List[Any] = []
    worker.on("completed", lambda j, r: completed.append((j.id, r)))
    worker.start()
    try:
        assert wait_until(lambda: completed == [("j1", None)], 5)
        acks = conn.sent("ACK")
        assert len(acks) == 3 and "result" in acks[0] and acks[0]["result"] is None
    finally:
        worker.close(timeout=5)

    conn_perm = ScriptedConnection(
        [job("j2")], failures={"ACK": [CommandError("Invalid lock token")]}
    )
    worker_p = make_worker(conn_perm, lambda _j: "ok")
    errs: List[Any] = []
    worker_p.on("error", errs.append)
    worker_p.start()
    try:
        assert wait_until(lambda: len(errs) == 1, 3)
        assert len(conn_perm.sent("ACK")) == 1
    finally:
        worker_p.close(timeout=5)


def test_delayed_error_moves_job_to_delayed_without_failing() -> None:
    conn = ScriptedConnection([{"id": "j1", "queue": "q", "name": "t", "data": {}, "backoff": 250}])
    failed: List[Any] = []
    worker = make_worker(conn, lambda _j: (_ for _ in ()).throw(DelayedError("wait")))
    worker.on("failed", lambda j, e: failed.append(j.id))
    worker.start()
    try:
        assert wait_until(lambda: len(conn.sent("MoveToDelayed")) == 1, 3)
        assert conn.sent("FAIL") == [] and failed == []
        assert conn.sent("MoveToDelayed")[0]["delay"] == 250
        assert conn.sent("MoveToDelayed")[0]["token"] == "tok-j1"
    finally:
        worker.close(timeout=5)


def test_fail_and_move_to_delayed_retry_contextual_transient_errors() -> None:
    """FAIL and MoveToDelayed must retry case-insensitive/suffixed transient refusals
    and fail fast on permanent errors."""
    conn_fail = ScriptedConnection(
        [job("j1")],
        failures={
            "FAIL": [
                CommandError("Storage unavailable: pool busy"),
                CommandError("WRITE LOCK ACQUISITION TIMED OUT on shard 2"),
            ]
        },
    )
    failed: List[str] = []
    worker_f = make_worker(conn_fail, lambda _j: (_ for _ in ()).throw(RuntimeError("boom")))
    worker_f.on("failed", lambda j, _e: failed.append(j.id))
    worker_f.start()
    try:
        assert wait_until(lambda: failed == ["j1"], 5)
        assert len(conn_fail.sent("FAIL")) == 3
    finally:
        worker_f.close(timeout=5)

    conn_del = ScriptedConnection(
        [job("j2")],
        failures={
            "MoveToDelayed": [
                CommandError("Rate limit exceeded (retry after 50ms)"),
                ConnectionClosedError("connection lost"),
            ]
        },
    )
    errs: List[Any] = []
    worker_d = make_worker(conn_del, lambda _j: (_ for _ in ()).throw(DelayedError("wait", 100)))
    worker_d.on("error", errs.append)
    worker_d.start()
    try:
        assert wait_until(lambda: len(conn_del.sent("MoveToDelayed")) == 3, 5)
        assert errs == []
    finally:
        worker_d.close(timeout=5)


def test_blocking_run_reports_is_running_and_close_waits_for_drain() -> None:
    started, release = threading.Event(), threading.Event()
    conn = ScriptedConnection([job("j1")])

    def proc(_j: Any) -> str:
        started.set()
        release.wait(5)
        return "ok"

    worker = make_worker(conn, proc)
    runner = threading.Thread(target=worker.run, daemon=True)
    runner.start()
    try:
        assert started.wait(3)
        assert worker.is_running() is True
        assert worker.close(timeout=0.05) is False
        release.set()
        assert worker.close(timeout=5) is True
        runner.join(3)
        assert worker.is_closed() and not worker.is_running()
    finally:
        release.set()
        runner.join(3)
