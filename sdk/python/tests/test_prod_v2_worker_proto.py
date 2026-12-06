"""RED->GREEN regressions for Worker registration, PULLB validation, transitions, ACKB fallback, options."""

from __future__ import annotations

import threading
import time
from typing import Any, Dict, List, Optional

from worker_fakes import ScriptedConnection, job, make_worker, wait_until

from bunqueue import CommandError, Connection, ConnectionClosedError, SerializationError, Worker
from bunqueue.ack_batcher import AckBatcher, AckItem
from bunqueue.worker_errors import call_with_transient_retry


def _raises(exc_type: Any, fn: Any, match: str = "") -> None:
    try:
        fn()
    except exc_type as exc:
        if match and match not in str(exc):
            raise AssertionError(f"{match!r} not in {str(exc)!r}") from exc
        return
    raise AssertionError(f"expected {exc_type}")


def test_register_captures_post_connect_generation_and_recovers_worker_not_found() -> None:
    class ReconnectConn:
        def __init__(self) -> None:
            self.connected = False
            self.generation = 0
            self.commands: List[Dict[str, Any]] = []
            self.hb_not_found_once = True

        def connect(self) -> None:
            self.connected = True
            self.generation += 1

        def call(self, cmd: Dict[str, Any], timeout: Optional[float] = None) -> Dict[str, Any]:
            if not self.connected:
                self.connect()
            self.commands.append(cmd)
            if cmd["cmd"] == "Heartbeat" and self.hb_not_found_once:
                self.hb_not_found_once = False
                raise CommandError("Worker not found")
            if cmd["cmd"] == "PULLB":
                return {"ok": True, "jobs": [], "tokens": []}
            return {"ok": True}

        def close(self) -> None:
            self.connected = False

    conn = ReconnectConn()
    worker = Worker("q", lambda _j: "ok", connection=conn, heartbeat_interval_s=0.02, autorun=False)  # type: ignore[arg-type]
    worker._register()
    # Must record post-connect generation (1), NOT stale pre-connect generation (0)
    assert worker._registered_generation == 1
    worker._poll_once()
    assert sum(1 for c in conn.commands if c["cmd"] == "RegisterWorker") == 1

    # Simulated disconnect: next _poll_once MUST re-register BEFORE PULLB
    conn.connected = False
    conn.commands.clear()
    worker._poll_once()
    cmds = [c["cmd"] for c in conn.commands]
    assert cmds[:2] == ["RegisterWorker", "PULLB"], cmds

    # Heartbeat "Worker not found" triggers re-registration
    worker.start()
    try:
        assert wait_until(lambda: sum(1 for c in conn.commands if c["cmd"] == "RegisterWorker") >= 2, 3)
    finally:
        worker.close(timeout=3)
    # Caller-owned connection must NOT be closed by Worker.close()
    assert conn.connected is True


def test_shutdown_skips_unregister_when_disconnected_and_chunks_job_heartbeat() -> None:
    conn = ScriptedConnection([])
    worker = make_worker(conn, heartbeat_interval_s=0.01)
    # Populate 10,005 active entries to verify JobHeartbeatB chunking <= 10,000
    with worker._active_lock:
        for i in range(10_005):
            worker._active[i + 1] = (f"j{i}", f"t{i}")
    worker._heartbeat_stop.clear()
    hb = threading.Thread(target=worker._heartbeat_loop, daemon=True)
    hb.start()
    try:
        assert wait_until(lambda: len(conn.sent("JobHeartbeatB")) >= 2, 3)
        worker._heartbeat_stop.set()
        hb.join(3)
        batches = [len(c["ids"]) for c in conn.sent("JobHeartbeatB")[:2]]
        assert batches == [10_000, 5], batches
    finally:
        worker._heartbeat_stop.set()
        hb.join(2)
        with worker._active_lock:
            worker._active.clear()

    # Disconnected worker must not send UnregisterWorker on shutdown
    conn2 = ScriptedConnection([])
    conn2.connected = False
    w2 = make_worker(conn2)
    w2._registered_generation = 1
    w2._shutdown()
    assert conn2.sent("UnregisterWorker") == []


def test_manual_job_transitions_suppress_auto_ack() -> None:
    for action, expected_cmd in (
        (lambda j: j.move_to_waiting_children(), "MoveToWaitingChildren"),
        (lambda j: j.move_to_delayed(500), "MoveToDelayed"),
        (lambda j: j.retry(), "MoveToWait"),
        (lambda j: j.discard(), "Discard"),
    ):
        conn = ScriptedConnection([job("j1")])
        completed: List[str] = []
        worker = make_worker(conn, lambda j, a=action: a(j))
        worker.on("completed", lambda j, _r: completed.append(j.id))
        worker.start()
        try:
            assert wait_until(lambda: len(conn.sent(expected_cmd)) == 1, 3)
            time.sleep(0.05)
            assert conn.sent("ACK") == [], f"{expected_cmd} did not suppress auto-ACK"
            assert completed == []
        finally:
            worker.close(timeout=3)


def test_ack_batcher_slices_max_size_and_falls_back_per_item() -> None:
    calls: List[Dict[str, Any]] = []

    class FallbackConn:
        def call(self, cmd: Dict[str, Any], timeout: Any = None) -> Dict[str, Any]:
            calls.append(cmd)
            if cmd["cmd"] == "ACKB" and "bad" in cmd["ids"]:
                raise SerializationError("bad item in batch")
            if cmd["cmd"] == "ACK" and cmd["id"] == "bad":
                raise SerializationError("unserializable result")
            return {"ok": True}

    settled: List[tuple] = []
    batcher = AckBatcher(FallbackConn(), max_size=2, max_delay_ms=60_000)
    # Enqueue 3 items directly into buffer to test max_size=2 slicing
    with batcher._cond:
        batcher._buffer = [
            AckItem("good1", "t1", {"ok": 1}, lambda e, a: settled.append(("good1", e, a))),
            AckItem("bad", "t2", object(), lambda e, a: settled.append(("bad", e, a))),
            AckItem("good2", "t3", {"ok": 2}, lambda e, a: settled.append(("good2", e, a))),
        ]
    batcher.flush()
    assert [c["cmd"] for c in calls] == ["ACKB", "ACK", "ACK", "ACKB"]
    assert len(calls[0]["ids"]) == 2 and len(calls[3]["ids"]) == 1
    by_id = {jid: (err, applied) for jid, err, applied in settled}
    assert by_id["good1"] == (None, True)
    assert by_id["good2"] == (None, True)
    assert isinstance(by_id["bad"][0], SerializationError) and by_id["bad"][1] is False


def test_pullb_strict_validation_and_worker_options_and_retry_cooldown() -> None:
    for bad_resp in (
        {"ok": True, "jobs": "not-a-list", "tokens": []},
        {"ok": True, "jobs": [job("j1")], "tokens": []},
        {"ok": True, "jobs": ["not-a-dict"], "tokens": ["t1"]},
        {"ok": True, "jobs": [{"id": "", "queue": "q"}], "tokens": ["t1"]},
        {"ok": True, "jobs": [job("j1")], "tokens": [""]},
    ):
        submitted: List[str] = []

        class BadPullConn(ScriptedConnection):
            def call(self, cmd: Dict[str, Any], timeout: Any = None) -> Dict[str, Any]:
                if cmd["cmd"] == "PULLB":
                    return bad_resp
                return super().call(cmd, timeout)

        w = make_worker(BadPullConn([]), lambda j: submitted.append(j.id))
        _raises(CommandError, w._poll_once)
        assert submitted == [] and w._active == {}

    # Worker group + connect_timeout/command_timeout forwarding
    conn_g = ScriptedConnection([])
    wg = Worker(
        "q",
        lambda _j: "ok",
        connect_timeout=2.5,
        command_timeout=4.5,
        group={"affinity": "g1", "concurrency": 2},
        autorun=False,
    )
    assert wg.connection.connect_timeout == 2.5 and wg.connection.command_timeout == 4.5
    wg.connection = conn_g  # type: ignore[assignment]
    wg._poll_once()
    assert conn_g.sent("PULLB")[0]["group"] == {"affinity": "g1", "concurrency": 2}
    wg.close()

    # call_with_transient_retry aligns with reconnect_delay_s instead of burning retries in 0ms
    attempts = {"n": 0}
    cooldown_until = time.monotonic() + 0.12

    class CooldownConn:
        def reconnect_delay_s(self) -> float:
            return max(0.0, cooldown_until - time.monotonic())

        def call(self, _cmd: Dict[str, Any]) -> Dict[str, Any]:
            attempts["n"] += 1
            if time.monotonic() < cooldown_until:
                raise ConnectionClosedError("server unreachable, retry in 100ms")
            return {"ok": True}

    res = call_with_transient_retry(CooldownConn(), {"cmd": "ACK"}, max_retries=2)
    assert res == {"ok": True} and attempts["n"] == 2
