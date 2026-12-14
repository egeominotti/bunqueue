"""E2E repro tests for 0.1.2 audit fixes (shared-server cases)."""

from __future__ import annotations

import datetime
import threading
from typing import Any, Dict, Optional

from harness import Server, test, unique_name, wait_until
from tests.real_tcp_proxy import RealTcpProxy

from bunqueue import Connection, Queue, UnrecoverableError, Worker
from bunqueue.ack_batcher import AckBatcher, AckItem
from bunqueue.errors import CommandError, ConnectionClosedError, SerializationError


@test
def test_012_serialization_error_no_pending_leak(server: Server) -> None:
    """An unserializable payload must raise SerializationError (chained) with no leak."""
    q = Queue(unique_name("ser"), port=server.port)
    try:
        raised: Optional[BaseException] = None
        try:
            q.add("t", {"when": datetime.datetime.now()})
        except SerializationError as exc:
            raised = exc
        assert raised is not None, "datetime payload must raise SerializationError"
        assert raised.__cause__ is not None, "original msgpack error must be chained"
        assert len(q.connection._pending) == 0, "failed pack must not leak a pending future"
        job = q.add("t", {"ok": 1})
        assert job.id
    finally:
        q.obliterate()
        q.close()


@test
def test_012_tls_handshake_failure_maps_and_backs_off(server: Server) -> None:
    """TLS against plain-TCP maps to ConnectionClosedError and arms reconnect backoff."""
    conn = Connection(host="127.0.0.1", port=server.port, tls=True, connect_timeout=2)
    try:
        raised = False
        try:
            conn.connect()
        except ConnectionClosedError:
            raised = True
        assert raised, "TLS handshake failure must raise ConnectionClosedError"
        assert conn._failed_attempts >= 1
        assert conn._next_attempt_at > 0
    finally:
        conn.close()


@test
def test_012_close_without_run_settles_state(server: Server) -> None:
    """close() with autorun=False and run() never called settles closed state."""
    closed_events = []
    worker = Worker(unique_name("q"), lambda j: None, port=server.port, autorun=False)
    worker.on("closed", lambda: closed_events.append(1))
    assert worker.close(timeout=1) is True
    assert worker.is_closed()
    assert worker.connection._closed
    assert closed_events == [1]
    assert worker.close(timeout=1) is True
    assert closed_events == [1]


@test
def test_012_worker_context_manager(server: Server) -> None:
    with Queue(unique_name("q"), port=server.port) as queue:
        job = queue.add("t", {"v": 1})
        with Worker(queue.name, lambda j: "ok", port=server.port, poll_timeout_ms=300) as worker:
            assert wait_until(lambda: queue.get_state(job.id) == "completed", 15)
        assert worker.is_closed()


@test
def test_012_close_timeout_keeps_thread_state(server: Server) -> None:
    """Expired close(timeout) reports False and keeps live thread reference."""
    with Queue(unique_name("q"), port=server.port) as queue:
        release = threading.Event()

        def process(job: Any) -> str:
            release.wait(15)
            return "ok"

        job = queue.add("t", {})
        worker = Worker(queue.name, process, port=server.port, poll_timeout_ms=300)
        try:
            assert wait_until(lambda: queue.get_state(job.id) == "active", 15)
            assert worker.close(timeout=0.2) is False
            assert worker._run_thread is not None
        finally:
            release.set()
        assert worker.close(timeout=15) is True
        assert worker.is_closed()


@test
def test_012_register_only_marks_on_success(server: Server) -> None:
    """A failed RegisterWorker leaves _registered_generation stale so next poll retries."""
    reg_attempts = {"n": 0}

    def on_request(cmd: str, _payload: Dict[str, Any]) -> Any:
        if cmd == "RegisterWorker":
            reg_attempts["n"] += 1
            if reg_attempts["n"] == 1:
                return ("reply", {"ok": False, "error": "register rejected"})
        return "forward"

    with RealTcpProxy(server.port, on_request=on_request) as proxy:
        worker = Worker(
            unique_name("q"), lambda j: None, host="127.0.0.1", port=proxy.port, autorun=False
        )
        try:
            worker.connection.connect()
            worker._register()
            assert worker._registered_generation == -1
            worker._register()
            assert worker._registered_generation == worker.connection.generation
            assert reg_attempts["n"] == 2
        finally:
            worker.close(timeout=2)


@test
def test_012_not_found_narrowing_rethrows_connection_errors(server: Server) -> None:
    """Lookups map only 'not found' CommandError to None; connection loss propagates."""
    proxy = RealTcpProxy(server.port)
    q = Queue(unique_name("nf"), host="127.0.0.1", port=proxy.port, connect_timeout=1.0)
    try:
        assert q.get_job("missing-id-nf") is None
        assert q.get_job_scheduler("missing-sched-nf") is None

        proxy.close()
        for probe in (
            lambda: q.get_job("x"),
            lambda: q.get_job_by_custom_id("x"),
            lambda: q.get_job_scheduler("x"),
        ):
            raised = False
            try:
                probe()
            except ConnectionClosedError:
                raised = True
            assert raised
    finally:
        q.close()
        proxy.close()


@test
def test_012_scheduler_template_priority_and_dedup_top_level(server: Server) -> None:
    """Template priority/dedup travel as top-level Cron fields."""
    name = unique_name("cron111")
    sched = f"sched-{name}"
    q = Queue(name, port=server.port)
    try:
        q.pause()
        q.upsert_job_scheduler(
            sched,
            {"every": 60000, "immediately": True},
            {
                "name": "tick",
                "data": {"n": 1},
                "opts": {"priority": 7, "deduplication": {"id": f"dedup-{name}"}},
            },
        )
        assert wait_until(lambda: len(q.get_jobs()) >= 1, 15)
        job = q.get_jobs()[0]
        assert job.priority == 7
        assert job.raw.get("uniqueKey") == f"dedup-{name}"
    finally:
        q.remove_job_scheduler(sched)
        q.obliterate()
        q.close()


@test
def test_012_move_to_failed_persists_stack_and_unrecoverable(server: Server) -> None:
    """move_job_to_failed(exc) persists stack and unrecoverable flag."""
    name = unique_name("mtf")
    q = Queue(name, port=server.port)
    try:
        job = q.add("t", {}, attempts=5, backoff=50)
        pulled = q.connection.call({"cmd": "PULL", "queue": name, "owner": "e2e", "timeout": 1000})
        assert pulled.get("job")
        try:
            raise UnrecoverableError("terminal boom")
        except UnrecoverableError as exc:
            q.move_job_to_failed(job.id, exc, token=pulled.get("token"))
        assert wait_until(lambda: q.get_state(job.id) == "failed", 15)
        fetched = q.get_job(job.id)
        assert fetched is not None and fetched.stacktrace
        assert any("terminal boom" in line or "UnrecoverableError" in line for line in fetched.stacktrace)
    finally:
        q.obliterate()
        q.close()


@test
def test_012_ack_batcher_settles_error_per_job(server: Server) -> None:
    """When ACKB fails, every buffered item settles once with the error."""

    def on_request(cmd: str, _payload: Dict[str, Any]) -> Any:
        if cmd in ("ACKB", "ACK"):
            return ("reply", {"ok": False, "error": "boom"})
        return "forward"

    with RealTcpProxy(server.port, on_request=on_request) as proxy:
        conn = Connection(host="127.0.0.1", port=proxy.port)
        batcher = AckBatcher(conn, max_size=10, max_delay_ms=60000)
        try:
            conn.connect()
            settled: list = []
            batcher.add(AckItem("1", "t1", None, lambda err, _applied: settled.append(err)))

            def throwing_callback(err: Optional[BaseException], _applied: bool) -> None:
                settled.append(err)
                raise RuntimeError("listener boom")

            batcher.add(AckItem("2", "t2", None, throwing_callback))
            batcher.add(AckItem("3", "t3", {"r": 1}, lambda err, _applied: settled.append(err)))
            batcher.flush()
            assert len(settled) == 3
            assert all(isinstance(err, CommandError) for err in settled)
            batcher.flush()
            assert len(settled) == 3
        finally:
            batcher.close(force=True)
            conn.close()
