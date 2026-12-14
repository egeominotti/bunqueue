"""E2E repro tests for 0.1.1 audit fixes (shared-server cases)."""

from __future__ import annotations

import time

from harness import Server, test, unique_name, wait_until
from tests.real_tcp_proxy import RealTcpProxy

from bunqueue import Connection, FlowProducer, Queue, Worker
from bunqueue.errors import BunqueueError, CommandError, CommandTimeoutError, SerializationError


@test
def test_outgoing_frame_rejects_protocol_oversize(server: Server) -> None:
    """An oversized command must fail before it is registered or written."""
    import bunqueue.transport as transport_module

    original_limit = transport_module.MAX_FRAME_SIZE
    with RealTcpProxy(server.port) as proxy:
        conn = Connection(host="127.0.0.1", port=proxy.port, command_timeout=2.0)
        try:
            conn.connect()
            before_cmds = len(proxy.commands)
            transport_module.MAX_FRAME_SIZE = 32
            raised = False
            try:
                conn.call({"cmd": "Ping", "blob": "x" * 128})
            except SerializationError:
                raised = True
            assert raised, "oversized frame must raise SerializationError before write"
            assert not conn._pending, "rejected frame must not leak a pending future"
            assert len(proxy.commands) == before_cmds, "oversized frame reached the wire"
            transport_module.MAX_FRAME_SIZE = original_limit
            assert conn.ping() is True
        finally:
            transport_module.MAX_FRAME_SIZE = original_limit
            conn.close()


@test
def test_h1_addbulk_preserves_custom_id(server: Server) -> None:
    q = Queue(unique_name("h1"), port=server.port)
    try:
        q.add_bulk([{"name": "t", "data": {"x": 1}, "job_id": "cid-h1-xyz"}])
        found = wait_until(lambda: q.get_job_by_custom_id("cid-h1-xyz") is not None, 10)
        assert found, "add_bulk must preserve the custom job id (customId on PUSHB)"
        q.add_bulk([{"name": "t", "data": {"x": 2}, "job_id": "cid-h1-xyz"}])
        time.sleep(0.3)
        matches = [j for j in q.get_jobs() if j.custom_id == "cid-h1-xyz"]
        assert len(matches) <= 1, f"custom id must dedupe in bulk, got {len(matches)}"
    finally:
        q.obliterate()
        q.close()


@test
def test_h2_keepalive_enabled(server: Server) -> None:
    import socket

    q = Queue(unique_name("h2"), port=server.port)
    try:
        q.wait_until_ready()
        sock = q.connection._sock
        assert sock is not None, "socket must be open after connect"
        val = sock.getsockopt(socket.SOL_SOCKET, socket.SO_KEEPALIVE)
        assert val != 0, "SO_KEEPALIVE must be enabled to detect half-open links"
    finally:
        q.close()


@test
def test_h4_get_flow_not_found_returns_none(server: Server) -> None:
    flow = FlowProducer(port=server.port)
    try:
        assert flow.get_flow("does-not-exist-h4") is None
    finally:
        flow.close()


@test
def test_h4_get_flow_survives_removed_child(server: Server) -> None:
    name = unique_name("h4tree")
    q = Queue(name, port=server.port)
    flow = FlowProducer(port=server.port)
    try:
        q.pause()
        node = flow.add(
            {
                "name": "root",
                "queueName": name,
                "children": [{"name": "child", "queueName": name}],
            }
        )
        child_id = node.children[0].job.id
        q.remove(child_id)
        tree = flow.get_flow(node.job.id)
        assert tree is not None, "get_flow must return the partial tree"
    finally:
        q.obliterate()
        flow.close()
        q.close()


@test
def test_m1_wait_for_job_raises_on_timeout(server: Server) -> None:
    q = Queue(unique_name("m1"), port=server.port)
    try:
        job = q.add("t", {"x": 1})
        raised = False
        try:
            q.wait_for_job(job.id, timeout_ms=500)
        except BunqueueError:
            raised = True
        assert raised, "wait_for_job must raise on timeout, not silently return None"
    finally:
        q.obliterate()
        q.close()


@test
def test_m1_wait_for_job_failed_raises_command_error(server: Server) -> None:
    name = unique_name("m1f")
    q = Queue(name, port=server.port)

    def boom(_job: object) -> None:
        raise RuntimeError("processor boom")

    worker = Worker(name, boom, port=server.port, poll_timeout_ms=300)
    try:
        job = q.add("t", {"x": 1})
        assert wait_until(lambda: q.get_state(job.id) == "failed", 15)
        kind = None
        try:
            q.wait_for_job(job.id, timeout_ms=500)
        except CommandTimeoutError:
            kind = "timeout"
        except CommandError:
            kind = "failed"
        assert kind == "failed", f"failed job must raise CommandError, got {kind}"
    finally:
        worker.close(timeout=10)
        q.obliterate()
        q.close()
