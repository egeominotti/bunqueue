"""RED->GREEN regressions for transport, framing, and connection lifecycle against real broker."""

from __future__ import annotations

import os
import socket
import threading
import time
from typing import Any, Dict, List

import msgpack

from bunqueue import CommandTimeoutError, Connection, ConnectionClosedError, Queue
from bunqueue.errors import SerializationError
from bunqueue.job import Job
from bunqueue.transport import encode_command
from bunqueue.wire import _js_safe
from tests.harness import Server
from tests.real_tcp_proxy import RealTcpProxy, shared_server, unique_queue


def _raises(exc_type: Any, fn: Any, match: str = "") -> None:
    try:
        fn()
    except exc_type as exc:
        if match and match not in str(exc):
            raise AssertionError(f"{match!r} not in {str(exc)!r}") from exc
        return
    raise AssertionError(f"expected {exc_type}")


def _fd_count() -> int:
    for path in ("/dev/fd", "/proc/self/fd"):
        if os.path.isdir(path):
            return len(os.listdir(path))
    return -1


def test_ext0_decodes_as_none_while_other_ext_preserved() -> None:
    from concurrent.futures import Future

    conn = Connection()
    try:
        raw_msg = msgpack.packb(
            {
                "ok": True,
                "reqId": "1",
                "result": msgpack.ExtType(0, b""),
                "nested": {"undef": msgpack.ExtType(0, b""), "other": msgpack.ExtType(5, b"abc")},
            },
            use_bin_type=True,
        )
        fut: Future = Future()
        conn._pending["1"] = fut
        conn._dispatch(raw_msg)
        msg = fut.result(timeout=1)
        assert msg["result"] is None and msg["nested"]["undef"] is None
        assert isinstance(msg["nested"]["other"], msgpack.ExtType) and msg["nested"]["other"].code == 5
    finally:
        conn.close()


def test_encode_and_callers_preserve_explicit_none_data_and_result() -> None:
    frame = encode_command({"cmd": "PUSH", "queue": "q", "name": "n", "data": None}, "1")
    decoded = msgpack.unpackb(frame[4:], raw=False)
    assert "data" in decoded and decoded["data"] is None

    frame_ack = encode_command({"cmd": "ACK", "id": "1", "result": None}, "2")
    decoded_ack = msgpack.unpackb(frame_ack[4:], raw=False)
    assert "result" in decoded_ack and decoded_ack["result"] is None

    srv = shared_server()
    qname = unique_queue("none-wire")
    sched_id = unique_queue("sched-none")
    with RealTcpProxy(srv.port) as proxy:
        q = Queue(qname, host="127.0.0.1", port=proxy.port)
        try:
            j1 = q.add("j1", {"a": 1})
            j2 = q.add("j2", {"a": 2})
            pulled = q.connection.call(
                {
                    "cmd": "PULLB",
                    "queue": qname,
                    "count": 2,
                    "timeout": 1000,
                    "owner": "w-none",
                    "lockTtl": 30000,
                }
            )
            by_id = {str(raw["id"]): str(tok) for raw, tok in zip(pulled["jobs"], pulled["tokens"])}
            with proxy._lock:
                proxy.commands.clear()

            q.update_job_data(j1.id, None)
            Job({"id": j1.id, "queue": qname}, q.connection).update_data(None)
            q.upsert_job_scheduler(sched_id, {"every": 60_000}, {"name": "j", "data": None})
            q.move_job_to_completed(j1.id, None, token=by_id[j1.id])
            q.move_job_to_completed(j2.id, token=by_id[j2.id])

            with proxy._lock:
                sent = list(proxy.commands)
            assert "data" in sent[0] and sent[0]["data"] is None
            assert "data" in sent[1] and sent[1]["data"] is None
            assert "data" in sent[2] and sent[2]["data"] is None
            assert "result" in sent[3] and sent[3]["result"] is None
            assert "result" not in sent[4]
        finally:
            try:
                q.remove_job_scheduler(sched_id)
            except Exception:  # noqa: BLE001
                pass
            q.close()


def test_js_safe_rejects_integers_beyond_2_pow_53() -> None:
    assert _js_safe(2**53) == float(2**53)
    assert _js_safe(-(2**53)) == float(-(2**53))
    _raises(SerializationError, lambda: _js_safe(2**53 + 1))
    _raises(SerializationError, lambda: _js_safe(-(2**53 + 1)))


def test_auth_barrier_never_publishes_unauthenticated_socket() -> None:
    """While Auth is in-flight, self._sock must stay None and concurrent callers
    must never write a command ahead of Auth."""
    auth_srv = Server(extra_env={"AUTH_TOKENS": "tok"}).start()
    seen_cmds: List[str] = []
    auth_received = threading.Event()
    release_auth = threading.Event()
    observed_sock_during_auth: List[Any] = []

    def on_request(cmd: str, _payload: Dict[str, Any]) -> str:
        seen_cmds.append(cmd)
        if cmd == "Auth":
            auth_received.set()
            release_auth.wait(5)
        return "forward"

    try:
        with RealTcpProxy(auth_srv.port, on_request=on_request) as proxy:
            conn = Connection(host="127.0.0.1", port=proxy.port, token="tok", command_timeout=5.0)
            try:
                t_conn = threading.Thread(target=conn.connect, daemon=True)
                t_conn.start()
                assert auth_received.wait(3), "proxy never received Auth"
                observed_sock_during_auth.append(conn._sock)
                # Concurrent caller during Auth must block behind the barrier, never
                # writing Ping ahead of Auth onto the unauthenticated socket.
                ping_done = threading.Event()
                ping_err: List[BaseException] = []

                def concurrent_ping() -> None:
                    try:
                        conn._send({"cmd": "Ping"})
                    except BaseException as exc:  # noqa: BLE001
                        ping_err.append(exc)
                    finally:
                        ping_done.set()

                t_ping = threading.Thread(target=concurrent_ping, daemon=True)
                t_ping.start()
                time.sleep(0.05)
                assert seen_cmds == ["Auth"], f"Ping raced ahead of Auth: {seen_cmds}"
                assert not ping_done.is_set(), "concurrent caller bypassed Auth barrier"
                release_auth.set()
                t_conn.join(5)
                t_ping.join(5)
                assert conn.connected
                assert not ping_err, ping_err
                assert observed_sock_during_auth == [None], "socket published before Auth completed"
                assert seen_cmds == ["Auth", "Ping"], seen_cmds
            finally:
                release_auth.set()
                conn.close()
    finally:
        auth_srv.stop()


def test_scoped_teardown_ignores_stale_generation_and_socket() -> None:
    """Stale _teardown or _note_timeout from gen 1 must never kill gen 2."""
    srv = shared_server()
    conn = Connection(host="127.0.0.1", port=srv.port, command_timeout=5.0)
    try:
        conn.connect()
        sock1 = conn._sock
        assert conn.generation == 1 and sock1 is not None
        conn._teardown()
        conn.connect()
        sock2 = conn._sock
        assert conn.generation == 2 and sock2 is not None and sock2 is not sock1

        conn._teardown(expected_sock=sock1, expected_gen=1)
        assert conn.connected and conn._sock is sock2
        for _ in range(5):
            conn._note_timeout(1)
        assert conn.connected and conn._sock is sock2
        assert conn.ping() is True
    finally:
        conn.close()


def test_connect_closes_raw_socket_if_setsockopt_or_ssl_context_fails() -> None:
    srv = shared_server()
    # Warm up so any lazy stdlib/OpenSSL descriptors are already open before counting FDs.
    warm = Connection(host="127.0.0.1", port=srv.port, tls={"bad_opt": True})
    try:
        _raises(ValueError, warm.connect, "unknown")
    finally:
        warm.close()

    before = _fd_count()
    for _ in range(15):
        conn = Connection(host="127.0.0.1", port=srv.port, tls={"bad_opt": True})
        try:
            _raises(ValueError, conn.connect, "unknown")
            assert conn._connecting_sock is None
            assert not conn.connected and conn._sock is None
        finally:
            conn.close()
    after = _fd_count()
    if before >= 0:
        assert after <= before + 2, f"raw socket FD leaked when _build_ssl_context failed: {before} -> {after}"


def test_sendall_timeout_does_not_hang_on_stalled_peer() -> None:
    """Writing a large frame to a peer that never reads must time out promptly."""
    a, b = socket.socketpair()
    conn = Connection(command_timeout=0.3)
    try:
        # Shrink buffers so the kernel send buffer fills rapidly.
        a.setsockopt(socket.SOL_SOCKET, socket.SO_SNDBUF, 4096)
        b.setsockopt(socket.SOL_SOCKET, socket.SO_RCVBUF, 4096)
        conn._sock = a
        conn._connected = True
        conn._generation = 1
        started = time.monotonic()
        _raises(
            (CommandTimeoutError, ConnectionClosedError),
            lambda: conn._send({"cmd": "PUSH", "queue": "q", "name": "n", "data": "x" * (2 * 1024 * 1024)}),
        )
        elapsed = time.monotonic() - started
        assert elapsed < 2.0, f"sendall hung for {elapsed:.2f}s"
        assert not conn.connected, "stalled write must tear down the connection"
    finally:
        conn.close()
        a.close()
        b.close()
