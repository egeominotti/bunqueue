"""Broker-free RED->GREEN regressions for transport, framing, and connection lifecycle."""

from __future__ import annotations

import socket
import struct
import threading
import time
from typing import Any, Dict, List

import msgpack

from bunqueue import CommandError, CommandTimeoutError, Connection, ConnectionClosedError, Queue
from bunqueue.errors import SerializationError
from bunqueue.job import Job
from bunqueue.transport import encode_command
from bunqueue.wire import _js_safe


def _raises(exc_type: Any, fn: Any, match: str = "") -> None:
    try:
        fn()
    except exc_type as exc:
        if match and match not in str(exc):
            raise AssertionError(f"{match!r} not in {str(exc)!r}") from exc
        return
    raise AssertionError(f"expected {exc_type}")


def _pack_frame(payload: bytes) -> bytes:
    return struct.pack(">I", len(payload)) + payload


def test_ext0_decodes_as_none_while_other_ext_preserved() -> None:
    from concurrent.futures import Future

    conn = Connection()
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


def test_encode_and_callers_preserve_explicit_none_data_and_result() -> None:
    frame = encode_command({"cmd": "PUSH", "queue": "q", "name": "n", "data": None}, "1")
    decoded = msgpack.unpackb(frame[4:], raw=False)
    assert "data" in decoded and decoded["data"] is None

    frame_ack = encode_command({"cmd": "ACK", "id": "1", "result": None}, "2")
    decoded_ack = msgpack.unpackb(frame_ack[4:], raw=False)
    assert "result" in decoded_ack and decoded_ack["result"] is None

    sent: List[Dict[str, Any]] = []

    class RecConn:
        def call(self, cmd: Dict[str, Any], timeout: Any = None) -> Dict[str, Any]:
            sent.append(cmd)
            return {"ok": True, "id": "j1"}

    conn = RecConn()
    q = Queue("q", connection=conn)  # type: ignore[arg-type]
    q.update_job_data("j1", None)
    Job({"id": "j1", "queue": "q"}, conn).update_data(None)  # type: ignore[arg-type]
    q.upsert_job_scheduler("s1", {"every": 1000}, {"name": "j", "data": None})
    q.move_job_to_completed("j1", None, token="tok")
    q.move_job_to_completed("j1", token="tok")

    assert "data" in sent[0] and sent[0]["data"] is None
    assert "data" in sent[1] and sent[1]["data"] is None
    assert "data" in sent[2] and sent[2]["data"] is None
    assert "result" in sent[3] and sent[3]["result"] is None
    assert "result" not in sent[4]


def test_js_safe_rejects_integers_beyond_2_pow_53() -> None:
    assert _js_safe(2**53) == float(2**53)
    assert _js_safe(-(2**53)) == float(-(2**53))
    _raises(SerializationError, lambda: _js_safe(2**53 + 1))
    _raises(SerializationError, lambda: _js_safe(-(2**53 + 1)))


def test_auth_barrier_never_publishes_unauthenticated_socket() -> None:
    """While Auth is in-flight, self._sock must stay None and concurrent callers
    must never write a command ahead of Auth."""
    srv = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    srv.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    srv.bind(("127.0.0.1", 0))
    srv.listen(4)
    port = srv.getsockname()[1]
    seen_cmds: List[str] = []
    auth_received = threading.Event()
    release_auth = threading.Event()
    observed_sock_during_auth: List[Any] = []

    def server_loop() -> None:
        peer, _ = srv.accept()
        try:
            buf = bytearray()
            while True:
                chunk = peer.recv(4096)
                if not chunk:
                    return
                buf.extend(chunk)
                while len(buf) >= 4:
                    (n,) = struct.unpack_from(">I", buf)
                    if len(buf) < 4 + n:
                        break
                    msg = msgpack.unpackb(bytes(buf[4 : 4 + n]), raw=False)
                    del buf[: 4 + n]
                    seen_cmds.append(msg["cmd"])
                    if msg["cmd"] == "Auth":
                        auth_received.set()
                        release_auth.wait(5)
                    reply = msgpack.packb({"ok": True, "reqId": msg["reqId"]}, use_bin_type=True)
                    peer.sendall(_pack_frame(reply))
        finally:
            peer.close()

    t_srv = threading.Thread(target=server_loop, daemon=True)
    t_srv.start()
    conn = Connection(host="127.0.0.1", port=port, token="tok", command_timeout=5.0)
    try:
        t_conn = threading.Thread(target=conn.connect, daemon=True)
        t_conn.start()
        assert auth_received.wait(3), "server never received Auth"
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
        srv.close()


def test_scoped_teardown_ignores_stale_generation_and_socket() -> None:
    """Stale _teardown or _note_timeout from gen 1 must never kill gen 2."""

    class FakeSock:
        def __init__(self) -> None:
            self.shut = False

        def shutdown(self, _how: int) -> None:
            self.shut = True

        def close(self) -> None:
            pass

    conn = Connection()
    sock1, sock2 = FakeSock(), FakeSock()
    conn._sock = sock2  # type: ignore[assignment]
    conn._connected = True
    conn._generation = 2
    conn._teardown(expected_sock=sock1, expected_gen=1)  # type: ignore[arg-type]
    assert conn.connected and conn._sock is sock2 and not sock2.shut
    for _ in range(5):
        conn._note_timeout(1)
    assert conn.connected and conn._sock is sock2 and not sock2.shut
    conn.close()


def test_connect_closes_raw_socket_if_setsockopt_or_ssl_context_fails() -> None:
    srv = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    srv.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    srv.bind(("127.0.0.1", 0))
    srv.listen(2)
    port = srv.getsockname()[1]
    created: List[socket.socket] = []
    real_create = socket.create_connection

    def tracking_create(*args: Any, **kwargs: Any) -> socket.socket:
        s = real_create(*args, **kwargs)
        created.append(s)
        return s

    import bunqueue.connection_lifecycle as lc

    real_ssl = lc._build_ssl_context
    socket.create_connection = tracking_create  # type: ignore[assignment]
    lc._build_ssl_context = lambda *_a: (_ for _ in ()).throw(ValueError("bad ca"))  # type: ignore[assignment]
    conn = Connection(host="127.0.0.1", port=port, tls={"ca_file": "/nope"})
    try:
        _raises(ValueError, conn.connect, "bad ca")
        assert len(created) == 1
        assert created[0].fileno() == -1, "raw socket leaked when _build_ssl_context failed"
    finally:
        socket.create_connection = real_create  # type: ignore[assignment]
        lc._build_ssl_context = real_ssl  # type: ignore[assignment]
        conn.close()
        srv.close()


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
