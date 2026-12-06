"""RED->GREEN regressions for ConnectionLifecycle, _send() timeouts, SO_SNDTIMEO, and Queue/Admin."""

from __future__ import annotations

import errno
import socket
import struct
import threading
import time
from typing import Any, Dict, List

import msgpack

from bunqueue import AuthError, CommandError, CommandTimeoutError, Connection, ConnectionClosedError, Queue
from bunqueue.transport import _set_send_timeout


def _raises(exc_type: Any, fn: Any, match: str = "") -> None:
    try:
        fn()
    except exc_type as exc:
        if match and match not in str(exc):
            raise AssertionError(f"{match!r} not in {str(exc)!r}") from exc
        return
    raise AssertionError(f"expected {exc_type}")


def _pack(payload: bytes) -> bytes:
    return struct.pack(">I", len(payload)) + payload


def test_telemetry_reentrant_close_and_call_do_not_deadlock_or_leak() -> None:
    srv = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    srv.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    srv.bind(("127.0.0.1", 0))
    srv.listen(4)
    port = srv.getsockname()[1]
    peers: List[socket.socket] = []

    def accept_loop() -> None:
        while True:
            try:
                peer, _ = srv.accept()
            except OSError:
                return
            peers.append(peer)

    threading.Thread(target=accept_loop, daemon=True).start()
    seen: List[str] = []
    conn_holder: List[Connection] = []

    def on_tel(ev: Dict[str, Any]) -> None:
        seen.append(ev["type"])
        if ev["type"] == "connect":
            # Must not deadlock or run while _conn_lock is held
            assert conn_holder[0]._conn_lock._is_owned() is False  # type: ignore[attr-defined]
            conn_holder[0].close()

    conn = Connection(host="127.0.0.1", port=port, on_telemetry=on_tel)
    conn_holder.append(conn)
    try:
        conn.connect()
        assert "connect" in seen and "disconnect" in seen
        assert not conn.connected and conn._sock is None
    finally:
        conn.close()
        for p in peers:
            p.close()
        srv.close()


def test_wrap_socket_value_error_closes_raw_fd() -> None:
    srv = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    srv.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    srv.bind(("127.0.0.1", 0))
    srv.listen(2)
    port = srv.getsockname()[1]
    created: List[socket.socket] = []
    real_create = socket.create_connection

    def track_create(*a: Any, **kw: Any) -> socket.socket:
        s = real_create(*a, **kw)
        created.append(s)
        return s

    class BadCtx:
        def wrap_socket(self, sock: socket.socket, **_kw: Any) -> socket.socket:
            raise ValueError("check_hostname requires server_hostname")

    import bunqueue.connection_lifecycle as lc

    real_ssl = lc._build_ssl_context
    socket.create_connection = track_create  # type: ignore[assignment]
    lc._build_ssl_context = lambda *_a: BadCtx()  # type: ignore[assignment,return-value]
    conn = Connection(host="127.0.0.1", port=port, tls=True)
    try:
        _raises(ValueError, conn.connect, "server_hostname")
        assert len(created) == 1 and created[0].fileno() == -1, "raw FD leaked on wrap_socket ValueError"
    finally:
        socket.create_connection = real_create  # type: ignore[assignment]
        lc._build_ssl_context = real_ssl  # type: ignore[assignment]
        conn.close()
        srv.close()


def test_auth_failure_triggers_backoff_and_close_interrupts_hung_auth() -> None:
    srv = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    srv.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    srv.bind(("127.0.0.1", 0))
    srv.listen(4)
    port = srv.getsockname()[1]
    mode = {"hang": False}
    auth_seen = threading.Event()
    peers: List[socket.socket] = []

    def serve() -> None:
        while True:
            try:
                peer, _ = srv.accept()
            except OSError:
                return
            peers.append(peer)
            buf = bytearray()
            try:
                chunk = peer.recv(4096)
                if not chunk:
                    continue
                buf.extend(chunk)
                if len(buf) >= 4:
                    (n,) = struct.unpack_from(">I", buf)
                    msg = msgpack.unpackb(bytes(buf[4 : 4 + n]), raw=False)
                    if mode["hang"]:
                        auth_seen.set()
                        time.sleep(5.0)
                    else:
                        rep = msgpack.packb(
                            {"ok": False, "error": "Invalid token", "reqId": msg["reqId"]},
                            use_bin_type=True,
                        )
                        peer.sendall(_pack(rep))
            except OSError:
                pass

    threading.Thread(target=serve, daemon=True).start()
    conn = Connection(host="127.0.0.1", port=port, token="bad", command_timeout=5.0)
    try:
        _raises(AuthError, conn.connect)
        assert conn._failed_attempts == 1 and conn._next_attempt_at > time.monotonic()
        _raises(ConnectionClosedError, conn.connect, "retry in")
    finally:
        conn.close()

    mode["hang"] = True
    conn2 = Connection(host="127.0.0.1", port=port, token="tok", command_timeout=30.0)
    errs: List[BaseException] = []
    t = threading.Thread(target=lambda: _capture(conn2.connect, errs), daemon=True)
    t.start()
    try:
        assert auth_seen.wait(3)
        t0 = time.monotonic()
        conn2.close()
        t.join(2)
        assert not t.is_alive() and time.monotonic() - t0 < 1.5
        assert conn2._reader_thread is None or not conn2._reader_thread.is_alive()
    finally:
        conn2.close()
        for p in peers:
            p.close()
        srv.close()


def _capture(fn: Any, out: List[BaseException]) -> None:
    try:
        fn()
    except BaseException as exc:  # noqa: BLE001
        out.append(exc)


def test_write_lock_timeout_keeps_healthy_socket_and_portable_sndtimeo() -> None:
    a, b = socket.socketpair()
    conn = Connection(command_timeout=0.1)
    conn._sock = a
    conn._connected = True
    conn._generation = 1
    try:
        held = threading.Event()
        release = threading.Event()

        def hold_lock() -> None:
            with conn._write_lock:
                held.set()
                release.wait(0.4)

        holder = threading.Thread(target=hold_lock, daemon=True)
        holder.start()
        assert held.wait(2)
        t0 = time.monotonic()
        try:
            _raises(CommandTimeoutError, lambda: conn._send({"cmd": "Ping"}, timeout=0.05))
        finally:
            release.set()
            holder.join(2)
        assert time.monotonic() - t0 < 0.35, "write_lock wait ignored command deadline"
        assert conn.connected and conn._sock is a, "0-byte write-lock timeout tore down healthy socket"
        assert not conn._pending and not conn._pending_gen
    finally:
        conn.close()
        a.close()
        b.close()

    # Portable SO_SNDTIMEO falls back to "qq" when "ll" raises EINVAL
    seen_payloads: List[bytes] = []

    class Fake32BitSock:
        def setsockopt(self, _lvl: int, _opt: int, val: bytes) -> None:
            seen_payloads.append(val)
            if len(val) == struct.calcsize("ll") and struct.calcsize("ll") != struct.calcsize("qq"):
                raise OSError(errno.EINVAL, "EINVAL")

    _set_send_timeout(Fake32BitSock(), 1.5)  # type: ignore[arg-type]
    assert seen_payloads, "setsockopt not called"


def test_queue_add_bulk_validation_and_admin_repeat_ttl() -> None:
    sent: List[Dict[str, Any]] = []

    class RecConn:
        def call(self, cmd: Dict[str, Any], timeout: Any = None) -> Dict[str, Any]:
            sent.append(cmd)
            if cmd["cmd"] == "PUSHB":
                return {"ok": True, "ids": [None]}
            return {"ok": True}

    q = Queue("q", connection=RecConn())  # type: ignore[arg-type]
    _raises(TypeError, lambda: q.add_bulk(["not-a-dict"]))  # type: ignore[list-item]
    _raises((ValueError, KeyError), lambda: q.add_bulk([{"data": 1}]))
    _raises(CommandError, lambda: q.add_bulk([{"name": "t", "data": 1}]), "id")

    q.set_global_rate_limit(10, 5000, ttl=60000)
    assert sent[-1] == {"cmd": "RateLimit", "queue": "q", "limit": 10, "duration": 5000, "ttl": 60000}

    q.add_cron("c1", "*/5 * * * *", {"x": 1}, timezone="UTC")
    assert sent[-1]["timezone"] == "UTC"
    q.every("c2", 1000, {"x": 2}, timezone="Europe/Rome")
    assert sent[-1]["timezone"] == "Europe/Rome"
    _raises(ValueError, lambda: q.upsert_job_scheduler("c3", {"every": 1000, "bogus_key": True}), "unknown")
