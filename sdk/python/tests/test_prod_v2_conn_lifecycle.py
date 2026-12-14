"""RED->GREEN regressions for ConnectionLifecycle, _send() timeouts, SO_SNDTIMEO, and Queue/Admin."""

from __future__ import annotations

import os
import socket
import struct
import threading
import time
from typing import Any, Dict, List

from bunqueue import AuthError, CommandError, CommandTimeoutError, Connection, ConnectionClosedError, Queue
from bunqueue.socket_io import _timeval_candidates_ms
from bunqueue.transport import _set_send_timeout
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


def test_telemetry_reentrant_close_and_call_do_not_deadlock_or_leak() -> None:
    srv = shared_server()
    seen: List[str] = []
    conn_holder: List[Connection] = []

    def on_tel(ev: Dict[str, Any]) -> None:
        seen.append(ev["type"])
        if ev["type"] == "connect":
            # Must not deadlock or run while _conn_lock is held
            assert conn_holder[0]._conn_lock._is_owned() is False  # type: ignore[attr-defined]
            conn_holder[0].close()

    conn = Connection(host="127.0.0.1", port=srv.port, on_telemetry=on_tel)
    conn_holder.append(conn)
    try:
        conn.connect()
        assert "connect" in seen and "disconnect" in seen
        assert not conn.connected and conn._sock is None
    finally:
        conn.close()


def test_wrap_socket_value_error_closes_raw_fd() -> None:
    srv = shared_server()
    # Real ssl.SSLContext.wrap_socket(raw, server_hostname=None) raises ValueError
    # while dial_tcp(None, port) connects to loopback via POSIX getaddrinfo(NULL, port).
    warm = Connection(host=None, port=srv.port, tls=True)  # type: ignore[arg-type]
    try:
        _raises(ValueError, warm.connect, "server_hostname")
    finally:
        warm.close()

    before = _fd_count()
    for _ in range(15):
        conn = Connection(host=None, port=srv.port, tls=True)  # type: ignore[arg-type]
        try:
            _raises(ValueError, conn.connect, "server_hostname")
            assert conn._connecting_sock is None
            assert not conn.connected and conn._sock is None
        finally:
            conn.close()
    after = _fd_count()
    if before >= 0:
        assert after <= before + 2, f"raw FD leaked on wrap_socket ValueError: {before} -> {after}"


def test_auth_failure_triggers_backoff_and_close_interrupts_hung_auth() -> None:
    auth_srv = Server(extra_env={"AUTH_TOKENS": "secret-tok"}).start()
    mode = {"hang": False}
    auth_seen = threading.Event()

    def on_request(cmd: str, _payload: Dict[str, Any]) -> str:
        if cmd == "Auth" and mode["hang"]:
            auth_seen.set()
            return "hold"
        return "forward"

    try:
        with RealTcpProxy(auth_srv.port, on_request=on_request) as proxy:
            conn = Connection(host="127.0.0.1", port=proxy.port, token="bad", command_timeout=5.0)
            try:
                _raises(AuthError, conn.connect)
                assert conn._failed_attempts == 1 and conn._next_attempt_at > time.monotonic()
                _raises(ConnectionClosedError, conn.connect, "retry in")
            finally:
                conn.close()

            mode["hang"] = True
            conn2 = Connection(host="127.0.0.1", port=proxy.port, token="secret-tok", command_timeout=30.0)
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
    finally:
        auth_srv.stop()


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

        # Portable SO_SNDTIMEO applies cleanly to a real socket and caches candidates
        candidates = _timeval_candidates_ms(1500)
        assert candidates and all(isinstance(c, bytes) and len(c) > 0 for c in candidates)
        _set_send_timeout(a, 1.5)
        if hasattr(socket, "SO_SNDTIMEO"):
            raw_opt = a.getsockopt(socket.SOL_SOCKET, socket.SO_SNDTIMEO, struct.calcsize("ll"))
            sec, usec = struct.unpack("ll", raw_opt)
            assert (sec, usec) == (1, 500_000) or (sec == 1 and usec >= 400_000)
    finally:
        conn.close()
        a.close()
        b.close()


def test_queue_add_bulk_validation_and_admin_repeat_ttl() -> None:
    srv = shared_server()
    qname = unique_queue("admin-bulk")
    cron1 = unique_queue("c1")
    cron2 = unique_queue("c2")

    with RealTcpProxy(
        srv.port,
        on_request=lambda cmd, _p: ("reply", {"ok": True, "ids": [None]}) if cmd == "PUSHB" else "forward",
    ) as proxy_bad:
        q_bad = Queue(qname, host="127.0.0.1", port=proxy_bad.port)
        try:
            _raises(TypeError, lambda: q_bad.add_bulk(["not-a-dict"]))  # type: ignore[list-item]
            _raises((ValueError, KeyError), lambda: q_bad.add_bulk([{"data": 1}]))
            _raises(CommandError, lambda: q_bad.add_bulk([{"name": "t", "data": 1}]), "id")
        finally:
            q_bad.close()

    with RealTcpProxy(srv.port) as proxy:
        q = Queue(qname, host="127.0.0.1", port=proxy.port)
        try:
            q.set_global_rate_limit(10, 5000, ttl=60000)
            with proxy._lock:
                rl = {k: v for k, v in proxy.commands[-1].items() if k != "reqId"}
            assert rl == {"cmd": "RateLimit", "queue": qname, "limit": 10, "duration": 5000, "ttl": 60000}

            q.add_cron(cron1, "*/5 * * * *", {"x": 1}, timezone="UTC")
            with proxy._lock:
                assert proxy.commands[-1]["timezone"] == "UTC"
            q.every(cron2, 60_000, {"x": 2}, timezone="Europe/Rome")
            with proxy._lock:
                assert proxy.commands[-1]["timezone"] == "Europe/Rome"
            _raises(ValueError, lambda: q.upsert_job_scheduler("c3", {"every": 1000, "bogus_key": True}), "unknown")
        finally:
            for cid in (cron1, cron2):
                try:
                    q.remove_cron(cid)
                except Exception:  # noqa: BLE001
                    pass
            q.close()
