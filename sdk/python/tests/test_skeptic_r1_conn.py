"""RED->GREEN regressions for Skeptic R1 connection findings (#3 TOCTOU, #4 AB-BA)."""

from __future__ import annotations

import socket
import threading
import time
from typing import Any, Dict, List

from bunqueue import CommandTimeoutError, Connection, ConnectionClosedError
from bunqueue.socket_io import TlsSocketState
from tests.harness import Server
from tests.real_tcp_proxy import RealTcpProxy


def _capture(fn: Any, out: List[BaseException]) -> None:
    try:
        fn()
    except BaseException as exc:  # noqa: BLE001
        out.append(exc)


def test_close_toctou_connecting_sock_and_atomic_auth_target() -> None:
    """Finding #3: close() reads _connecting_sock and _auth_target once (no AttributeError)."""
    # 1) Atomic _auth_target tuple (no split _auth_sock / _auth_tls_state TOCTOU)
    c_shape = Connection()
    assert hasattr(c_shape, "_auth_target"), "Connection must store atomic _auth_target tuple"
    assert not hasattr(c_shape, "_auth_sock") and not hasattr(c_shape, "_auth_tls_state")

    auth_srv = Server(extra_env={"AUTH_TOKENS": "tok"}).start()
    try:
        # 2) Live close() while real Auth is in flight (_auth_target holds real OS socket)
        auth_seen = threading.Event()

        def hold_auth(cmd: str, _payload: Dict[str, Any]) -> str:
            if cmd == "Auth":
                auth_seen.set()
                return "hold"
            return "forward"

        with RealTcpProxy(auth_srv.port, on_request=hold_auth) as hold_proxy:
            c1 = Connection(host="127.0.0.1", port=hold_proxy.port, token="tok", command_timeout=5.0)
            errs1: List[BaseException] = []
            t1 = threading.Thread(target=lambda: _capture(c1.connect, errs1), daemon=True)
            t1.start()
            try:
                assert auth_seen.wait(3.0), "Auth never reached proxy"
                t0 = time.monotonic()
                c1.close()
                t1.join(timeout=2.0)
                assert not t1.is_alive() and time.monotonic() - t0 < 1.5
                assert len(errs1) == 1 and isinstance(errs1[0], ConnectionClosedError), errs1
                assert not c1.connected and c1._sock is None and c1._auth_target is None
            finally:
                c1.close()

        # 3) Real concurrent connect() vs close() races across delayed Auth proxy
        with RealTcpProxy(
            auth_srv.port,
            on_request=lambda cmd, _p: ("delay", 0.015) if cmd == "Auth" else "forward",
        ) as delay_proxy:
            race_errors: List[BaseException] = []
            for idx in range(12):
                conn = Connection(
                    host="127.0.0.1", port=delay_proxy.port, token="tok", command_timeout=5.0
                )
                connect_errs: List[BaseException] = []
                tc = threading.Thread(target=lambda c=conn, e=connect_errs: _capture(c.connect, e), daemon=True)
                tc.start()
                time.sleep(0.001 * (idx % 6))
                try:
                    conn.close()
                except BaseException as exc:  # noqa: BLE001
                    race_errors.append(exc)
                tc.join(timeout=3.0)
                assert not tc.is_alive(), f"connect() hung during concurrent close (iter {idx})"
                for exc in connect_errs:
                    if not isinstance(exc, ConnectionClosedError):
                        race_errors.append(exc)
                assert not conn.connected and conn._sock is None
                assert conn._connecting_sock is None and conn._auth_target is None
            assert race_errors == [], f"concurrent connect/close raised: {race_errors}"
    finally:
        auth_srv.stop()

    # 4) High-frequency toggle stress with real OS socketpair() + real TlsSocketState: 0 AttributeError
    c4 = Connection()
    sa, sb = socket.socketpair()
    stop = threading.Event()
    errors: List[BaseException] = []

    def toggler() -> None:
        ts = TlsSocketState()
        while not stop.is_set():
            c4._connecting_sock = sa
            c4._auth_target = (sa, ts)
            c4._connecting_sock = None
            c4._auth_target = None

    t = threading.Thread(target=toggler, daemon=True)
    t.start()
    try:
        for _ in range(200):
            try:
                c4.close()
            except BaseException as exc:  # noqa: BLE001
                errors.append(exc)
    finally:
        stop.set()
        t.join(2)
        sa.close()
        sb.close()
    assert errors == [], f"concurrent close() raised: {errors}"


def test_no_abba_deadlock_and_telemetry_outside_write_lock() -> None:
    """Finding #4: _teardown() and telemetry run outside _write_lock; no AB-BA with connect()."""
    # 1) Real kernel WriteTimeoutError(wrote_any=True) and BrokenPipeError (OSError) via real socketpairs:
    #    both _teardown() ("disconnect") and _send() ("command_timeout"/"error") telemetry run outside locks.
    lock_states: List[tuple] = []
    conn = Connection(
        command_timeout=0.08,
        on_telemetry=lambda ev: lock_states.append(
            (ev["type"], conn._write_lock.locked(), conn._conn_lock._is_owned())  # type: ignore[attr-defined]
        ),
    )

    # Case A: Peer never reads -> small SO_SNDBUF + 4 MiB frame -> real WriteTimeoutError(wrote_any=True)
    sa1, sb1 = socket.socketpair()
    try:
        try:
            sa1.setsockopt(socket.SOL_SOCKET, socket.SO_SNDBUF, 8192)
        except OSError:
            pass
        conn._sock = sa1
        conn._connected = True
        conn._generation = 1
        try:
            conn._send({"cmd": "PUSH", "queue": "wt-test", "data": "x" * (4 * 1024 * 1024)}, timeout=0.08)
            raise AssertionError("expected CommandTimeoutError on stalled socket write")
        except CommandTimeoutError:
            pass
        assert not conn.connected and conn._sock is None
    finally:
        sa1.close()
        sb1.close()

    # Case B: Peer closed before write -> real BrokenPipeError / OSError on sendall()
    sa2, sb2 = socket.socketpair()
    sb2.close()
    try:
        conn._sock = sa2
        conn._connected = True
        conn._generation = 2
        try:
            conn._send({"cmd": "Ping"}, timeout=None)
            raise AssertionError("expected ConnectionClosedError on closed peer socket")
        except ConnectionClosedError:
            pass
        assert not conn.connected and conn._sock is None
    finally:
        sa2.close()

    event_types = [ev_type for ev_type, _, _ in lock_states]
    assert event_types.count("disconnect") >= 2, lock_states
    assert "command_timeout" in event_types and "error" in event_types, lock_states
    assert all(not wl and not cl for _, wl, cl in lock_states), lock_states

    # 2) Live AB-BA deadlock repro: real Server(AUTH_TOKENS="tok") connect() + blocked real socket write
    auth_srv = Server(extra_env={"AUTH_TOKENS": "tok"}).start()
    sa3, sb3 = socket.socketpair()
    try:
        try:
            sa3.setsockopt(socket.SOL_SOCKET, socket.SO_SNDBUF, 8192)
        except OSError:
            pass
        tel_locks: List[tuple] = []
        c = Connection(
            host="127.0.0.1",
            port=auth_srv.port,
            token="tok",
            command_timeout=None,
            on_telemetry=lambda ev: tel_locks.append(
                (ev["type"], c._write_lock.locked(), c._conn_lock._is_owned())  # type: ignore[attr-defined]
            ),
        )
        c._sock = sa3
        c._connected, c._generation = True, 1
        errs_a: List[BaseException] = []
        errs_b: List[BaseException] = []

        def thread_b_send() -> None:
            try:
                c._send({"cmd": "PUSH", "queue": "abba", "data": "x" * (4 * 1024 * 1024)})
            except ConnectionClosedError:
                pass
            except BaseException as exc:  # noqa: BLE001
                errs_b.append(exc)

        def thread_a_connect() -> None:
            try:
                c.connect()
            except BaseException as exc:  # noqa: BLE001
                errs_a.append(exc)

        tb = threading.Thread(target=thread_b_send, daemon=True)
        tb.start()
        try:
            deadline = time.monotonic() + 2.0
            while not c._write_lock.locked() and time.monotonic() < deadline:
                time.sleep(0.005)
            assert c._write_lock.locked(), "Thread B never entered _write_lock"
            with c._conn_lock:
                c._connected, c._sock = False, None
            ta = threading.Thread(target=thread_a_connect, daemon=True)
            ta.start()
            # Give Thread A time to dial real auth_srv and block on _write_lock inside _authenticate()
            time.sleep(0.1)
            # Closing real OS peer wakes Thread B's blocked sendall() with real BrokenPipeError
            sb3.close()
            ta.join(timeout=3.0)
            tb.join(timeout=3.0)
            assert not ta.is_alive() and not tb.is_alive(), (
                "AB-BA deadlock between _conn_lock and _write_lock!"
            )
            assert not errs_a and not errs_b, f"errs_a={errs_a}, errs_b={errs_b}"
            assert c.connected and c.ping() is True
            assert tel_locks and all(not wl and not cl for _, wl, cl in tel_locks), tel_locks
        finally:
            try:
                sb3.close()
            except OSError:
                pass
            c.close()
    finally:
        try:
            sa3.close()
        except OSError:
            pass
        try:
            sb3.close()
        except OSError:
            pass
        auth_srv.stop()
