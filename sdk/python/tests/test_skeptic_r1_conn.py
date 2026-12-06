"""RED->GREEN regressions for Skeptic R1 connection findings (#3 TOCTOU, #4 AB-BA)."""

from __future__ import annotations

import socket
import struct
import threading
import time
from typing import Any, Dict, List, Optional

import msgpack

from bunqueue import CommandTimeoutError, Connection, ConnectionClosedError
from bunqueue.socket_io import TlsSocketState
from bunqueue.transport import WriteTimeoutError


def _pack(payload: bytes) -> bytes:
    return struct.pack(">I", len(payload)) + payload


def test_close_toctou_connecting_sock_and_atomic_auth_target() -> None:
    """Finding #3: close() reads _connecting_sock and _auth_target once (no AttributeError)."""

    class FakeSock:
        def __init__(self) -> None:
            self.shut = 0

        def shutdown(self, _how: int) -> None:
            self.shut += 1

    # 1) Deterministic TOCTOU on _connecting_sock: socket on read 1, None on read 2
    class FlakyConnSock(Connection):
        def __init__(self) -> None:
            super().__init__()
            self._flaky_sock: Optional[FakeSock] = FakeSock()

        @property
        def _connecting_sock(self) -> Any:  # type: ignore[override]
            s = self._flaky_sock
            self._flaky_sock = None
            return s

        @_connecting_sock.setter
        def _connecting_sock(self, val: Any) -> None:
            self._flaky_sock = val

    c1 = FlakyConnSock()
    live1 = FakeSock()
    c1._sock = live1  # type: ignore[assignment]
    c1._connected = True
    c1.close()
    assert not c1.connected and c1._sock is None and live1.shut == 1

    # 2) Atomic _auth_target tuple (no split _auth_sock / _auth_tls_state TOCTOU)
    c2 = Connection()
    assert hasattr(c2, "_auth_target"), "Connection must store atomic _auth_target tuple"
    assert not hasattr(c2, "_auth_sock") and not hasattr(c2, "_auth_tls_state")

    class FlakyAuthTarget(Connection):
        def __init__(self) -> None:
            super().__init__()
            self._tls = TlsSocketState()
            self._sock_ref = FakeSock()
            self._flaky_target: Any = (self._sock_ref, self._tls)

        @property
        def _auth_target(self) -> Any:  # type: ignore[override]
            t = self._flaky_target
            self._flaky_target = None
            return t

        @_auth_target.setter
        def _auth_target(self, val: Any) -> None:
            self._flaky_target = val

    c3 = FlakyAuthTarget()
    live3 = FakeSock()
    c3._sock = live3  # type: ignore[assignment]
    c3._connected = True
    c3.close()
    assert c3._sock_ref.shut == 1 and c3._tls.closed.is_set()
    assert not c3.connected and live3.shut == 1

    # 3) Concurrent toggle stress: 0 AttributeError across 200 close() races
    c4 = Connection()
    stop = threading.Event()
    errors: List[BaseException] = []

    def toggler() -> None:
        fs = FakeSock()
        ts = TlsSocketState()
        while not stop.is_set():
            c4._connecting_sock = fs  # type: ignore[assignment]
            c4._auth_target = (fs, ts)  # type: ignore[assignment]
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
    assert errors == [], f"concurrent close() raised: {errors}"


def test_no_abba_deadlock_and_telemetry_outside_write_lock() -> None:
    """Finding #4: _teardown() and telemetry run outside _write_lock; no AB-BA with connect()."""
    lock_states: List[tuple] = []
    conn = Connection(
        command_timeout=None,
        on_telemetry=lambda ev: lock_states.append(
            (ev["type"], conn._write_lock.locked(), conn._conn_lock._is_owned())  # type: ignore[attr-defined]
        ),
    )
    teardown_write_locked: List[bool] = []
    orig_teardown = conn._teardown

    def spy_teardown(*args: Any, **kwargs: Any) -> Any:
        teardown_write_locked.append(conn._write_lock.locked())
        return orig_teardown(*args, **kwargs)

    conn._teardown = spy_teardown  # type: ignore[method-assign]

    class FailSock:
        def __init__(self, exc: BaseException) -> None:
            self._exc = exc

        def sendall(self, _data: bytes) -> None:
            raise self._exc

        def shutdown(self, _how: int) -> None:
            pass

    for err_to_raise, expected_exc in (
        (OSError("broken pipe"), ConnectionClosedError),
        (WriteTimeoutError("stalled", wrote_any=True), CommandTimeoutError),
    ):
        conn._sock = FailSock(err_to_raise)  # type: ignore[assignment]
        conn._connected = True
        conn._generation += 1
        try:
            conn._send({"cmd": "Ping"})
            raise AssertionError(f"expected {expected_exc}")
        except expected_exc:
            pass
    assert teardown_write_locked == [False, False], teardown_write_locked
    assert lock_states and all(not wl and not cl for _, wl, cl in lock_states), lock_states

    # Live AB-BA deadlock repro: connect(token=...) + failing _send() with command_timeout=None
    srv = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    srv.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    srv.bind(("127.0.0.1", 0))
    srv.listen(4)
    port = srv.getsockname()[1]
    accepted = threading.Event()
    peers: List[socket.socket] = []

    def auth_server() -> None:
        peer, _ = srv.accept()
        peers.append(peer)
        accepted.set()
        buf = bytearray()
        try:
            while True:
                chunk = peer.recv(4096)
                if not chunk:
                    return
                buf.extend(chunk)
                if len(buf) >= 4:
                    (n,) = struct.unpack_from(">I", buf)
                    if len(buf) >= 4 + n:
                        msg = msgpack.unpackb(bytes(buf[4 : 4 + n]), raw=False)
                        rep = msgpack.packb({"ok": True, "reqId": msg["reqId"]}, use_bin_type=True)
                        peer.sendall(_pack(rep))
                        return
        except OSError:
            pass

    threading.Thread(target=auth_server, daemon=True).start()
    tel_locks: List[tuple] = []
    c = Connection(
        host="127.0.0.1",
        port=port,
        token="tok",
        command_timeout=None,
        on_telemetry=lambda ev: tel_locks.append(
            (ev["type"], c._write_lock.locked(), c._conn_lock._is_owned())  # type: ignore[attr-defined]
        ),
    )
    in_send, fail_send = threading.Event(), threading.Event()

    class BlockingFailSock:
        def sendall(self, _data: bytes) -> None:
            in_send.set()
            fail_send.wait(3)
            raise OSError("dead peer")

        def shutdown(self, _how: int) -> None:
            pass

    c._sock = BlockingFailSock()  # type: ignore[assignment]
    c._connected, c._generation = True, 1
    errs_a: List[BaseException] = []
    errs_b: List[BaseException] = []

    def thread_b_send() -> None:
        try:
            c._send({"cmd": "Ping"})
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
        assert in_send.wait(2)
        with c._conn_lock:
            c._connected, c._sock = False, None
        ta = threading.Thread(target=thread_a_connect, daemon=True)
        ta.start()
        assert accepted.wait(2), "connect() never dialed server"
        time.sleep(0.05)
        fail_send.set()
        ta.join(timeout=2.0)
        tb.join(timeout=2.0)
        assert not ta.is_alive() and not tb.is_alive(), "AB-BA deadlock between _conn_lock and _write_lock!"
        assert not errs_a and not errs_b, f"errs_a={errs_a}, errs_b={errs_b}"
        assert c.connected
        assert all(not wl and not cl for _, wl, cl in tel_locks), tel_locks
    finally:
        fail_send.set()
        c.close()
        for p in peers:
            p.close()
        srv.close()
