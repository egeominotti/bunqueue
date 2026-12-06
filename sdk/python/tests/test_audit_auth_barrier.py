"""Broker-free RED->GREEN regressions for Connection auth-barrier generation & FD cleanup."""

from __future__ import annotations

import socket
import struct
import threading
from typing import Any, List

import msgpack

from bunqueue import AuthError, Connection, SerializationError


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


def test_failed_auth_command_error_does_not_advance_generation() -> None:
    """PublishedGenAlwaysAuthed: rejected Auth must leave conn.generation unchanged."""
    srv = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    srv.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    srv.bind(("127.0.0.1", 0))
    srv.listen(4)
    port = srv.getsockname()[1]

    def server_loop() -> None:
        peer, _ = srv.accept()
        try:
            buf = bytearray()
            while True:
                chunk = peer.recv(4096)
                if not chunk:
                    return
                buf.extend(chunk)
                if len(buf) >= 4:
                    (n,) = struct.unpack_from(">I", buf)
                    if len(buf) >= 4 + n:
                        msg = msgpack.unpackb(bytes(buf[4 : 4 + n]), raw=False)
                        reply = msgpack.packb(
                            {"ok": False, "error": "Invalid token", "reqId": msg["reqId"]},
                            use_bin_type=True,
                        )
                        peer.sendall(_pack_frame(reply))
                        return
        finally:
            peer.close()

    threading.Thread(target=server_loop, daemon=True).start()
    conn = Connection(host="127.0.0.1", port=port, token="bad", command_timeout=3.0)
    try:
        assert conn.generation == 0
        _raises(AuthError, conn.connect, "Invalid token")
        assert conn.generation == 0, f"failed Auth advanced generation to {conn.generation}"
        assert not conn.connected and conn._sock is None
    finally:
        conn.close()
        srv.close()


def test_auth_serialization_error_closes_socket_joins_reader_and_keeps_generation() -> None:
    """SerializationError during Auth must shut down & close raw socket, exit reader
    thread, clear pending state, and never advance conn.generation."""
    srv = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    srv.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    srv.bind(("127.0.0.1", 0))
    srv.listen(4)
    port = srv.getsockname()[1]
    accepted: List[socket.socket] = []

    def accept_once() -> None:
        try:
            peer, _ = srv.accept()
            accepted.append(peer)
        except OSError:
            pass

    threading.Thread(target=accept_once, daemon=True).start()

    created_socks: List[socket.socket] = []
    started_threads: List[threading.Thread] = []
    real_create = socket.create_connection
    real_start = threading.Thread.start

    def track_create(*args: Any, **kwargs: Any) -> socket.socket:
        s = real_create(*args, **kwargs)
        created_socks.append(s)
        return s

    def track_start(self_thread: threading.Thread) -> None:
        if getattr(self_thread, "_target", None) == conn._read_loop:
            started_threads.append(self_thread)
        real_start(self_thread)

    # An unserializable object token triggers SerializationError inside _send("Auth")
    conn = Connection(host="127.0.0.1", port=port, token=object(), command_timeout=2.0)  # type: ignore[arg-type]
    socket.create_connection = track_create  # type: ignore[assignment]
    threading.Thread.start = track_start  # type: ignore[method-assign]
    try:
        _raises(SerializationError, conn.connect)
        assert conn.generation == 0, f"SerializationError during Auth advanced generation to {conn.generation}"
        assert not conn.connected and conn._sock is None
        assert not conn._pending and not conn._pending_gen
        assert len(created_socks) == 1
        assert len(started_threads) == 1
        assert not started_threads[0].is_alive(), "reader thread leaked after Auth SerializationError"
        assert created_socks[0].fileno() == -1, "socket FD leaked after Auth SerializationError"
    finally:
        socket.create_connection = real_create  # type: ignore[assignment]
        threading.Thread.start = real_start  # type: ignore[method-assign]
        conn.close()
        for peer in accepted:
            peer.close()
        srv.close()
