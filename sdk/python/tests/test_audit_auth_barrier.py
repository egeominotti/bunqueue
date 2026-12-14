"""Real-broker RED->GREEN regressions for Connection auth-barrier generation & FD cleanup."""

from __future__ import annotations

import os
import threading
from typing import Any, Optional

from bunqueue import AuthError, Connection, SerializationError
from tests.harness import Server
from tests.real_tcp_proxy import shared_server


def _raises(exc_type: Any, fn: Any, match: str = "") -> None:
    try:
        fn()
    except exc_type as exc:
        if match and match not in str(exc):
            raise AssertionError(f"{match!r} not in {str(exc)!r}") from exc
        return
    raise AssertionError(f"expected {exc_type}")


def _fd_count() -> Optional[int]:
    for path in ("/proc/self/fd", "/dev/fd"):
        if os.path.isdir(path):
            return len(os.listdir(path))
    return None


def test_failed_auth_command_error_does_not_advance_generation() -> None:
    """PublishedGenAlwaysAuthed: rejected Auth must leave conn.generation unchanged."""
    auth_srv = Server(extra_env={"AUTH_TOKENS": "secret"}).start()
    conn = Connection(host="127.0.0.1", port=auth_srv.port, token="bad", command_timeout=3.0)
    try:
        assert conn.generation == 0
        _raises(AuthError, conn.connect, "Invalid token")
        assert conn.generation == 0, f"failed Auth advanced generation to {conn.generation}"
        assert not conn.connected and conn._sock is None
    finally:
        conn.close()
        auth_srv.stop()


def test_auth_serialization_error_closes_socket_joins_reader_and_keeps_generation() -> None:
    """SerializationError during Auth must shut down & close raw socket, exit reader
    thread, clear pending state, and never advance conn.generation."""
    srv = shared_server()

    # An unserializable object token triggers SerializationError inside _send("Auth")
    conn = Connection(host="127.0.0.1", port=srv.port, token=object(), command_timeout=2.0)  # type: ignore[arg-type]
    before_fds = _fd_count()
    try:
        for _ in range(5):
            _raises(SerializationError, conn.connect)
            assert conn.generation == 0, (
                f"SerializationError during Auth advanced generation to {conn.generation}"
            )
            assert not conn.connected and conn._sock is None
            assert not conn._pending and not conn._pending_gen
            live_readers = [
                t for t in threading.enumerate() if getattr(t, "_target", None) == conn._read_loop
            ]
            assert live_readers == [], "reader thread leaked after Auth SerializationError"
        after_fds = _fd_count()
        if before_fds is not None and after_fds is not None:
            assert after_fds <= before_fds + 1, (
                f"socket FD leaked after Auth SerializationError: before={before_fds} after={after_fds}"
            )
    finally:
        conn.close()
