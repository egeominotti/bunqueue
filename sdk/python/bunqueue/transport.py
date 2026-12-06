"""Low-level socket and frame helpers for :mod:`bunqueue.connection`."""

from __future__ import annotations

import math
import socket
import ssl
import struct
import sys
import time
from typing import Any, Dict, Optional

import msgpack

from .errors import SerializationError
from .wire import MAX_FRAME_SIZE, _compact, _js_safe

_PRESERVE_NONE_KEYS = ("data", "result")
_WRITE_CHUNK_BYTES = 65536


def _ext_hook(code: int, data: bytes) -> Any:
    """Decode msgpackr's ext 0 (JS ``undefined``) as ``None``."""
    return None if code == 0 else msgpack.ExtType(code, data)


def decode_frame(frame: bytes) -> Any:
    """Unpack one MessagePack response frame with ext-0 tolerance."""
    return msgpack.unpackb(frame, raw=False, ext_hook=_ext_hook)


def encode_command(command: Dict[str, Any], req_id: str) -> bytes:
    """Serialize and frame a command, enforcing the body cap before framing."""
    try:
        compacted = _compact(command, keep=_PRESERVE_NONE_KEYS)
        normalized = _js_safe({**compacted, "reqId": req_id})
        payload = msgpack.packb(normalized, use_bin_type=True)
    except SerializationError:
        raise
    except Exception as exc:
        raise SerializationError(
            f"cannot msgpack-serialize {command.get('cmd')} payload: {exc}"
        ) from exc
    if len(payload) > MAX_FRAME_SIZE:
        raise SerializationError(
            f"frame size {len(payload)} exceeds maximum {MAX_FRAME_SIZE}"
        )
    return struct.pack(">I", len(payload)) + payload


def _set_send_timeout(sock: socket.socket, seconds: Optional[float]) -> None:
    """Apply SO_SNDTIMEO without altering recv() timeout."""
    if not hasattr(socket, "SO_SNDTIMEO"):
        return
    if seconds is None or math.isinf(seconds):
        raw = struct.pack("I", 0) if sys.platform == "win32" else struct.pack("ll", 0, 0)
    else:
        clamped = max(0.001, min(seconds, 3600.0))
        if sys.platform == "win32":
            raw = struct.pack("I", max(1, int(clamped * 1000)))
        else:
            sec = int(clamped)
            usec = int((clamped - sec) * 1_000_000) or (1000 if sec == 0 else 0)
            raw = struct.pack("ll", sec, usec)
    try:
        sock.setsockopt(socket.SOL_SOCKET, socket.SO_SNDTIMEO, raw)
    except OSError:
        pass


def send_all_bounded(sock: Any, frame: bytes, timeout: Optional[float]) -> None:
    """Write ``frame`` within ``timeout`` seconds without mutating recv timeout."""
    if not isinstance(sock, socket.socket) or timeout is None or math.isinf(timeout):
        if isinstance(sock, socket.socket):
            _set_send_timeout(sock, None)
        sock.sendall(frame)
        return
    deadline = time.monotonic() + timeout
    view = memoryview(frame)
    sent = 0
    total = len(view)
    try:
        while sent < total:
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                raise TimeoutError("socket write timed out")
            _set_send_timeout(sock, remaining)
            try:
                n = sock.send(view[sent : sent + _WRITE_CHUNK_BYTES])
            except (BlockingIOError, TimeoutError, ssl.SSLWantWriteError):
                if time.monotonic() >= deadline:
                    raise TimeoutError("socket write timed out") from None
                continue
            if n <= 0:
                raise OSError("socket connection broken")
            sent += n
    finally:
        _set_send_timeout(sock, None)


def enable_keepalive(raw: socket.socket) -> None:
    """Enable portable TCP keepalive probes without making support mandatory."""
    try:
        raw.setsockopt(socket.SOL_SOCKET, socket.SO_KEEPALIVE, 1)
    except OSError:
        return
    for name, value in (
        ("TCP_KEEPIDLE", 15),
        ("TCP_KEEPINTVL", 5),
        ("TCP_KEEPCNT", 3),
        ("TCP_KEEPALIVE", 15),
    ):
        code = getattr(socket, name, None)
        if code is not None:
            try:
                raw.setsockopt(socket.IPPROTO_TCP, code, value)
            except OSError:
                pass


def shutdown_socket(sock: socket.socket) -> None:
    """Send FIN and wake the reader thread parked in ``recv()`` on ``sock``.

    On Linux, ``close()`` on a socket that another thread is reading neither
    wakes that thread nor sends FIN, so the broker keeps the connection until
    the process exits and the jobs it leased until their locks expire.
    ``shutdown()`` does both.
    It raises ``OSError`` when the socket is already disconnected, e.g. when
    the reader itself tears down after the peer closed.
    """
    try:
        sock.shutdown(socket.SHUT_RDWR)
    except OSError:
        pass


def close_socket(sock: socket.socket) -> None:
    """Close ``sock`` from its reader thread, once the read loop has ended.

    Closing it earlier frees the descriptor number while the reader can still
    use it: handling the EOF, OpenSSL writes a TLS alert through the raw
    descriptor, which by then may belong to another socket or file.
    """
    try:
        sock.close()
    except OSError:
        pass
