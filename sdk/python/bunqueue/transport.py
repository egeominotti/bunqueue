"""Low-level socket and frame helpers for :mod:`bunqueue.connection`."""

from __future__ import annotations

import math
import socket
import ssl
import struct
import time
from typing import Any, Dict, Optional

import msgpack

from .errors import ConnectionClosedError, SerializationError
from .msgpack_validate import validate_msgpack_frame
from .socket_io import (
    _WRITE_CHUNK_BYTES,
    TlsSocketState,
    WriteTimeoutError,
    _set_send_timeout,
    dial_tcp,
    recv_chunk,
    send_all_tls,
)
from .wire import MAX_FRAME_SIZE, _compact, _js_safe

__all__ = [
    "TlsSocketState",
    "WriteTimeoutError",
    "_set_send_timeout",
    "close_socket",
    "decode_frame",
    "dial_tcp",
    "enable_keepalive",
    "encode_command",
    "read_frames",
    "recv_chunk",
    "send_all_bounded",
    "shutdown_socket",
]

_PRESERVE_NONE_KEYS = ("data", "result")


def _ext_hook(code: int, data: bytes) -> Any:
    """Decode msgpackr's ext 0 (JS ``undefined``) as ``None``."""
    return None if code == 0 else msgpack.ExtType(code, data)


def decode_frame(frame: bytes) -> Dict[str, Any]:
    """Validate and unpack one MessagePack map frame with ext-0 tolerance."""
    try:
        validate_msgpack_frame(frame, require_map=True)
        message = msgpack.unpackb(frame, raw=False, strict_map_key=False, ext_hook=_ext_hook)
    except Exception as exc:  # noqa: BLE001 - desynced stream must tear down
        raise ConnectionClosedError(f"malformed msgpack frame: {exc}") from exc
    if not isinstance(message, dict):
        raise ConnectionClosedError("protocol error: expected map frame")
    return message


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


def send_all_bounded(
    sock: Any,
    frame: bytes,
    timeout: Optional[float],
    tls_state: Optional[TlsSocketState] = None,
    wrote_flag: Optional[list] = None,
) -> None:
    """Write ``frame`` within ``timeout`` seconds without mutating recv timeout."""
    if tls_state is not None:
        send_all_tls(sock, frame, timeout, tls_state, wrote_flag)
        return
    if not isinstance(sock, socket.socket) or timeout is None or math.isinf(timeout):
        if isinstance(sock, socket.socket):
            _set_send_timeout(sock, None)
        if wrote_flag is not None:
            wrote_flag[0] = True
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
                raise WriteTimeoutError("socket write timed out", wrote_any=sent > 0)
            _set_send_timeout(sock, remaining)
            try:
                n = sock.send(view[sent : sent + _WRITE_CHUNK_BYTES])
            except (BlockingIOError, TimeoutError, ssl.SSLWantWriteError):
                if time.monotonic() >= deadline:
                    raise WriteTimeoutError(
                        "socket write timed out", wrote_any=sent > 0
                    ) from None
                continue
            if n <= 0:
                raise OSError("socket connection broken")
            sent += n
            if wrote_flag is not None:
                wrote_flag[0] = True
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


def shutdown_socket(
    sock: Optional[socket.socket], tls_state: Optional[TlsSocketState] = None
) -> None:
    """Send TCP FIN without unwrapping SSLSocket._sslobj (prevents plaintext leak)."""
    if tls_state is not None:
        tls_state.closed.set()
    if sock is None:
        return
    try:
        if isinstance(sock, ssl.SSLSocket):
            socket.socket.shutdown(sock, socket.SHUT_RDWR)
        else:
            sock.shutdown(socket.SHUT_RDWR)
    except (OSError, ValueError):
        pass


def read_frames(
    sock: socket.socket,
    tls_state: Optional[TlsSocketState],
    on_frame: Any,
) -> None:
    """Read length-prefixed frames from ``sock`` until EOF or protocol error."""
    buffer = bytearray()
    while True:
        chunk = recv_chunk(sock, tls_state)
        if not chunk:
            return
        buffer.extend(chunk)
        while len(buffer) >= 4:
            (length,) = struct.unpack_from(">I", buffer)
            if length == 0 or length > MAX_FRAME_SIZE:
                raise ConnectionClosedError("invalid frame size")
            if len(buffer) < 4 + length:
                break
            frame = bytes(buffer[4 : 4 + length])
            del buffer[: 4 + length]
            on_frame(frame)


def close_socket(sock: socket.socket, tls_state: Optional[TlsSocketState] = None) -> None:
    """Close ``sock`` from its reader thread, serialized with TLS writes if TLS."""
    if tls_state is not None:
        tls_state.closed.set()
        with tls_state.lock:
            try:
                sock.close()
            except (OSError, ValueError):
                pass
        return
    try:
        sock.close()
    except (OSError, ValueError):
        pass
