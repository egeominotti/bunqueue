"""Dedicated TCP subscription iterator for Queue.stream_job()."""

from __future__ import annotations

import math
import socket
import struct
import time
from collections import deque
from typing import TYPE_CHECKING, Any, Deque, Dict, Iterator, Optional

from .errors import AuthError, BunqueueError, CommandError, CommandTimeoutError, ConnectionClosedError
from .job_stream import normalize_after_seq, normalize_job_id, normalize_stream_chunk
from .transport import (
    close_socket, decode_frame, dial_tcp, enable_keepalive, encode_command, shutdown_socket,
)
from .wire import MAX_FRAME_SIZE, _build_ssl_context

if TYPE_CHECKING:
    from .connection import Connection


def _finite_timeout(seconds: Optional[float]) -> Optional[float]:
    if seconds is None or math.isinf(seconds):
        return None
    return max(0.001, seconds)


def _open_stream_socket(conn: "Connection") -> socket.socket:
    if getattr(conn, "_closed", False):
        raise ConnectionClosedError("connection closed by client")
    try:
        raw = dial_tcp(
            conn.host, conn.port, conn.connect_timeout,
            lambda: bool(getattr(conn, "_closed", False)), lambda _s: None,
        )
    except ConnectionClosedError:
        raise
    except OSError as exc:
        raise ConnectionClosedError(f"connect failed: {exc}") from exc

    try:
        raw.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
        enable_keepalive(raw)
        context = _build_ssl_context(conn.tls, conn.host)
        if context is not None:
            try:
                raw = context.wrap_socket(raw, server_hostname=conn.host)
            except OSError as exc:
                close_socket(raw)
                raise ConnectionClosedError(f"TLS handshake failed: {exc}") from exc
        return raw
    except ConnectionClosedError:
        raise
    except BaseException:
        close_socket(raw)
        raise


class _FrameReader:
    """Single-thread length-prefixed MessagePack reader handling coalesced/fragmented frames."""

    def __init__(self, sock: socket.socket) -> None:
        self._sock = sock
        self._buf = bytearray()

    def read_frame(self, deadline: Optional[float] = None) -> Optional[Dict[str, Any]]:
        while True:
            if len(self._buf) >= 4:
                (length,) = struct.unpack_from(">I", self._buf)
                if length == 0 or length > MAX_FRAME_SIZE:
                    raise ConnectionClosedError("invalid frame size")
                if len(self._buf) >= 4 + length:
                    frame = bytes(self._buf[4 : 4 + length])
                    del self._buf[: 4 + length]
                    return decode_frame(frame)

            if deadline is not None:
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    raise CommandTimeoutError("timed out waiting for stream response")
                self._sock.settimeout(max(0.001, remaining))
            else:
                self._sock.settimeout(None)

            try:
                chunk = self._sock.recv(65536)
            except TimeoutError as exc:
                raise CommandTimeoutError("timed out waiting for stream response") from exc
            except OSError as exc:
                raise ConnectionClosedError(f"stream read failed: {exc}") from exc

            if not chunk:
                if self._buf:
                    raise ConnectionClosedError("truncated frame on stream EOF")
                return None
            self._buf.extend(chunk)


def _send_frame(
    sock: socket.socket, command: Dict[str, Any], req_id: str, timeout: Optional[float]
) -> None:
    frame = encode_command(command, req_id)
    sock.settimeout(_finite_timeout(timeout))
    try:
        sock.sendall(frame)
    except TimeoutError as exc:
        raise CommandTimeoutError(f"write timed out for {command.get('cmd')}") from exc
    except OSError as exc:
        raise ConnectionClosedError(f"send failed: {exc}") from exc


def _rpc(
    sock: socket.socket,
    reader: _FrameReader,
    command: Dict[str, Any],
    req_id: str,
    timeout: Optional[float],
    early: Optional[Deque[Dict[str, Any]]],
    job_id: str,
) -> Dict[str, Any]:
    wait = _finite_timeout(timeout)
    deadline = None if wait is None else time.monotonic() + wait
    _send_frame(sock, command, req_id, wait)
    while True:
        msg = reader.read_frame(deadline)
        if msg is None:
            raise ConnectionClosedError("connection closed before command reply")
        msg_req_id = msg.get("reqId")
        if msg_req_id is not None and str(msg_req_id) == req_id:
            return msg
        msg_type = msg.get("type")
        if msg_type in ("stream", "streamEnd"):
            if early is not None and str(msg.get("jobId", "")) == job_id:
                if len(early) >= 4096:
                    raise ConnectionClosedError("job stream pre-ACK buffer overflow")
                early.append(msg)
            continue
        if msg_type == "event":
            continue
        if msg_req_id is None:
            raise ConnectionClosedError("protocol error: missing reqId")


def _build_done_event(frame: Dict[str, Any], job_id: str) -> Dict[str, Any]:
    state = frame.get("state")
    done: Dict[str, Any] = {
        "type": "done",
        "jobId": str(frame.get("jobId") or job_id),
        "state": state if isinstance(state, str) and state else "unknown",
    }
    if "result" in frame:
        done["result"] = frame["result"]
    if isinstance(frame.get("error"), str):
        done["error"] = frame["error"]
    if frame.get("truncated") is True:
        done["truncated"] = True
    return done


def _stream_job_iter(conn: "Connection", job_id: str, after_seq: int) -> Iterator[Dict[str, Any]]:
    sock: Optional[socket.socket] = None
    subscribed = False
    done_received = False
    early: Deque[Dict[str, Any]] = deque()
    last_seen_seq = after_seq
    cmd_timeout = getattr(conn, "command_timeout", 10.0)
    try:
        sock = _open_stream_socket(conn)
        reader = _FrameReader(sock)
        if getattr(conn, "token", None):
            auth_resp = _rpc(
                sock, reader, {"cmd": "Auth", "token": conn.token}, "1", cmd_timeout, None, job_id
            )
            if not auth_resp.get("ok"):
                raise AuthError(str(auth_resp.get("error", "authentication failed")))

        sub_resp = _rpc(
            sock, reader,
            {"cmd": "SubscribeJobStream", "id": job_id, "afterSeq": after_seq},
            "2", cmd_timeout, early, job_id,
        )
        if not sub_resp.get("ok"):
            raise CommandError(str(sub_resp.get("error", "job stream subscription failed")))
        subscribed = True

        while True:
            frame = early.popleft() if early else reader.read_frame(None)
            if frame is None:
                raise ConnectionClosedError("job stream connection closed before streamEnd")
            msg_type = frame.get("type")
            if msg_type == "stream":
                if str(frame.get("jobId", "")) != job_id:
                    continue
                chunk = frame.get("chunk")
                if not isinstance(chunk, dict):
                    raise ConnectionClosedError("invalid stream chunk frame")
                norm = normalize_stream_chunk(chunk)
                if norm["seq"] <= last_seen_seq:
                    continue
                last_seen_seq = norm["seq"]
                yield {"type": "chunk", **norm}
            elif msg_type == "streamEnd":
                if str(frame.get("jobId", "")) != job_id:
                    continue
                done_received = True
                yield _build_done_event(frame, job_id)
                return
    finally:
        if sock is not None:
            if subscribed and not done_received:
                unsub_t = 1.0 if _finite_timeout(cmd_timeout) is None else min(1.0, float(cmd_timeout))
                try:
                    _send_frame(sock, {"cmd": "UnsubscribeJobStream", "id": job_id}, "3", unsub_t)
                except (OSError, TimeoutError, ValueError, BunqueueError):
                    pass
            shutdown_socket(sock)
            close_socket(sock)


def stream_job_events(conn: "Connection", job_id: str, *, after_seq: int = 0) -> Iterator[Dict[str, Any]]:
    """Validate arguments eagerly, then return an iterator over stream events."""
    return _stream_job_iter(conn, normalize_job_id(job_id), normalize_after_seq(after_seq))
