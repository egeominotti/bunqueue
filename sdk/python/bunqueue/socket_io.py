"""Low-level socket dial, TLS I/O serialization, and portable SO_SNDTIMEO helpers."""

from __future__ import annotations

import errno
import math
import os
import select
import socket
import ssl
import struct
import sys
import threading
import time
import weakref
from typing import Any, Callable, Optional, Tuple

from .errors import ConnectionClosedError

_WRITE_CHUNK_BYTES = 65536
_STDLIB_CREATE_CONNECTION = socket.create_connection
_SNDTIMEO_CACHE: "weakref.WeakKeyDictionary[Any, int]" = weakref.WeakKeyDictionary()
_SNDTIMEO_LOCK = threading.Lock()


class TlsSocketState:
    """Per-SSLSocket leaf lock serializing OpenSSL SSL_read/SSL_write/close."""

    __slots__ = ("lock", "closed")

    def __init__(self) -> None:
        self.lock = threading.Lock()
        self.closed = threading.Event()


class WriteTimeoutError(TimeoutError):
    """Write timeout carrying whether any bytes were already written."""

    def __init__(self, message: str, *, wrote_any: bool) -> None:
        super().__init__(message)
        self.wrote_any = wrote_any


def _normalize_timeout_ms(seconds: Optional[float]) -> int:
    if seconds is None or math.isinf(seconds):
        return 0
    clamped = max(0.001, min(seconds, 3600.0))
    return max(1, int(round(clamped * 1000.0)))


def _timeval_candidates_ms(ms: int) -> Tuple[bytes, ...]:
    sec, rem_ms = divmod(ms, 1000)
    usec = rem_ms * 1000
    if sys.platform == "win32":
        return (struct.pack("I", ms),)
    ll = struct.pack("ll", sec, usec)
    qq = struct.pack("qq", sec, usec)
    return (ll,) if ll == qq else (ll, qq)


def _timeval_candidates(seconds: Optional[float]) -> Tuple[bytes, ...]:
    return _timeval_candidates_ms(_normalize_timeout_ms(seconds))


def _set_send_timeout(sock: Any, seconds: Optional[float]) -> None:
    """Apply portable SO_SNDTIMEO without altering recv() timeout (cached per socket)."""
    if not hasattr(socket, "SO_SNDTIMEO"):
        return
    ms = _normalize_timeout_ms(seconds)
    cacheable = True
    try:
        with _SNDTIMEO_LOCK:
            if _SNDTIMEO_CACHE.get(sock) == ms:
                return
    except TypeError:
        cacheable = False
    for raw in _timeval_candidates_ms(ms):
        try:
            sock.setsockopt(socket.SOL_SOCKET, socket.SO_SNDTIMEO, raw)
            if cacheable:
                try:
                    with _SNDTIMEO_LOCK:
                        _SNDTIMEO_CACHE[sock] = ms
                except TypeError:
                    pass
            return
        except OSError:
            continue


def _wait_fd(
    sock: Any,
    *,
    read: bool = False,
    write: bool = False,
    timeout: float,
) -> bool:
    """Wait for socket readiness via poll() when available (no 1024-FD limit)."""
    wait_s = max(0.0, timeout)
    if hasattr(select, "poll"):
        mask = (select.POLLIN if read else 0) | (select.POLLOUT if write else 0)
        err_mask = select.POLLERR | select.POLLHUP | select.POLLNVAL
        poller = select.poll()
        poller.register(sock, mask)
        ready = poller.poll(wait_s * 1000.0)
        return any(ev & (mask | err_mask) for _, ev in ready)
    rlist = [sock] if read else []
    wlist = [sock] if write else []
    r, w, x = select.select(rlist, wlist, [sock], wait_s)
    return bool(r or w or x)


def send_all_tls(
    sock: socket.socket,
    frame: bytes,
    timeout: Optional[float],
    tls_state: TlsSocketState,
    wrote_flag: Optional[list] = None,
) -> None:
    """Chunked non-blocking SSL_write serialized against SSL_read via tls_state.lock."""
    deadline = None if timeout is None or math.isinf(timeout) else time.monotonic() + timeout
    view = memoryview(frame)
    sent = 0
    total = len(view)
    while sent < total:
        if tls_state.closed.is_set():
            raise ConnectionClosedError("connection lost")
        remaining = None if deadline is None else deadline - time.monotonic()
        if remaining is not None and remaining <= 0:
            raise WriteTimeoutError("socket write timed out", wrote_any=sent > 0)
        chunk = view[sent : sent + _WRITE_CHUNK_BYTES]
        wait_mode: Optional[str] = None
        n = 0
        with tls_state.lock:
            if tls_state.closed.is_set():
                raise ConnectionClosedError("connection lost")
            try:
                n = sock.send(chunk)
            except (ssl.SSLWantWriteError, BlockingIOError):
                wait_mode = "w"
            except ssl.SSLWantReadError:
                wait_mode = "r"
            except ValueError as exc:
                raise ConnectionClosedError("connection lost") from exc
        if wait_mode is not None:
            slice_s = 0.02 if remaining is None else max(0.001, min(0.02, remaining))
            try:
                _wait_fd(sock, read=(wait_mode == "r"), write=(wait_mode == "w"), timeout=slice_s)
            except ValueError as exc:
                raise ConnectionClosedError("connection lost") from exc
            continue
        if n <= 0:
            raise OSError("socket connection broken")
        sent += n
        if wrote_flag is not None:
            wrote_flag[0] = True


def recv_chunk(sock: socket.socket, tls_state: Optional[TlsSocketState] = None) -> bytes:
    """Read up to 64 KiB, serializing OpenSSL SSL_read against SSL_write on TLS."""
    if tls_state is None:
        return sock.recv(65536)
    while True:
        if tls_state.closed.is_set():
            return b""
        wait_mode: Optional[str] = None
        with tls_state.lock:
            if tls_state.closed.is_set():
                return b""
            try:
                return sock.recv(65536)
            except (ssl.SSLWantReadError, BlockingIOError):
                wait_mode = "r"
            except ssl.SSLWantWriteError:
                wait_mode = "w"
        if tls_state.closed.is_set():
            return b""
        _wait_fd(sock, read=(wait_mode == "r"), write=(wait_mode == "w"), timeout=0.02)


def dial_tcp(
    host: str,
    port: int,
    timeout: Optional[float],
    is_closed: Callable[[], bool],
    set_connecting: Callable[[Optional[socket.socket]], None],
) -> socket.socket:
    """Connect TCP with interruptible non-blocking poll so close() never blocks."""
    if socket.create_connection is not _STDLIB_CREATE_CONNECTION:
        return socket.create_connection((host, port), timeout=timeout)
    deadline = None if timeout is None else time.monotonic() + timeout
    infos = socket.getaddrinfo(host, port, 0, socket.SOCK_STREAM)
    if not infos:
        raise OSError("getaddrinfo returns an empty list")
    last_err: Optional[OSError] = None
    for af, socktype, proto, _canon, sa in infos:
        if is_closed():
            raise ConnectionClosedError("connection closed by client")
        sock = socket.socket(af, socktype, proto)
        set_connecting(sock)
        try:
            sock.setblocking(False)
            err = sock.connect_ex(sa)
            if err in (errno.EINPROGRESS, errno.EWOULDBLOCK, errno.EALREADY):
                while True:
                    if is_closed():
                        raise ConnectionClosedError("connection closed by client")
                    rem = None if deadline is None else deadline - time.monotonic()
                    if rem is not None and rem <= 0:
                        raise TimeoutError("timed out")
                    slice_s = 0.05 if rem is None else min(0.05, rem)
                    if _wait_fd(sock, write=True, timeout=slice_s):
                        err = sock.getsockopt(socket.SOL_SOCKET, socket.SO_ERROR)
                        break
            if err != 0:
                raise OSError(err, os.strerror(err))
            rem = None if deadline is None else max(0.001, deadline - time.monotonic())
            sock.settimeout(rem)
            return sock
        except OSError as exc:
            last_err = exc
            set_connecting(None)
            try:
                sock.close()
            except OSError:
                pass
        except BaseException:
            set_connecting(None)
            try:
                sock.close()
            except OSError:
                pass
            raise
    assert last_err is not None
    raise last_err
