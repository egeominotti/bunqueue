"""Transparent loopback TCP fault-injection proxy + shared real-broker fixture for Python SDK tests.

Every normal command flows verbatim to a real spawned `bun src/main.ts` broker.
Targeted commands can be held, delayed, dropped, or answered with a wire-level fault
without replacing the broker or Connection with a fake implementation.
"""

from __future__ import annotations

import atexit
import socket
import struct
import threading
import time
from typing import Any, Callable, Dict, List, Optional, Tuple, Union

import msgpack

from tests.harness import Server, unique_name

ProxyAction = Union[
    str,  # "forward" | "hold" | "drop"
    Tuple[str, Any],  # ("reply", dict) | ("raw", bytes) | ("delay", float_seconds)
]

MAX_FRAME_SIZE = 64 * 1024 * 1024

_SHARED_LOCK = threading.Lock()
_SHARED_SERVER: Optional[Server] = None


def shared_server() -> Server:
    """Return a lazily-started shared real bunqueue broker, cleaned up at interpreter exit."""
    global _SHARED_SERVER
    with _SHARED_LOCK:
        if _SHARED_SERVER is None or _SHARED_SERVER.proc is None or _SHARED_SERVER.proc.poll() is not None:
            srv = Server().start()
            _SHARED_SERVER = srv
            atexit.register(srv.stop)
        return _SHARED_SERVER


def unique_queue(prefix: str = "py-real") -> str:
    return unique_name(prefix)


def _recv_exact(sock: socket.socket, n: int, stop: threading.Event) -> Optional[bytes]:
    buf = bytearray()
    while len(buf) < n:
        if stop.is_set():
            return None
        try:
            chunk = sock.recv(n - len(buf))
        except socket.timeout:
            continue
        except OSError:
            return None
        if not chunk:
            return None
        buf.extend(chunk)
    return bytes(buf)


def _read_frame(sock: socket.socket, stop: threading.Event) -> Optional[bytes]:
    hdr = _recv_exact(sock, 4, stop)
    if hdr is None:
        return None
    (length,) = struct.unpack("!I", hdr)
    if length == 0 or length > MAX_FRAME_SIZE:
        return None
    return _recv_exact(sock, length, stop)


def _encode_frame(payload: Dict[str, Any]) -> bytes:
    body = msgpack.packb(payload, use_bin_type=True)
    return struct.pack("!I", len(body)) + body


def _wrap_raw(body: bytes) -> bytes:
    return struct.pack("!I", len(body)) + body


class RealTcpProxy:
    """Transparent loopback TCP proxy sitting in front of a real bunqueue server."""

    def __init__(
        self,
        upstream_port: int,
        on_request: Optional[Callable[[str, Dict[str, Any]], ProxyAction]] = None,
        on_response: Optional[Callable[[Dict[str, Any]], ProxyAction]] = None,
    ) -> None:
        self.upstream_port = upstream_port
        self.on_request = on_request
        self.on_response = on_response
        self.commands: List[Dict[str, Any]] = []
        self._lock = threading.Lock()
        self._stop = threading.Event()
        self._conn_stops: List[threading.Event] = []
        self._sockets: List[socket.socket] = []
        self._threads: List[threading.Thread] = []
        self._listener = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        self._listener.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        self._listener.bind(("127.0.0.1", 0))
        self._listener.listen(64)
        self._listener.settimeout(0.1)
        self.port: int = self._listener.getsockname()[1]
        self._accept_thread = threading.Thread(target=self._accept_loop, daemon=True)
        self._accept_thread.start()

    def __enter__(self) -> "RealTcpProxy":
        return self

    def __exit__(self, *_args: Any) -> None:
        self.close()

    def _track_socket(self, sock: socket.socket) -> None:
        with self._lock:
            self._sockets.append(sock)

    def _accept_loop(self) -> None:
        while not self._stop.is_set():
            try:
                client, _ = self._listener.accept()
            except socket.timeout:
                continue
            except OSError:
                break
            self._track_socket(client)
            t = threading.Thread(target=self._handle_client, args=(client,), daemon=True)
            with self._lock:
                self._threads.append(t)
            t.start()

    def _handle_client(self, client: socket.socket) -> None:
        upstream: Optional[socket.socket] = None
        back_thread: Optional[threading.Thread] = None
        conn_stop = threading.Event()
        with self._lock:
            self._conn_stops.append(conn_stop)
        client_send_lock = threading.Lock()
        try:
            client.settimeout(0.1)
            upstream = socket.create_connection(("127.0.0.1", self.upstream_port), timeout=5.0)
            upstream.settimeout(0.1)
            self._track_socket(upstream)

            def upstream_to_client() -> None:
                assert upstream is not None
                try:
                    while not self._stop.is_set() and not conn_stop.is_set():
                        body = _read_frame(upstream, conn_stop)
                        if body is None:
                            break
                        if self.on_response is None:
                            with client_send_lock:
                                client.sendall(_wrap_raw(body))
                            continue
                        try:
                            payload = msgpack.unpackb(body, raw=False)
                        except msgpack.UnpackException:
                            with client_send_lock:
                                client.sendall(_wrap_raw(body))
                            continue
                        action = (
                            self.on_response(payload) if isinstance(payload, dict) else "forward"
                        )
                        if action == "hold":
                            continue
                        if action == "drop":
                            break
                        if action == "forward":
                            with client_send_lock:
                                client.sendall(_wrap_raw(body))
                        elif isinstance(action, tuple):
                            kind, val = action
                            if kind == "reply":
                                with client_send_lock:
                                    client.sendall(_encode_frame(val))
                            elif kind == "raw":
                                with client_send_lock:
                                    client.sendall(val)
                            elif kind == "delay":
                                conn_stop.wait(float(val))
                                if not self._stop.is_set() and not conn_stop.is_set():
                                    with client_send_lock:
                                        client.sendall(_wrap_raw(body))
                except OSError:
                    pass
                finally:
                    conn_stop.set()
                    try:
                        client.shutdown(socket.SHUT_RDWR)
                    except OSError:
                        pass

            back_thread = threading.Thread(target=upstream_to_client, daemon=True)
            back_thread.start()

            while not self._stop.is_set() and not conn_stop.is_set():
                body = _read_frame(client, conn_stop)
                if body is None:
                    break
                try:
                    payload = msgpack.unpackb(body, raw=False)
                except msgpack.UnpackException:
                    upstream.sendall(_wrap_raw(body))
                    continue
                if not isinstance(payload, dict):
                    upstream.sendall(_wrap_raw(body))
                    continue
                cmd = str(payload.get("cmd", ""))
                with self._lock:
                    self.commands.append(payload)
                action: ProxyAction = self.on_request(cmd, payload) if self.on_request else "forward"
                if action == "hold":
                    continue
                if action == "drop":
                    break
                if action == "forward":
                    upstream.sendall(_wrap_raw(body))
                elif isinstance(action, tuple):
                    kind, val = action
                    if kind == "reply":
                        reply = dict(val)
                        if "reqId" in payload and "reqId" not in reply:
                            reply["reqId"] = payload["reqId"]
                        with client_send_lock:
                            client.sendall(_encode_frame(reply))
                    elif kind == "raw":
                        with client_send_lock:
                            client.sendall(val)
                    elif kind == "delay":
                        conn_stop.wait(float(val))
                        if not self._stop.is_set() and not conn_stop.is_set():
                            upstream.sendall(_wrap_raw(body))
        except OSError:
            pass
        finally:
            conn_stop.set()
            for s in (client, upstream):
                if s is not None:
                    try:
                        s.shutdown(socket.SHUT_RDWR)
                    except OSError:
                        pass
                    try:
                        s.close()
                    except OSError:
                        pass
            if back_thread is not None:
                back_thread.join(timeout=2.0)

    def close(self) -> None:
        self._stop.set()
        try:
            self._listener.close()
        except OSError:
            pass
        with self._lock:
            conn_stops = list(self._conn_stops)
            self._conn_stops.clear()
            sockets = list(self._sockets)
            self._sockets.clear()
            threads = list(self._threads)
            self._threads.clear()
        for ev in conn_stops:
            ev.set()
        for s in sockets:
            try:
                s.shutdown(socket.SHUT_RDWR)
            except OSError:
                pass
            try:
                s.close()
            except OSError:
                pass
        self._accept_thread.join(timeout=2.0)
        for t in threads:
            t.join(timeout=2.0)
