"""TCP connection to a bunqueue server (pipelined msgpack frames, thread-safe)."""

from __future__ import annotations

import math
import socket
import threading
import time
from concurrent.futures import Future
from concurrent.futures import TimeoutError as FutureTimeoutError
from typing import Any, Dict, List, Optional, Tuple

from .connection_lifecycle import ConnectionLifecycle, TelemetryEvent
from .durations import command_timeout_s, connect_timeout_s
from .errors import CommandError, CommandTimeoutError, ConnectionClosedError
from .telemetry import Telemetry, TelemetryHandler
from .transport import (
    TlsSocketState,
    close_socket,
    decode_frame,
    encode_command,
    read_frames,
    send_all_bounded,
)
from .wire import MAX_FRAME_SIZE, PROTOCOL_VERSION, TlsOption, _compact

__all__ = ["Connection", "TlsOption", "_compact", "PROTOCOL_VERSION", "MAX_FRAME_SIZE"]


class Connection(ConnectionLifecycle):
    """A single pipelined TCP connection to a bunqueue server."""

    def __init__(
        self,
        host: str = "localhost",
        port: int = 6789,
        token: Optional[str] = None,
        tls: TlsOption = None,
        connect_timeout: Optional[float] = 5.0,
        command_timeout: Optional[float] = 10.0,
        on_telemetry: Optional[TelemetryHandler] = None,
    ) -> None:
        self.connect_timeout = connect_timeout_s(connect_timeout)
        self.command_timeout = command_timeout_s(command_timeout)
        self.host, self.port, self.token, self.tls = host, port, token, tls
        self._telemetry = Telemetry(on_telemetry)

        self._sock: Optional[socket.socket] = None
        self._tls_state: Optional[TlsSocketState] = None
        self._connecting_sock: Optional[socket.socket] = None
        self._auth_target: Optional[Tuple[socket.socket, Optional[TlsSocketState]]] = None
        self._reader_thread: Optional[threading.Thread] = None
        self._connected = self._closed = False
        self._conn_lock = threading.RLock()
        self._write_lock, self._pending_lock = threading.Lock(), threading.Lock()
        self._pending: Dict[str, Future] = {}
        self._pending_gen: Dict[str, int] = {}
        self._req_counter = self._generation = self._scope_seq = self._sock_scope = 0
        self._failed_attempts, self._next_attempt_at = 0, 0.0
        self._max_command_timeouts, self._consecutive_timeouts = 3, 0

    # ------------------------------------------------------------- commands

    def call(self, command: Dict[str, Any], timeout: Optional[float] = None) -> Dict[str, Any]:
        """Send a command and wait for its response (lazy reconnect)."""
        return self._call_with_generation(command, timeout)[0]

    def _call_with_generation(
        self, command: Dict[str, Any], timeout: Optional[float] = None
    ) -> Tuple[Dict[str, Any], int]:
        """Send a command and return ``(response, sent_generation)``."""
        if timeout is not None:
            timeout = command_timeout_s(timeout, "timeout")
        if not self._connected:
            self.connect()
        gen_out: List[int] = []
        resp = self._send(command, timeout, _gen_out=gen_out)
        return resp, (gen_out[0] if gen_out else self._generation)

    def _register_pending(
        self,
        req_id: str,
        fut: Future,
        _sock: Optional[socket.socket],
        _scope: Optional[int],
        _tls_state: Optional[TlsSocketState],
    ) -> Tuple[socket.socket, int, Optional[TlsSocketState]]:
        if _sock is not None:
            scope = self._sock_scope if _scope is None else _scope
            with self._pending_lock:
                self._pending[req_id] = fut
                self._pending_gen[req_id] = scope
            return _sock, self._generation, _tls_state
        with self._conn_lock:
            if not self._connected or self._sock is None:
                raise ConnectionClosedError("socket gone")
            sock, gen, scope, tls_state = (
                self._sock, self._generation, self._sock_scope, self._tls_state
            )
            with self._pending_lock:
                self._pending[req_id] = fut
                self._pending_gen[req_id] = scope
            return sock, gen, tls_state

    def _send(
        self,
        command: Dict[str, Any],
        timeout: Optional[float] = None,
        *,
        _sock: Optional[socket.socket] = None,
        _scope: Optional[int] = None,
        _tls_state: Optional[TlsSocketState] = None,
        _events: Optional[List[TelemetryEvent]] = None,
        _gen_out: Optional[List[int]] = None,
    ) -> Dict[str, Any]:
        """Frame + write a command and await its response on the open socket."""
        started_at = self._telemetry.now_ms()
        with self._pending_lock:
            self._req_counter = (self._req_counter + 1) & 0x7FFFFFFF
            req_id = str(self._req_counter)
        try:
            frame = encode_command(command, req_id)
        except Exception as exc:
            self._record_event(_events, "error", operation="serialize", error=str(exc))
            raise

        fut: Future = Future()
        sock, gen, tls_state = self._register_pending(req_id, fut, _sock, _scope, _tls_state)
        if _gen_out is not None:
            _gen_out.append(gen)
        wait = timeout if timeout is not None else self.command_timeout
        deadline = None if math.isinf(wait) else time.monotonic() + wait
        lock_wait = None if deadline is None else deadline - time.monotonic()
        acquired = (
            self._write_lock.acquire()
            if lock_wait is None
            else (lock_wait > 0 and self._write_lock.acquire(timeout=lock_wait))
        )
        if not acquired:
            self._drop_pending(req_id)
            self._record_event(_events, "command_timeout", cmd=command.get("cmd"), req_id=req_id)
            raise CommandTimeoutError(f"write timed out for {command.get('cmd')}") from None

        wrote_flag = [False]
        write_err: Optional[BaseException] = None
        try:
            if fut.done():
                write_err = ConnectionClosedError("connection lost")
            else:
                write_timeout = None if deadline is None else max(0.0, deadline - time.monotonic())
                send_all_bounded(sock, frame, write_timeout, tls_state, wrote_flag)
        except BaseException as exc:
            write_err = exc
        finally:
            self._write_lock.release()

        if write_err is not None:
            self._drop_pending(req_id)
            if isinstance(write_err, TimeoutError):
                if getattr(write_err, "wrote_any", wrote_flag[0]):
                    self._teardown(expected_sock=sock, expected_gen=gen)
                self._record_event(_events, "command_timeout", cmd=command.get("cmd"), req_id=req_id)
                raise CommandTimeoutError(f"write timed out for {command.get('cmd')}") from None
            if isinstance(write_err, ConnectionClosedError):
                raise write_err
            if isinstance(write_err, OSError):
                self._teardown(expected_sock=sock, expected_gen=gen)
                self._record_event(_events, "error", operation="write", error=str(write_err))
                raise ConnectionClosedError(f"send failed: {write_err}") from write_err
            if wrote_flag[0]:
                self._teardown(expected_sock=sock, expected_gen=gen)
            raise write_err

        try:
            remaining = None if deadline is None else max(0.0, deadline - time.monotonic())
            response = fut.result(remaining)
        except FutureTimeoutError:
            self._drop_pending(req_id)
            self._note_timeout(gen)
            self._record_event(_events, "command_timeout", cmd=command.get("cmd"), req_id=req_id)
            raise CommandTimeoutError(f"no response for {command.get('cmd')} within timeout") from None
        except BaseException:
            self._drop_pending(req_id)
            raise

        with self._conn_lock:
            if gen == self._generation:
                self._consecutive_timeouts = 0
        if isinstance(response, BaseException):
            raise response
        self._record_event(
            _events, "command", cmd=command.get("cmd"), req_id=req_id,
            duration_ms=self._telemetry.now_ms() - started_at, ok=bool(response.get("ok")),
        )
        if not response.get("ok"):
            raise CommandError(str(response.get("error", "unknown server error")))
        return response

    def _drop_pending(self, req_id: str) -> None:
        with self._pending_lock:
            self._pending.pop(req_id, None)
            self._pending_gen.pop(req_id, None)

    def ping(self) -> bool:
        try:
            response = self.call({"cmd": "Ping"})
        except (ConnectionClosedError, CommandTimeoutError, CommandError):
            return False
        data = response.get("data")
        return bool(isinstance(data, dict) and data.get("pong"))

    def hello(self) -> Dict[str, Any]:
        """Protocol negotiation; returns server name/version/protocolVersion."""
        return self.call({
            "cmd": "Hello", "protocolVersion": PROTOCOL_VERSION,
            "capabilities": ["pipelining", "separate-job-name"],
        })

    def _read_loop(
        self,
        sock: socket.socket,
        scope: Optional[int] = None,
        tls_state: Optional[TlsSocketState] = None,
    ) -> None:
        try:
            read_frames(sock, tls_state, self._dispatch)
        except (OSError, ValueError, ConnectionClosedError):
            pass
        finally:
            if scope is not None:
                self._fail_pending(scope)
            self._teardown(expected_sock=sock)
            close_socket(sock, tls_state)

    def _dispatch(self, frame: bytes) -> None:
        message = decode_frame(frame)
        req_id = message.get("reqId")
        if req_id is None:
            if message.get("type") == "event":
                return
            raise ConnectionClosedError("protocol error: missing reqId")
        key = str(req_id)
        with self._pending_lock:
            fut = self._pending.pop(key, None)
            self._pending_gen.pop(key, None)
        if fut is not None and not fut.done():
            fut.set_result(message)
