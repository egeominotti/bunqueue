"""Connection establishment, authentication, backoff, and close lifecycle."""

from __future__ import annotations

import random
import socket
import ssl
import threading
import time
from typing import Any, Dict, List, Optional, Tuple

from .errors import AuthError, CommandError, CommandTimeoutError, ConnectionClosedError
from .transport import (
    TlsSocketState, close_socket, dial_tcp, enable_keepalive, shutdown_socket,
)
from .wire import _build_ssl_context

TelemetryEvent = Tuple[str, Dict[str, Any]]


class ConnectionLifecycle:
    @property
    def generation(self) -> int:
        """Monotonic counter bumped on every successful reconnect."""
        return self._generation

    def reconnect_delay_s(self) -> float:
        """Seconds remaining in the reconnect cooldown (0.0 when ready)."""
        with self._conn_lock:
            remaining = self._next_attempt_at - time.monotonic()
        return remaining if remaining > 0.0 else 0.0

    def _emit_events(self, events: List[TelemetryEvent]) -> None:
        for event_type, fields in events:
            self._telemetry.emit(event_type, **fields)

    def _record_event(
        self, events: Optional[List[TelemetryEvent]], event_type: str, **fields: Any
    ) -> None:
        if events is not None:
            events.append((event_type, fields))
        else:
            self._telemetry.emit(event_type, **fields)

    def _open_socket(self, events: List[TelemetryEvent]) -> socket.socket:
        try:
            raw = dial_tcp(
                self.host, self.port, self.connect_timeout,
                lambda: self._closed, lambda s: setattr(self, "_connecting_sock", s),
            )
        except ConnectionClosedError:
            raise
        except OSError as exc:
            self._note_connect_failure(events)
            events.append(("error", {"operation": "connect", "error": str(exc)}))
            raise ConnectionClosedError(f"connect failed: {exc}") from exc

        self._connecting_sock = raw
        try:
            if self._closed:
                close_socket(raw)
                raise ConnectionClosedError("connection closed by client")
            raw.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
            enable_keepalive(raw)
            context = _build_ssl_context(self.tls, self.host)
            if context is not None:
                try:
                    raw = context.wrap_socket(raw, server_hostname=self.host)
                except OSError as exc:
                    close_socket(raw)
                    self._note_connect_failure(events)
                    events.append(("error", {"operation": "tls", "error": str(exc)}))
                    raise ConnectionClosedError(f"TLS handshake failed: {exc}") from exc
            return raw
        except ConnectionClosedError:
            raise
        except BaseException:
            close_socket(raw)
            raise
        finally:
            self._connecting_sock = None

    def _authenticate(
        self, raw: socket.socket, scope: int,
        tls_state: Optional[TlsSocketState], events: List[TelemetryEvent],
    ) -> Optional[BaseException]:
        self._auth_target = (raw, tls_state)
        try:
            if self._closed:
                return ConnectionClosedError("connection closed by client")
            self._send(
                {"cmd": "Auth", "token": self.token},
                _sock=raw, _scope=scope, _tls_state=tls_state, _events=events,
            )
            events.append(("auth", {"ok": True}))
            return None
        except CommandError as exc:
            events.append(("auth", {"ok": False}))
            if not self._closed:
                self._note_connect_failure(events)
            err: BaseException = AuthError(str(exc))
            err.__cause__ = exc
            return err
        except (CommandTimeoutError, ConnectionClosedError) as exc:
            events.append(("auth", {"ok": False}))
            if not self._closed:
                self._note_connect_failure(events)
            err = ConnectionClosedError(f"auth failed: {exc}")
            err.__cause__ = exc
            return err
        except BaseException as exc:
            events.append(("auth", {"ok": False}))
            return exc
        finally:
            self._auth_target = None

    def connect(self) -> None:
        """Open the socket and authenticate before publishing it as connected."""
        aborted_reader: Optional[threading.Thread] = None
        pending_error: Optional[BaseException] = None
        events: List[TelemetryEvent] = []
        try:
            with self._conn_lock:
                if self._connected:
                    return
                if self._closed:
                    raise ConnectionClosedError("connection closed by client")
                now = time.monotonic()
                if now < self._next_attempt_at:
                    remaining = int((self._next_attempt_at - now) * 1000)
                    raise ConnectionClosedError(f"server unreachable, retry in {remaining}ms")

                started_at = self._telemetry.now_ms()
                raw = self._open_socket(events)
                tls_state = TlsSocketState() if isinstance(raw, ssl.SSLSocket) else None
                raw.setblocking(False) if tls_state is not None else raw.settimeout(None)
                self._scope_seq += 1
                scope = self._scope_seq
                self._consecutive_timeouts = 0
                reader = threading.Thread(
                    target=self._read_loop, args=(raw, scope, tls_state), daemon=True
                )
                try:
                    reader.start()
                except Exception:
                    close_socket(raw, tls_state)
                    raise

                if self.token:
                    pending_error = self._authenticate(raw, scope, tls_state, events)
                if pending_error is None and self._closed:
                    pending_error = ConnectionClosedError("connection closed by client")

                if pending_error is not None:
                    shutdown_socket(raw, tls_state)
                    self._fail_pending(scope)
                    aborted_reader = reader
                else:
                    self._failed_attempts, self._next_attempt_at = 0, 0.0
                    self._sock, self._tls_state, self._reader_thread = raw, tls_state, reader
                    self._sock_scope, self._generation, self._connected = (
                        scope, self._generation + 1, True
                    )
                    events.append(("connect", {
                        "host": self.host, "port": self.port, "generation": self._generation,
                        "duration_ms": self._telemetry.now_ms() - started_at,
                    }))
        finally:
            if aborted_reader is not None:
                aborted_reader.join(timeout=2.0)
            self._emit_events(events)
        if pending_error is not None:
            raise pending_error

    def _note_connect_failure(self, events: Optional[List[TelemetryEvent]] = None) -> None:
        self._failed_attempts += 1
        base = min(0.5 * 2.0 ** min(self._failed_attempts - 1, 4), 5.0)
        backoff = max(0.5, min(base * random.uniform(0.85, 1.15), 5.0))
        self._next_attempt_at = time.monotonic() + backoff
        self._record_event(
            events, "reconnect_scheduled", host=self.host, port=self.port,
            attempt=self._failed_attempts, delay_ms=backoff * 1000,
        )

    def _note_timeout(self, gen: int) -> None:
        should_teardown = False
        with self._conn_lock:
            if gen != self._generation or not self._connected:
                return
            self._consecutive_timeouts += 1
            should_teardown = self._consecutive_timeouts >= self._max_command_timeouts
        if should_teardown:
            self._teardown(expected_gen=gen)

    def close(self) -> None:
        self._closed = True
        conn_sock = getattr(self, "_connecting_sock", None)
        if conn_sock is not None:
            shutdown_socket(conn_sock)
        auth_target = getattr(self, "_auth_target", None)
        if auth_target is not None:
            shutdown_socket(auth_target[0], auth_target[1])
        reader = self._teardown()
        if reader is not None and reader is not threading.current_thread():
            reader.join(timeout=2.0)

    def _fail_pending(self, gen: Optional[int] = None) -> None:
        with self._pending_lock:
            if gen is None:
                pending = list(self._pending.values())
                self._pending.clear()
                self._pending_gen.clear()
            else:
                keys = [k for k, g in self._pending_gen.items() if g == gen]
                pending = [self._pending.pop(k) for k in keys if k in self._pending]
                for k in keys:
                    self._pending_gen.pop(k, None)
        for fut in pending:
            if not fut.done():
                fut.set_result(ConnectionClosedError("connection lost"))

    def _teardown(
        self, expected_sock: Optional[socket.socket] = None, expected_gen: Optional[int] = None,
    ) -> Optional[threading.Thread]:
        with self._conn_lock:
            if expected_sock is not None and self._sock is not expected_sock:
                return None
            if expected_gen is not None and self._generation != expected_gen:
                return None
            was_connected, gen, scope = self._connected, self._generation, self._sock_scope
            self._connected, self._consecutive_timeouts = False, 0
            sock, self._sock = self._sock, None
            tls_state, self._tls_state = self._tls_state, None
            reader, self._reader_thread = self._reader_thread, None
        if sock is not None:
            shutdown_socket(sock, tls_state)
        self._fail_pending(scope if (expected_sock is not None or expected_gen is not None) else None)
        if was_connected:
            self._telemetry.emit("disconnect", host=self.host, port=self.port, generation=gen)
        return reader

    @property
    def connected(self) -> bool:
        return self._connected
