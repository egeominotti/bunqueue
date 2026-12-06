"""Connection establishment, authentication, backoff, and close lifecycle."""

from __future__ import annotations

import socket
import threading
import time
from typing import Optional

from .errors import AuthError, CommandError, CommandTimeoutError, ConnectionClosedError
from .transport import close_socket, enable_keepalive, shutdown_socket
from .wire import _build_ssl_context


class ConnectionLifecycle:
    @property
    def generation(self) -> int:
        """Monotonic counter bumped on every successful reconnect."""
        return self._generation

    def connect(self) -> None:
        """Open the socket and authenticate before publishing it as connected."""
        aborted_reader: Optional[threading.Thread] = None
        pending_error: Optional[BaseException] = None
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
            try:
                raw = socket.create_connection(
                    (self.host, self.port), timeout=self.connect_timeout
                )
            except OSError as exc:
                self._note_connect_failure()
                self._telemetry.emit("error", operation="connect", error=str(exc))
                raise ConnectionClosedError(f"connect failed: {exc}") from exc
            try:
                raw.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
                enable_keepalive(raw)
                context = _build_ssl_context(self.tls, self.host)
            except Exception:
                close_socket(raw)
                raise
            if context is not None:
                try:
                    raw = context.wrap_socket(raw, server_hostname=self.host)
                except OSError as exc:
                    close_socket(raw)
                    self._note_connect_failure()
                    self._telemetry.emit("error", operation="tls", error=str(exc))
                    raise ConnectionClosedError(f"TLS handshake failed: {exc}") from exc

            self._failed_attempts = 0
            self._next_attempt_at = 0.0
            raw.settimeout(None)
            self._scope_seq += 1
            scope = self._scope_seq
            self._consecutive_timeouts = 0
            reader = threading.Thread(target=self._read_loop, args=(raw, scope), daemon=True)
            try:
                reader.start()
            except Exception:
                close_socket(raw)
                raise

            if self.token:
                self._auth_sock = raw
                try:
                    self._send({"cmd": "Auth", "token": self.token}, _sock=raw, _scope=scope)
                except CommandError as exc:
                    self._telemetry.emit("auth", ok=False)
                    pending_error = AuthError(str(exc))
                    pending_error.__cause__ = exc
                except (CommandTimeoutError, ConnectionClosedError) as exc:
                    self._telemetry.emit("auth", ok=False)
                    pending_error = ConnectionClosedError(f"auth failed: {exc}")
                    pending_error.__cause__ = exc
                except Exception as exc:
                    self._telemetry.emit("auth", ok=False)
                    pending_error = exc
                finally:
                    self._auth_sock = None
                if pending_error is not None:
                    shutdown_socket(raw)
                    self._fail_pending(scope)
                    aborted_reader = reader
                else:
                    self._telemetry.emit("auth", ok=True)

            if pending_error is None and self._closed:
                shutdown_socket(raw)
                self._fail_pending(scope)
                aborted_reader = reader
                pending_error = ConnectionClosedError("connection closed by client")

            if pending_error is None:
                self._sock = raw
                self._sock_scope = scope
                self._generation += 1
                self._connected = True
                self._telemetry.emit(
                    "connect",
                    host=self.host,
                    port=self.port,
                    generation=self._generation,
                    duration_ms=self._telemetry.now_ms() - started_at,
                )

        if aborted_reader is not None:
            aborted_reader.join(timeout=2.0)
        if pending_error is not None:
            raise pending_error

    def _note_connect_failure(self) -> None:
        self._failed_attempts += 1
        # 0.5 s doubling to a 5 s cap. The exponent is bounded so a long outage
        # (2**1024 after ~1025 failures) can never overflow the float math.
        backoff = min(0.5 * 2.0 ** min(self._failed_attempts - 1, 4), 5.0)
        self._next_attempt_at = time.monotonic() + backoff
        self._telemetry.emit(
            "reconnect_scheduled",
            host=self.host,
            port=self.port,
            attempt=self._failed_attempts,
            delay_ms=backoff * 1000,
        )

    def _note_timeout(self, gen: int) -> None:
        """Tear down after repeated timeouts on the matching socket generation."""
        should_teardown = False
        with self._conn_lock:
            if gen != self._generation or not self._connected:
                return
            self._consecutive_timeouts += 1
            if self._consecutive_timeouts >= self._max_command_timeouts:
                should_teardown = True
        if should_teardown:
            self._teardown(expected_gen=gen)

    def close(self) -> None:
        self._closed = True
        auth_sock = getattr(self, "_auth_sock", None)
        if auth_sock is not None:
            shutdown_socket(auth_sock)
        self._teardown()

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
        self,
        expected_sock: Optional[socket.socket] = None,
        expected_gen: Optional[int] = None,
    ) -> None:
        with self._conn_lock:
            if expected_sock is not None and self._sock is not expected_sock:
                return
            if expected_gen is not None and self._generation != expected_gen:
                return
            was_connected = self._connected
            gen = self._generation
            scope = self._sock_scope
            self._connected = False
            self._consecutive_timeouts = 0
            sock, self._sock = self._sock, None
        if sock is not None:
            shutdown_socket(sock)  # wakes the reader, which then closes it
        scoped = expected_sock is not None or expected_gen is not None
        self._fail_pending(scope if scoped else None)
        if was_connected:
            self._telemetry.emit(
                "disconnect", host=self.host, port=self.port, generation=gen
            )

    @property
    def connected(self) -> bool:
        return self._connected
