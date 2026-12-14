"""RED->GREEN regressions for Skeptic R1 socket_io finding (#5 poll high FD & dial_tcp cleanup)."""

from __future__ import annotations

import select
import shutil
import socket
import ssl
import subprocess
import tempfile
import threading
from pathlib import Path
from typing import Any, List

from bunqueue import ConnectionClosedError, socket_io
from bunqueue.socket_io import TlsSocketState, dial_tcp, recv_chunk, send_all_tls
from tests.real_tcp_proxy import shared_server

try:
    import fcntl
    import resource
except ImportError:  # pragma: no cover - non-POSIX
    fcntl = None  # type: ignore[assignment]
    resource = None  # type: ignore[assignment]


def _dup_high_fd(sock: socket.socket, min_fd: int = 1050) -> socket.socket | None:
    """Duplicate ``sock`` onto a real kernel FD >= ``min_fd`` when RLIMIT_NOFILE allows it."""
    if fcntl is None or resource is None or not hasattr(fcntl, "F_DUPFD"):
        return None
    soft, _hard = resource.getrlimit(resource.RLIMIT_NOFILE)
    if soft <= min_fd + 50:
        return None
    high_fd = fcntl.fcntl(sock.fileno(), fcntl.F_DUPFD, min_fd)
    return socket.socket(fileno=high_fd)


def _make_self_signed_cert(tmp_dir: str) -> tuple[str, str]:
    cert = str(Path(tmp_dir) / "cert.pem")
    key = str(Path(tmp_dir) / "key.pem")
    subprocess.run(
        [
            "openssl", "req", "-x509", "-newkey", "rsa:2048",
            "-keyout", key, "-out", cert, "-days", "1", "-nodes",
            "-subj", "/CN=localhost",
            "-addext", "subjectAltName=IP:127.0.0.1,DNS:localhost",
        ],
        check=True,
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
    )
    return cert, key


def test_wait_fd_poll_handles_high_fd_and_dial_tcp_base_exception_cleanup() -> None:
    """Finding #5: _wait_fd uses select.poll (FD >= 1024 safe) and dial_tcp cleans up FDs."""
    assert hasattr(socket_io, "_wait_fd"), "_wait_fd helper missing in socket_io"
    wait_fd = socket_io._wait_fd

    # 1) Real OS socketpair readiness transitions (POLLOUT, idle timeout [], POLLIN, POLLHUP)
    a, b = socket.socketpair()
    high_sock = None
    try:
        assert wait_fd(a, write=True, timeout=0.05) is True
        assert wait_fd(a, read=True, timeout=0.01) is False
        b.sendall(b"hi")
        assert wait_fd(a, read=True, timeout=0.05) is True
        assert a.recv(2) == b"hi"

        # Real kernel FD >= 1024 via F_DUPFD when RLIMIT_NOFILE > 1100 and poll() exists
        if hasattr(select, "poll"):
            high_sock = _dup_high_fd(a, 1050)
            if high_sock is not None:
                assert high_sock.fileno() >= 1050
                assert wait_fd(high_sock, write=True, timeout=0.05) is True
                assert wait_fd(high_sock, read=True, timeout=0.01) is False
                b.sendall(b"z")
                assert wait_fd(high_sock, read=True, timeout=0.05) is True
                assert high_sock.recv(1) == b"z"

        b.close()
        assert wait_fd(a, read=True, timeout=0.05) is True  # POLLHUP / EOF is ready
    finally:
        if high_sock is not None:
            high_sock.close()
        a.close()
        b.close()

    # 2) Real non-blocking TLS send_all_tls and recv_chunk (with real FD >= 1050 when permitted)
    if shutil.which("openssl"):
        with tempfile.TemporaryDirectory() as tmp:
            cert, key = _make_self_signed_cert(tmp)
            srv_ctx = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
            srv_ctx.load_cert_chain(certfile=cert, keyfile=key)
            cli_ctx = ssl.create_default_context(cafile=cert)
            raw_srv, raw_cli = socket.socketpair()
            cli_fd_sock = _dup_high_fd(raw_cli, 1050) if hasattr(select, "poll") else None
            if cli_fd_sock is not None:
                raw_cli.close()
                raw_cli = cli_fd_sock
            payload = b"hello-tls-" * 16_384  # 160 KiB exercises non-blocking SSLWantWrite/Read
            srv_errs: List[BaseException] = []

            def tls_peer() -> None:
                srv_ssl = None
                try:
                    srv_ssl = srv_ctx.wrap_socket(raw_srv, server_side=True)
                    received = bytearray()
                    while len(received) < len(payload):
                        chunk = srv_ssl.recv(65536)
                        if not chunk:
                            break
                        received.extend(chunk)
                    assert bytes(received) == payload
                    srv_ssl.sendall(b"ok")
                except BaseException as exc:  # noqa: BLE001
                    srv_errs.append(exc)
                finally:
                    if srv_ssl is not None:
                        srv_ssl.close()
                    else:
                        raw_srv.close()

            t_peer = threading.Thread(target=tls_peer, daemon=True)
            t_peer.start()
            cli_ssl = cli_ctx.wrap_socket(raw_cli, server_hostname="localhost")
            cli_ssl.setblocking(False)
            tls_state = TlsSocketState()
            try:
                send_all_tls(cli_ssl, payload, 5.0, tls_state)
                assert recv_chunk(cli_ssl, tls_state) == b"ok"
                tls_state.closed.set()
                assert recv_chunk(cli_ssl, tls_state) == b""
                try:
                    send_all_tls(cli_ssl, b"after-close", 1.0, tls_state)
                    raise AssertionError("expected ConnectionClosedError when tls_state.closed is set")
                except ConnectionClosedError:
                    pass
            finally:
                cli_ssl.close()
                t_peer.join(timeout=3.0)
            assert srv_errs == [], f"TLS peer error: {srv_errs}"

    # 3) Real dial_tcp against shared_server(), refused port, closed client, and BaseException cleanup
    srv = shared_server()
    connecting_ok: List[Any] = []
    connected = dial_tcp("127.0.0.1", srv.port, 5.0, lambda: False, connecting_ok.append)
    try:
        assert connected.fileno() != -1
        assert connecting_ok and connecting_ok[-1] is connected
    finally:
        connected.close()

    # Refused port: bind ephemeral port and close immediately -> ECONNREFUSED; FD closed & cleared
    probe = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    probe.bind(("127.0.0.1", 0))
    closed_port = probe.getsockname()[1]
    probe.close()
    connecting_refused: List[Any] = []
    try:
        dial_tcp("127.0.0.1", closed_port, 2.0, lambda: False, connecting_refused.append)
        raise AssertionError("expected OSError connecting to closed port")
    except OSError:
        pass
    assert connecting_refused and connecting_refused[-1] is None
    for s in connecting_refused:
        if s is not None:
            assert s.fileno() == -1, "dial_tcp leaked socket FD on refused port"

    # Client already closed -> ConnectionClosedError with zero socket created
    connecting_closed: List[Any] = []
    try:
        dial_tcp("127.0.0.1", srv.port, 2.0, lambda: True, connecting_closed.append)
        raise AssertionError("expected ConnectionClosedError when is_closed() is True")
    except ConnectionClosedError:
        pass
    assert connecting_closed == []

    # BaseException from is_closed() during non-blocking EINPROGRESS connect cleans up socket FD
    class _InterruptBase(BaseException):
        pass

    calls = {"n": 0}

    def interrupt_on_poll() -> bool:
        calls["n"] += 1
        if calls["n"] >= 2:
            raise _InterruptBase("stop")
        return False

    connecting_intr: List[Any] = []
    try:
        sock_intr = dial_tcp("127.0.0.1", srv.port, 2.0, interrupt_on_poll, connecting_intr.append)
        # If loopback connect_ex completed synchronously (err == 0), close cleanly.
        sock_intr.close()
    except _InterruptBase:
        assert connecting_intr and connecting_intr[-1] is None
        for s in connecting_intr:
            if s is not None:
                assert s.fileno() == -1, "dial_tcp leaked socket FD on BaseException"
