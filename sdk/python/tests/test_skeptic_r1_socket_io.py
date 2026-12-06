"""RED->GREEN regressions for Skeptic R1 socket_io finding (#5 poll high FD & dial_tcp cleanup)."""

from __future__ import annotations

import errno
import select
import socket
import types
from typing import Any, List

from bunqueue import socket_io
from bunqueue.socket_io import TlsSocketState, dial_tcp, recv_chunk, send_all_tls


def test_wait_fd_poll_handles_high_fd_and_dial_tcp_base_exception_cleanup() -> None:
    """Finding #5: _wait_fd uses select.poll (FD >= 1024 safe) and dial_tcp closes on BaseException."""
    assert hasattr(socket_io, "_wait_fd"), "_wait_fd helper missing in socket_io"
    wait_fd = socket_io._wait_fd

    class HighFdSock:
        def fileno(self) -> int:
            return 2048

    # 1) Real select.poll() accepts FD >= 1024 without raising select()'s ValueError
    if hasattr(select, "poll"):
        assert wait_fd(HighFdSock(), write=True, timeout=0.01) is True

        # Verify POLLERR / POLLHUP / POLLNVAL / POLLOUT treated as ready, [] as False
        for revents, expected in (
            ([(2048, select.POLLOUT)], True),
            ([(2048, select.POLLERR)], True),
            ([(2048, select.POLLHUP)], True),
            ([(2048, select.POLLNVAL)], True),
            ([], False),
        ):
            class FakePoller:
                def register(self, _s: Any, _m: int) -> None:
                    pass

                def poll(self, _ms: float) -> List[tuple]:
                    return revents

            orig_poll = select.poll
            select.poll = lambda: FakePoller()  # type: ignore[assignment]
            try:
                assert wait_fd(HighFdSock(), write=True, timeout=0.01) is expected
            finally:
                select.poll = orig_poll  # type: ignore[assignment]

    # 2) send_all_tls and recv_chunk with FD >= 1024 must not hit select.select() ValueError
    tls_state = TlsSocketState()
    calls = {"send": 0, "recv": 0}

    class FakeHighTlsSock:
        def fileno(self) -> int:
            return 2048

        def send(self, chunk: Any) -> int:
            calls["send"] += 1
            if calls["send"] == 1:
                raise BlockingIOError()
            return len(chunk)

        def recv(self, _n: int) -> bytes:
            calls["recv"] += 1
            if calls["recv"] == 1:
                raise BlockingIOError()
            return b"ok"

    send_all_tls(FakeHighTlsSock(), b"hello", 1.0, tls_state)  # type: ignore[arg-type]
    assert recv_chunk(FakeHighTlsSock(), tls_state) == b"ok"  # type: ignore[arg-type]

    # 3) Fallback to select.select() when select.poll is absent (e.g. Windows)
    a, b = socket.socketpair()
    orig_select_mod = socket_io.select
    socket_io.select = types.SimpleNamespace(select=select.select)  # type: ignore[assignment]
    try:
        assert wait_fd(a, write=True, timeout=0.05) is True
    finally:
        socket_io.select = orig_select_mod
        a.close()
        b.close()

    # 4) dial_tcp cleans up socket FD and _connecting_sock on non-OSError BaseException
    class _InterruptBase(BaseException):
        pass

    closed_socks: List[bool] = []
    connecting_history: List[Any] = []

    class FakeDialSock:
        def setblocking(self, _flag: bool) -> None:
            pass

        def connect_ex(self, _sa: Any) -> int:
            return errno.EINPROGRESS

        def fileno(self) -> int:
            return 2048

        def close(self) -> None:
            closed_socks.append(True)

    orig_sock = socket_io.socket.socket
    orig_getaddr = socket_io.socket.getaddrinfo
    orig_wait = socket_io._wait_fd
    socket_io.socket.getaddrinfo = lambda *_a: [(socket.AF_INET, socket.SOCK_STREAM, 0, "", ("127.0.0.1", 1))]  # type: ignore[assignment]
    socket_io.socket.socket = lambda *_a: FakeDialSock()  # type: ignore[assignment]
    socket_io._wait_fd = lambda *_a, **_kw: (_ for _ in ()).throw(_InterruptBase("stop"))  # type: ignore[assignment]
    try:
        try:
            dial_tcp("127.0.0.1", 1, 1.0, lambda: False, connecting_history.append)
            raise AssertionError("expected _InterruptBase")
        except _InterruptBase:
            pass
        assert closed_socks == [True], "dial_tcp leaked socket FD on BaseException"
        assert connecting_history[-1] is None, "dial_tcp left _connecting_sock set on BaseException"
    finally:
        socket_io.socket.socket = orig_sock  # type: ignore[assignment]
        socket_io.socket.getaddrinfo = orig_getaddr  # type: ignore[assignment]
        socket_io._wait_fd = orig_wait  # type: ignore[assignment]
