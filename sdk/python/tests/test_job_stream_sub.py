"""Broker-free unit tests for Queue.stream_job() dedicated TCP subscription."""

from __future__ import annotations

import socket
import struct
import sys
import threading
import time
from typing import Any, Callable, Dict, List, Optional

import msgpack
from worker_fakes import run_module

from bunqueue import AuthError, CommandError, Connection, ConnectionClosedError, Queue


def _assert_raises(exc_type: Any, fn: Any, match: str = "") -> None:
    try:
        fn()
    except exc_type as exc:
        if match and match not in str(exc).lower():
            raise AssertionError(f"{match!r} not in {str(exc)!r}") from exc
        return
    except BaseException as exc:  # noqa: BLE001
        raise AssertionError(f"expected {exc_type.__name__}, got {type(exc).__name__}: {exc}") from exc
    raise AssertionError(f"expected {exc_type.__name__}, got no exception")


def _pack(msg: Dict[str, Any]) -> bytes:
    body = msgpack.packb(msg, use_bin_type=True)
    return struct.pack(">I", len(body)) + body


def _recv_frame(sock: socket.socket) -> Optional[Dict[str, Any]]:
    hdr = b""
    while len(hdr) < 4:
        chunk = sock.recv(4 - len(hdr))
        if not chunk:
            return None
        hdr += chunk
    (length,) = struct.unpack(">I", hdr)
    body = b""
    while len(body) < length:
        chunk = sock.recv(length - len(body))
        if not chunk:
            return None
        body += chunk
    return msgpack.unpackb(body, raw=False)


def _run_mock_server(handler: Callable[[socket.socket], None]) -> tuple[int, threading.Thread]:
    srv = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    srv.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    srv.bind(("127.0.0.1", 0))
    srv.listen(4)
    port = srv.getsockname()[1]

    def _serve() -> None:
        try:
            conn, _ = srv.accept()
            with conn:
                conn.settimeout(5.0)
                handler(conn)
        finally:
            srv.close()

    thread = threading.Thread(target=_serve, daemon=True)
    thread.start()
    return port, thread


def test_stream_job_auth_dedup_coalesced_and_unsubscribe() -> None:
    received: List[Dict[str, Any]] = []

    def handler(sock: socket.socket) -> None:
        auth = _recv_frame(sock)
        assert auth is not None and auth["cmd"] == "Auth" and auth["token"] == "sec-1"
        received.append(auth)
        sock.sendall(_pack({"ok": True, "reqId": auth["reqId"]}))

        sub = _recv_frame(sock)
        assert sub is not None and sub["cmd"] == "SubscribeJobStream"
        received.append(sub)
        wire = b"".join([
            _pack({"ok": True, "reqId": sub["reqId"], "data": {"subscribed": True, "id": "j1", "closed": False, "truncated": False}}),
            _pack({"type": "stream", "jobId": "other", "chunk": {"seq": 2, "event": "token", "data": "nope", "timestamp": 1}}),
            _pack({"type": "stream", "jobId": "j1", "chunk": {"seq": 1, "event": "token", "data": "dup-old", "timestamp": 1}}),
            _pack({"type": "stream", "jobId": "j1", "chunk": {"seq": 2, "event": "token", "data": "A", "timestamp": 2}}),
            _pack({"type": "stream", "jobId": "j1", "chunk": {"seq": 2, "event": "token", "data": "dup-2", "timestamp": 2}}),
            _pack({"type": "stream", "jobId": "j1", "chunk": {"seq": 3, "event": "token", "data": "B", "timestamp": 3}}),
            _pack({"type": "streamEnd", "jobId": "j1", "state": "completed", "result": "AB"}),
        ])
        sock.sendall(wire)
        unsub = _recv_frame(sock)
        if unsub is not None:
            received.append(unsub)

    port, thread = _run_mock_server(handler)
    with Queue("s", host="127.0.0.1", port=port, token="sec-1") as q:
        _assert_raises(ValueError, lambda: q.stream_job("", after_seq=0))
        _assert_raises(ValueError, lambda: q.stream_job("j1", after_seq=-1))
        _assert_raises(ValueError, lambda: q.stream_job("j1", after_seq=True))  # type: ignore[arg-type]

        events = list(q.stream_job("j1", after_seq=1))
        assert events == [
            {"type": "chunk", "seq": 2, "event": "token", "data": "A", "timestamp": 2},
            {"type": "chunk", "seq": 3, "event": "token", "data": "B", "timestamp": 3},
            {"type": "done", "jobId": "j1", "state": "completed", "result": "AB"},
        ]
        thread.join(timeout=3.0)
        assert [c["cmd"] for c in received] == ["Auth", "SubscribeJobStream"]
        assert received[1]["afterSeq"] == 1 and received[1]["id"] == "j1"


def test_stream_job_fragmented_early_frame_and_failed_truncated_done() -> None:
    def handler(sock: socket.socket) -> None:
        sub = _recv_frame(sock)
        assert sub is not None
        # Send an unsolicited chunk BEFORE the ACK, plus fragmented frames and failed/truncated done
        payload = b"".join([
            _pack({"type": "stream", "jobId": "jf", "chunk": {"seq": 1, "event": "step", "data": None, "timestamp": 10}}),
            _pack({"ok": True, "reqId": sub["reqId"], "data": {"subscribed": True}}),
            _pack({"type": "streamEnd", "jobId": "jf", "state": "failed", "error": "boom", "truncated": True}),
        ])
        for i in range(0, len(payload), 7):
            sock.sendall(payload[i : i + 7])
            time.sleep(0.002)
        _recv_frame(sock)

    port, thread = _run_mock_server(handler)
    with Queue("s", host="127.0.0.1", port=port) as q:
        events = list(q.stream_job("jf"))
        assert events == [
            {"type": "chunk", "seq": 1, "event": "step", "data": None, "timestamp": 10},
            {"type": "done", "jobId": "jf", "state": "failed", "error": "boom", "truncated": True},
        ]
        thread.join(timeout=3.0)


def test_stream_job_early_break_auth_error_cmd_error_and_eof() -> None:
    unsub_seen = threading.Event()

    def early_handler(sock: socket.socket) -> None:
        sub = _recv_frame(sock)
        assert sub is not None
        sock.sendall(_pack({"ok": True, "reqId": sub["reqId"], "data": {"subscribed": True}}))
        sock.sendall(_pack({"type": "stream", "jobId": "j2", "chunk": {"seq": 1, "event": "chunk", "data": 1, "timestamp": 1}}))
        msg = _recv_frame(sock)
        if msg and msg.get("cmd") == "UnsubscribeJobStream":
            unsub_seen.set()

    p1, t1 = _run_mock_server(early_handler)
    with Queue("s", host="127.0.0.1", port=p1) as q1:
        gen = q1.stream_job("j2")
        assert next(gen)["seq"] == 1
        gen.close()
        assert unsub_seen.wait(timeout=2.0)
        t1.join(timeout=2.0)

    def bad_auth(sock: socket.socket) -> None:
        auth = _recv_frame(sock)
        assert auth is not None
        sock.sendall(_pack({"ok": False, "reqId": auth["reqId"], "error": "Invalid token"}))

    p2, t2 = _run_mock_server(bad_auth)
    with Queue("s", host="127.0.0.1", port=p2, token="bad") as q2:
        _assert_raises(AuthError, lambda: list(q2.stream_job("j2")), "invalid token")
        t2.join(timeout=2.0)

    def bad_sub(sock: socket.socket) -> None:
        sub = _recv_frame(sock)
        assert sub is not None
        sock.sendall(_pack({"ok": False, "reqId": sub["reqId"], "error": "Too many active job stream subscriptions"}))

    p3, t3 = _run_mock_server(bad_sub)
    with Queue("s", host="127.0.0.1", port=p3) as q3:
        _assert_raises(CommandError, lambda: list(q3.stream_job("j2")), "too many")
        t3.join(timeout=2.0)

    def drop_eof(sock: socket.socket) -> None:
        sub = _recv_frame(sock)
        assert sub is not None
        sock.sendall(_pack({"ok": True, "reqId": sub["reqId"], "data": {"subscribed": True}}))

    p4, t4 = _run_mock_server(drop_eof)
    with Queue("s", host="127.0.0.1", port=p4) as q4:
        _assert_raises(ConnectionClosedError, lambda: list(q4.stream_job("j2")), "closed")
        t4.join(timeout=2.0)

    def malformed_chunk(sock: socket.socket) -> None:
        sub = _recv_frame(sock)
        assert sub is not None
        sock.sendall(_pack({"ok": True, "reqId": sub["reqId"], "data": {"subscribed": True}}))
        sock.sendall(_pack({"type": "stream", "jobId": "j2", "chunk": "not-a-map"}))

    p5, t5 = _run_mock_server(malformed_chunk)
    with Queue("s", host="127.0.0.1", port=p5) as q5:
        _assert_raises(ConnectionClosedError, lambda: list(q5.stream_job("j2")), "invalid")
        t5.join(timeout=2.0)

    closed_conn = Connection()
    closed_conn.close()
    _assert_raises(ConnectionClosedError, lambda: list(Queue("s", connection=closed_conn).stream_job("j2")))


if __name__ == "__main__":
    total, failed = run_module(sys.modules[__name__])
    print(f"\n{total - failed}/{total} passed")
    sys.exit(1 if failed else 0)
