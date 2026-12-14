"""Real-broker + RealTcpProxy tests for Queue.stream_job() dedicated TCP subscription."""

from __future__ import annotations

import os
import struct
import sys
import threading
import time
import traceback
from typing import Any, Callable, Dict, List

import msgpack

_SDK_ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), ".."))
if _SDK_ROOT not in sys.path:
    sys.path.insert(0, _SDK_ROOT)

from tests.harness import Server
from tests.real_tcp_proxy import RealTcpProxy, shared_server, unique_queue

from bunqueue import (
    AuthError,
    CommandError,
    Connection,
    ConnectionClosedError,
    Queue,
    UnrecoverableError,
    Worker,
)


def _wait_until(predicate: Callable[[], bool], timeout: float = 10.0) -> bool:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if predicate():
            return True
        time.sleep(0.01)
    return predicate()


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


def test_stream_job_auth_dedup_coalesced_and_unsubscribe() -> None:
    # 1) Real auth-enabled broker: Auth + SubscribeJobStream + afterSeq=1 replay + AuthError
    auth_srv = Server(extra_env={"AUTH_TOKENS": "sec-1"}).start()
    try:
        qname = unique_queue("stream-auth")
        with Queue(qname, host="127.0.0.1", port=auth_srv.port, token="sec-1") as prod:
            def proc(active_job: Any) -> str:
                active_job.stream("first", event="token")
                active_job.stream("A", event="token")
                active_job.stream("B", event="token")
                return "AB"

            job = prod.add("llm", {"p": 1})
            worker = Worker(
                qname,
                proc,
                host="127.0.0.1",
                port=auth_srv.port,
                token="sec-1",
                poll_timeout_ms=50,
                heartbeat_interval_s=0,
            )
            try:
                assert _wait_until(lambda: prod.get_state(job.id) == "completed", 10.0)
            finally:
                worker.close(timeout=5.0)

            with RealTcpProxy(auth_srv.port) as proxy:
                with Queue(qname, host="127.0.0.1", port=proxy.port, token="sec-1") as q:
                    _assert_raises(ValueError, lambda: q.stream_job("", after_seq=0))
                    _assert_raises(ValueError, lambda: q.stream_job(job.id, after_seq=-1))
                    _assert_raises(ValueError, lambda: q.stream_job(job.id, after_seq=True))  # type: ignore[arg-type]

                    events = list(q.stream_job(job.id, after_seq=1))
                    assert len(events) == 3, events
                    assert [(e["type"], e.get("seq"), e.get("event"), e.get("data")) for e in events[:2]] == [
                        ("chunk", 2, "token", "A"),
                        ("chunk", 3, "token", "B"),
                    ]
                    assert events[2] == {
                        "type": "done",
                        "jobId": job.id,
                        "state": "completed",
                        "result": "AB",
                    }
                    cmds = [c["cmd"] for c in proxy.commands]
                    assert cmds == ["Auth", "SubscribeJobStream"], cmds
                    assert proxy.commands[0]["token"] == "sec-1"
                    assert proxy.commands[1]["afterSeq"] == 1 and proxy.commands[1]["id"] == job.id

            with Queue(qname, host="127.0.0.1", port=auth_srv.port, token="bad") as q_bad:
                _assert_raises(AuthError, lambda: list(q_bad.stream_job(job.id)), "invalid")
    finally:
        auth_srv.stop()

    # 2) Wire-level dedup / foreign-jobId filtering over RealTcpProxy in front of real broker
    srv = shared_server()
    qname2 = unique_queue("stream-dedup")
    with Queue(qname2, host="127.0.0.1", port=srv.port) as prod2:
        try:
            def proc2(active_job: Any) -> str:
                active_job.stream("first", event="token")
                active_job.stream("A", event="token")
                active_job.stream("B", event="token")
                return "AB"

            job2 = prod2.add("llm", {"p": 2})
            worker2 = Worker(
                qname2,
                proc2,
                host="127.0.0.1",
                port=srv.port,
                poll_timeout_ms=50,
                heartbeat_interval_s=0,
            )
            try:
                assert _wait_until(lambda: prod2.get_state(job2.id) == "completed", 10.0)
            finally:
                worker2.close(timeout=5.0)

            injected = {"done": False}

            def on_response(payload: Dict[str, Any]) -> Any:
                if (
                    not injected["done"]
                    and payload.get("type") == "stream"
                    and isinstance(payload.get("chunk"), dict)
                    and payload["chunk"].get("seq") == 2
                ):
                    injected["done"] = True
                    wire = b"".join([
                        _pack({"type": "stream", "jobId": "other", "chunk": {"seq": 2, "event": "token", "data": "nope", "timestamp": 1}}),
                        _pack({"type": "stream", "jobId": job2.id, "chunk": {"seq": 1, "event": "token", "data": "dup-old", "timestamp": 1}}),
                        _pack(payload),
                        _pack({"type": "stream", "jobId": job2.id, "chunk": {"seq": 2, "event": "token", "data": "dup-2", "timestamp": 2}}),
                    ])
                    return ("raw", wire)
                return "forward"

            with RealTcpProxy(srv.port, on_response=on_response) as proxy2:
                with Queue(qname2, host="127.0.0.1", port=proxy2.port) as q2:
                    events2 = list(q2.stream_job(job2.id, after_seq=1))
                    assert injected["done"] is True
                    assert [(e["type"], e.get("seq"), e.get("event"), e.get("data")) for e in events2[:2]] == [
                        ("chunk", 2, "token", "A"),
                        ("chunk", 3, "token", "B"),
                    ]
                    assert events2[2] == {
                        "type": "done",
                        "jobId": job2.id,
                        "state": "completed",
                        "result": "AB",
                    }
        finally:
            prod2.obliterate()


def test_stream_job_fragmented_early_frame_and_failed_truncated_done() -> None:
    srv = shared_server()
    qname = unique_queue("stream-fail")
    with Queue(qname, host="127.0.0.1", port=srv.port) as prod:
        try:
            def fail_proc(active_job: Any) -> None:
                active_job.stream(None, event="step")
                raise UnrecoverableError("boom")

            job = prod.add("step", {})
            worker = Worker(
                qname,
                fail_proc,
                host="127.0.0.1",
                port=srv.port,
                poll_timeout_ms=50,
                heartbeat_interval_s=0,
            )
            try:
                assert _wait_until(lambda: prod.get_state(job.id) == "failed", 10.0)
            finally:
                worker.close(timeout=5.0)

            # Direct real broker replay of failed stream
            direct = list(prod.stream_job(job.id))
            assert len(direct) == 2, direct
            assert direct[0]["type"] == "chunk" and direct[0]["seq"] == 1
            assert direct[0]["event"] == "step" and direct[0]["data"] is None
            assert direct[1]["type"] == "done" and direct[1]["state"] == "failed"
            assert "boom" in str(direct[1].get("error", ""))

            # Early unsolicited stream frame before SubscribeJobStream ACK + truncated streamEnd
            def on_response(payload: Dict[str, Any]) -> Any:
                if (
                    payload.get("ok") is True
                    and isinstance(payload.get("data"), dict)
                    and payload["data"].get("subscribed") is True
                ):
                    early = _pack(
                        {
                            "type": "stream",
                            "jobId": job.id,
                            "chunk": {"seq": 1, "event": "step", "data": None, "timestamp": 10},
                        }
                    )
                    return ("raw", early + _pack(payload))
                if payload.get("type") == "streamEnd":
                    return ("reply", {**payload, "truncated": True})
                return "forward"

            with RealTcpProxy(srv.port, on_response=on_response) as proxy:
                with Queue(qname, host="127.0.0.1", port=proxy.port) as q:
                    events = list(q.stream_job(job.id))
                    assert len(events) == 2, events
                    assert events[0] == {
                        "type": "chunk",
                        "seq": 1,
                        "event": "step",
                        "data": None,
                        "timestamp": 10,
                    }
                    assert events[1]["type"] == "done"
                    assert events[1]["jobId"] == job.id
                    assert events[1]["state"] == "failed"
                    assert "boom" in str(events[1].get("error", ""))
                    assert events[1].get("truncated") is True
        finally:
            prod.obliterate()


def test_stream_job_early_break_auth_error_cmd_error_and_eof() -> None:
    srv = shared_server()

    # 1) Early generator close sends UnsubscribeJobStream to the real broker
    qname1 = unique_queue("stream-early-break")
    started = threading.Event()
    release = threading.Event()
    with Queue(qname1, host="127.0.0.1", port=srv.port) as prod1:
        def hold_proc(active_job: Any) -> str:
            active_job.stream(1, event="chunk")
            started.set()
            release.wait(10.0)
            return "ok"

        job1 = prod1.add("live", {})
        w1 = Worker(
            qname1,
            hold_proc,
            host="127.0.0.1",
            port=srv.port,
            poll_timeout_ms=50,
            heartbeat_interval_s=0,
        )
        try:
            assert started.wait(10.0)
            with RealTcpProxy(srv.port) as proxy1:
                with Queue(qname1, host="127.0.0.1", port=proxy1.port) as q1:
                    gen = q1.stream_job(job1.id)
                    first = next(gen)
                    assert first["type"] == "chunk" and first["seq"] == 1
                    gen.close()
                    assert _wait_until(
                        lambda: any(
                            c.get("cmd") == "UnsubscribeJobStream" and c.get("id") == job1.id
                            for c in proxy1.commands
                        ),
                        timeout=5.0,
                    ), proxy1.commands
        finally:
            release.set()
            w1.close(timeout=5.0)
            prod1.obliterate()

    # 2) Broker subscription refusal raises CommandError
    def reject_sub(cmd: str, _payload: Dict[str, Any]) -> Any:
        if cmd == "SubscribeJobStream":
            return ("reply", {"ok": False, "error": "Too many active job stream subscriptions"})
        return "forward"

    with RealTcpProxy(srv.port, on_request=reject_sub) as proxy3:
        with Queue(unique_queue("stream-err"), host="127.0.0.1", port=proxy3.port) as q3:
            _assert_raises(CommandError, lambda: list(q3.stream_job("j2")), "too many")

    # 3) Mid-stream EOF & malformed chunk faults via RealTcpProxy on a real active stream
    qname4 = unique_queue("stream-faults")
    started4 = threading.Event()
    release4 = threading.Event()
    with Queue(qname4, host="127.0.0.1", port=srv.port) as prod4:
        def stream_proc(active_job: Any) -> str:
            active_job.stream("hello", event="token")
            started4.set()
            release4.wait(10.0)
            return "done"

        job4 = prod4.add("live", {})
        w4 = Worker(
            qname4,
            stream_proc,
            host="127.0.0.1",
            port=srv.port,
            poll_timeout_ms=50,
            heartbeat_interval_s=0,
        )
        try:
            assert started4.wait(10.0)

            def drop_on_stream(payload: Dict[str, Any]) -> Any:
                if payload.get("type") == "stream":
                    return "drop"
                return "forward"

            with RealTcpProxy(srv.port, on_response=drop_on_stream) as proxy4:
                with Queue(qname4, host="127.0.0.1", port=proxy4.port) as q4:
                    _assert_raises(ConnectionClosedError, lambda: list(q4.stream_job(job4.id)), "closed")

            def corrupt_chunk(payload: Dict[str, Any]) -> Any:
                if payload.get("type") == "stream":
                    return ("reply", {"type": "stream", "jobId": payload["jobId"], "chunk": "not-a-map"})
                return "forward"

            with RealTcpProxy(srv.port, on_response=corrupt_chunk) as proxy5:
                with Queue(qname4, host="127.0.0.1", port=proxy5.port) as q5:
                    _assert_raises(ConnectionClosedError, lambda: list(q5.stream_job(job4.id)), "invalid")
        finally:
            release4.set()
            w4.close(timeout=5.0)
            prod4.obliterate()

    # 4) Closed Connection raises ConnectionClosedError immediately
    closed_conn = Connection(host="127.0.0.1", port=srv.port)
    closed_conn.close()
    _assert_raises(ConnectionClosedError, lambda: list(Queue("s", connection=closed_conn).stream_job("j2")))


def _run_standalone() -> int:
    tests = [(n, fn) for n, fn in sorted(globals().items()) if n.startswith("test_")]
    failed = 0
    for name, fn in tests:
        try:
            fn()
            print(f"PASS {name}")
        except Exception:  # noqa: BLE001
            failed += 1
            print(f"FAIL {name}")
            traceback.print_exc()
    print(f"\n{len(tests) - failed}/{len(tests)} passed")
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(_run_standalone())
