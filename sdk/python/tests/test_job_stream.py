"""Unit and wire tests for job.stream(), queue.get_job_stream(), and C22 driver against real broker."""

from __future__ import annotations

import importlib.util
import os
import sys
import time
import traceback
from typing import Any, Dict, List

sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))

from bunqueue import CommandError, Queue  # noqa: E402
from bunqueue.job import Job  # noqa: E402
from tests.real_tcp_proxy import RealTcpProxy, shared_server, unique_queue  # noqa: E402

MAX_SAFE_INT = (1 << 53) - 1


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


def _strip_req_id(cmd: Dict[str, Any]) -> Dict[str, Any]:
    return {k: v for k, v in cmd.items() if k != "reqId"}


def _sent(proxy: RealTcpProxy, cmd: str) -> List[Dict[str, Any]]:
    with proxy._lock:
        return [_strip_req_id(c) for c in proxy.commands if c.get("cmd") == cmd]


def test_job_stream_validation_before_io() -> None:
    srv = shared_server()
    qname = unique_queue("stream-val")
    with RealTcpProxy(srv.port) as proxy:
        q = Queue(qname, host="127.0.0.1", port=proxy.port)
        try:
            added = q.add("work", {"n": 1})
            pulled = q.connection.call(
                {
                    "cmd": "PULLB",
                    "queue": qname,
                    "count": 1,
                    "timeout": 1000,
                    "owner": "w-val",
                    "lockTtl": 30000,
                }
            )
            tok = str(pulled["tokens"][0])
            job = Job({"id": added.id, "queue": qname}, q.connection, token=tok)
            with proxy._lock:
                proxy.commands.clear()

            for bad_ev in ("", "   ", "done", " done ", "a" * 65, "tok\nen", "a\rb", "a\x00b", 123, True):
                _assert_raises(ValueError, lambda e=bad_ev: job.stream("hi", event=e), "event")  # type: ignore[arg-type]

            for bad_data in (object(), {1, 2}, b"raw", float("nan"), float("inf"), "x" * 65535, "\u20ac" * 22000):
                _assert_raises(ValueError, lambda d=bad_data: job.stream(d), "data")

            with proxy._lock:
                assert proxy.commands == []
        finally:
            q.close()


def test_job_stream_sends_wire_command_and_preserves_none() -> None:
    srv = shared_server()
    qname = unique_queue("stream-wire")
    with RealTcpProxy(srv.port) as proxy:
        q = Queue(qname, host="127.0.0.1", port=proxy.port)
        try:
            added = q.add("work", {"n": 1})
            pulled = q.connection.call(
                {
                    "cmd": "PULLB",
                    "queue": qname,
                    "count": 1,
                    "timeout": 1000,
                    "owner": "w-wire",
                    "lockTtl": 30000,
                }
            )
            tok = str(pulled["tokens"][0])
            job = Job({"id": added.id, "queue": qname}, q.connection, token=tok)
            with proxy._lock:
                proxy.commands.clear()

            r1 = job.stream("Hello", event=" token ")
            r2 = job.stream(None)
            assert r1["seq"] == 1 and r1["event"] == "token" and isinstance(r1["timestamp"], int)
            assert r2["seq"] == 2 and r2["event"] == "chunk" and isinstance(r2["timestamp"], int)

            no_tok = Job({"id": added.id, "queue": qname}, q.connection)
            r3 = no_tok.stream({"k": 1}, event="a" * 64)
            assert r3["seq"] == 3 and r3["event"] == "a" * 64

            cmds = _sent(proxy, "StreamChunk")
            assert cmds[0] == {
                "cmd": "StreamChunk",
                "id": added.id,
                "data": "Hello",
                "event": "token",
                "token": tok,
            }
            assert cmds[1] == {
                "cmd": "StreamChunk",
                "id": added.id,
                "data": None,
                "event": "chunk",
                "token": tok,
            }
            assert "token" not in cmds[2] and cmds[2]["event"] == "a" * 64
        finally:
            q.close()

    unbound = Job({"id": "job-11", "queue": "q"})
    _assert_raises(RuntimeError, lambda: unbound.stream("x"), "connection")

    with RealTcpProxy(
        srv.port,
        on_request=lambda cmd, _p: ("reply", {"ok": True}) if cmd == "StreamChunk" else "forward",
    ) as bad_proxy:
        bad_q = Queue(qname, host="127.0.0.1", port=bad_proxy.port)
        try:
            bad_job = Job({"id": "job-12", "queue": qname}, bad_q.connection)
            _assert_raises(CommandError, lambda: bad_job.stream("x"), "missing data")
        finally:
            bad_q.close()


def test_get_job_stream_validation_and_parsing() -> None:
    srv = shared_server()
    qname = unique_queue("stream-get")
    with RealTcpProxy(srv.port) as proxy:
        q = Queue(qname, host="127.0.0.1", port=proxy.port)
        try:
            for bad_id in ("", "x" * 257, 123, None):
                _assert_raises(ValueError, lambda i=bad_id: q.get_job_stream(i))  # type: ignore[arg-type]
            for bad_seq in (-1, True, False, 1.5, "0", None, MAX_SAFE_INT + 1):
                _assert_raises(ValueError, lambda s=bad_seq: q.get_job_stream("j1", after_seq=s))  # type: ignore[arg-type]
            for bad_lim in (0, -5, True, False, 1.5, "1", MAX_SAFE_INT + 1):
                _assert_raises(ValueError, lambda lim=bad_lim: q.get_job_stream("j1", limit=lim))  # type: ignore[arg-type]
            with proxy._lock:
                assert proxy.commands == []

            added = q.add("work", {"n": 1})
            pulled = q.connection.call(
                {
                    "cmd": "PULLB",
                    "queue": qname,
                    "count": 1,
                    "timeout": 1000,
                    "owner": "w-get",
                    "lockTtl": 30000,
                }
            )
            tok = str(pulled["tokens"][0])
            job = Job({"id": added.id, "queue": qname}, q.connection, token=tok)
            job.stream("hello", event="token")
            job.stream("world", event="token")
            q.connection.call({"cmd": "ACK", "id": added.id, "token": tok, "result": "Hello world"})

            with proxy._lock:
                proxy.commands.clear()

            snap = q.get_job_stream(added.id, after_seq=1, limit=5000)
            cmds = _sent(proxy, "GetJobStream")
            assert cmds[0] == {"cmd": "GetJobStream", "id": added.id, "afterSeq": 1, "limit": 1024}
            assert len(snap["chunks"]) == 1
            c0 = snap["chunks"][0]
            assert c0["seq"] == 2 and c0["event"] == "token" and c0["data"] == "world"
            assert type(c0["timestamp"]) is int
            assert snap["closed"] is True
            assert snap["state"] == "completed"
            assert snap["result"] == "Hello world"
            assert snap["error"] is None
            assert snap["truncated"] is False

            q.get_job_stream(added.id)
            cmds = _sent(proxy, "GetJobStream")
            assert cmds[1] == {"cmd": "GetJobStream", "id": added.id, "afterSeq": 0}
        finally:
            q.close()

    with RealTcpProxy(
        srv.port,
        on_request=lambda cmd, _p: ("reply", {"ok": True}) if cmd == "GetJobStream" else "forward",
    ) as bad_proxy:
        bad_q = Queue(qname, host="127.0.0.1", port=bad_proxy.port)
        try:
            _assert_raises(CommandError, lambda: bad_q.get_job_stream("j1"), "missing data")
        finally:
            bad_q.close()


def test_conformance_driver_job_stream_ops() -> None:
    srv = shared_server()
    qname = unique_queue("stream-conf")
    driver_path = os.path.abspath(
        os.path.join(os.path.dirname(__file__), "..", "..", "conformance", "drivers", "python.py")
    )
    spec = importlib.util.spec_from_file_location("py_conf_driver_stream", driver_path)
    assert spec is not None and spec.loader is not None
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)

    try:
        mod.handle({"op": "connect", "host": "127.0.0.1", "port": srv.port})
        added = mod.handle({"op": "add", "queue": qname, "name": "stream-job", "data": {"x": 1}})
        jid = added["jobId"]
        mod.handle(
            {
                "op": "process",
                "queue": qname,
                "behavior": "ok",
                "result": "done-stream",
                "streamChunks": [
                    {"data": "tok-1", "event": "token"},
                    {"data": "tok-2", "event": "token"},
                ],
                "until": {"completed": 1},
                "timeoutMs": 5000,
            }
        )
        snap = mod.handle({"op": "getJobStream", "queue": qname, "jobId": jid, "afterSeq": 1, "limit": 5})
        assert snap["closed"] is True and snap["result"] == "done-stream"
        assert [c["seq"] for c in snap["chunks"]] == [2]
        assert snap["chunks"][0]["data"] == "tok-2"

        sub = mod.handle({"op": "streamJob", "queue": qname, "jobId": jid, "afterSeq": 0})
        events = sub["events"]
        assert [e["type"] for e in events] == ["chunk", "chunk", "done"]
        assert [e["seq"] for e in events[:2]] == [1, 2]
        assert events[2]["state"] == "completed"
    finally:
        mod.close_queues()


if __name__ == "__main__":
    tests = [(n, fn) for n, fn in sorted(globals().items()) if n.startswith("test_")]
    failed = 0
    for name, fn in tests:
        started = time.monotonic()
        try:
            fn()
            print(f"PASS {__name__}.{name} ({(time.monotonic() - started) * 1000:.1f}ms)")
        except Exception:  # noqa: BLE001
            failed += 1
            print(f"FAIL {__name__}.{name}")
            traceback.print_exc()
    print(f"\n{len(tests) - failed}/{len(tests)} passed")
    sys.exit(1 if failed else 0)
