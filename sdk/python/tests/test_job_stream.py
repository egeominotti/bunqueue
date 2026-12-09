"""Broker-free unit tests for job.stream(), queue.get_job_stream(), and C22 driver."""

from __future__ import annotations

import importlib.util
import os
import sys
from typing import Any, Callable, Dict, List, Optional

from worker_fakes import run_module

from bunqueue import CommandError, Queue
from bunqueue.job import Job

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


class _RecordingConn:
    def __init__(self, handler: Optional[Callable[[Dict[str, Any]], Dict[str, Any]]] = None) -> None:
        self.commands: List[Dict[str, Any]] = []
        self._handler = handler

    def call(self, cmd: Dict[str, Any], timeout: Optional[float] = None) -> Dict[str, Any]:
        del timeout
        self.commands.append(cmd)
        if self._handler is not None:
            return self._handler(cmd)
        return {
            "ok": True,
            "data": {"seq": len(self.commands), "event": cmd.get("event", "chunk"), "timestamp": 1700000000000},
        }


def test_job_stream_validation_before_io() -> None:
    conn = _RecordingConn()
    job = Job({"id": "job-1", "queue": "q"}, conn, token="tok-1")  # type: ignore[arg-type]

    for bad_ev in ("", "   ", "done", " done ", "a" * 65, "tok\nen", "a\rb", "a\x00b", 123, True):
        _assert_raises(ValueError, lambda e=bad_ev: job.stream("hi", event=e), "event")  # type: ignore[arg-type]

    for bad_data in (object(), {1, 2}, b"raw", float("nan"), float("inf"), "x" * 65535, "\u20ac" * 22000):
        _assert_raises(ValueError, lambda d=bad_data: job.stream(d), "data")

    assert conn.commands == []


def test_job_stream_sends_wire_command_and_preserves_none() -> None:
    conn = _RecordingConn()
    job = Job({"id": "job-9", "queue": "q"}, conn, token="lease-9")  # type: ignore[arg-type]
    r1 = job.stream("Hello", event=" token ")
    r2 = job.stream(None)
    assert r1 == {"seq": 1, "event": "token", "timestamp": 1700000000000}
    assert r2 == {"seq": 2, "event": "chunk", "timestamp": 1700000000000}
    assert conn.commands[0] == {
        "cmd": "StreamChunk", "id": "job-9", "data": "Hello", "event": "token", "token": "lease-9",
    }
    assert conn.commands[1] == {
        "cmd": "StreamChunk", "id": "job-9", "data": None, "event": "chunk", "token": "lease-9",
    }

    no_tok = Job({"id": "job-10", "queue": "q"}, conn)  # type: ignore[arg-type]
    no_tok.stream({"k": 1}, event="a" * 64)
    assert "token" not in conn.commands[2] and conn.commands[2]["event"] == "a" * 64

    unbound = Job({"id": "job-11", "queue": "q"})
    _assert_raises(RuntimeError, lambda: unbound.stream("x"), "connection")

    bad_conn = _RecordingConn(lambda _cmd: {"ok": True})
    bad_job = Job({"id": "job-12", "queue": "q"}, bad_conn)  # type: ignore[arg-type]
    _assert_raises(CommandError, lambda: bad_job.stream("x"), "missing data")


def test_get_job_stream_validation_and_parsing() -> None:
    def reply(_cmd: Dict[str, Any]) -> Dict[str, Any]:
        return {
            "ok": True,
            "data": {
                "chunks": [{"seq": 2, "event": "token", "data": "world", "timestamp": 1700000000002.0}],
                "closed": True,
                "state": "completed",
                "result": "Hello world",
                "truncated": False,
            },
        }

    conn = _RecordingConn(reply)
    q = Queue("stream-q", connection=conn)  # type: ignore[arg-type]

    for bad_id in ("", "x" * 257, 123, None):
        _assert_raises(ValueError, lambda i=bad_id: q.get_job_stream(i))  # type: ignore[arg-type]
    for bad_seq in (-1, True, False, 1.5, "0", None, MAX_SAFE_INT + 1):
        _assert_raises(ValueError, lambda s=bad_seq: q.get_job_stream("j1", after_seq=s))  # type: ignore[arg-type]
    for bad_lim in (0, -5, True, False, 1.5, "1", MAX_SAFE_INT + 1):
        _assert_raises(ValueError, lambda lim=bad_lim: q.get_job_stream("j1", limit=lim))  # type: ignore[arg-type]
    assert conn.commands == []

    snap = q.get_job_stream("j1", after_seq=1, limit=5000)
    assert conn.commands[0] == {"cmd": "GetJobStream", "id": "j1", "afterSeq": 1, "limit": 1024}
    assert snap == {
        "chunks": [{"seq": 2, "event": "token", "data": "world", "timestamp": 1700000000002}],
        "closed": True,
        "state": "completed",
        "result": "Hello world",
        "error": None,
        "truncated": False,
    }

    q.get_job_stream("j2")
    assert conn.commands[1] == {"cmd": "GetJobStream", "id": "j2", "afterSeq": 0}

    bad_q = Queue("stream-q", connection=_RecordingConn(lambda _c: {"ok": True}))  # type: ignore[arg-type]
    _assert_raises(CommandError, lambda: bad_q.get_job_stream("j1"), "missing data")


def test_conformance_driver_job_stream_ops() -> None:
    driver_path = os.path.abspath(
        os.path.join(os.path.dirname(__file__), "..", "..", "conformance", "drivers", "python.py")
    )
    spec = importlib.util.spec_from_file_location("py_conf_driver_stream", driver_path)
    assert spec is not None and spec.loader is not None
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)

    class _SpyQueue:
        def get_job_stream(self, job_id: str, *, after_seq: int = 0, limit: Any = None) -> Dict[str, Any]:
            return {
                "chunks": [], "closed": True, "state": "completed",
                "result": job_id, "error": None, "truncated": False, "got": (after_seq, limit),
            }

        def stream_job(self, job_id: str, *, after_seq: int = 0):
            yield {"type": "chunk", "seq": after_seq + 1, "event": "token", "data": job_id, "timestamp": 1}
            yield {"type": "done", "jobId": job_id, "state": "completed"}

        def close(self) -> None:
            pass

    mod.QUEUES["stream-conf"] = _SpyQueue()
    snap = mod.handle({"op": "getJobStream", "queue": "stream-conf", "jobId": "j7", "afterSeq": 1, "limit": 5})
    assert snap["got"] == (1, 5) and snap["result"] == "j7"
    sub = mod.handle({"op": "streamJob", "queue": "stream-conf", "jobId": "j7", "afterSeq": 2})
    assert len(sub["events"]) == 2 and sub["events"][0]["seq"] == 3 and sub["events"][1]["type"] == "done"


if __name__ == "__main__":
    total, failed = run_module(sys.modules[__name__])
    print(f"\n{total - failed}/{total} passed")
    sys.exit(1 if failed else 0)
