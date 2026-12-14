"""Unit and real-broker tests for Worker name (PULLB.workerName) and Job.processed_by.

Runs with pytest or standalone: ``python tests/test_worker_name_processed_by.py``.
"""

from __future__ import annotations

import os
import sys
import time
import traceback
from typing import Any, Dict, List

sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))

import msgpack  # noqa: E402

from bunqueue import Bunqueue, Job, Queue, Worker  # noqa: E402
from bunqueue.wire import _js_safe  # noqa: E402
from bunqueue.worker_options import MAX_WORKER_NAME_LENGTH, resolve_worker_name  # noqa: E402
from tests.harness import wait_until  # noqa: E402
from tests.real_tcp_proxy import RealTcpProxy, shared_server, unique_queue  # noqa: E402

EXPECTED_ERROR = "name must be a non-empty string (max 256 chars)"

NAME_TYPE_ERRORS: List[Any] = [
    123,
    3.14,
    True,
    False,
    b"worker-alpha",
    bytearray(b"worker-alpha"),
    ["worker-alpha"],
    {"name": "worker-alpha"},
    object(),
]

NAME_VALUE_ERRORS: List[Any] = [
    "",
    "   ",
    "\t\n\r",
    "\x00",
    "worker\x00alpha",
    " \x00 ",
    "a" * (MAX_WORKER_NAME_LENGTH + 1),
    "\U0001f680" * 129,  # 258 UTF-16 code units > 256
]


class _NameStr(str):
    """String subclass to verify normalization to plain str."""


def _assert_raises(exc_type: type, fn: Any, label: Any, message: str = EXPECTED_ERROR) -> None:
    try:
        fn()
    except exc_type as exc:
        assert str(exc) == message, f"unexpected message for {label!r}: {exc!r}"
        return
    except BaseException as exc:  # noqa: BLE001
        raise AssertionError(
            f"expected {exc_type.__name__} for {label!r}, got {type(exc).__name__}: {exc}"
        ) from exc
    raise AssertionError(f"expected {exc_type.__name__} for {label!r}, but no exception raised")


def _sent(proxy: RealTcpProxy, cmd: str) -> List[Dict[str, Any]]:
    with proxy._lock:
        return [c for c in proxy.commands if c.get("cmd") == cmd]


def test_job_processed_by_property() -> None:
    """Job.processed_by returns non-empty string processedBy, else None."""
    job = Job({"id": "j1", "queue": "q", "processedBy": "worker-alpha"})
    assert job.processed_by == "worker-alpha"

    for raw in (
        {"id": "j2", "queue": "q"},
        {"id": "j3", "queue": "q", "processedBy": None},
        {"id": "j4", "queue": "q", "processedBy": ""},
        {"id": "j5", "queue": "q", "processedBy": 123},
        {"id": "j6", "queue": "q", "processedBy": True},
        {"id": "j7", "queue": "q", "processedBy": ["worker-alpha"]},
        {"id": "j8", "queue": "q", "processedBy": {"name": "worker-alpha"}},
    ):
        assert Job(raw).processed_by is None, raw


def test_worker_processor_receives_processed_by_from_pullb() -> None:
    """Active job delivered via PULLB exposes broker processedBy to the processor."""
    srv = shared_server()
    qname = unique_queue("proc-by")
    seen: List[Any] = []

    def processor(job: Job) -> Any:
        seen.append(job.processed_by)
        return job.processed_by

    with RealTcpProxy(srv.port) as proxy:
        q = Queue(qname, host="127.0.0.1", port=srv.port)
        worker = Worker(
            qname,
            processor,
            host="127.0.0.1",
            port=proxy.port,
            concurrency=1,
            poll_timeout_ms=100,
            heartbeat_interval_s=0,
            name="conf-worker-alpha",
            autorun=False,
        )
        try:
            added = q.add("work", {"k": 1})
            worker.start()
            assert wait_until(lambda: len(_sent(proxy, "ACK")) == 1, timeout=5.0, interval=0.01)
            assert seen == ["conf-worker-alpha"]
            assert _sent(proxy, "ACK")[0]["result"] == "conf-worker-alpha"
            fetched = q.get_job(added.id)
            assert fetched is not None and fetched.processed_by == "conf-worker-alpha"
        finally:
            worker.close(timeout=5)
            q.close()


def test_resolve_worker_name_valid_and_boundaries() -> None:
    """resolve_worker_name accepts None, trims whitespace, normalizes str, and enforces 256 UTF-16."""
    assert resolve_worker_name(None) is None
    assert resolve_worker_name("worker-alpha") == "worker-alpha"
    assert resolve_worker_name("  worker-alpha  ") == "worker-alpha"
    assert resolve_worker_name("\t\nworker-alpha\r\n") == "worker-alpha"

    sub = resolve_worker_name(_NameStr("  sub-worker  "))
    assert sub == "sub-worker" and type(sub) is str

    max_ascii = "a" * MAX_WORKER_NAME_LENGTH
    assert resolve_worker_name(max_ascii) == max_ascii
    assert resolve_worker_name(f"  {max_ascii}  ") == max_ascii

    max_utf16 = "\U0001f680" * 128  # 256 UTF-16 code units
    assert resolve_worker_name(max_utf16) == max_utf16


def test_resolve_worker_name_rejects_invalid() -> None:
    """resolve_worker_name and Worker reject non-strings and empty/whitespace/NUL/overlong names."""
    for bad in NAME_TYPE_ERRORS:
        _assert_raises(TypeError, lambda v=bad: resolve_worker_name(v), f"resolve({bad!r})")
        _assert_raises(
            TypeError,
            lambda v=bad: Worker("q", lambda _j: None, autorun=False, name=v),
            f"Worker(name={bad!r})",
        )
    for bad in NAME_VALUE_ERRORS:
        _assert_raises(ValueError, lambda v=bad: resolve_worker_name(v), f"resolve({bad!r})")
        _assert_raises(
            ValueError,
            lambda v=bad: Worker("q", lambda _j: None, autorun=False, name=v),
            f"Worker(name={bad!r})",
        )


def test_pullb_worker_name_wire_emission() -> None:
    """PULLB omits workerName when unnamed and emits trimmed workerName when named."""
    srv = shared_server()
    for kwargs in ({}, {"name": None}):
        with RealTcpProxy(srv.port) as proxy:
            worker = Worker(
                unique_queue("pull-unnamed"),
                lambda _j: "ok",
                host="127.0.0.1",
                port=proxy.port,
                poll_timeout_ms=50,
                heartbeat_interval_s=0,
                autorun=False,
                **kwargs,
            )
            try:
                assert worker._custom_name is None, kwargs
                assert worker.name == worker.worker_id, kwargs
                assert worker._poll_once() is False
                reg = _sent(proxy, "RegisterWorker")[0]
                assert reg["name"] == worker.worker_id
                cmd = _sent(proxy, "PULLB")[0]
                assert cmd["owner"] == worker.worker_id
                assert "workerName" not in cmd, cmd
            finally:
                worker.close(timeout=5)

    with RealTcpProxy(srv.port) as proxy:
        worker = Worker(
            unique_queue("pull-named"),
            lambda _j: "ok",
            host="127.0.0.1",
            port=proxy.port,
            poll_timeout_ms=50,
            heartbeat_interval_s=0,
            autorun=False,
            name="  billing-worker  ",
        )
        try:
            assert worker._custom_name == "billing-worker"
            assert worker.name == "billing-worker"
            assert worker._poll_once() is False
            reg = _sent(proxy, "RegisterWorker")[0]
            assert reg["name"] == "billing-worker"
            cmd = _sent(proxy, "PULLB")[0]
            assert cmd["owner"] == worker.worker_id
            assert cmd["workerName"] == "billing-worker" and type(cmd["workerName"]) is str
            packed = msgpack.packb(_js_safe(cmd), use_bin_type=True)
            decoded = msgpack.unpackb(packed, raw=False)
            assert decoded["workerName"] == "billing-worker"
        finally:
            worker.close(timeout=5)


def test_simple_mode_forwards_and_validates_worker_name() -> None:
    """Bunqueue Simple Mode validates worker_name/workerName upfront and forwards to Worker."""
    srv = shared_server()
    with RealTcpProxy(srv.port) as proxy:
        for key in ("worker_name", "workerName"):
            for bad in NAME_TYPE_ERRORS:
                _assert_raises(
                    TypeError,
                    lambda k=key, v=bad: Bunqueue(
                        "bad", host="127.0.0.1", port=proxy.port, processor=lambda _j: None, autorun=False, **{k: v}
                    ),
                    f"Bunqueue({key}={bad!r})",
                )
            for bad in NAME_VALUE_ERRORS:
                _assert_raises(
                    ValueError,
                    lambda k=key, v=bad: Bunqueue(
                        "bad", host="127.0.0.1", port=proxy.port, processor=lambda _j: None, autorun=False, **{k: v}
                    ),
                    f"Bunqueue({key}={bad!r})",
                )
        with proxy._lock:
            assert proxy.commands == []

    for opts, expected in (
        ({"worker_name": "  simple-real  "}, "simple-real"),
        ({"workerName": "  simple-camel  "}, "simple-camel"),
        ({}, None),
    ):
        seen: List[Any] = []
        with RealTcpProxy(srv.port) as proxy:
            app = Bunqueue(
                unique_queue("simple-name"),
                host="127.0.0.1",
                port=proxy.port,
                processor=lambda j: (seen.append(j.processed_by), "ok")[1],
                concurrency=1,
                poll_timeout_ms=50,
                heartbeat_interval_s=0,
                autorun=False,
                **opts,
            )
            try:
                assert app.worker._custom_name == expected
                assert app.worker.name == (expected or app.worker.worker_id)
                app.add("work", {"k": 1})
                app.worker.start()
                assert wait_until(lambda: len(seen) == 1, timeout=5.0, interval=0.01)
                pulls = _sent(proxy, "PULLB")
                assert pulls
                if expected is None:
                    assert "workerName" not in pulls[0]
                    assert seen == [app.worker.worker_id] or seen == [None]
                else:
                    assert pulls[0]["workerName"] == expected
                    assert seen == [expected]
            finally:
                app.close(timeout=5)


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
