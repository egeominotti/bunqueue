"""Broker-free unit tests for Worker name (PULLB.workerName) and Job.processed_by.

Runs with pytest or standalone: ``python tests/test_worker_name_processed_by.py``.
"""

from __future__ import annotations

import sys
from typing import Any, Dict, List

import msgpack
from worker_fakes import ScriptedConnection, make_worker, run_module, wait_until

import bunqueue.simple.app as simple_app_mod
from bunqueue import Bunqueue, Job, Worker
from bunqueue.wire import _js_safe
from bunqueue.worker_options import MAX_WORKER_NAME_LENGTH, resolve_worker_name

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
    seen: List[Any] = []
    conn = ScriptedConnection(
        [{"id": "j1", "queue": "q", "name": "work", "data": {}, "processedBy": "conf-worker-alpha"}]
    )

    def processor(job: Job) -> Any:
        seen.append(job.processed_by)
        return job.processed_by

    worker = make_worker(conn, processor=processor, name="conf-worker-alpha")
    worker.start()
    try:
        assert wait_until(lambda: len(conn.sent("ACK")) == 1, 5)
    finally:
        worker.close(timeout=5)
    assert seen == ["conf-worker-alpha"]
    assert conn.sent("ACK")[0]["result"] == "conf-worker-alpha"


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
    for kwargs in ({}, {"name": None}):
        conn = ScriptedConnection([None])
        worker = make_worker(conn, **kwargs)
        assert worker._custom_name is None, kwargs
        assert worker.name == worker.worker_id, kwargs
        assert worker._poll_once() is False
        reg = conn.sent("RegisterWorker")[0]
        assert reg["name"] == worker.worker_id
        cmd = conn.sent("PULLB")[0]
        assert cmd["owner"] == worker.worker_id
        assert "workerName" not in cmd, cmd

    conn = ScriptedConnection([None])
    worker = make_worker(conn, name="  billing-worker  ")
    assert worker._custom_name == "billing-worker"
    assert worker.name == "billing-worker"
    assert worker._poll_once() is False
    reg = conn.sent("RegisterWorker")[0]
    assert reg["name"] == "billing-worker"
    cmd = conn.sent("PULLB")[0]
    assert cmd["owner"] == worker.worker_id
    assert cmd["workerName"] == "billing-worker" and type(cmd["workerName"]) is str
    packed = msgpack.packb(_js_safe(cmd), use_bin_type=True)
    decoded = msgpack.unpackb(packed, raw=False)
    assert decoded["workerName"] == "billing-worker"


def test_simple_mode_forwards_and_validates_worker_name() -> None:
    """Bunqueue Simple Mode validates worker_name/workerName upfront and forwards to Worker."""
    created_queues: List[str] = []
    captured_worker_kwargs: List[Dict[str, Any]] = []

    class SpyQueue:
        def __init__(self, name: str, **_kw: Any) -> None:
            self.name = name
            created_queues.append(name)

        def close(self) -> None:
            pass

    class SpyWorker:
        def __init__(self, _name: str, _proc: Any, **kw: Any) -> None:
            captured_worker_kwargs.append(kw)

        def start(self) -> None:
            pass

        def on(self, *_a: Any) -> None:
            pass

        def close(self, **_kw: Any) -> bool:
            return True

    real_queue, real_worker = simple_app_mod.Queue, simple_app_mod.Worker
    simple_app_mod.Queue = SpyQueue  # type: ignore[assignment,misc]
    simple_app_mod.Worker = SpyWorker  # type: ignore[assignment,misc]
    try:
        for opts in ({}, {"worker_name": "  simple-a  "}, {"workerName": "  simple-b  "}):
            app = Bunqueue("q", processor=lambda _j: "ok", autorun=False, **opts)
            app.close()
        assert captured_worker_kwargs[0]["name"] is None
        assert captured_worker_kwargs[1]["name"] == "  simple-a  "
        assert captured_worker_kwargs[2]["name"] == "  simple-b  "

        before_q, before_w = len(created_queues), len(captured_worker_kwargs)
        for key in ("worker_name", "workerName"):
            for bad in NAME_TYPE_ERRORS:
                _assert_raises(
                    TypeError,
                    lambda k=key, v=bad: Bunqueue("bad", processor=lambda _j: None, autorun=False, **{k: v}),
                    f"Bunqueue({key}={bad!r})",
                )
            for bad in NAME_VALUE_ERRORS:
                _assert_raises(
                    ValueError,
                    lambda k=key, v=bad: Bunqueue("bad", processor=lambda _j: None, autorun=False, **{k: v}),
                    f"Bunqueue({key}={bad!r})",
                )
        assert len(created_queues) == before_q
        assert len(captured_worker_kwargs) == before_w
    finally:
        simple_app_mod.Queue = real_queue  # type: ignore[assignment,misc]
        simple_app_mod.Worker = real_worker  # type: ignore[assignment,misc]

    for opts, expected in (
        ({"worker_name": "  simple-real  "}, "simple-real"),
        ({"workerName": "simple-camel"}, "simple-camel"),
        ({}, None),
    ):
        app = Bunqueue("q-real", processor=lambda _j: "ok", autorun=False, **opts)
        try:
            assert app.worker._custom_name == expected
            assert app.worker.name == (expected or app.worker.worker_id)
        finally:
            app.close(timeout=2)


if __name__ == "__main__":
    total, failed = run_module(sys.modules[__name__])
    print(f"\n{total - failed}/{total} passed")
    sys.exit(1 if failed else 0)
