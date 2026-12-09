"""Broker-free unit tests for Worker and Simple Mode capability tag routing.

Runs with pytest or standalone: ``python tests/test_worker_pull_tags.py``.
"""

from __future__ import annotations

import sys
from typing import Any, Dict, List

import msgpack
from worker_fakes import ScriptedConnection, make_worker, run_module

import bunqueue.simple.app as simple_app_mod
from bunqueue import Bunqueue, Worker
from bunqueue.wire import _js_safe
from bunqueue.worker_options import (
    MAX_PULL_FILTER_TAG_LENGTH,
    MAX_PULL_FILTER_TAGS,
    resolve_pull_tags,
)

TAG_CONTAINER_TYPE_ERRORS: List[Any] = [
    "gpu:h100", "", b"gpu:h100", bytearray(b"gpu:h100"), memoryview(b"gpu:h100"),
    range(0), range(2), 123, True, False, 3.14,
    {"gpu:h100"}, frozenset(["gpu:h100"]), {"gpu": "h100"}, object(),
]

TAG_ITEM_TYPE_ERRORS: List[Any] = [
    [123], [None], [True], [False], [b"gpu:h100"],
    [["gpu:h100"]], [{"tag": "gpu"}], ["gpu:h100", 42], ("gpu:h100", None),
]

TAG_VALUE_ERRORS: List[Any] = [
    [""], ["gpu:h100", ""],
    ["a" * (MAX_PULL_FILTER_TAG_LENGTH + 1)], ["gpu:h100", "b" * 300],
    ["\U0001f680" * 129],  # 258 UTF-16 code units > 256 (129 code points)
    ["\x00"], ["gpu\x00h100"], ["gpu:h100", "region:eu\x00"],
    [f"t{i}" for i in range(MAX_PULL_FILTER_TAGS + 1)],
    ["dup"] * (MAX_PULL_FILTER_TAGS + 1),
]


class _TagStr(str):
    """String subclass to verify normalization to plain str."""


def _assert_raises(exc_type: type, fn: Any, label: Any) -> None:
    try:
        fn()
    except exc_type:
        return
    except BaseException as exc:  # noqa: BLE001
        raise AssertionError(
            f"expected {exc_type.__name__} for {label!r}, got {type(exc).__name__}: {exc}"
        ) from exc
    raise AssertionError(f"expected {exc_type.__name__} for {label!r}, but no exception raised")


def test_default_none_and_empty_tags_omit_wire_key() -> None:
    """Default, None, [], and () tags normalize to None and omit PULLB.tags."""
    for kwargs in ({}, {"tags": None}, {"tags": []}, {"tags": ()}):
        conn = ScriptedConnection([None])
        worker = make_worker(conn, **kwargs)
        assert worker._tags is None, kwargs
        assert worker.tags is None, kwargs
        assert worker._poll_once() is False
        sent = conn.sent("PULLB")
        assert len(sent) == 1
        assert "tags" not in sent[0], sent[0]


def test_deduplication_order_and_pullb_serialization() -> None:
    """Tags deduplicate preserving insertion order, resist mutation, and serialize cleanly."""
    source = ["gpu:h100", "region:eu", "gpu:h100", _TagStr("model:llama3"), "region:eu"]
    conn = ScriptedConnection([None])
    worker = make_worker(
        conn,
        tags=source,
        min_wait_ms=250,
        min_waiting=2,
        group={"id": "g1"},
    )
    source.append("mutated-after-init")
    assert worker._tags == ("gpu:h100", "region:eu", "model:llama3")
    assert all(type(tag) is str for tag in worker._tags)
    exposed = worker.tags
    assert exposed == ["gpu:h100", "region:eu", "model:llama3"]
    assert exposed is not None
    exposed.append("mutated-exposed")
    assert worker.tags == ["gpu:h100", "region:eu", "model:llama3"]

    assert worker._poll_once() is False
    cmd = conn.sent("PULLB")[0]
    assert cmd["tags"] == ["gpu:h100", "region:eu", "model:llama3"]
    assert type(cmd["tags"]) is list
    assert cmd["minWaitMs"] == 250
    assert cmd["minWaiting"] == 2
    assert cmd["group"] == {"id": "g1"}
    packed = msgpack.packb(_js_safe(cmd), use_bin_type=True)
    decoded = msgpack.unpackb(packed, raw=False)
    assert decoded["tags"] == ["gpu:h100", "region:eu", "model:llama3"]


def test_resolve_pull_tags_boundaries_and_tuple_input() -> None:
    """Exact limits (64 tags, 256 chars) and tuple inputs succeed."""
    assert resolve_pull_tags(None) is None
    assert resolve_pull_tags([]) is None
    assert resolve_pull_tags(()) is None
    assert resolve_pull_tags(("region:eu", "gpu:h100", "region:eu")) == ("region:eu", "gpu:h100")

    max_len_tag = "x" * MAX_PULL_FILTER_TAG_LENGTH
    assert resolve_pull_tags([max_len_tag]) == (max_len_tag,)
    assert resolve_pull_tags(["\U0001f680" * 128]) == ("\U0001f680" * 128,)

    max_unique = [f"tag:{i}" for i in range(MAX_PULL_FILTER_TAGS)]
    assert resolve_pull_tags(max_unique) == tuple(max_unique)
    assert resolve_pull_tags(["same"] * MAX_PULL_FILTER_TAGS) == ("same",)


def test_worker_rejects_invalid_tags() -> None:
    """Worker and resolve_pull_tags reject invalid types, empty/long/NUL tags, and >64 entries."""
    for bad in TAG_CONTAINER_TYPE_ERRORS + TAG_ITEM_TYPE_ERRORS:
        _assert_raises(TypeError, lambda v=bad: resolve_pull_tags(v), f"resolve({bad!r})")
        _assert_raises(
            TypeError,
            lambda v=bad: Worker("q", lambda _j: None, autorun=False, tags=v),
            f"Worker(tags={bad!r})",
        )
    # Generators are non-sequence iterables and must be rejected with TypeError.
    _assert_raises(
        TypeError,
        lambda: resolve_pull_tags(t for t in ["gpu:h100"]),
        "resolve(generator)",
    )
    _assert_raises(
        TypeError,
        lambda: Worker("q", lambda _j: None, autorun=False, tags=(t for t in ["gpu:h100"])),
        "Worker(tags=generator)",
    )
    for bad in TAG_VALUE_ERRORS:
        _assert_raises(ValueError, lambda v=bad: resolve_pull_tags(v), f"resolve({bad!r})")
        _assert_raises(
            ValueError,
            lambda v=bad: Worker("q", lambda _j: None, autorun=False, tags=v),
            f"Worker(tags={bad!r})",
        )


def test_simple_mode_forwards_and_validates_tags() -> None:
    """Bunqueue Simple Mode validates tags upfront and forwards them cleanly to Worker."""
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
        app_default = Bunqueue("q0", processor=lambda _j: "ok", autorun=False)
        app_default.close()
        app_tagged = Bunqueue(
            "q1",
            processor=lambda _j: "ok",
            autorun=False,
            tags=["gpu:h100", "region:eu", "gpu:h100"],
        )
        app_tagged.close()
        app_empty = Bunqueue("q2", processor=lambda _j: "ok", autorun=False, tags=[])
        app_empty.close()

        assert captured_worker_kwargs[0]["tags"] is None
        assert captured_worker_kwargs[1]["tags"] == ["gpu:h100", "region:eu", "gpu:h100"]
        assert captured_worker_kwargs[2]["tags"] == []

        before_queues = len(created_queues)
        before_workers = len(captured_worker_kwargs)
        for bad in TAG_CONTAINER_TYPE_ERRORS + TAG_ITEM_TYPE_ERRORS:
            _assert_raises(
                TypeError,
                lambda v=bad: Bunqueue("bad", processor=lambda _j: None, autorun=False, tags=v),
                f"Bunqueue(tags={bad!r})",
            )
        for bad in TAG_VALUE_ERRORS:
            _assert_raises(
                ValueError,
                lambda v=bad: Bunqueue("bad", processor=lambda _j: None, autorun=False, tags=v),
                f"Bunqueue(tags={bad!r})",
            )
        assert len(created_queues) == before_queues
        assert len(captured_worker_kwargs) == before_workers
    finally:
        simple_app_mod.Queue = real_queue  # type: ignore[assignment,misc]
        simple_app_mod.Worker = real_worker  # type: ignore[assignment,misc]

    app = Bunqueue(
        "q-real",
        processor=lambda _j: "ok",
        autorun=False,
        tags=("gpu:h100", "region:eu", "gpu:h100"),
    )
    try:
        assert app.worker._tags == ("gpu:h100", "region:eu")
        assert app.worker.tags == ["gpu:h100", "region:eu"]
    finally:
        app.close(timeout=2)

    app_empty_real = Bunqueue("q-empty", processor=lambda _j: "ok", autorun=False, tags=[])
    try:
        assert app_empty_real.worker._tags is None
        assert app_empty_real.worker.tags is None
    finally:
        app_empty_real.close(timeout=2)


if __name__ == "__main__":
    total, failed = run_module(sys.modules[__name__])
    print(f"\n{total - failed}/{total} passed")
    sys.exit(1 if failed else 0)
