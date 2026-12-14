"""Real-broker tests for Worker and Simple Mode capability tag routing.

Runs with pytest or standalone: ``python tests/test_worker_pull_tags.py``.
"""

from __future__ import annotations

import os
import sys
import threading
import traceback
from typing import Any, List

import msgpack

_SDK_ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), ".."))
if _SDK_ROOT not in sys.path:
    sys.path.insert(0, _SDK_ROOT)

from tests.real_tcp_proxy import RealTcpProxy, shared_server, unique_queue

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
    srv = shared_server()
    with RealTcpProxy(srv.port) as proxy:
        for kwargs in ({}, {"tags": None}, {"tags": []}, {"tags": ()}):
            qname = unique_queue("tags-none")
            worker = Worker(
                qname,
                lambda _j: None,
                host="127.0.0.1",
                port=proxy.port,
                poll_timeout_ms=0,
                heartbeat_interval_s=0,
                autorun=False,
                **kwargs,
            )
            try:
                assert worker._tags is None, kwargs
                assert worker.tags is None, kwargs
                before = len(proxy.commands)
                assert worker._poll_once() is False
                sent = [c for c in proxy.commands[before:] if c.get("cmd") == "PULLB"]
                assert len(sent) == 1
                assert "tags" not in sent[0], sent[0]
            finally:
                worker.close(timeout=2.0)


def test_deduplication_order_and_pullb_serialization() -> None:
    """Tags deduplicate preserving insertion order, resist mutation, and serialize cleanly."""
    srv = shared_server()
    source = ["gpu:h100", "region:eu", "gpu:h100", _TagStr("model:llama3"), "region:eu"]
    with RealTcpProxy(srv.port) as proxy:
        qname = unique_queue("tags-dedup")
        worker = Worker(
            qname,
            lambda _j: None,
            host="127.0.0.1",
            port=proxy.port,
            poll_timeout_ms=0,
            heartbeat_interval_s=0,
            autorun=False,
            tags=source,
            min_wait_ms=250,
            min_waiting=2,
            group={"id": "g1"},
        )
        try:
            source.append("mutated-after-init")
            assert worker._tags == ("gpu:h100", "region:eu", "model:llama3")
            assert all(type(tag) is str for tag in worker._tags)
            exposed = worker.tags
            assert exposed == ["gpu:h100", "region:eu", "model:llama3"]
            assert exposed is not None
            exposed.append("mutated-exposed")
            assert worker.tags == ["gpu:h100", "region:eu", "model:llama3"]

            before = len(proxy.commands)
            assert worker._poll_once() is False
            sent = [c for c in proxy.commands[before:] if c.get("cmd") == "PULLB"]
            assert len(sent) == 1
            cmd = sent[0]
            assert cmd["tags"] == ["gpu:h100", "region:eu", "model:llama3"]
            assert type(cmd["tags"]) is list
            assert cmd["minWaitMs"] == 250
            assert cmd["minWaiting"] == 2
            assert cmd["group"] == {"id": "g1"}
            packed = msgpack.packb(_js_safe(cmd), use_bin_type=True)
            decoded = msgpack.unpackb(packed, raw=False)
            assert decoded["tags"] == ["gpu:h100", "region:eu", "model:llama3"]
        finally:
            worker.close(timeout=2.0)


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
    srv = shared_server()
    with RealTcpProxy(srv.port) as proxy:
        cases = [
            ({}, None, None),
            ({"tags": ["gpu:h100", "region:eu", "gpu:h100"]}, ("gpu:h100", "region:eu"), ["gpu:h100", "region:eu"]),
            ({"tags": ("gpu:h100", "region:eu", "gpu:h100")}, ("gpu:h100", "region:eu"), ["gpu:h100", "region:eu"]),
            ({"tags": []}, None, None),
        ]
        for kwargs, exp_tuple, exp_list in cases:
            app = Bunqueue(
                unique_queue("tags-simple"),
                host="127.0.0.1",
                port=proxy.port,
                processor=lambda _j: "ok",
                poll_timeout_ms=0,
                heartbeat_interval_s=0,
                autorun=False,
                **kwargs,
            )
            try:
                assert app.worker._tags == exp_tuple
                assert app.worker.tags == exp_list
                before = len(proxy.commands)
                assert app.worker._poll_once() is False
                sent = [c for c in proxy.commands[before:] if c.get("cmd") == "PULLB"]
                assert len(sent) == 1
                if exp_list is None:
                    assert "tags" not in sent[0], sent[0]
                else:
                    assert sent[0].get("tags") == exp_list, sent[0]
            finally:
                app.close(timeout=2.0)

        before_cmds = len(proxy.commands)
        threads_before = threading.active_count()
        for bad in TAG_CONTAINER_TYPE_ERRORS + TAG_ITEM_TYPE_ERRORS:
            _assert_raises(
                TypeError,
                lambda v=bad: Bunqueue(
                    unique_queue("tags-bad"),
                    host="127.0.0.1",
                    port=proxy.port,
                    processor=lambda _j: None,
                    autorun=False,
                    tags=v,
                ),
                f"Bunqueue(tags={bad!r})",
            )
        for bad in TAG_VALUE_ERRORS:
            _assert_raises(
                ValueError,
                lambda v=bad: Bunqueue(
                    unique_queue("tags-bad"),
                    host="127.0.0.1",
                    port=proxy.port,
                    processor=lambda _j: None,
                    autorun=False,
                    tags=v,
                ),
                f"Bunqueue(tags={bad!r})",
            )
        assert len(proxy.commands) == before_cmds
        assert threading.active_count() <= threads_before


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
