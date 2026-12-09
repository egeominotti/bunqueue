"""Broker-free unit tests for Worker and Simple Mode pull predicates (#219).

Runs with pytest or standalone: ``python tests/test_worker_pull_filter.py``.
"""

from __future__ import annotations

import sys
from typing import Any, Dict, List

from worker_fakes import ScriptedConnection, make_worker, run_module

import bunqueue.simple.app as simple_app_mod
from bunqueue import Bunqueue, Worker
from bunqueue.wire import _js_safe
from bunqueue.worker_options import resolve_pull_filter

MAX_SAFE_INT = 2**53 - 1
TYPE_ERROR_VALUES: List[Any] = [
    True,
    False,
    1.5,
    1.0,
    float("nan"),
    float("inf"),
    float("-inf"),
    "5",
    None,
]
VALUE_ERROR_VALUES: List[Any] = [-1, -100, 2**53, 2**64]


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


def test_default_and_zero_pull_filter_omit_wire_keys() -> None:
    """Zero/default pull predicates must be omitted from PULLB for older brokers."""
    for kwargs in ({}, {"min_wait_ms": 0, "min_waiting": 0}):
        conn = ScriptedConnection([None])
        worker = make_worker(conn, **kwargs)
        assert worker.min_wait_ms == 0 and type(worker.min_wait_ms) is int
        assert worker.min_waiting == 0 and type(worker.min_waiting) is int
        assert worker._poll_once() is False
        sent = conn.sent("PULLB")
        assert len(sent) == 1
        assert "minWaitMs" not in sent[0], sent[0]
        assert "minWaiting" not in sent[0], sent[0]


def test_positive_pull_filter_fields_sent_on_pullb() -> None:
    """Positive pull predicates travel as top-level PULLB fields; zero stays omitted."""
    cases = [
        ({"min_wait_ms": 350}, {"minWaitMs": 350}, ("minWaiting",)),
        ({"min_waiting": 3}, {"minWaiting": 3}, ("minWaitMs",)),
        ({"min_wait_ms": 250, "min_waiting": 5}, {"minWaitMs": 250, "minWaiting": 5}, ()),
        (
            {"min_wait_ms": MAX_SAFE_INT, "min_waiting": MAX_SAFE_INT},
            {"minWaitMs": MAX_SAFE_INT, "minWaiting": MAX_SAFE_INT},
            (),
        ),
    ]
    for kwargs, expected, omitted in cases:
        conn = ScriptedConnection([None])
        worker = make_worker(conn, **kwargs)
        assert worker._poll_once() is False
        cmd = conn.sent("PULLB")[0]
        for key, value in expected.items():
            assert cmd[key] == value and type(cmd[key]) is int, (kwargs, cmd)
        for key in omitted:
            assert key not in cmd, (kwargs, cmd)
        encoded = _js_safe(cmd)
        for key, value in expected.items():
            assert int(encoded[key]) == value, (kwargs, encoded)


def test_worker_rejects_invalid_pull_filter_values() -> None:
    """Worker and resolve_pull_filter reject bools, floats, strings, None, and out-of-range ints."""
    assert resolve_pull_filter(0, 0) == (0, 0)
    assert resolve_pull_filter(350, 3) == (350, 3)
    assert resolve_pull_filter(MAX_SAFE_INT, MAX_SAFE_INT) == (MAX_SAFE_INT, MAX_SAFE_INT)

    for option in ("min_wait_ms", "min_waiting"):
        for bad in TYPE_ERROR_VALUES:
            _assert_raises(
                TypeError,
                lambda o=option, v=bad: Worker("q", lambda _j: None, autorun=False, **{o: v}),
                f"{option}={bad!r}",
            )
            _assert_raises(
                TypeError,
                lambda o=option, v=bad: resolve_pull_filter(**{o: v}),
                f"resolve_pull_filter({option}={bad!r})",
            )
        for bad in VALUE_ERROR_VALUES:
            _assert_raises(
                ValueError,
                lambda o=option, v=bad: Worker("q", lambda _j: None, autorun=False, **{o: v}),
                f"{option}={bad!r}",
            )
            _assert_raises(
                ValueError,
                lambda o=option, v=bad: resolve_pull_filter(**{o: v}),
                f"resolve_pull_filter({option}={bad!r})",
            )


def test_simple_mode_forwards_and_validates_pull_filter() -> None:
    """Bunqueue Simple Mode accepts, validates, and forwards pull filter kwargs to Worker."""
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
        app_snake = Bunqueue(
            "q1", processor=lambda _j: "ok", autorun=False, min_wait_ms=350, min_waiting=4
        )
        app_snake.close()
        app_camel = Bunqueue(
            "q2", processor=lambda _j: "ok", autorun=False, minWaitMs=200, minWaiting=2
        )
        app_camel.close()

        assert captured_worker_kwargs[0]["min_wait_ms"] == 0
        assert captured_worker_kwargs[0]["min_waiting"] == 0
        assert captured_worker_kwargs[1]["min_wait_ms"] == 350
        assert captured_worker_kwargs[1]["min_waiting"] == 4
        assert captured_worker_kwargs[2]["min_wait_ms"] == 200
        assert captured_worker_kwargs[2]["min_waiting"] == 2

        before_queues = len(created_queues)
        before_workers = len(captured_worker_kwargs)
        for option in ("min_wait_ms", "min_waiting"):
            for bad in TYPE_ERROR_VALUES:
                _assert_raises(
                    TypeError,
                    lambda o=option, v=bad: Bunqueue(
                        "bad", processor=lambda _j: None, autorun=False, **{o: v}
                    ),
                    f"Bunqueue({option}={bad!r})",
                )
            for bad in VALUE_ERROR_VALUES:
                _assert_raises(
                    ValueError,
                    lambda o=option, v=bad: Bunqueue(
                        "bad", processor=lambda _j: None, autorun=False, **{o: v}
                    ),
                    f"Bunqueue({option}={bad!r})",
                )
        assert len(created_queues) == before_queues
        assert len(captured_worker_kwargs) == before_workers
    finally:
        simple_app_mod.Queue = real_queue  # type: ignore[assignment,misc]
        simple_app_mod.Worker = real_worker  # type: ignore[assignment,misc]

    app = Bunqueue(
        "q-real", processor=lambda _j: "ok", autorun=False, min_wait_ms=120, min_waiting=3
    )
    try:
        assert app.worker.min_wait_ms == 120
        assert app.worker.min_waiting == 3
    finally:
        app.close(timeout=2)


if __name__ == "__main__":
    total, failed = run_module(sys.modules[__name__])
    print(f"\n{total - failed}/{total} passed")
    sys.exit(1 if failed else 0)
