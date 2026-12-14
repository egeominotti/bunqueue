"""Real-broker tests for Worker and Simple Mode pull predicates (#219).

Runs with pytest or standalone: ``python tests/test_worker_pull_filter.py``.
"""

from __future__ import annotations

import os
import sys
import threading
import traceback
from typing import Any, List

_SDK_ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), ".."))
if _SDK_ROOT not in sys.path:
    sys.path.insert(0, _SDK_ROOT)

from tests.real_tcp_proxy import RealTcpProxy, shared_server, unique_queue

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
    srv = shared_server()
    with RealTcpProxy(srv.port) as proxy:
        for kwargs in ({}, {"min_wait_ms": 0, "min_waiting": 0}):
            qname = unique_queue("pf-zero")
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
                assert worker.min_wait_ms == 0 and type(worker.min_wait_ms) is int
                assert worker.min_waiting == 0 and type(worker.min_waiting) is int
                before = len(proxy.commands)
                assert worker._poll_once() is False
                sent = [c for c in proxy.commands[before:] if c.get("cmd") == "PULLB"]
                assert len(sent) == 1
                assert "minWaitMs" not in sent[0], sent[0]
                assert "minWaiting" not in sent[0], sent[0]
            finally:
                worker.close(timeout=2.0)


def test_positive_pull_filter_fields_sent_on_pullb() -> None:
    """Positive pull predicates travel as top-level PULLB fields; zero stays omitted."""
    srv = shared_server()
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
    with RealTcpProxy(srv.port) as proxy:
        for kwargs, expected, omitted in cases:
            qname = unique_queue("pf-pos")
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
                before = len(proxy.commands)
                assert worker._poll_once() is False
                sent = [c for c in proxy.commands[before:] if c.get("cmd") == "PULLB"]
                assert len(sent) == 1
                cmd = sent[0]
                for key, value in expected.items():
                    assert int(cmd[key]) == value, (kwargs, cmd)
                for key in omitted:
                    assert key not in cmd, (kwargs, cmd)
                encoded = _js_safe(cmd)
                for key, value in expected.items():
                    assert int(encoded[key]) == value, (kwargs, encoded)
            finally:
                worker.close(timeout=2.0)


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
    srv = shared_server()
    with RealTcpProxy(srv.port) as proxy:
        cases = [
            ({}, 0, 0, {}, ("minWaitMs", "minWaiting")),
            ({"min_wait_ms": 350, "min_waiting": 4}, 350, 4, {"minWaitMs": 350, "minWaiting": 4}, ()),
            ({"minWaitMs": 200, "minWaiting": 2}, 200, 2, {"minWaitMs": 200, "minWaiting": 2}, ()),
            ({"min_wait_ms": 120, "min_waiting": 3}, 120, 3, {"minWaitMs": 120, "minWaiting": 3}, ()),
        ]
        for kwargs, exp_wait, exp_waiting, expected_wire, omitted_wire in cases:
            app = Bunqueue(
                unique_queue("pf-simple"),
                host="127.0.0.1",
                port=proxy.port,
                processor=lambda _j: "ok",
                poll_timeout_ms=0,
                heartbeat_interval_s=0,
                autorun=False,
                **kwargs,
            )
            try:
                assert app.worker.min_wait_ms == exp_wait
                assert app.worker.min_waiting == exp_waiting
                before = len(proxy.commands)
                assert app.worker._poll_once() is False
                sent = [c for c in proxy.commands[before:] if c.get("cmd") == "PULLB"]
                assert len(sent) == 1
                for k, v in expected_wire.items():
                    assert int(sent[0][k]) == v, (kwargs, sent[0])
                for k in omitted_wire:
                    assert k not in sent[0], (kwargs, sent[0])
            finally:
                app.close(timeout=2.0)

        before_cmds = len(proxy.commands)
        threads_before = threading.active_count()
        for option in ("min_wait_ms", "min_waiting"):
            for bad in TYPE_ERROR_VALUES:
                _assert_raises(
                    TypeError,
                    lambda o=option, v=bad: Bunqueue(
                        unique_queue("pf-bad"),
                        host="127.0.0.1",
                        port=proxy.port,
                        processor=lambda _j: None,
                        autorun=False,
                        **{o: v},
                    ),
                    f"Bunqueue({option}={bad!r})",
                )
            for bad in VALUE_ERROR_VALUES:
                _assert_raises(
                    ValueError,
                    lambda o=option, v=bad: Bunqueue(
                        unique_queue("pf-bad"),
                        host="127.0.0.1",
                        port=proxy.port,
                        processor=lambda _j: None,
                        autorun=False,
                        **{o: v},
                    ),
                    f"Bunqueue({option}={bad!r})",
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
