"""Simple Mode option values keep their 0.2.0 result.

0.2.0 read every option as ``config.get(key) or default``: a 0 (or any other
falsy value) meant the default, and ``int()``/``float()`` coerced the rest.
The release candidate rejected or honored such values. Only the values
0.2.0 could not handle stay rejected: a timer that re-armed itself in a hot
loop, a sleep or ``int()`` that raised inside every job or tick, an infinite
timer that crashed its thread, or a limiter that blocked every job forever.

Runs with pytest or standalone: ``python tests/test_compat_simple.py``.
"""

from __future__ import annotations

import os
import sys
import time
import traceback
from typing import Any, Dict, List, Tuple

_SDK_ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), ".."))
if _SDK_ROOT not in sys.path:
    sys.path.insert(0, _SDK_ROOT)

from tests.real_tcp_proxy import RealTcpProxy, shared_server, unique_queue

from bunqueue import Queue, Worker
from bunqueue.simple.aging import PriorityAger
from bunqueue.simple.batch import BatchAccumulator
from bunqueue.simple.circuit_breaker import WorkerCircuitBreaker
from bunqueue.simple.rate_gate import RateGate
from bunqueue.simple.retry import execute_with_retry
from bunqueue.simple.validation import validate_bunqueue_options

NAN = float("nan")
INF = float("inf")


def _retry_real(config: Dict[str, Any]) -> Tuple[int, List[float]]:
    """Run real execute_with_retry on a failing fn; return (attempts, real sleep gaps in s)."""
    stamps: List[float] = []

    def fail() -> None:
        stamps.append(time.monotonic())
        raise RuntimeError("processor failed")

    try:
        execute_with_retry(fail, config)
    except RuntimeError:
        pass
    gaps = [stamps[i + 1] - stamps[i] for i in range(len(stamps) - 1)]
    return len(stamps), gaps


def test_retry_falsy_values_mean_the_default() -> None:
    # max_attempts=0 / maxAttempts=0 -> default 3 attempts
    n, gaps = _retry_real({"max_attempts": 0, "delay": 5})
    assert n == 3 and len(gaps) == 2
    n, gaps = _retry_real({"maxAttempts": 0, "delay": 5})
    assert n == 3 and len(gaps) == 2
    n, gaps = _retry_real({"max_attempts": 0, "maxAttempts": 2, "delay": 5})
    assert n == 2 and len(gaps) == 1
    # delay=0 -> default 1000ms wait
    n, gaps = _retry_real({"max_attempts": 2, "delay": 0})
    assert n == 2 and len(gaps) == 1 and gaps[0] >= 0.9, gaps
    # falsy strategy / retry_if -> default exponential / retry all
    n, gaps = _retry_real({"max_attempts": 3, "delay": 10, "strategy": ""})
    assert n == 3 and len(gaps) == 2 and gaps[1] >= 0.015, gaps
    n, gaps = _retry_real({"max_attempts": 3, "delay": 10, "retry_if": 0})
    assert n == 3 and len(gaps) == 2
    n, gaps = _retry_real({"max_attempts": 3, "delay": 10, "retry_if": False})
    assert n == 3 and len(gaps) == 2


def test_retry_values_are_coerced_as_before() -> None:
    assert _retry_real({"max_attempts": -1, "delay": 5})[0] == 1
    assert _retry_real({"max_attempts": True, "delay": 5})[0] == 1
    assert _retry_real({"max_attempts": 2.5, "delay": 5})[0] == 2
    assert _retry_real({"max_attempts": "4", "delay": 5})[0] == 4
    n, gaps = _retry_real({"max_attempts": 3, "delay": "20"})
    assert n == 3 and gaps[0] >= 0.015 and gaps[1] >= 0.03, gaps
    n, gaps = _retry_real({"max_attempts": 3, "delay": True})
    assert n == 3 and len(gaps) == 2
    # unknown strategy means fixed delay
    n, gaps = _retry_real({"max_attempts": 3, "delay": 10, "strategy": "linear"})
    assert n == 3 and len(gaps) == 2 and gaps[0] >= 0.007 and gaps[1] >= 0.007, gaps
    n, gaps = _retry_real({"max_attempts": 3, "delay": 10, "strategy": "fixed", "custom_backoff": 5})
    assert n == 3 and len(gaps) == 2
    for result, min_wait in (("15", 0.01), (True, 0.0)):
        backoff = lambda a, e, r=result: r  # noqa: E731
        custom = {"max_attempts": 2, "strategy": "custom", "custom_backoff": backoff}
        n, gaps = _retry_real(custom)
        assert n == 2 and len(gaps) == 1 and gaps[0] >= min_wait, (result, gaps)


def test_retry_values_that_broke_stay_rejected() -> None:
    for bad in ({"delay": NAN}, {"delay": -1}, {"delay": INF}, {"max_attempts": NAN},
                {"max_attempts": "x"}, {"retry_if": "yes"},
                {"strategy": "custom", "custom_backoff": 5}):
        try:
            validate_bunqueue_options({"retry": bad})
        except (TypeError, ValueError):
            continue
        raise AssertionError(f"retry={bad!r} was accepted")


def _breaker(config: Dict[str, Any], failures: int) -> tuple:
    srv = shared_server()
    worker = Worker(unique_queue("cb-compat"), lambda _j: None, port=srv.port, autorun=False)
    breaker = WorkerCircuitBreaker(config, worker)
    try:
        for _ in range(failures):
            breaker.on_failure()
        timer = breaker._timer
        state = breaker.current_state
        interval = timer.interval if timer else None
        return state, interval
    finally:
        breaker.destroy()
        worker.close()


def test_circuit_breaker_keeps_its_0_2_0_results() -> None:
    assert _breaker({"threshold": 0}, 4) == ("closed", None)  # 0 means the default 5
    assert _breaker({"threshold": 0}, 5) == ("open", 30.0)
    assert _breaker({"threshold": 1, "reset_timeout": 0}, 1) == ("open", 30.0)
    assert _breaker({"threshold": 1, "resetTimeout": 0}, 1) == ("open", 30.0)
    assert _breaker({"threshold": 2.5}, 2) == ("open", 30.0)
    assert _breaker({"threshold": "2"}, 2) == ("open", 30.0)
    assert _breaker({"threshold": -1}, 1) == ("open", 30.0)
    assert _breaker({"threshold": 1, "reset_timeout": "100"}, 1) == ("open", 0.1)
    for accepted in ({"threshold": -1}, {"threshold": "2"}, {"threshold": 2.5},
                     {"reset_timeout": -5}, {"reset_timeout": NAN}, {"reset_timeout": "100"}):
        validate_bunqueue_options({"circuit_breaker": accepted})
    for rejected in ({"threshold": NAN}, {"threshold": "x"}, {"reset_timeout": "x"}):
        try:
            validate_bunqueue_options({"circuit_breaker": rejected})
        except (TypeError, ValueError):
            continue
        raise AssertionError(f"circuit_breaker={rejected!r} was accepted")


def _batch(config: Dict[str, Any]) -> tuple:
    accumulator = BatchAccumulator({"processor": lambda jobs: [], **config})
    return accumulator._size, accumulator._timeout_ms


def test_batch_keeps_its_0_2_0_results() -> None:
    assert _batch({"size": 3, "timeout": 0}) == (3, 5000.0)  # 0 means the default
    assert _batch({"size": 3, "timeout": "100"}) == (3, 100.0)
    for given, size in ((0, 0), (-2, -2), (2.5, 2), ("3", 3), (True, 1), (False, 0)):
        assert _batch({"size": given}) == (size, 5000.0), given
    for accepted in ({"size": 0}, {"size": 2.5}, {"size": "3"}, {"size": 4, "timeout": -1},
                     {"size": 4, "timeout": NAN}, {"size": 4, "timeout": True}):
        validate_bunqueue_options({"batch": {**accepted, "processor": lambda jobs: []}})
    try:
        BatchAccumulator({"processor": lambda jobs: []})
        raise AssertionError("a batch without size was accepted")
    except KeyError:
        pass  # the 0.2.0 error for a missing size


def _aging(config: Dict[str, Any]) -> tuple:
    srv = shared_server()
    qname = unique_queue("age-compat")
    id_labels: Dict[str, str] = {}

    def on_response(payload: Dict[str, Any]) -> Any:
        jobs = payload.get("jobs")
        if isinstance(jobs, list) and jobs and id_labels:
            now_ms = int(time.time() * 1000)
            patched = []
            for raw in jobs:
                item = dict(raw)
                label = id_labels.get(str(item.get("id")))
                if label in ("old", "top"):
                    item["createdAt"] = now_ms - 120_000
                elif label == "new":
                    item["createdAt"] = now_ms - 1000
                patched.append(item)
            return ("reply", {**payload, "jobs": patched})
        return "forward"

    with RealTcpProxy(srv.port, on_response=on_response) as proxy:
        with Queue(qname, host="127.0.0.1", port=proxy.port) as queue:
            try:
                j_old = queue.add("old", {}, priority=1)
                j_new = queue.add("new", {}, priority=1)
                j_top = queue.add("top", {}, priority=99)
                id_labels[j_old.id] = "old"
                id_labels[j_new.id] = "new"
                id_labels[j_top.id] = "top"

                before = len(proxy.commands)
                ager = PriorityAger(config, queue)
                ager._schedule()
                interval = ager._timer.interval if ager._timer else None
                ager.destroy()
                ager._boost_old_jobs()

                cmds = proxy.commands[before:]
                scans = [
                    c["limit"]
                    for c in cmds
                    if c.get("cmd") == "GetJobs" and c.get("state") == "waiting"
                ]
                changes = [
                    (id_labels.get(str(c["id"]), str(c["id"])), c["priority"])
                    for c in cmds
                    if c.get("cmd") == "ChangePriority"
                ]
                return interval, scans, changes
            finally:
                queue.obliterate()


def test_priority_aging_keeps_its_0_2_0_results() -> None:
    default_interval, default_scans, default_changes = _aging({})
    assert default_interval == 60.0 and default_scans == [100]
    assert sorted(default_changes) == [("old", 2), ("top", 100)], default_changes
    for zero in ("interval", "min_age", "minAge", "boost", "max_priority", "maxPriority",
                 "max_scan", "maxScan"):
        iv, scans, changes = _aging({zero: 0})
        assert (iv, scans, sorted(changes)) == (60.0, [100], [("old", 2), ("top", 100)]), zero
    assert _aging({"interval": "500"})[0] == 0.5
    assert sorted(_aging({"min_age": -1})[2]) == [("new", 2), ("old", 2), ("top", 100)]
    assert _aging({"min_age": NAN})[2] == []
    assert sorted(_aging({"boost": 2.5})[2]) == [("old", 3), ("top", 100)]
    assert sorted(_aging({"boost": -1})[2]) == [("old", 0), ("top", 98)]
    assert _aging({"max_priority": "50"})[2] == [("old", 2)]
    assert _aging({"max_scan": 2.5})[1] == [2]
    for accepted in ({"interval": 0}, {"interval": 0.5}, {"interval": "500"}, {"min_age": -1},
                     {"min_age": NAN}, {"min_age": INF}, {"boost": 0}, {"boost": -1},
                     {"max_scan": 0}, {"max_scan": -1}, {"max_scan": 2.5}, {"max_priority": 0}):
        validate_bunqueue_options({"priority_aging": accepted})
    for rejected in ({"interval": NAN}, {"interval": -1}, {"interval": INF}, {"boost": NAN},
                     {"max_priority": INF}, {"max_scan": NAN}, {"min_age": "x"}):
        try:
            validate_bunqueue_options({"priority_aging": rejected})
        except (TypeError, ValueError):
            continue
        raise AssertionError(f"priority_aging={rejected!r} was accepted")


def test_rate_limit_keeps_its_0_2_0_results() -> None:
    def gate(options: Dict[str, Any]) -> tuple:
        rate = RateGate(options)
        return rate._max, rate._duration

    assert gate({"max": 5, "duration": 0}) == (5, 1000.0)  # 0 means the default
    assert gate({"max": 2.5, "duration": "500"}) == (2, 500.0)
    assert gate({"max": "3", "duration": True}) == (3, 1.0)
    for accepted in ({"max": 5, "duration": 0}, {"max": 5, "duration": -1},
                     {"max": 5, "duration": NAN}, {"max": 2.5}, {"max": "3"}, {"max": True}):
        validate_bunqueue_options({"rate_limit": accepted})
    for rejected in ({"max": 0}, {"max": -1}, {"max": 0.5}, {"max": NAN},
                     {"max": 5, "duration": INF}):
        try:
            validate_bunqueue_options({"limiter": rejected})
        except (TypeError, ValueError, OverflowError):
            continue
        raise AssertionError(f"rate_limit={rejected!r} was accepted")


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
