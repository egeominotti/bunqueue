"""Unit and real-broker tests for per-job weight (TPM rate limiting).

Runs with pytest or standalone: ``python tests/test_job_weight.py``.
"""

from __future__ import annotations

import importlib.util
import os
import sys
import threading
import time
import traceback
from typing import Any, Dict, List, Tuple

sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))

from bunqueue import Bunqueue, Queue  # noqa: E402
from bunqueue.flow_plan import plan_flows  # noqa: E402
from bunqueue.flow_plan_legacy import plan_bulk_then, plan_chain  # noqa: E402
from bunqueue.job import Job  # noqa: E402
from bunqueue.options import job_options  # noqa: E402
from bunqueue.simple.rate_gate import RateGate  # noqa: E402
from bunqueue.wire import _js_safe  # noqa: E402
from tests.harness import wait_until  # noqa: E402
from tests.real_tcp_proxy import RealTcpProxy, shared_server, unique_queue  # noqa: E402

MAX_SAFE_INT = (1 << 53) - 1
INVALID_WEIGHTS: List[Any] = [
    True, False, 0, -1, -100, 1.5, 1.0,
    float("nan"), float("inf"), float("-inf"),
    "5", [], {}, MAX_SAFE_INT + 1, 1 << 64,
]


def _assert_value_error(fn: Any, match: str, label: Any) -> None:
    try:
        fn()
    except ValueError as exc:
        if match and match not in str(exc).lower():
            raise AssertionError(f"{match!r} not in {str(exc)!r} for {label!r}") from exc
        return
    except BaseException as exc:  # noqa: BLE001
        raise AssertionError(f"expected ValueError for {label!r}, got {type(exc).__name__}") from exc
    raise AssertionError(f"expected ValueError for {label!r}, but no exception raised")


def test_job_options_weight_validation_and_wire_omission() -> None:
    assert "weight" not in job_options()
    assert "weight" not in job_options(weight=None)
    assert "weight" not in job_options(weight=1)
    assert job_options(weight=2) == {"weight": 2}
    assert job_options(weight=5000) == {"weight": 5000}

    max_opts = job_options(weight=MAX_SAFE_INT)
    assert max_opts == {"weight": MAX_SAFE_INT}
    assert int(_js_safe(max_opts)["weight"]) == MAX_SAFE_INT
    for bad in INVALID_WEIGHTS:
        _assert_value_error(lambda v=bad: job_options(weight=v), "weight", bad)


def test_queue_add_and_add_bulk_weight_wire_and_validation() -> None:
    srv = shared_server()
    qname = unique_queue("tpm-q")
    with RealTcpProxy(srv.port) as proxy:
        q = Queue(qname, host="127.0.0.1", port=proxy.port)
        try:
            j_default = q.add("a", {"n": 1})
            j_one = q.add("b", {"n": 2}, weight=1)
            j_heavy = q.add("c", {"n": 3}, weight=750)
            assert j_default.weight == 1 and j_one.weight == 1 and j_heavy.weight == 750

            with proxy._lock:
                cmds = list(proxy.commands)
            assert "weight" not in cmds[0] and "weight" not in cmds[1]
            assert cmds[2]["weight"] == 750

            ids = q.add_bulk([
                {"name": "b0", "data": 0},
                {"name": "b1", "data": 1, "weight": 1},
                {"name": "b2", "data": 2, "weight": 420},
            ])
            assert len(ids) == 3
            with proxy._lock:
                bulk_jobs = proxy.commands[3]["jobs"]
            assert "weight" not in bulk_jobs[0] and "weight" not in bulk_jobs[1]
            assert bulk_jobs[2]["weight"] == 420

            fetched_heavy = q.get_job(j_heavy.id)
            assert fetched_heavy is not None and fetched_heavy.weight == 750

            with proxy._lock:
                sent_before = len(proxy.commands)
            for bad in INVALID_WEIGHTS:
                _assert_value_error(lambda v=bad: q.add("bad", {}, weight=v), "weight", bad)
                _assert_value_error(
                    lambda v=bad: q.add_bulk([{"name": "ok", "weight": 2}, {"name": "bad", "weight": v}]),
                    "weight",
                    bad,
                )
            with proxy._lock:
                assert len(proxy.commands) == sent_before
        finally:
            q.close()


def test_job_weight_property_parsing() -> None:
    assert Job({"id": "1", "queue": "q"}).weight == 1
    assert Job({"id": "1", "queue": "q", "weight": 1}).weight == 1
    assert Job({"id": "1", "queue": "q", "weight": 500}).weight == 500
    large = Job({"id": "1", "queue": "q", "weight": float(5_000_000_000)})
    assert large.weight == 5_000_000_000 and type(large.weight) is int
    for corrupt in (None, 0, -5, True, False, 1.5, float("nan"), float("inf"), "5", MAX_SAFE_INT + 1):
        assert Job({"id": "1", "queue": "q", "weight": corrupt}).weight == 1


def test_flow_planners_forward_and_validate_weight() -> None:
    tree = plan_flows(
        [{
            "name": "root", "queueName": "q", "opts": {"weight": 2048},
            "children": [
                {"name": "c1", "queueName": "q", "opts": {"weight": 1}},
                {"name": "c2", "queueName": "q"},
            ],
        }],
        {"queues_options": {"q": {"weight": 128}}},
    )
    by_name = {j["input"]["data"]["name"]: j["input"] for j in tree.jobs}
    assert by_name["root"]["weight"] == 2048
    assert "weight" not in by_name["c1"]
    assert by_name["c2"]["weight"] == 128

    chain = plan_chain([
        {"name": "s1", "queueName": "q", "opts": {"weight": 1}},
        {"name": "s2", "queueName": "q", "opts": {"weight": 512}},
    ])
    assert "weight" not in chain.jobs[0]["input"] and chain.jobs[1]["input"]["weight"] == 512

    fan = plan_bulk_then(
        [{"name": "p1", "queueName": "q", "opts": {"weight": 64}}],
        {"name": "final", "queueName": "q", "opts": {"weight": 256}},
    )
    assert fan.jobs[0]["input"]["weight"] == 64 and fan.jobs[1]["input"]["weight"] == 256
    _assert_value_error(
        lambda: plan_flows([{"name": "bad", "queueName": "q", "opts": {"weight": 0}}]), "weight", 0
    )


def test_rate_gate_weighted_cost_oversize_and_o1_memory() -> None:
    gate = RateGate({"max": 100, "duration": 100})
    assert gate.try_acquire(cost=60) is True
    assert gate.try_acquire("", cost=50) is False
    assert gate.try_acquire("", cost=40) is True
    assert gate.try_acquire("", cost=1) is False
    assert gate.try_acquire("tenant-b", cost=100) is True
    assert gate.try_acquire("", cost=10_000_000) is False

    time.sleep(0.12)
    t0 = time.monotonic()
    assert gate.try_acquire(cost=10_000_000) is True
    assert time.monotonic() - t0 < 0.05
    assert len(gate._windows[""].entries) == 1
    assert gate.try_acquire(cost=1) is False

    time.sleep(0.12)
    gate.acquire("w", cost=60)
    t1 = time.monotonic()
    gate.acquire("w", cost=60)
    assert time.monotonic() - t1 >= 0.08
    t2 = time.monotonic()
    gate.acquire("w", cost=500)
    assert time.monotonic() - t2 >= 0.08

    for bad in (True, False, 0, -1, 1.5, "5", MAX_SAFE_INT + 1):
        _assert_value_error(lambda v=bad: gate.try_acquire("", cost=v), "cost", bad)
        _assert_value_error(lambda v=bad: gate.acquire("", cost=v), "cost", bad)
    gate.destroy()
    assert gate.try_acquire("", cost=1) is False


def test_simple_mode_forwards_job_weight_to_rate_gate() -> None:
    srv = shared_server()
    qname = unique_queue("simple-w")
    seen_lock = threading.Lock()
    seen: List[Tuple[str, int, float]] = []

    def processor(job: Job) -> int:
        with seen_lock:
            seen.append((str(job.data.get("tenant", "")), job.weight, time.monotonic()))
        return job.weight

    app = Bunqueue(
        qname,
        host="127.0.0.1",
        port=srv.port,
        processor=processor,
        concurrency=1,
        poll_timeout_ms=50,
        heartbeat_interval_s=0,
        rate_limit={"max": 300, "duration": 200, "groupKey": "tenant"},
        autorun=False,
    )
    try:
        # Job 1 consumes the entire 300-unit window for tenant "t1"; job 2 (weight=1)
        # must wait for the 200ms window to roll over before starting.
        app.add("heavy", {"tenant": "t1"}, weight=300)
        app.add("light", {"tenant": "t1"})
        app.worker.start()
        assert wait_until(lambda: len(seen) == 2, timeout=5.0, interval=0.01), seen
        assert [(tenant, w) for tenant, w, _ in seen] == [("t1", 300), ("t1", 1)]
        elapsed = seen[1][2] - seen[0][2]
        assert elapsed >= 0.14, f"expected weight=300 to throttle second job >=140ms, got {elapsed:.3f}s"
    finally:
        app.close(timeout=5)


def test_conformance_driver_forwards_weight() -> None:
    srv = shared_server()
    qname = unique_queue("w-conf")
    driver_path = os.path.abspath(
        os.path.join(os.path.dirname(__file__), "..", "..", "conformance", "drivers", "python.py")
    )
    spec = importlib.util.spec_from_file_location("py_conf_driver_weight", driver_path)
    assert spec is not None and spec.loader is not None
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)

    with RealTcpProxy(srv.port) as proxy:
        try:
            mod.handle({"op": "connect", "host": "127.0.0.1", "port": proxy.port})
            r1 = mod.handle({"op": "add", "queue": qname, "name": "a", "data": {}, "opts": {"weight": 700}})
            r2 = mod.handle({"op": "add", "queue": qname, "name": "b", "data": {}, "weight": 900})
            entries = [
                {"name": "x", "data": {}, "opts": {"weight": 300}},
                {"name": "y", "data": {}, "weight": 400},
                {"name": "z", "data": {}},
            ]
            rb = mod.handle({"op": "addBulk", "queue": qname, "entries": entries})
            assert r1["jobId"] and r2["jobId"] and len(rb["ids"]) == 3

            with proxy._lock:
                cmds = list(proxy.commands)
            assert cmds[0]["cmd"] == "PUSH" and cmds[0]["weight"] == 700
            assert cmds[1]["cmd"] == "PUSH" and cmds[1]["weight"] == 900
            assert cmds[2]["cmd"] == "PUSHB"
            assert cmds[2]["jobs"][0]["weight"] == 300
            assert cmds[2]["jobs"][1]["weight"] == 400
            assert "weight" not in cmds[2]["jobs"][2]

            j1 = mod.handle({"op": "getJob", "jobId": r1["jobId"]})["job"]
            j2 = mod.handle({"op": "getJob", "jobId": r2["jobId"]})["job"]
            assert j1["weight"] == 700 and j2["weight"] == 900
        finally:
            mod.close_queues()

    assert RateGate({"max": 0, "duration": 500}).try_acquire("g", 1) is False
    assert RateGate({"max": -5, "duration": 500}).try_acquire("g", 1) is False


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
