"""Broker-free unit tests for per-job weight (TPM rate limiting).

Runs with pytest or standalone: ``python tests/test_job_weight.py``.
"""

from __future__ import annotations

import importlib.util
import os
import sys
import time
from typing import Any, Dict, List, Optional

from worker_fakes import run_module

from bunqueue import Bunqueue, Queue
from bunqueue.flow_plan import plan_flows
from bunqueue.flow_plan_legacy import plan_bulk_then, plan_chain
from bunqueue.job import Job
from bunqueue.options import job_options
from bunqueue.simple.cancellation import CancellationManager
from bunqueue.simple.rate_gate import RateGate
from bunqueue.wire import _js_safe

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


class _RecordingConn:
    def __init__(self) -> None:
        self.commands: List[Dict[str, Any]] = []
        self._seq = 0

    def call(self, cmd: Dict[str, Any], timeout: Optional[float] = None) -> Dict[str, Any]:
        del timeout
        self.commands.append(cmd)
        if cmd["cmd"] == "PUSHB":
            start = self._seq
            self._seq += len(cmd["jobs"])
            return {"ok": True, "ids": [f"b-{i}" for i in range(start + 1, self._seq + 1)]}
        self._seq += 1
        return {"ok": True, "id": f"j-{self._seq}"}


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
    conn = _RecordingConn()
    q = Queue("tpm-q", connection=conn)  # type: ignore[arg-type]

    j_default = q.add("a", {"n": 1})
    j_one = q.add("b", {"n": 2}, weight=1)
    j_heavy = q.add("c", {"n": 3}, weight=750)
    assert j_default.weight == 1 and j_one.weight == 1 and j_heavy.weight == 750
    assert "weight" not in conn.commands[0] and "weight" not in conn.commands[1]
    assert conn.commands[2]["weight"] == 750

    ids = q.add_bulk([
        {"name": "b0", "data": 0},
        {"name": "b1", "data": 1, "weight": 1},
        {"name": "b2", "data": 2, "weight": 420},
    ])
    assert len(ids) == 3
    bulk_jobs = conn.commands[3]["jobs"]
    assert "weight" not in bulk_jobs[0] and "weight" not in bulk_jobs[1]
    assert bulk_jobs[2]["weight"] == 420

    sent_before = len(conn.commands)
    for bad in INVALID_WEIGHTS:
        _assert_value_error(lambda v=bad: q.add("bad", {}, weight=v), "weight", bad)
        _assert_value_error(
            lambda v=bad: q.add_bulk([{"name": "ok", "weight": 2}, {"name": "bad", "weight": v}]),
            "weight",
            bad,
        )
    assert len(conn.commands) == sent_before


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
    recorded: List[tuple[str, int]] = []

    class _SpyGate:
        def group_for(self, data: Any) -> str:
            return str(data.get("tenant", "")) if isinstance(data, dict) else ""

        def acquire(self, group: str = "", cost: int = 1) -> None:
            recorded.append((group, cost))

    app = Bunqueue.__new__(Bunqueue)
    app.name, app._middlewares, app._retry_config, app._ttl_checker = "simple-w", [], None, None
    app._cancellation = CancellationManager()
    app._base_processor = lambda j: j.weight
    app._rate_gate = _SpyGate()  # type: ignore[assignment]
    app._cb = app._ager = app._batch_acc = None

    assert app._process_job(Job({"id": "1", "queue": "q", "data": {"tenant": "t1"}, "weight": 300})) == 300
    assert app._process_job(Job({"id": "2", "queue": "q", "data": {"tenant": "t1"}})) == 1
    assert recorded == [("t1", 300), ("t1", 1)]


def test_conformance_driver_forwards_weight() -> None:
    driver_path = os.path.abspath(
        os.path.join(os.path.dirname(__file__), "..", "..", "conformance", "drivers", "python.py")
    )
    spec = importlib.util.spec_from_file_location("py_conf_driver_weight", driver_path)
    assert spec is not None and spec.loader is not None
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    calls: List[tuple[str, Any]] = []

    class _SpyQueue:
        def add(self, name: str, data: Any = None, **opts: Any) -> Job:
            calls.append(("add", (name, data, opts)))
            return Job({"id": "id-1", "queue": "q", "name": name, "data": data, **opts})

        def add_bulk(self, entries: List[Dict[str, Any]]) -> List[str]:
            calls.append(("add_bulk", entries))
            return [f"b-{i}" for i in range(len(entries))]

        def close(self) -> None:
            pass

    mod.QUEUES["w-conf"] = _SpyQueue()
    assert mod.handle({"op": "add", "queue": "w-conf", "name": "a", "data": {}, "opts": {"weight": 700}}) == {"jobId": "id-1"}
    assert mod.handle({"op": "add", "queue": "w-conf", "name": "b", "data": {}, "weight": 900}) == {"jobId": "id-1"}
    entries = [
        {"name": "x", "data": {}, "opts": {"weight": 300}},
        {"name": "y", "data": {}, "weight": 400},
        {"name": "z", "data": {}},
    ]
    assert mod.handle({"op": "addBulk", "queue": "w-conf", "entries": entries}) == {"ids": ["b-0", "b-1", "b-2"]}
    assert calls == [
        ("add", ("a", {}, {"weight": 700})),
        ("add", ("b", {}, {"weight": 900})),
        ("add_bulk", [{"name": "x", "data": {}, "weight": 300}, {"name": "y", "data": {}, "weight": 400}, {"name": "z", "data": {}}]),
    ]
    assert RateGate({"max": 0, "duration": 500}).try_acquire("g", 1) is False
    assert RateGate({"max": -5, "duration": 500}).try_acquire("g", 1) is False


if __name__ == "__main__":
    total, failed = run_module(sys.modules[__name__])
    print(f"\n{total - failed}/{total} passed")
    sys.exit(1 if failed else 0)
