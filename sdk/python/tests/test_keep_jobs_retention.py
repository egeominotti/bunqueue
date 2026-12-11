"""Unit tests for BullMQ KeepJobs retention policies (removeOnComplete / removeOnFail)."""

from __future__ import annotations

import importlib.util
import math
import os
import threading
from typing import Any, Dict, List, Optional

import pytest
from worker_fakes import ScriptedConnection, job as make_job, make_worker, wait_until

from bunqueue import Bunqueue, CommandError, Job, Queue, Worker
from bunqueue.ack_outcome import AckItem, send_ack_batch
from bunqueue.flow_plan import plan_flows
from bunqueue.flow_plan_legacy import plan_bulk_then, plan_chain
from bunqueue.options import build_cron_job_options, job_options
from bunqueue.retention import has_active_keep_jobs, normalize_keep_jobs, validate_keep_jobs


class RecordingConn:
    def __init__(self, response: Optional[Dict[str, Any]] = None) -> None:
        self.commands: List[Dict[str, Any]] = []
        self._response = response or {"ok": True, "id": "job-1"}

    def call(self, cmd: Dict[str, Any], timeout: Optional[float] = None) -> Dict[str, Any]:
        del timeout
        self.commands.append(cmd)
        if cmd["cmd"] == "PUSHB":
            return {"ok": True, "ids": [f"j-{i}" for i in range(len(cmd["jobs"]))]}
        return dict(self._response)

    def close(self) -> None:
        return None


# ------------------------------------------------------------------ helpers


@pytest.mark.parametrize(
    ("raw", "expected", "expected_type"),
    [
        (None, False, bool),
        (False, False, bool),
        (True, True, bool),
        (-1, False, bool),
        (0, 0, int),
        (1, 1, int),
        (50, 50, int),
        ((1 << 53) - 1, (1 << 53) - 1, int),
        ({}, {}, dict),
        ({"age": 0}, {"age": 0}, dict),
        ({"age": 0.5}, {"age": 0.5}, dict),
        ({"age": 3600}, {"age": 3600}, dict),
        ({"count": -1}, {"count": -1}, dict),
        ({"count": 0}, {"count": 0}, dict),
        ({"count": 100}, {"count": 100}, dict),
        ({"limit": 1}, {"limit": 1}, dict),
        (
            {"age": 3600, "count": 50, "limit": 500},
            {"age": 3600, "count": 50, "limit": 500},
            dict,
        ),
    ],
)
def test_validate_and_normalize_valid_keep_jobs(
    raw: Any, expected: Any, expected_type: type
) -> None:
    validate_keep_jobs(raw, "remove_on_complete")
    normalized = normalize_keep_jobs(raw)
    assert normalized == expected
    assert type(normalized) is expected_type


def test_normalize_keep_jobs_returns_clean_copy_without_mutating_caller() -> None:
    caller: Dict[str, Any] = {"age": 60, "count": 10, "limit": 200, "extra": "ignored"}
    validate_keep_jobs(caller, "remove_on_complete")
    normalized = normalize_keep_jobs(caller)
    assert normalized == {"age": 60, "count": 10, "limit": 200}
    assert normalized is not caller
    assert "extra" in caller
    assert isinstance(normalized, dict)
    normalized["count"] = 999
    assert caller["count"] == 10


def test_has_active_keep_jobs_distinguishes_zero_and_false() -> None:
    assert has_active_keep_jobs(None) is False
    assert has_active_keep_jobs(False) is False
    assert has_active_keep_jobs(True) is True
    assert has_active_keep_jobs(0) is True
    assert has_active_keep_jobs(1) is True
    assert has_active_keep_jobs(10) is True
    assert has_active_keep_jobs({}) is True
    assert has_active_keep_jobs({"count": 0}) is True
    assert has_active_keep_jobs({"age": 30}) is True


@pytest.mark.parametrize(
    "bad",
    [
        -2,
        1 << 53,
        1.0,
        1.5,
        math.nan,
        math.inf,
        -math.inf,
        "true",
        "10",
        [1],
        (1,),
        {"age": -1},
        {"age": -0.01},
        {"age": math.nan},
        {"age": math.inf},
        {"age": -math.inf},
        {"age": True},
        {"age": False},
        {"age": "60"},
        {"age": None},
        {"count": -2},
        {"count": 1 << 53},
        {"count": 1.0},
        {"count": 1.5},
        {"count": math.nan},
        {"count": True},
        {"count": False},
        {"count": "10"},
        {"count": None},
        {"limit": 0},
        {"limit": -1},
        {"limit": 1 << 53},
        {"limit": 1.0},
        {"limit": 1.5},
        {"limit": math.nan},
        {"limit": True},
        {"limit": False},
        {"limit": "100"},
        {"limit": None},
    ],
)
def test_validate_keep_jobs_rejects_invalid_values(bad: Any) -> None:
    with pytest.raises(ValueError, match="remove_on_complete"):
        validate_keep_jobs(bad, "remove_on_complete")


# ------------------------------------------------ options / queue / flow / cron


def test_queue_add_and_add_bulk_serialize_keep_jobs_without_bool_coercion() -> None:
    conn = RecordingConn()
    q = Queue("orders", connection=conn)  # type: ignore[arg-type]

    job = q.add(
        "charge",
        {"amount": 42},
        remove_on_complete={"age": 3600, "count": 50, "limit": 250},
        remove_on_fail=0,
    )
    push = conn.commands[0]
    assert push["cmd"] == "PUSH"
    assert push["removeOnComplete"] == {"age": 3600, "count": 50, "limit": 250}
    assert push["removeOnFail"] == 0 and type(push["removeOnFail"]) is int
    assert job.remove_on_complete == {"age": 3600, "count": 50, "limit": 250}
    assert job.remove_on_fail == 0 and type(job.remove_on_fail) is int

    q.add("keep-all", {}, remove_on_complete=-1, remove_on_fail=5)
    push2 = conn.commands[1]
    assert push2["removeOnComplete"] is False
    assert push2["removeOnFail"] == 5 and type(push2["removeOnFail"]) is int

    q.add_bulk(
        [
            {"name": "a", "data": 1, "remove_on_complete": 10, "remove_on_fail": True},
            {"name": "b", "data": 2, "remove_on_complete": {"count": 0}, "remove_on_fail": -1},
        ]
    )
    pushb = conn.commands[2]
    assert pushb["cmd"] == "PUSHB"
    assert pushb["jobs"][0]["removeOnComplete"] == 10
    assert pushb["jobs"][0]["removeOnFail"] is True
    assert pushb["jobs"][1]["removeOnComplete"] == {"count": 0}
    assert pushb["jobs"][1]["removeOnFail"] is False


def test_queue_add_rejects_invalid_keep_jobs_before_network() -> None:
    conn = RecordingConn()
    q = Queue("orders", connection=conn)  # type: ignore[arg-type]

    with pytest.raises(ValueError, match="remove_on_complete"):
        q.add("bad", {}, remove_on_complete=-2)
    with pytest.raises(ValueError, match="remove_on_fail"):
        q.add("bad", {}, remove_on_fail={"limit": 0})
    with pytest.raises(ValueError, match="remove_on_complete"):
        q.add_bulk([{"name": "bad", "remove_on_complete": {"age": math.nan}}])
    assert conn.commands == []


def test_flow_planners_and_cron_scheduler_preserve_keep_jobs() -> None:
    flow = plan_flows(
        [
            {
                "name": "parent",
                "queueName": "q",
                "opts": {"remove_on_complete": {"age": 120, "count": 20}, "remove_on_fail": 3},
                "children": [
                    {
                        "name": "child",
                        "queueName": "q",
                        "opts": {"remove_on_complete": 0, "remove_on_fail": -1},
                    }
                ],
            }
        ]
    )
    child_wire = flow.jobs[0]["input"]
    parent_wire = flow.jobs[1]["input"]
    assert child_wire["removeOnComplete"] == 0 and type(child_wire["removeOnComplete"]) is int
    assert child_wire["removeOnFail"] is False
    assert parent_wire["removeOnComplete"] == {"age": 120, "count": 20}
    assert parent_wire["removeOnFail"] == 3 and type(parent_wire["removeOnFail"]) is int

    chain = plan_chain([{"name": "s1", "queueName": "q", "opts": {"remove_on_complete": 7}}])
    assert chain.jobs[0]["input"]["removeOnComplete"] == 7

    fan = plan_bulk_then(
        [{"name": "p1", "queueName": "q", "opts": {"remove_on_fail": {"limit": 5, "count": 2}}}],
        {"name": "f1", "queueName": "q", "opts": {"remove_on_complete": True}},
    )
    assert fan.jobs[0]["input"]["removeOnFail"] == {"limit": 5, "count": 2}
    assert fan.jobs[1]["input"]["removeOnComplete"] is True

    with pytest.raises(ValueError, match="remove_on_complete"):
        plan_flows([{"name": "bad", "queueName": "q", "opts": {"remove_on_complete": 1.5}}])

    cron_opts = build_cron_job_options(
        {"remove_on_complete": {"age": 60, "count": 10}, "remove_on_fail": 0}
    )
    assert cron_opts == {"removeOnComplete": {"age": 60, "count": 10}, "removeOnFail": 0}
    assert type(cron_opts["removeOnFail"]) is int

    conn = RecordingConn()
    q = Queue("sched", connection=conn)  # type: ignore[arg-type]
    q.upsert_job_scheduler(
        "nightly",
        {"every": 60_000},
        {"name": "nightly", "data": {}, "opts": {"remove_on_complete": 5, "remove_on_fail": -1}},
    )
    assert conn.commands[0]["jobOptions"] == {"removeOnComplete": 5, "removeOnFail": False}


def test_job_options_omits_none_retention() -> None:
    opts = job_options(remove_on_complete=None, remove_on_fail=None, priority=1)
    assert opts == {"priority": 1}


# --------------------------------------------------------------- job parsing


def test_job_properties_preserve_keep_jobs_types_and_defaults() -> None:
    default_job = Job({"id": "1", "queue": "q"})
    assert default_job.remove_on_complete is False
    assert default_job.remove_on_fail is False

    zero_job = Job({"id": "2", "queue": "q", "removeOnComplete": 0, "removeOnFail": -1})
    assert zero_job.remove_on_complete == 0 and type(zero_job.remove_on_complete) is int
    assert zero_job.remove_on_fail is False

    dict_raw: Dict[str, Any] = {
        "id": "3",
        "queue": "q",
        "removeOnComplete": {"age": 60, "count": 5, "limit": 50},
        "removeOnFail": 12.0,
    }
    dict_job = Job(dict_raw)
    roc = dict_job.remove_on_complete
    assert roc == {"age": 60, "count": 5, "limit": 50}
    assert isinstance(roc, dict)
    roc["count"] = 999
    assert dict_job.remove_on_complete == {"age": 60, "count": 5, "limit": 50}
    assert dict_job.remove_on_fail == 12 and type(dict_job.remove_on_fail) is int


# -------------------------------------------------------- worker ACK/ACKB/FAIL


def test_worker_constructor_validates_and_normalizes_keep_jobs() -> None:
    conn = ScriptedConnection([])
    with pytest.raises(ValueError, match="remove_on_complete"):
        make_worker(conn, lambda _j: None, remove_on_complete=-2)
    with pytest.raises(ValueError, match="remove_on_fail"):
        make_worker(conn, lambda _j: None, remove_on_fail={"limit": 0})
    with pytest.raises(ValueError, match="remove_on_complete"):
        make_worker(conn, lambda _j: None, remove_on_complete={"age": True})

    caller_dict: Dict[str, Any] = {"age": 30, "count": 2, "extra": 1}
    w = make_worker(conn, lambda _j: None, remove_on_complete=caller_dict, remove_on_fail=-1)
    assert w.remove_on_complete == {"age": 30, "count": 2}
    assert w.remove_on_fail is False
    caller_dict["count"] = 999
    assert w.remove_on_complete == {"age": 30, "count": 2}


@pytest.mark.parametrize(
    ("policy", "expected_wire"),
    [
        (None, None),
        (False, None),
        (-1, None),
        (True, True),
        (0, 0),
        (5, 5),
        ({"age": 60, "count": 3, "limit": 100}, {"age": 60, "count": 3, "limit": 100}),
    ],
)
def test_worker_single_ack_forwards_remove_on_complete(
    policy: Any, expected_wire: Any
) -> None:
    conn = ScriptedConnection([make_job("j1")])
    worker = make_worker(conn, lambda _j: "done", remove_on_complete=policy)
    worker.start()
    try:
        assert wait_until(lambda: len(conn.sent("ACK")) == 1, 3.0)
    finally:
        worker.close(timeout=5)
    ack = conn.sent("ACK")[0]
    if expected_wire is None:
        assert "removeOnComplete" not in ack
    else:
        assert ack["removeOnComplete"] == expected_wire
        assert type(ack["removeOnComplete"]) is type(expected_wire)


@pytest.mark.parametrize(
    ("policy", "expected_wire"),
    [
        (None, None),
        (False, None),
        (-1, None),
        (True, True),
        (0, 0),
        (3, 3),
        ({"age": 120, "count": 4}, {"age": 120, "count": 4}),
    ],
)
def test_worker_fail_forwards_remove_on_fail(policy: Any, expected_wire: Any) -> None:
    conn = ScriptedConnection([make_job("j-fail")])

    def boom(_j: Any) -> None:
        raise RuntimeError("boom")

    worker = make_worker(conn, boom, remove_on_fail=policy)
    worker.on("failed", lambda _j, _e: None)
    worker.start()
    try:
        assert wait_until(lambda: len(conn.sent("FAIL")) == 1, 3.0)
    finally:
        worker.close(timeout=5)
    fail = conn.sent("FAIL")[0]
    if expected_wire is None:
        assert "removeOnFail" not in fail
    else:
        assert fail["removeOnFail"] == expected_wire
        assert type(fail["removeOnFail"]) is type(expected_wire)


def test_worker_ack_batch_forwards_remove_on_completes() -> None:
    conn_active = ScriptedConnection([make_job("b1"), make_job("b2")])
    w_active = Worker(
        "q",
        lambda j: f"res-{j.id}",
        connection=conn_active,  # type: ignore[arg-type]
        concurrency=2,
        heartbeat_interval_s=0,
        poll_timeout_ms=10,
        autorun=False,
        ack_batch={"enabled": True, "max_size": 2, "max_delay_ms": 50},
        remove_on_complete={"count": 5, "limit": 50},
    )
    w_active.start()
    try:
        assert wait_until(lambda: sum(len(c["ids"]) for c in conn_active.sent("ACKB")) == 2, 3.0)
    finally:
        w_active.close(timeout=5)
    ackb_cmds = conn_active.sent("ACKB")
    assert sum(len(c["ids"]) for c in ackb_cmds) == 2
    for cmd in ackb_cmds:
        assert len(cmd["results"]) == len(cmd["ids"])
        assert cmd["removeOnCompletes"] == [{"count": 5, "limit": 50}] * len(cmd["ids"])

    conn_zero = ScriptedConnection([make_job("z1")])
    w_zero = Worker(
        "q",
        lambda _j: "ok",
        connection=conn_zero,  # type: ignore[arg-type]
        concurrency=1,
        heartbeat_interval_s=0,
        poll_timeout_ms=10,
        autorun=False,
        ack_batch={"enabled": True, "max_size": 1, "max_delay_ms": 10},
        remove_on_complete=0,
    )
    w_zero.start()
    try:
        assert wait_until(lambda: len(conn_zero.sent("ACKB")) == 1, 3.0)
    finally:
        w_zero.close(timeout=5)
    zcmd = conn_zero.sent("ACKB")[0]
    assert zcmd["removeOnCompletes"] == [0]
    assert type(zcmd["removeOnCompletes"][0]) is int

    conn_inactive = ScriptedConnection([make_job("i1")])
    w_inactive = Worker(
        "q",
        lambda _j: "ok",
        connection=conn_inactive,  # type: ignore[arg-type]
        concurrency=1,
        heartbeat_interval_s=0,
        poll_timeout_ms=10,
        autorun=False,
        ack_batch={"enabled": True, "max_size": 1, "max_delay_ms": 10},
        remove_on_complete=False,
    )
    w_inactive.start()
    try:
        assert wait_until(lambda: len(conn_inactive.sent("ACKB")) == 1, 3.0)
    finally:
        w_inactive.close(timeout=5)
    assert "removeOnCompletes" not in conn_inactive.sent("ACKB")[0]


def test_send_ack_batch_mixed_policies_and_per_item_fallback() -> None:
    sent: List[Dict[str, Any]] = []

    class FallbackConn:
        def call(self, cmd: Dict[str, Any], timeout: Optional[float] = None) -> Dict[str, Any]:
            del timeout
            sent.append(cmd)
            if cmd["cmd"] == "ACKB":
                raise CommandError("batch rejected")
            return {"ok": True}

    settled: List[tuple[str, Optional[BaseException], bool]] = []
    batch = [
        AckItem("a", "t1", "r1", lambda e, ok: settled.append(("a", e, ok)), remove_on_complete=0),
        AckItem("b", "t2", "r2", lambda e, ok: settled.append(("b", e, ok)), remove_on_complete=None),
        AckItem(
            "c",
            "t3",
            "r3",
            lambda e, ok: settled.append(("c", e, ok)),
            remove_on_complete={"age": 10},
        ),
    ]
    send_ack_batch(
        FallbackConn(),
        batch,
        threading.Event(),
        lambda item, err, applied: item.on_settled(err, applied),
    )
    assert sent[0]["cmd"] == "ACKB"
    assert sent[0]["removeOnCompletes"] == [0, None, {"age": 10}]
    assert type(sent[0]["removeOnCompletes"][0]) is int

    assert sent[1] == {"cmd": "ACK", "id": "a", "token": "t1", "result": "r1", "removeOnComplete": 0}
    assert type(sent[1]["removeOnComplete"]) is int
    assert sent[2] == {"cmd": "ACK", "id": "b", "token": "t2", "result": "r2"}
    assert "removeOnComplete" not in sent[2]
    assert sent[3] == {
        "cmd": "ACK",
        "id": "c",
        "token": "t3",
        "result": "r3",
        "removeOnComplete": {"age": 10},
    }
    assert settled == [("a", None, True), ("b", None, True), ("c", None, True)]


def test_queue_manual_transitions_and_simple_mode_keep_jobs() -> None:
    conn = RecordingConn({"ok": True})
    q = Queue("manual", connection=conn)  # type: ignore[arg-type]
    q.move_job_to_completed("j1", "res", token="tok", remove_on_complete={"count": 2})
    q.move_job_to_failed("j2", "err", token="tok2", remove_on_fail=0)
    assert conn.commands[0] == {
        "cmd": "ACK",
        "id": "j1",
        "token": "tok",
        "result": "res",
        "removeOnComplete": {"count": 2},
    }
    assert conn.commands[1]["cmd"] == "FAIL"
    assert conn.commands[1]["removeOnFail"] == 0 and type(conn.commands[1]["removeOnFail"]) is int

    with pytest.raises(ValueError, match="remove_on_complete"):
        Bunqueue("simple-bad", processor=lambda _j: None, autorun=False, removeOnComplete=-2)

    app = Bunqueue(
        "simple-ok",
        processor=lambda _j: None,
        autorun=False,
        removeOnComplete={"age": 60, "count": 5},
        removeOnFail=0,
    )
    try:
        assert app.worker.remove_on_complete == {"age": 60, "count": 5}
        assert app.worker.remove_on_fail == 0 and type(app.worker.remove_on_fail) is int
    finally:
        app.close(force=True)


# --------------------------------------------------------- conformance driver


def test_conformance_driver_process_until_forwards_keep_jobs_and_counts_processed(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    driver_path = os.path.abspath(
        os.path.join(os.path.dirname(__file__), "..", "..", "conformance", "drivers", "python.py")
    )
    spec = importlib.util.spec_from_file_location("py_conf_driver_keepjobs", driver_path)
    assert spec is not None and spec.loader is not None
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)

    captured_worker_kwargs: Dict[str, Any] = {}

    class FakeQueue:
        def get_job_counts(self) -> Dict[str, int]:
            return {"completed": 0, "failed": 0}

        def get_dlq(self) -> List[Any]:
            return []

    class FakeWorker:
        def __init__(self, queue: str, processor: Any, **kwargs: Any) -> None:
            del queue, processor
            captured_worker_kwargs.update(kwargs)
            self._listeners: Dict[str, List[Any]] = {}

        def on(self, event: str, listener: Any) -> "FakeWorker":
            self._listeners.setdefault(event, []).append(listener)
            return self

        def start(self) -> None:
            def fire() -> None:
                for fn in self._listeners.get("completed", []):
                    fn(None, "ok")
                for fn in self._listeners.get("failed", []):
                    fn(None, RuntimeError("x"))

            threading.Thread(target=fire, daemon=True).start()

        def close(self, timeout: float = 10) -> bool:
            del timeout
            return True

    monkeypatch.setattr(mod, "queue_for", lambda _name: FakeQueue())
    monkeypatch.setattr(mod, "Worker", FakeWorker)

    mod.process_until(
        {
            "queue": "q-keep",
            "behavior": "ok",
            "removeOnComplete": 0,
            "removeOnFail": {"age": 30, "count": 1},
            "until": {"processed": 2},
            "timeoutMs": 3000,
        }
    )
    assert captured_worker_kwargs["remove_on_complete"] == 0
    assert type(captured_worker_kwargs["remove_on_complete"]) is int
    assert captured_worker_kwargs["remove_on_fail"] == {"age": 30, "count": 1}
