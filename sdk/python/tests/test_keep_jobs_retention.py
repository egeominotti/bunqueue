"""Unit and real-broker tests for BullMQ KeepJobs retention policies (removeOnComplete / removeOnFail)."""

from __future__ import annotations

import importlib.util
import math
import os
import threading
from typing import Any, Dict, List, Optional

import pytest

from bunqueue import Bunqueue, Connection, Job, Queue, Worker
from bunqueue.ack_outcome import AckItem, send_ack_batch
from bunqueue.flow_plan import plan_flows
from bunqueue.flow_plan_legacy import plan_bulk_then, plan_chain
from bunqueue.options import build_cron_job_options, job_options
from bunqueue.retention import has_active_keep_jobs, normalize_keep_jobs, validate_keep_jobs
from tests.harness import wait_until
from tests.real_tcp_proxy import RealTcpProxy, shared_server, unique_queue


def _sent(proxy: RealTcpProxy, cmd: str) -> List[Dict[str, Any]]:
    with proxy._lock:
        return [c for c in proxy.commands if c.get("cmd") == cmd]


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
    srv = shared_server()
    qname = unique_queue("kj-serialize")
    with RealTcpProxy(srv.port) as proxy:
        q = Queue(qname, host="127.0.0.1", port=proxy.port)
        try:
            job = q.add(
                "charge",
                {"amount": 42},
                remove_on_complete={"age": 3600, "count": 50, "limit": 250},
                remove_on_fail=0,
            )
            with proxy._lock:
                push = proxy.commands[0]
            assert push["cmd"] == "PUSH"
            assert push["removeOnComplete"] == {"age": 3600, "count": 50, "limit": 250}
            assert push["removeOnFail"] == 0 and type(push["removeOnFail"]) is int
            assert job.remove_on_complete == {"age": 3600, "count": 50, "limit": 250}
            assert job.remove_on_fail == 0 and type(job.remove_on_fail) is int

            q.add("keep-all", {}, remove_on_complete=-1, remove_on_fail=5)
            with proxy._lock:
                push2 = proxy.commands[1]
            assert push2["removeOnComplete"] is False
            assert push2["removeOnFail"] == 5 and type(push2["removeOnFail"]) is int

            q.add_bulk(
                [
                    {"name": "a", "data": 1, "remove_on_complete": 10, "remove_on_fail": True},
                    {"name": "b", "data": 2, "remove_on_complete": {"count": 0}, "remove_on_fail": -1},
                ]
            )
            with proxy._lock:
                pushb = proxy.commands[2]
            assert pushb["cmd"] == "PUSHB"
            assert pushb["jobs"][0]["removeOnComplete"] == 10
            assert pushb["jobs"][0]["removeOnFail"] is True
            assert pushb["jobs"][1]["removeOnComplete"] == {"count": 0}
            assert pushb["jobs"][1]["removeOnFail"] is False
        finally:
            q.close()


def test_queue_add_rejects_invalid_keep_jobs_before_network() -> None:
    srv = shared_server()
    qname = unique_queue("kj-reject")
    with RealTcpProxy(srv.port) as proxy:
        q = Queue(qname, host="127.0.0.1", port=proxy.port)
        try:
            with pytest.raises(ValueError, match="remove_on_complete"):
                q.add("bad", {}, remove_on_complete=-2)
            with pytest.raises(ValueError, match="remove_on_fail"):
                q.add("bad", {}, remove_on_fail={"limit": 0})
            with pytest.raises(ValueError, match="remove_on_complete"):
                q.add_bulk([{"name": "bad", "remove_on_complete": {"age": math.nan}}])
            with proxy._lock:
                assert proxy.commands == []
        finally:
            q.close()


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

    srv = shared_server()
    sched_id = unique_queue("sched-kj")
    with RealTcpProxy(srv.port) as proxy:
        q = Queue(unique_queue("sched-q"), host="127.0.0.1", port=proxy.port)
        try:
            q.upsert_job_scheduler(
                sched_id,
                {"every": 60_000},
                {"name": "nightly", "data": {}, "opts": {"remove_on_complete": 5, "remove_on_fail": -1}},
            )
            with proxy._lock:
                assert proxy.commands[0]["jobOptions"] == {"removeOnComplete": 5, "removeOnFail": False}
        finally:
            try:
                q.remove_job_scheduler(sched_id)
            except Exception:  # noqa: BLE001
                pass
            q.close()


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
    srv = shared_server()
    with pytest.raises(ValueError, match="remove_on_complete"):
        Worker("q", lambda _j: None, host="127.0.0.1", port=srv.port, autorun=False, remove_on_complete=-2)
    with pytest.raises(ValueError, match="remove_on_fail"):
        Worker("q", lambda _j: None, host="127.0.0.1", port=srv.port, autorun=False, remove_on_fail={"limit": 0})
    with pytest.raises(ValueError, match="remove_on_complete"):
        Worker("q", lambda _j: None, host="127.0.0.1", port=srv.port, autorun=False, remove_on_complete={"age": True})

    caller_dict: Dict[str, Any] = {"age": 30, "count": 2, "extra": 1}
    w = Worker(
        "q",
        lambda _j: None,
        host="127.0.0.1",
        port=srv.port,
        autorun=False,
        remove_on_complete=caller_dict,
        remove_on_fail=-1,
    )
    try:
        assert w.remove_on_complete == {"age": 30, "count": 2}
        assert w.remove_on_fail is False
        caller_dict["count"] = 999
        assert w.remove_on_complete == {"age": 30, "count": 2}
    finally:
        w.close()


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
    srv = shared_server()
    qname = unique_queue("kj-ack")
    with RealTcpProxy(srv.port) as proxy:
        q = Queue(qname, host="127.0.0.1", port=srv.port)
        worker = Worker(
            qname,
            lambda _j: "done",
            host="127.0.0.1",
            port=proxy.port,
            concurrency=1,
            poll_timeout_ms=50,
            heartbeat_interval_s=0,
            remove_on_complete=policy,
            autorun=False,
        )
        try:
            q.add("j1", {"x": 1})
            worker.start()
            assert wait_until(lambda: len(_sent(proxy, "ACK")) == 1, timeout=5.0, interval=0.01)
            ack = _sent(proxy, "ACK")[0]
            if expected_wire is None:
                assert "removeOnComplete" not in ack
            else:
                assert ack["removeOnComplete"] == expected_wire
                assert type(ack["removeOnComplete"]) is type(expected_wire)
        finally:
            worker.close(timeout=5)
            q.close()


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
    srv = shared_server()
    qname = unique_queue("kj-fail")

    def boom(_j: Any) -> None:
        raise RuntimeError("boom")

    with RealTcpProxy(srv.port) as proxy:
        q = Queue(qname, host="127.0.0.1", port=srv.port)
        worker = Worker(
            qname,
            boom,
            host="127.0.0.1",
            port=proxy.port,
            concurrency=1,
            poll_timeout_ms=50,
            heartbeat_interval_s=0,
            remove_on_fail=policy,
            autorun=False,
        )
        worker.on("failed", lambda _j, _e: None)
        try:
            q.add("j-fail", {"x": 1}, attempts=1)
            worker.start()
            assert wait_until(lambda: len(_sent(proxy, "FAIL")) == 1, timeout=5.0, interval=0.01)
            fail = _sent(proxy, "FAIL")[0]
            if expected_wire is None:
                assert "removeOnFail" not in fail
            else:
                assert fail["removeOnFail"] == expected_wire
                assert type(fail["removeOnFail"]) is type(expected_wire)
        finally:
            worker.close(timeout=5)
            q.close()


def test_worker_ack_batch_forwards_remove_on_completes() -> None:
    srv = shared_server()

    qname_active = unique_queue("kj-ackb-active")
    with RealTcpProxy(srv.port) as proxy_active:
        q_active = Queue(qname_active, host="127.0.0.1", port=srv.port)
        w_active = Worker(
            qname_active,
            lambda j: f"res-{j.id}",
            host="127.0.0.1",
            port=proxy_active.port,
            concurrency=2,
            heartbeat_interval_s=0,
            poll_timeout_ms=50,
            autorun=False,
            ack_batch={"enabled": True, "max_size": 2, "max_delay_ms": 50},
            remove_on_complete={"count": 5, "limit": 50},
        )
        try:
            q_active.add("b1", {"n": 1})
            q_active.add("b2", {"n": 2})
            w_active.start()
            assert wait_until(
                lambda: sum(len(c["ids"]) for c in _sent(proxy_active, "ACKB")) == 2,
                timeout=5.0,
                interval=0.01,
            )
            ackb_cmds = _sent(proxy_active, "ACKB")
            assert sum(len(c["ids"]) for c in ackb_cmds) == 2
            for cmd in ackb_cmds:
                assert len(cmd["results"]) == len(cmd["ids"])
                assert cmd["removeOnCompletes"] == [{"count": 5, "limit": 50}] * len(cmd["ids"])
        finally:
            w_active.close(timeout=5)
            q_active.close()

    qname_zero = unique_queue("kj-ackb-zero")
    with RealTcpProxy(srv.port) as proxy_zero:
        q_zero = Queue(qname_zero, host="127.0.0.1", port=srv.port)
        w_zero = Worker(
            qname_zero,
            lambda _j: "ok",
            host="127.0.0.1",
            port=proxy_zero.port,
            concurrency=1,
            heartbeat_interval_s=0,
            poll_timeout_ms=50,
            autorun=False,
            ack_batch={"enabled": True, "max_size": 1, "max_delay_ms": 10},
            remove_on_complete=0,
        )
        try:
            q_zero.add("z1", {"n": 1})
            w_zero.start()
            assert wait_until(lambda: len(_sent(proxy_zero, "ACKB")) == 1, timeout=5.0, interval=0.01)
            zcmd = _sent(proxy_zero, "ACKB")[0]
            assert zcmd["removeOnCompletes"] == [0]
            assert type(zcmd["removeOnCompletes"][0]) is int
        finally:
            w_zero.close(timeout=5)
            q_zero.close()

    qname_inactive = unique_queue("kj-ackb-inactive")
    with RealTcpProxy(srv.port) as proxy_inactive:
        q_inactive = Queue(qname_inactive, host="127.0.0.1", port=srv.port)
        w_inactive = Worker(
            qname_inactive,
            lambda _j: "ok",
            host="127.0.0.1",
            port=proxy_inactive.port,
            concurrency=1,
            heartbeat_interval_s=0,
            poll_timeout_ms=50,
            autorun=False,
            ack_batch={"enabled": True, "max_size": 1, "max_delay_ms": 10},
            remove_on_complete=False,
        )
        try:
            q_inactive.add("i1", {"n": 1})
            w_inactive.start()
            assert wait_until(lambda: len(_sent(proxy_inactive, "ACKB")) == 1, timeout=5.0, interval=0.01)
            assert "removeOnCompletes" not in _sent(proxy_inactive, "ACKB")[0]
        finally:
            w_inactive.close(timeout=5)
            q_inactive.close()


def test_send_ack_batch_mixed_policies_and_per_item_fallback() -> None:
    srv = shared_server()
    qname = unique_queue("kj-fallback")

    def on_request(cmd: str, _payload: Dict[str, Any]) -> Any:
        if cmd == "ACKB":
            return ("reply", {"ok": False, "error": "batch rejected"})
        return "forward"

    with RealTcpProxy(srv.port, on_request=on_request) as proxy:
        q = Queue(qname, host="127.0.0.1", port=srv.port)
        conn = Connection(host="127.0.0.1", port=proxy.port)
        try:
            ja = q.add("a", {"n": 1})
            jb = q.add("b", {"n": 2})
            jc = q.add("c", {"n": 3})
            pulled = q.connection.call(
                {
                    "cmd": "PULLB",
                    "queue": qname,
                    "count": 3,
                    "timeout": 1000,
                    "owner": "w-fb",
                    "lockTtl": 30000,
                }
            )
            tok_by_id = {str(raw["id"]): str(tok) for raw, tok in zip(pulled["jobs"], pulled["tokens"])}

            settled: List[tuple[str, Optional[BaseException], bool]] = []
            batch = [
                AckItem(ja.id, tok_by_id[ja.id], "r1", lambda e, ok: settled.append(("a", e, ok)), remove_on_complete=0),
                AckItem(jb.id, tok_by_id[jb.id], "r2", lambda e, ok: settled.append(("b", e, ok)), remove_on_complete=None),
                AckItem(
                    jc.id,
                    tok_by_id[jc.id],
                    "r3",
                    lambda e, ok: settled.append(("c", e, ok)),
                    remove_on_complete={"age": 10},
                ),
            ]
            send_ack_batch(
                conn,
                batch,
                threading.Event(),
                lambda item, err, applied: item.on_settled(err, applied),
            )
            with proxy._lock:
                sent = [{k: v for k, v in c.items() if k != "reqId"} for c in proxy.commands]
            assert sent[0]["cmd"] == "ACKB"
            assert sent[0]["removeOnCompletes"] == [0, None, {"age": 10}]
            assert type(sent[0]["removeOnCompletes"][0]) is int

            assert sent[1] == {"cmd": "ACK", "id": ja.id, "token": tok_by_id[ja.id], "result": "r1", "removeOnComplete": 0}
            assert type(sent[1]["removeOnComplete"]) is int
            assert sent[2] == {"cmd": "ACK", "id": jb.id, "token": tok_by_id[jb.id], "result": "r2"}
            assert "removeOnComplete" not in sent[2]
            assert sent[3] == {
                "cmd": "ACK",
                "id": jc.id,
                "token": tok_by_id[jc.id],
                "result": "r3",
                "removeOnComplete": {"age": 10},
            }
            assert settled == [("a", None, True), ("b", None, True), ("c", None, True)]
        finally:
            conn.close()
            q.close()


def test_queue_manual_transitions_and_simple_mode_keep_jobs() -> None:
    srv = shared_server()
    qname = unique_queue("kj-manual")
    with RealTcpProxy(srv.port) as proxy:
        q = Queue(qname, host="127.0.0.1", port=proxy.port)
        try:
            j1 = q.add("j1", {"n": 1})
            j2 = q.add("j2", {"n": 2}, attempts=1)
            pulled = q.connection.call(
                {
                    "cmd": "PULLB",
                    "queue": qname,
                    "count": 2,
                    "timeout": 1000,
                    "owner": "w-man",
                    "lockTtl": 30000,
                }
            )
            tok_by_id = {str(raw["id"]): str(tok) for raw, tok in zip(pulled["jobs"], pulled["tokens"])}
            with proxy._lock:
                proxy.commands.clear()

            q.move_job_to_completed(j1.id, "res", token=tok_by_id[j1.id], remove_on_complete={"count": 2})
            q.move_job_to_failed(j2.id, "err", token=tok_by_id[j2.id], remove_on_fail=0)
            with proxy._lock:
                cmds = [{k: v for k, v in c.items() if k != "reqId"} for c in proxy.commands]
            assert cmds[0] == {
                "cmd": "ACK",
                "id": j1.id,
                "token": tok_by_id[j1.id],
                "result": "res",
                "removeOnComplete": {"count": 2},
            }
            assert cmds[1]["cmd"] == "FAIL"
            assert cmds[1]["removeOnFail"] == 0 and type(cmds[1]["removeOnFail"]) is int
        finally:
            q.close()

    with pytest.raises(ValueError, match="remove_on_complete"):
        Bunqueue("simple-bad", host="127.0.0.1", port=srv.port, processor=lambda _j: None, autorun=False, removeOnComplete=-2)

    app = Bunqueue(
        unique_queue("simple-ok"),
        host="127.0.0.1",
        port=srv.port,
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


def test_conformance_driver_process_until_forwards_keep_jobs_and_counts_processed() -> None:
    srv = shared_server()
    driver_path = os.path.abspath(
        os.path.join(os.path.dirname(__file__), "..", "..", "conformance", "drivers", "python.py")
    )
    spec = importlib.util.spec_from_file_location("py_conf_driver_keepjobs", driver_path)
    assert spec is not None and spec.loader is not None
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)

    q_ok = unique_queue("conf-keep-ok")
    q_fail = unique_queue("conf-keep-fail")
    with RealTcpProxy(srv.port) as proxy:
        try:
            mod.handle({"op": "connect", "host": "127.0.0.1", "port": proxy.port})
            mod.handle({"op": "add", "queue": q_ok, "name": "a", "data": {"n": 1}})
            mod.handle({"op": "add", "queue": q_ok, "name": "b", "data": {"n": 2}})
            mod.process_until(
                {
                    "queue": q_ok,
                    "behavior": "ok",
                    "removeOnComplete": 0,
                    "removeOnFail": {"age": 30, "count": 1},
                    "until": {"processed": 2},
                    "timeoutMs": 5000,
                }
            )
            acks = _sent(proxy, "ACK")
            assert len(acks) == 2
            for ack in acks:
                assert ack["removeOnComplete"] == 0 and type(ack["removeOnComplete"]) is int

            mod.handle({"op": "add", "queue": q_fail, "name": "f", "data": {"n": 3}, "opts": {"maxAttempts": 1}})
            mod.process_until(
                {
                    "queue": q_fail,
                    "behavior": "unrecoverable",
                    "removeOnFail": {"age": 30, "count": 1},
                    "until": {"processed": 1},
                    "timeoutMs": 5000,
                }
            )
            fails = _sent(proxy, "FAIL")
            assert len(fails) == 1
            assert fails[0]["removeOnFail"] == {"age": 30, "count": 1}
        finally:
            mod.close_queues()
