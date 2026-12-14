"""Unit and real-broker tests for BullMQ Parity Block 3: custom backoffStrategy, jitter, and FAIL.retryDelay."""

from __future__ import annotations

import importlib.util
import math
import os
from typing import Any, Dict, List, Optional, Tuple

import pytest

from bunqueue import Bunqueue, Job, Queue, UnrecoverableError, Worker
from bunqueue.backoff_strategy import resolve_custom_backoff
from bunqueue.flow_plan import plan_flows
from bunqueue.flow_plan_legacy import plan_bulk_then, plan_chain
from bunqueue.options import build_cron_job_options, job_options, validate_backoff
from bunqueue.worker_errors import build_fail_command
from tests.harness import wait_until
from tests.real_tcp_proxy import RealTcpProxy, shared_server, unique_queue


def _sent(proxy: RealTcpProxy, cmd: str) -> List[Dict[str, Any]]:
    with proxy._lock:
        return [c for c in proxy.commands if c.get("cmd") == cmd]


# ---------------------------------------------- backoff dict & jitter validation


@pytest.mark.parametrize(
    ("raw", "expected"),
    [
        (500, 500),
        (0, 0),
        ({"type": "fixed", "delay": 100}, {"type": "fixed", "delay": 100}),
        (
            {"type": "exponential", "delay": 200, "maxDelay": 5000, "jitter": 0.25},
            {"type": "exponential", "delay": 200, "maxDelay": 5000, "jitter": 0.25},
        ),
        ({"type": "custom"}, {"type": "custom"}),
        ({"type": "my-linear", "delay": 150, "jitter": 0}, {"type": "my-linear", "delay": 150, "jitter": 0}),
        ({"type": "my-linear", "jitter": 0.0}, {"type": "my-linear", "jitter": 0}),
        ({"type": "my-linear", "jitter": -0.0}, {"type": "my-linear", "jitter": 0}),
        ({"type": "my-linear", "jitter": 1}, {"type": "my-linear", "jitter": 1}),
        ({"type": "my-linear", "jitter": 1.0}, {"type": "my-linear", "jitter": 1.0}),
        ({"type": "custom", "jitter": None, "delay": None}, {"type": "custom"}),
    ],
)
def test_validate_backoff_accepts_valid_values(raw: Any, expected: Any) -> None:
    out = validate_backoff(raw)
    assert out == expected
    if isinstance(raw, dict):
        assert out is not raw


@pytest.mark.parametrize(
    "bad_jitter",
    [True, False, "0.5", math.nan, math.inf, -math.inf, -0.01, -1, 1.01, 2, [0.5], {}],
)
def test_validate_backoff_rejects_invalid_jitter(bad_jitter: Any) -> None:
    with pytest.raises(ValueError, match="backoff\\.jitter"):
        validate_backoff({"type": "exponential", "delay": 100, "jitter": bad_jitter})


@pytest.mark.parametrize("bad_type", [None, "", "   ", 123, True, [], {}])
def test_validate_backoff_rejects_invalid_type(bad_type: Any) -> None:
    cfg: Dict[str, Any] = {"delay": 100}
    if bad_type is not None:
        cfg["type"] = bad_type
    with pytest.raises(ValueError, match="backoff\\.type"):
        validate_backoff(cfg)


def test_backoff_forwarded_across_push_pushb_pushf_and_cron() -> None:
    srv = shared_server()
    qname = unique_queue("backoff-wire")
    sched_id = unique_queue("sched-backoff")
    custom = {"type": "linear-custom", "delay": 150, "maxDelay": 3000, "jitter": 0.5}

    with RealTcpProxy(srv.port) as proxy:
        q = Queue(qname, host="127.0.0.1", port=proxy.port)
        try:
            q.add("charge", {"a": 1}, attempts=4, backoff=custom)
            with proxy._lock:
                assert proxy.commands[0]["cmd"] == "PUSH"
                assert proxy.commands[0]["backoff"] == custom
                assert proxy.commands[0]["backoff"] is not custom

            q.add_bulk(
                [
                    {"name": "b1", "data": 1, "backoff": {"type": "custom-a", "jitter": 0}},
                    {"name": "b2", "data": 2, "backoff": 250},
                ]
            )
            with proxy._lock:
                assert proxy.commands[1]["cmd"] == "PUSHB"
                assert proxy.commands[1]["jobs"][0]["backoff"] == {"type": "custom-a", "jitter": 0}
                assert proxy.commands[1]["jobs"][1]["backoff"] == 250

            flow = plan_flows(
                [
                    {
                        "name": "parent",
                        "queueName": "q",
                        "opts": {"backoff": {"type": "flow-custom", "delay": 50, "jitter": 0.2}},
                        "children": [
                            {
                                "name": "child",
                                "queueName": "q",
                                "opts": {"backoff": {"type": "exponential", "jitter": 1}},
                            }
                        ],
                    }
                ]
            )
            assert flow.jobs[0]["input"]["backoff"] == {"type": "exponential", "jitter": 1}
            assert flow.jobs[1]["input"]["backoff"] == {"type": "flow-custom", "delay": 50, "jitter": 0.2}

            chain = plan_chain([{"name": "s1", "queueName": "q", "opts": {"backoff": custom}}])
            assert chain.jobs[0]["input"]["backoff"] == custom

            fan = plan_bulk_then(
                [{"name": "p1", "queueName": "q", "opts": {"backoff": {"type": "fan", "jitter": 0.1}}}],
                {"name": "f1", "queueName": "q", "opts": {"backoff": {"type": "final", "jitter": 0.9}}},
            )
            assert fan.jobs[0]["input"]["backoff"] == {"type": "fan", "jitter": 0.1}
            assert fan.jobs[1]["input"]["backoff"] == {"type": "final", "jitter": 0.9}

            cron_opts = build_cron_job_options({"attempts": 3, "backoff": custom})
            assert cron_opts == {"maxAttempts": 3, "backoff": custom}

            q.upsert_job_scheduler(
                sched_id,
                {"every": 60_000},
                {"name": "nightly", "data": {}, "opts": {"backoff": custom}},
            )
            with proxy._lock:
                assert proxy.commands[2]["cmd"] == "Cron"
                assert proxy.commands[2]["jobOptions"] == {"backoff": custom}

            with pytest.raises(ValueError, match="backoff\\.jitter"):
                q.add("bad", {}, backoff={"type": "custom", "jitter": 1.5})
            with pytest.raises(ValueError, match="backoff\\.jitter"):
                job_options(backoff={"type": "custom", "jitter": True})
            with pytest.raises(ValueError, match="backoff\\.jitter"):
                build_cron_job_options({"backoff": {"type": "custom", "jitter": math.nan}})
            with proxy._lock:
                assert len(proxy.commands) == 3
        finally:
            try:
                q.remove_job_scheduler(sched_id)
            except Exception:  # noqa: BLE001
                pass
            q.close()


# -------------------------------------------- Worker init & precedence checks


def test_worker_validates_backoff_strategy_and_settings() -> None:
    srv = shared_server()
    for bad_settings in ("nope", 123, [], True):
        with pytest.raises(TypeError, match="settings"):
            Worker("q", lambda _j: None, host="127.0.0.1", port=srv.port, autorun=False, settings=bad_settings)  # type: ignore[arg-type]

    for bad_fn in (123, 0, False, "", "fn", {}):
        with pytest.raises(TypeError, match="backoff_strategy"):
            Worker("q", lambda _j: None, host="127.0.0.1", port=srv.port, autorun=False, backoff_strategy=bad_fn)  # type: ignore[arg-type]
        with pytest.raises(TypeError, match="backoff_strategy"):
            Worker("q", lambda _j: None, host="127.0.0.1", port=srv.port, autorun=False, settings={"backoff_strategy": bad_fn})
        with pytest.raises(TypeError, match="backoff_strategy"):
            Worker("q", lambda _j: None, host="127.0.0.1", port=srv.port, autorun=False, settings={"backoffStrategy": bad_fn})

    fn_explicit = lambda a, t, e, j: 100  # noqa: E731
    fn_snake = lambda a, t, e, j: 200  # noqa: E731
    fn_camel = lambda a, t, e, j: 300  # noqa: E731

    w1 = Worker("q", lambda _j: None, host="127.0.0.1", port=srv.port, autorun=False, settings={"backoffStrategy": fn_camel})
    w2 = Worker(
        "q",
        lambda _j: None,
        host="127.0.0.1",
        port=srv.port,
        autorun=False,
        settings={"backoff_strategy": fn_snake, "backoffStrategy": fn_camel},
    )
    w3 = Worker(
        "q",
        lambda _j: None,
        host="127.0.0.1",
        port=srv.port,
        autorun=False,
        backoff_strategy=fn_explicit,
        settings={"backoff_strategy": fn_snake, "backoffStrategy": fn_camel},
    )
    try:
        assert w1._backoff_strategy is fn_camel
        assert w2._backoff_strategy is fn_snake
        assert w3._backoff_strategy is fn_explicit
    finally:
        for w in (w1, w2, w3):
            w.close()


# -------------------------------------------- build_fail_command wire format


def test_build_fail_command_retry_delay_and_force_unrecoverable() -> None:
    cmd_pos = build_fail_command("j1", RuntimeError("boom"), token="t1", retry_delay=250)
    assert cmd_pos["cmd"] == "FAIL"
    assert cmd_pos["retryDelay"] == 250
    assert "unrecoverable" not in cmd_pos

    cmd_zero = build_fail_command("j1", RuntimeError("boom"), token="t1", retry_delay=0)
    assert cmd_zero["retryDelay"] == 0 and type(cmd_zero["retryDelay"]) is int
    assert "unrecoverable" not in cmd_zero

    cmd_abort = build_fail_command(
        "j1", RuntimeError("boom"), token="t1", retry_delay=100, force_unrecoverable=True
    )
    assert cmd_abort["unrecoverable"] is True
    assert "retryDelay" not in cmd_abort

    cmd_unrec = build_fail_command("j1", UnrecoverableError("stop"), token="t1", retry_delay=100)
    assert cmd_unrec["unrecoverable"] is True
    assert "retryDelay" not in cmd_unrec


# ------------------------------------ Worker runtime backoff_strategy outcomes


def test_worker_custom_backoff_positive_delay_rounding_and_arguments() -> None:
    srv = shared_server()
    qname = unique_queue("backoff-round")
    captured: List[Tuple[int, Optional[str], BaseException, Job]] = []

    def strategy(attempts_made: int, btype: Optional[str], err: BaseException, job: Job) -> float:
        captured.append((attempts_made, btype, err, job))
        return 150.6 if attempts_made == 2 else 150.4

    def boom(_j: Job) -> str:
        if len(captured) < 2:
            raise RuntimeError("transient")
        return "ok"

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
            settings={"backoffStrategy": strategy},
            autorun=False,
        )
        completed: List[str] = []
        worker.on("failed", lambda _j, _e: None)
        worker.on("completed", lambda j, _r: completed.append(j.id))
        try:
            job = q.add("work", {"x": 1}, attempts=3, backoff={"type": "custom-lin"})
            worker.start()
            assert wait_until(lambda: completed == [job.id], timeout=5.0, interval=0.01)
            fails = _sent(proxy, "FAIL")
            assert len(fails) == 2
            assert fails[0]["retryDelay"] == 150 and type(fails[0]["retryDelay"]) is int
            assert fails[1]["retryDelay"] == 151 and type(fails[1]["retryDelay"]) is int
            assert "unrecoverable" not in fails[0]
            assert "unrecoverable" not in fails[1]
            assert captured[0][0] == 1 and captured[0][1] == "custom-lin"
            assert isinstance(captured[0][2], RuntimeError) and str(captured[0][2]) == "transient"
            assert captured[0][3].id == job.id
            assert captured[1][0] == 2 and captured[1][1] == "custom-lin"
            assert q.get_state(job.id) == "completed"
        finally:
            worker.close(timeout=5)
            q.close()


@pytest.mark.parametrize("zero_val", [0, 0.0, -0.0])
def test_worker_custom_backoff_zero_delay(zero_val: Any) -> None:
    srv = shared_server()
    qname = unique_queue("backoff-zero")
    failed_once = {"done": False}
    completed: List[str] = []

    def proc(_j: Job) -> str:
        if not failed_once["done"]:
            failed_once["done"] = True
            raise RuntimeError("retry now")
        return "ok"

    with RealTcpProxy(srv.port) as proxy:
        q = Queue(qname, host="127.0.0.1", port=srv.port)
        worker = Worker(
            qname,
            proc,
            host="127.0.0.1",
            port=proxy.port,
            concurrency=1,
            poll_timeout_ms=50,
            heartbeat_interval_s=0,
            backoff_strategy=lambda _a, _t, _e, _j: zero_val,
            autorun=False,
        )
        worker.on("failed", lambda _j, _e: None)
        worker.on("completed", lambda j, _r: completed.append(j.id))
        try:
            job = q.add("work", {"x": 1}, attempts=3, backoff={"type": "immediate"})
            worker.start()
            assert wait_until(lambda: completed == [job.id], timeout=5.0, interval=0.01)
            fails = _sent(proxy, "FAIL")
            assert len(fails) == 1
            assert fails[0]["retryDelay"] == 0 and type(fails[0]["retryDelay"]) is int
            assert "unrecoverable" not in fails[0]
        finally:
            worker.close(timeout=5)
            q.close()


@pytest.mark.parametrize("abort_val", [-1, -1.0])
def test_worker_custom_backoff_abort_marks_unrecoverable(abort_val: Any) -> None:
    srv = shared_server()
    qname = unique_queue("backoff-abort")

    with RealTcpProxy(srv.port) as proxy:
        q = Queue(qname, host="127.0.0.1", port=srv.port)
        worker = Worker(
            qname,
            lambda _j: (_ for _ in ()).throw(RuntimeError("stop")),
            host="127.0.0.1",
            port=proxy.port,
            concurrency=1,
            poll_timeout_ms=50,
            heartbeat_interval_s=0,
            backoff_strategy=lambda _a, _t, _e, _j: abort_val,
            autorun=False,
        )
        worker.on("failed", lambda _j, _e: None)
        try:
            job = q.add("work", {"x": 1}, attempts=5, backoff={"type": "abortable"})
            worker.start()
            assert wait_until(lambda: len(_sent(proxy, "FAIL")) == 1, timeout=5.0, interval=0.01)
            assert wait_until(lambda: q.get_state(job.id) == "failed", timeout=3.0, interval=0.01)
            fail = _sent(proxy, "FAIL")[0]
            assert fail["unrecoverable"] is True
            assert "retryDelay" not in fail
        finally:
            worker.close(timeout=5)
            q.close()


def test_worker_custom_backoff_exception_emits_error_falls_back_and_releases_slot() -> None:
    srv = shared_server()
    qname = unique_queue("backoff-exc")
    errors: List[BaseException] = []

    def bad_strategy(_a: int, _t: Optional[str], _e: BaseException, _j: Job) -> int:
        raise KeyError("strategy exploded")

    with RealTcpProxy(srv.port) as proxy:
        q = Queue(qname, host="127.0.0.1", port=srv.port)
        j1 = q.add("j1", {"x": 1}, attempts=2, backoff={"type": "custom", "delay": 5000})
        j2 = q.add("j2", {"x": 2}, attempts=1)

        def proc(job: Job) -> str:
            if job.id == j1.id:
                raise RuntimeError("boom")
            return "ok"

        worker = Worker(
            qname,
            proc,
            host="127.0.0.1",
            port=proxy.port,
            concurrency=1,
            poll_timeout_ms=50,
            heartbeat_interval_s=0,
            backoff_strategy=bad_strategy,
            autorun=False,
        )
        worker.on("error", errors.append)
        worker.on("failed", lambda _j, _e: None)
        try:
            worker.start()
            assert wait_until(
                lambda: len(_sent(proxy, "FAIL")) == 1 and len(_sent(proxy, "ACK")) == 1,
                timeout=5.0,
                interval=0.01,
            )
            assert wait_until(lambda: worker._active == {}, timeout=3.0, interval=0.01)
            fail = _sent(proxy, "FAIL")[0]
            assert fail["id"] == j1.id
            assert "retryDelay" not in fail
            assert "unrecoverable" not in fail
            assert any(isinstance(e, KeyError) for e in errors)
            assert worker._active == {}
            assert q.get_state(j2.id) == "completed"
        finally:
            worker.close(timeout=5)
            q.close()


@pytest.mark.parametrize(
    "bad_return",
    [True, False, None, "100", math.nan, math.inf, -math.inf, -2, -0.5, []],
)
def test_worker_custom_backoff_invalid_return_emits_error_and_falls_back(bad_return: Any) -> None:
    srv = shared_server()
    qname = unique_queue("backoff-badret")
    errors: List[BaseException] = []

    with RealTcpProxy(srv.port) as proxy:
        q = Queue(qname, host="127.0.0.1", port=srv.port)
        worker = Worker(
            qname,
            lambda _j: (_ for _ in ()).throw(RuntimeError("boom")),
            host="127.0.0.1",
            port=proxy.port,
            concurrency=1,
            poll_timeout_ms=50,
            heartbeat_interval_s=0,
            backoff_strategy=lambda _a, _t, _e, _j: bad_return,
            autorun=False,
        )
        worker.on("error", errors.append)
        worker.on("failed", lambda _j, _e: None)
        try:
            q.add("bad", {"x": 1}, attempts=2, backoff={"type": "custom", "delay": 5000})
            worker.start()
            assert wait_until(lambda: len(_sent(proxy, "FAIL")) == 1, timeout=5.0, interval=0.01)
            assert wait_until(lambda: worker._active == {}, timeout=3.0, interval=0.01)
            fail = _sent(proxy, "FAIL")[0]
            assert "retryDelay" not in fail
            assert "unrecoverable" not in fail
            assert any(isinstance(e, ValueError) for e in errors)
            assert worker._active == {}
        finally:
            worker.close(timeout=5)
            q.close()


def test_worker_custom_backoff_bypass_cases() -> None:
    srv = shared_server()
    qname = unique_queue("backoff-bypass")
    calls: List[str] = []

    def spy(_a: int, _t: Optional[str], _e: BaseException, job: Job) -> int:
        calls.append(job.id)
        return 777

    with RealTcpProxy(srv.port) as proxy:
        q = Queue(qname, host="127.0.0.1", port=srv.port)
        j_fixed = q.add("fixed", {}, attempts=3, backoff={"type": "fixed", "delay": 5000})
        j_exp = q.add("exp", {}, attempts=3, backoff={"type": "exponential", "delay": 5000})
        j_none = q.add("no-cfg", {}, attempts=3, backoff=5000)
        j_last = q.add("last-try", {}, attempts=1, backoff={"type": "custom"})
        j_unrec = q.add("unrec", {}, attempts=3, backoff={"type": "custom"})

        def proc(job: Job) -> None:
            if job.id == j_unrec.id:
                raise UnrecoverableError("fatal")
            raise RuntimeError("boom")

        worker = Worker(
            qname,
            proc,
            host="127.0.0.1",
            port=proxy.port,
            concurrency=1,
            poll_timeout_ms=50,
            heartbeat_interval_s=0,
            backoff_strategy=spy,
            autorun=False,
        )
        worker.on("failed", lambda _j, _e: None)
        try:
            # Whitespace-only backoffConfig.type is bypassed directly without calling strategy
            empty_type_job = Job(
                {"id": "empty-type", "queue": qname, "attempts": 0, "maxAttempts": 3, "backoffConfig": {"type": "  "}}
            )
            assert resolve_custom_backoff(worker, empty_type_job, RuntimeError("boom"), spy) == (None, False)

            worker.start()
            assert wait_until(lambda: len(_sent(proxy, "FAIL")) == 5, timeout=5.0, interval=0.01)
            worker.pause()
            assert wait_until(lambda: worker._active == {}, timeout=3.0, interval=0.01)

            assert calls == []
            fails = {c["id"]: c for c in _sent(proxy, "FAIL")}
            assert set(fails) == {j_fixed.id, j_exp.id, j_none.id, j_last.id, j_unrec.id}
            for jid, fail in fails.items():
                assert "retryDelay" not in fail, jid
            assert fails[j_unrec.id]["unrecoverable"] is True
        finally:
            worker.close(timeout=5)
            q.close()


# ---------------------------------------------- Bunqueue Simple Mode forwarding


def test_bunqueue_simple_mode_forwards_and_validates_backoff_strategy() -> None:
    srv = shared_server()
    with pytest.raises(TypeError, match="settings"):
        Bunqueue("simple-bad-s", host="127.0.0.1", port=srv.port, processor=lambda _j: None, autorun=False, settings="bad")
    with pytest.raises(TypeError, match="backoff_strategy"):
        Bunqueue("simple-bad-fn", host="127.0.0.1", port=srv.port, processor=lambda _j: None, autorun=False, backoffStrategy=42)

    fn1 = lambda a, t, e, j: a * 100  # noqa: E731
    fn2 = lambda a, t, e, j: a * 200  # noqa: E731

    app1 = Bunqueue(
        unique_queue("simple-settings"),
        host="127.0.0.1",
        port=srv.port,
        processor=lambda _j: None,
        autorun=False,
        settings={"backoffStrategy": fn1},
    )
    try:
        assert app1.worker._backoff_strategy is fn1
    finally:
        app1.close(force=True)

    app2 = Bunqueue(
        unique_queue("simple-precedence"),
        host="127.0.0.1",
        port=srv.port,
        processor=lambda _j: None,
        autorun=False,
        backoffStrategy=fn2,
        settings={"backoff_strategy": fn1},
    )
    try:
        assert app2.worker._backoff_strategy is fn2
    finally:
        app2.close(force=True)


# --------------------------------------------------------- conformance driver


@pytest.mark.parametrize(
    ("name", "expected_retry_delay", "expect_unrecoverable", "until"),
    [
        ("linear150", 150, False, {"completed": 1}),
        ("zero", 0, False, {"completed": 1}),
        ("abort", None, True, {"failed": 1}),
    ],
)
def test_conformance_driver_process_until_forwards_backoff_strategy(
    name: str, expected_retry_delay: Optional[int], expect_unrecoverable: bool, until: Dict[str, int]
) -> None:
    srv = shared_server()
    qname = unique_queue(f"conf-backoff-{name}")
    driver_path = os.path.abspath(
        os.path.join(os.path.dirname(__file__), "..", "..", "conformance", "drivers", "python.py")
    )
    spec = importlib.util.spec_from_file_location("py_conf_driver_backoff", driver_path)
    assert spec is not None and spec.loader is not None
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)

    with RealTcpProxy(srv.port) as proxy:
        try:
            mod.handle({"op": "connect", "host": "127.0.0.1", "port": proxy.port})
            mod.handle(
                {
                    "op": "add",
                    "queue": qname,
                    "name": "work",
                    "data": {"x": 1},
                    "opts": {"maxAttempts": 3, "backoff": {"type": "custom"}},
                }
            )
            mod.process_until(
                {
                    "queue": qname,
                    "behavior": "failOnce",
                    "backoffStrategy": name,
                    "until": until,
                    "timeoutMs": 5000,
                }
            )
            fails = _sent(proxy, "FAIL")
            assert len(fails) == 1
            if expect_unrecoverable:
                assert fails[0].get("unrecoverable") is True
                assert "retryDelay" not in fails[0]
            else:
                assert fails[0].get("retryDelay") == expected_retry_delay
                assert "unrecoverable" not in fails[0]
        finally:
            mod.close_queues()
