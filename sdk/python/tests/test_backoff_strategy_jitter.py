"""Unit tests for BullMQ Parity Block 3: custom backoffStrategy, jitter, and FAIL.retryDelay."""

from __future__ import annotations

import importlib.util
import math
import os
from typing import Any, Dict, List, Optional, Tuple

import pytest
from worker_fakes import ScriptedConnection, make_worker, wait_until

from bunqueue import Bunqueue, Job, Queue, UnrecoverableError
from bunqueue.flow_plan import plan_flows
from bunqueue.flow_plan_legacy import plan_bulk_then, plan_chain
from bunqueue.options import build_cron_job_options, job_options, validate_backoff
from bunqueue.worker_errors import build_fail_command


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


def _retry_job(
    jid: str = "j1",
    *,
    attempts: int = 0,
    max_attempts: int = 3,
    backoff_config: Any = None,
) -> Dict[str, Any]:
    raw: Dict[str, Any] = {
        "id": jid,
        "queue": "q",
        "name": "work",
        "data": {"x": 1},
        "attempts": attempts,
        "maxAttempts": max_attempts,
    }
    if backoff_config is not None:
        raw["backoffConfig"] = backoff_config
    return raw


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
    conn = RecordingConn()
    q = Queue("orders", connection=conn)  # type: ignore[arg-type]
    custom = {"type": "linear-custom", "delay": 150, "maxDelay": 3000, "jitter": 0.5}

    q.add("charge", {"a": 1}, attempts=4, backoff=custom)
    assert conn.commands[0]["cmd"] == "PUSH"
    assert conn.commands[0]["backoff"] == custom
    assert conn.commands[0]["backoff"] is not custom

    q.add_bulk(
        [
            {"name": "b1", "data": 1, "backoff": {"type": "custom-a", "jitter": 0}},
            {"name": "b2", "data": 2, "backoff": 250},
        ]
    )
    assert conn.commands[1]["cmd"] == "PUSHB"
    assert conn.commands[1]["jobs"][0]["backoff"] == {"type": "custom-a", "jitter": 0}
    assert conn.commands[1]["jobs"][1]["backoff"] == 250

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
        "nightly",
        {"every": 60_000},
        {"name": "nightly", "data": {}, "opts": {"backoff": custom}},
    )
    assert conn.commands[2]["cmd"] == "Cron"
    assert conn.commands[2]["jobOptions"] == {"backoff": custom}

    with pytest.raises(ValueError, match="backoff\\.jitter"):
        q.add("bad", {}, backoff={"type": "custom", "jitter": 1.5})
    with pytest.raises(ValueError, match="backoff\\.jitter"):
        job_options(backoff={"type": "custom", "jitter": True})
    with pytest.raises(ValueError, match="backoff\\.jitter"):
        build_cron_job_options({"backoff": {"type": "custom", "jitter": math.nan}})
    assert len(conn.commands) == 3


# -------------------------------------------- Worker init & precedence checks


def test_worker_validates_backoff_strategy_and_settings() -> None:
    conn = ScriptedConnection([])
    for bad_settings in ("nope", 123, [], True):
        with pytest.raises(TypeError, match="settings"):
            make_worker(conn, lambda _j: None, settings=bad_settings)  # type: ignore[arg-type]

    for bad_fn in (123, 0, False, "", "fn", {}):
        with pytest.raises(TypeError, match="backoff_strategy"):
            make_worker(conn, lambda _j: None, backoff_strategy=bad_fn)  # type: ignore[arg-type]
        with pytest.raises(TypeError, match="backoff_strategy"):
            make_worker(conn, lambda _j: None, settings={"backoff_strategy": bad_fn})
        with pytest.raises(TypeError, match="backoff_strategy"):
            make_worker(conn, lambda _j: None, settings={"backoffStrategy": bad_fn})

    fn_explicit = lambda a, t, e, j: 100  # noqa: E731
    fn_snake = lambda a, t, e, j: 200  # noqa: E731
    fn_camel = lambda a, t, e, j: 300  # noqa: E731

    w1 = make_worker(conn, lambda _j: None, settings={"backoffStrategy": fn_camel})
    assert w1._backoff_strategy is fn_camel

    w2 = make_worker(
        conn, lambda _j: None, settings={"backoff_strategy": fn_snake, "backoffStrategy": fn_camel}
    )
    assert w2._backoff_strategy is fn_snake

    w3 = make_worker(
        conn,
        lambda _j: None,
        backoff_strategy=fn_explicit,
        settings={"backoff_strategy": fn_snake, "backoffStrategy": fn_camel},
    )
    assert w3._backoff_strategy is fn_explicit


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
    captured: List[Tuple[int, Optional[str], BaseException, Job]] = []

    def strategy(attempts_made: int, btype: Optional[str], err: BaseException, job: Job) -> float:
        captured.append((attempts_made, btype, err, job))
        return 150.6 if attempts_made == 2 else 150.4

    conn = ScriptedConnection(
        [
            _retry_job("j1", attempts=0, max_attempts=3, backoff_config={"type": "custom-lin"}),
            _retry_job("j2", attempts=1, max_attempts=3, backoff_config={"type": "custom-lin"}),
        ]
    )

    def boom(_j: Job) -> None:
        raise RuntimeError("transient")

    worker = make_worker(conn, boom, settings={"backoffStrategy": strategy})
    worker.on("failed", lambda _j, _e: None)
    worker.start()
    try:
        assert wait_until(lambda: len(conn.sent("FAIL")) == 2, 3.0)
    finally:
        worker.close(timeout=5)

    fails = {c["id"]: c for c in conn.sent("FAIL")}
    assert fails["j1"]["retryDelay"] == 150 and type(fails["j1"]["retryDelay"]) is int
    assert fails["j2"]["retryDelay"] == 151 and type(fails["j2"]["retryDelay"]) is int
    assert "unrecoverable" not in fails["j1"]
    assert "unrecoverable" not in fails["j2"]

    by_id = {job.id: (attempts_made, btype, err, job) for attempts_made, btype, err, job in captured}
    assert by_id["j1"][0] == 1 and by_id["j1"][1] == "custom-lin"
    assert isinstance(by_id["j1"][2], RuntimeError) and str(by_id["j1"][2]) == "transient"
    assert by_id["j2"][0] == 2 and by_id["j2"][1] == "custom-lin"


@pytest.mark.parametrize("zero_val", [0, 0.0, -0.0])
def test_worker_custom_backoff_zero_delay(zero_val: Any) -> None:
    conn = ScriptedConnection(
        [_retry_job("j-zero", attempts=0, max_attempts=3, backoff_config={"type": "immediate"})]
    )
    worker = make_worker(
        conn,
        lambda _j: (_ for _ in ()).throw(RuntimeError("retry now")),
        backoff_strategy=lambda _a, _t, _e, _j: zero_val,
    )
    worker.on("failed", lambda _j, _e: None)
    worker.start()
    try:
        assert wait_until(lambda: len(conn.sent("FAIL")) == 1, 3.0)
    finally:
        worker.close(timeout=5)
    fail = conn.sent("FAIL")[0]
    assert fail["retryDelay"] == 0 and type(fail["retryDelay"]) is int
    assert "unrecoverable" not in fail


@pytest.mark.parametrize("abort_val", [-1, -1.0])
def test_worker_custom_backoff_abort_marks_unrecoverable(abort_val: Any) -> None:
    conn = ScriptedConnection(
        [_retry_job("j-abort", attempts=0, max_attempts=5, backoff_config={"type": "abortable"})]
    )
    worker = make_worker(
        conn,
        lambda _j: (_ for _ in ()).throw(RuntimeError("stop")),
        backoff_strategy=lambda _a, _t, _e, _j: abort_val,
    )
    worker.on("failed", lambda _j, _e: None)
    worker.start()
    try:
        assert wait_until(lambda: len(conn.sent("FAIL")) == 1, 3.0)
    finally:
        worker.close(timeout=5)
    fail = conn.sent("FAIL")[0]
    assert fail["unrecoverable"] is True
    assert "retryDelay" not in fail


def test_worker_custom_backoff_exception_emits_error_falls_back_and_releases_slot() -> None:
    errors: List[BaseException] = []

    def bad_strategy(_a: int, _t: Optional[str], _e: BaseException, _j: Job) -> int:
        raise KeyError("strategy exploded")

    conn = ScriptedConnection(
        [
            _retry_job("j1", attempts=0, max_attempts=3, backoff_config={"type": "custom"}),
            _retry_job("j2", attempts=0, max_attempts=3, backoff_config={"type": "custom"}),
        ]
    )

    def proc(job: Job) -> str:
        if job.id == "j1":
            raise RuntimeError("boom")
        return "ok"

    worker = make_worker(conn, proc, concurrency=1, backoff_strategy=bad_strategy)
    worker.on("error", errors.append)
    worker.on("failed", lambda _j, _e: None)
    worker.start()
    try:
        assert wait_until(lambda: len(conn.sent("FAIL")) == 1 and len(conn.sent("ACK")) == 1, 3.0)
    finally:
        worker.close(timeout=5)

    fail = conn.sent("FAIL")[0]
    assert fail["id"] == "j1"
    assert "retryDelay" not in fail
    assert "unrecoverable" not in fail
    assert any(isinstance(e, KeyError) for e in errors)
    assert worker._active == {}


@pytest.mark.parametrize(
    "bad_return",
    [True, False, None, "100", math.nan, math.inf, -math.inf, -2, -0.5, []],
)
def test_worker_custom_backoff_invalid_return_emits_error_and_falls_back(bad_return: Any) -> None:
    errors: List[BaseException] = []
    conn = ScriptedConnection(
        [_retry_job("j-bad", attempts=0, max_attempts=3, backoff_config={"type": "custom"})]
    )
    worker = make_worker(
        conn,
        lambda _j: (_ for _ in ()).throw(RuntimeError("boom")),
        backoff_strategy=lambda _a, _t, _e, _j: bad_return,
    )
    worker.on("error", errors.append)
    worker.on("failed", lambda _j, _e: None)
    worker.start()
    try:
        assert wait_until(lambda: len(conn.sent("FAIL")) == 1, 3.0)
    finally:
        worker.close(timeout=5)

    fail = conn.sent("FAIL")[0]
    assert "retryDelay" not in fail
    assert "unrecoverable" not in fail
    assert any(isinstance(e, ValueError) for e in errors)
    assert worker._active == {}


def test_worker_custom_backoff_bypass_cases() -> None:
    calls: List[str] = []

    def spy(_a: int, _t: Optional[str], _e: BaseException, job: Job) -> int:
        calls.append(job.id)
        return 777

    conn = ScriptedConnection(
        [
            _retry_job("fixed", attempts=0, max_attempts=3, backoff_config={"type": "fixed"}),
            _retry_job("exp", attempts=0, max_attempts=3, backoff_config={"type": "exponential"}),
            _retry_job("no-cfg", attempts=0, max_attempts=3, backoff_config=None),
            _retry_job("empty-type", attempts=0, max_attempts=3, backoff_config={"type": "  "}),
            _retry_job("last-try", attempts=2, max_attempts=3, backoff_config={"type": "custom"}),
            _retry_job("unrec", attempts=0, max_attempts=3, backoff_config={"type": "custom"}),
        ]
    )

    def proc(job: Job) -> None:
        if job.id == "unrec":
            raise UnrecoverableError("fatal")
        raise RuntimeError("boom")

    worker = make_worker(conn, proc, backoff_strategy=spy)
    worker.on("failed", lambda _j, _e: None)
    worker.start()
    try:
        assert wait_until(lambda: len(conn.sent("FAIL")) == 6, 3.0)
    finally:
        worker.close(timeout=5)

    assert calls == []
    fails = {c["id"]: c for c in conn.sent("FAIL")}
    for jid, fail in fails.items():
        assert "retryDelay" not in fail, jid
    assert fails["unrec"]["unrecoverable"] is True


# ---------------------------------------------- Bunqueue Simple Mode forwarding


def test_bunqueue_simple_mode_forwards_and_validates_backoff_strategy() -> None:
    with pytest.raises(TypeError, match="settings"):
        Bunqueue("simple-bad-s", processor=lambda _j: None, autorun=False, settings="bad")
    with pytest.raises(TypeError, match="backoff_strategy"):
        Bunqueue("simple-bad-fn", processor=lambda _j: None, autorun=False, backoffStrategy=42)

    fn1 = lambda a, t, e, j: a * 100  # noqa: E731
    fn2 = lambda a, t, e, j: a * 200  # noqa: E731

    app1 = Bunqueue(
        "simple-settings",
        processor=lambda _j: None,
        autorun=False,
        settings={"backoffStrategy": fn1},
    )
    try:
        assert app1.worker._backoff_strategy is fn1
    finally:
        app1.close(force=True)

    app2 = Bunqueue(
        "simple-precedence",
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
    ("name", "expected_attempt2"),
    [("linear150", 300), ("zero", 0), ("abort", -1)],
)
def test_conformance_driver_process_until_forwards_backoff_strategy(
    monkeypatch: pytest.MonkeyPatch, name: str, expected_attempt2: int
) -> None:
    driver_path = os.path.abspath(
        os.path.join(os.path.dirname(__file__), "..", "..", "conformance", "drivers", "python.py")
    )
    spec = importlib.util.spec_from_file_location("py_conf_driver_backoff", driver_path)
    assert spec is not None and spec.loader is not None
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)

    captured: Dict[str, Any] = {}

    class FakeQueue:
        def get_job_counts(self) -> Dict[str, int]:
            return {"completed": 1, "failed": 0}

        def get_dlq(self) -> List[Any]:
            return []

    class FakeWorker:
        def __init__(self, queue: str, processor: Any, **kwargs: Any) -> None:
            del queue, processor
            captured.update(kwargs)

        def on(self, _event: str, _listener: Any) -> "FakeWorker":
            return self

        def start(self) -> None:
            return None

        def close(self, timeout: float = 10) -> bool:
            del timeout
            return True

    monkeypatch.setattr(mod, "queue_for", lambda _name: FakeQueue())
    monkeypatch.setattr(mod, "Worker", FakeWorker)

    mod.process_until(
        {
            "queue": "q-backoff",
            "behavior": "failOnce",
            "backoffStrategy": name,
            "until": {"completed": 1},
            "timeoutMs": 3000,
        }
    )
    fn = captured["backoff_strategy"]
    assert callable(fn)
    assert fn(2, "custom", RuntimeError("x"), Job({"id": "1", "queue": "q"})) == expected_attempt2
