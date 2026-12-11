"""Broker-free RED->GREEN regressions for Queue, Job, Options, Flow, and Conformance."""

from __future__ import annotations

from typing import Any, Dict, List, Optional

from bunqueue import CommandError, CommandTimeoutError, Queue
from bunqueue.flow_plan import flow_data
from bunqueue.job import Job
from bunqueue.options import build_cron_job_options, job_options


def _raises(exc_type: Any, fn: Any, match: str = "") -> None:
    try:
        fn()
    except exc_type as exc:
        if match and match not in str(exc):
            raise AssertionError(f"{match!r} not in {str(exc)!r}") from exc
        return
    raise AssertionError(f"expected {exc_type}")


class ScriptedConn:
    def __init__(self, handler: Any) -> None:
        self.commands: List[Dict[str, Any]] = []
        self._handler = handler

    def call(self, cmd: Dict[str, Any], timeout: Optional[float] = None) -> Dict[str, Any]:
        self.commands.append(cmd)
        return self._handler(cmd)


def test_get_deduplication_job_id_uses_dedicated_command() -> None:
    conn = ScriptedConn(
        lambda c: {"ok": True, "data": {"jobId": "job-42" if c["deduplicationId"] == "k1" else None}}
    )
    q = Queue("orders", connection=conn)  # type: ignore[arg-type]
    assert q.get_deduplication_job_id("k1") == "job-42"
    assert q.get_deduplication_job_id("missing") is None
    assert conn.commands[0] == {
        "cmd": "GetDeduplicationJobId",
        "queue": "orders",
        "deduplicationId": "k1",
    }


def test_job_options_preserves_empty_sequences_and_group_fields() -> None:
    opts = job_options(
        tags=[],
        depends_on=[],
        children_ids=[],
        group_id=12345,  # type: ignore[arg-type]
        group_max_size=50,
    )
    assert opts["tags"] == []
    assert opts["dependsOn"] == []
    assert opts["childrenIds"] == []
    assert opts["groupId"] == "12345"
    assert opts["groupMaxSize"] == 50

    _raises(ValueError, lambda: job_options(group_id=2**53))  # type: ignore[arg-type]
    _raises(TypeError, lambda: job_options(group_id=True))  # type: ignore[arg-type]


def test_add_and_add_bulk_validate_responses_and_set_custom_id() -> None:
    conn_ok = ScriptedConn(lambda c: {"ok": True, "id": "srv-1"})
    q = Queue("q", connection=conn_ok)  # type: ignore[arg-type]
    job = q.add("t", {"a": 1}, job_id="my-custom-id")
    assert job.id == "srv-1" and job.custom_id == "my-custom-id"

    conn_missing_id = ScriptedConn(lambda c: {"ok": True})
    _raises(CommandError, lambda: Queue("q", connection=conn_missing_id).add("t", {}), "id")  # type: ignore[arg-type]

    conn_short_bulk = ScriptedConn(lambda c: {"ok": True, "ids": ["only-one"]})
    _raises(
        CommandError,
        lambda: Queue("q", connection=conn_short_bulk).add_bulk(  # type: ignore[arg-type]
            [{"name": "a", "data": 1}, {"name": "b", "data": 2}]
        ),
        "ids",
    )

    conn_bad_bulk = ScriptedConn(lambda c: {"ok": True, "ids": "not-a-list"})
    _raises(
        CommandError,
        lambda: Queue("q", connection=conn_bad_bulk).add_bulk([{"name": "a", "data": 1}]),  # type: ignore[arg-type]
        "ids",
    )


def test_retry_jobs_completed_forwards_count_and_timestamp() -> None:
    conn = ScriptedConn(lambda c: {"ok": True, "count": 2})
    q = Queue("q", connection=conn)  # type: ignore[arg-type]
    assert q.retry_jobs(state="completed", count=5, timestamp=1700000000000) == 2
    assert conn.commands[0] == {
        "cmd": "RetryCompleted",
        "queue": "q",
        "count": 5,
        "timestamp": 1700000000000,
    }


def test_move_to_waiting_children_on_queue_and_job() -> None:
    conn = ScriptedConn(lambda c: {"ok": True, "data": {"moved": True}})
    q = Queue("q", connection=conn)  # type: ignore[arg-type]
    assert q.move_job_to_waiting_children("j1", token="tok-1") is True
    job = Job({"id": "j2", "queue": "q"}, conn, token="tok-2")  # type: ignore[arg-type]
    assert job.move_to_waiting_children() is True
    assert conn.commands == [
        {"cmd": "MoveToWaitingChildren", "id": "j1", "token": "tok-1"},
        {"cmd": "MoveToWaitingChildren", "id": "j2", "token": "tok-2"},
    ]


def test_flow_data_rejects_non_string_keys_as_value_error() -> None:
    _raises(ValueError, lambda: flow_data("task", {1: "bad"}), "string")


def test_build_cron_job_options_rejects_unknown_keys() -> None:
    assert build_cron_job_options({"priority": 5, "deduplication": {"id": "d"}, "attempts": 3}) == {
        "maxAttempts": 3
    }
    _raises(ValueError, lambda: build_cron_job_options({"attempts": 2, "unknown_opt": True}), "unknown_opt")
    assert build_cron_job_options({"remove_on_complete": 1, "remove_on_fail": {"age": 60, "count": 5}}) == {
        "removeOnComplete": 1,
        "removeOnFail": {"age": 60, "count": 5},
    }
    _raises(ValueError, lambda: build_cron_job_options({"remove_on_complete": -2}), "remove_on_complete")
    _raises(ValueError, lambda: build_cron_job_options({"remove_on_fail": "yes"}), "remove_on_fail")


def test_wait_for_job_propagates_non_not_found_command_error() -> None:
    def handler(cmd: Dict[str, Any]) -> Dict[str, Any]:
        if cmd["cmd"] == "WaitJob":
            return {"ok": True, "completed": False}
        raise CommandError("Not authenticated")

    q = Queue("q", connection=ScriptedConn(handler))  # type: ignore[arg-type]
    _raises(CommandError, lambda: q.wait_for_job("j1", timeout_ms=10), "Not authenticated")

    def handler_nf(cmd: Dict[str, Any]) -> Dict[str, Any]:
        if cmd["cmd"] == "WaitJob":
            return {"ok": True, "completed": False}
        raise CommandError("Job not found")

    q_nf = Queue("q", connection=ScriptedConn(handler_nf))  # type: ignore[arg-type]
    _raises(CommandTimeoutError, lambda: q_nf.wait_for_job("j1", timeout_ms=10))


def test_cancel_is_idempotent_only_when_missing() -> None:
    def missing_handler(cmd: Dict[str, Any]) -> Dict[str, Any]:
        if cmd["cmd"] == "Cancel":
            raise CommandError("Job not found or cannot be cancelled")
        return {"ok": True, "state": "unknown"}

    q = Queue("q", connection=ScriptedConn(missing_handler))  # type: ignore[arg-type]
    q.remove("missing-1")
    Job({"id": "missing-1", "queue": "q"}, q.connection).remove()

    def legacy_active_handler(cmd: Dict[str, Any]) -> Dict[str, Any]:
        if cmd["cmd"] == "Cancel":
            raise CommandError("Job not found or cannot be cancelled")
        return {"ok": True, "state": "active"}

    q_act = Queue("q", connection=ScriptedConn(legacy_active_handler))  # type: ignore[arg-type]
    _raises(CommandError, lambda: q_act.remove("j-active"), "active")

    def refused_handler(cmd: Dict[str, Any]) -> Dict[str, Any]:
        raise CommandError("Job cannot be cancelled: not in queue (current state: failed)")

    conn_ref = ScriptedConn(refused_handler)
    _raises(CommandError, lambda: Queue("q", connection=conn_ref).remove("j-failed"), "failed")  # type: ignore[arg-type]
    assert [c["cmd"] for c in conn_ref.commands] == ["Cancel"]


def test_conformance_driver_camel_to_snake_and_connect_clears_queues() -> None:
    import importlib.util
    import os

    driver_path = os.path.abspath(
        os.path.join(os.path.dirname(__file__), "..", "..", "conformance", "drivers", "python.py")
    )
    spec = importlib.util.spec_from_file_location("py_conf_driver", driver_path)
    assert spec is not None and spec.loader is not None
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)

    mapped = mod.snake_opts(
        {
            "jobId": "c1",
            "maxAttempts": 4,
            "removeOnComplete": True,
            "groupMaxSize": 10,
            "skipIfNoWorker": True,
        }
    )
    assert mapped == {
        "job_id": "c1",
        "attempts": 4,
        "remove_on_complete": True,
        "group_max_size": 10,
        "skip_if_no_worker": True,
    }
    closed: List[str] = []

    class DummyQueue:
        def close(self) -> None:
            closed.append("closed")

    mod.QUEUES["stale"] = DummyQueue()
    mod.handle({"op": "connect", "host": "127.0.0.1", "port": 6789})
    assert closed == ["closed"] and mod.QUEUES == {}
