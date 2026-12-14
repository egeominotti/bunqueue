"""RED->GREEN regressions for Queue, Job, Options, Flow, and Conformance against real broker."""

from __future__ import annotations

import importlib.util
import os
from typing import Any, Dict, List

from bunqueue import CommandError, CommandTimeoutError, Queue
from bunqueue.flow_plan import flow_data
from bunqueue.job import Job
from bunqueue.options import build_cron_job_options, job_options
from tests.real_tcp_proxy import RealTcpProxy, shared_server, unique_queue


def _raises(exc_type: Any, fn: Any, match: str = "") -> None:
    try:
        fn()
    except exc_type as exc:
        if match and match not in str(exc):
            raise AssertionError(f"{match!r} not in {str(exc)!r}") from exc
        return
    raise AssertionError(f"expected {exc_type}")


def _strip_req_id(cmd: Dict[str, Any]) -> Dict[str, Any]:
    return {k: v for k, v in cmd.items() if k != "reqId"}


def _sent(proxy: RealTcpProxy, cmd: str) -> List[Dict[str, Any]]:
    with proxy._lock:
        return [_strip_req_id(c) for c in proxy.commands if c.get("cmd") == cmd]


def test_get_deduplication_job_id_uses_dedicated_command() -> None:
    srv = shared_server()
    qname = unique_queue("audit-dedup")
    with RealTcpProxy(srv.port) as proxy:
        q = Queue(qname, host="127.0.0.1", port=proxy.port)
        try:
            added = q.add("order", {"n": 1}, deduplication={"id": "k1", "ttl": 60_000})
            with proxy._lock:
                proxy.commands.clear()
            assert q.get_deduplication_job_id("k1") == added.id
            assert q.get_deduplication_job_id("missing") is None
            dedup_cmds = _sent(proxy, "GetDeduplicationJobId")
            assert dedup_cmds[0] == {
                "cmd": "GetDeduplicationJobId",
                "queue": qname,
                "deduplicationId": "k1",
            }
        finally:
            q.close()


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
    srv = shared_server()
    qname = unique_queue("audit-add")

    with RealTcpProxy(srv.port) as proxy:
        q = Queue(qname, host="127.0.0.1", port=proxy.port)
        try:
            job = q.add("t", {"a": 1}, job_id="my-custom-id")
            assert job.id and job.custom_id == "my-custom-id"
        finally:
            q.close()

    with RealTcpProxy(
        srv.port,
        on_request=lambda cmd, _p: ("reply", {"ok": True}) if cmd == "PUSH" else "forward",
    ) as proxy_missing:
        q_missing = Queue(qname, host="127.0.0.1", port=proxy_missing.port)
        try:
            _raises(CommandError, lambda: q_missing.add("t", {}), "id")
        finally:
            q_missing.close()

    with RealTcpProxy(
        srv.port,
        on_request=lambda cmd, _p: ("reply", {"ok": True, "ids": ["only-one"]}) if cmd == "PUSHB" else "forward",
    ) as proxy_short:
        q_short = Queue(qname, host="127.0.0.1", port=proxy_short.port)
        try:
            _raises(
                CommandError,
                lambda: q_short.add_bulk([{"name": "a", "data": 1}, {"name": "b", "data": 2}]),
                "ids",
            )
        finally:
            q_short.close()

    with RealTcpProxy(
        srv.port,
        on_request=lambda cmd, _p: ("reply", {"ok": True, "ids": "not-a-list"}) if cmd == "PUSHB" else "forward",
    ) as proxy_bad:
        q_bad = Queue(qname, host="127.0.0.1", port=proxy_bad.port)
        try:
            _raises(CommandError, lambda: q_bad.add_bulk([{"name": "a", "data": 1}]), "ids")
        finally:
            q_bad.close()


def test_retry_jobs_completed_forwards_count_and_timestamp() -> None:
    srv = shared_server()
    qname = unique_queue("audit-retry-completed")
    with RealTcpProxy(srv.port) as proxy:
        q = Queue(qname, host="127.0.0.1", port=proxy.port)
        try:
            for idx in range(2):
                j = q.add("work", {"i": idx})
                pulled = q.connection.call(
                    {
                        "cmd": "PULLB",
                        "queue": qname,
                        "count": 1,
                        "timeout": 1000,
                        "owner": "w-rc",
                        "lockTtl": 30000,
                    }
                )
                q.connection.call({"cmd": "ACK", "id": j.id, "token": pulled["tokens"][0], "result": "ok"})
            with proxy._lock:
                proxy.commands.clear()
            retried = q.retry_jobs(state="completed", count=5, timestamp=1700000000000)
            assert isinstance(retried, int) and retried >= 0
            cmds = _sent(proxy, "RetryCompleted")
            assert cmds == [
                {
                    "cmd": "RetryCompleted",
                    "queue": qname,
                    "count": 5,
                    "timestamp": 1700000000000,
                }
            ]
        finally:
            q.close()


def test_move_to_waiting_children_on_queue_and_job() -> None:
    srv = shared_server()
    qname = unique_queue("audit-mwc")
    with RealTcpProxy(srv.port) as proxy:
        q = Queue(qname, host="127.0.0.1", port=proxy.port)
        try:
            q.add("p1", {"x": 1})
            q.add("p2", {"x": 2})
            pulled = q.connection.call(
                {
                    "cmd": "PULLB",
                    "queue": qname,
                    "count": 2,
                    "timeout": 1000,
                    "owner": "w-mwc",
                    "lockTtl": 30000,
                }
            )
            j1_id, tok1 = str(pulled["jobs"][0]["id"]), str(pulled["tokens"][0])
            j2_id, tok2 = str(pulled["jobs"][1]["id"]), str(pulled["tokens"][1])

            with proxy._lock:
                proxy.commands.clear()

            assert q.move_job_to_waiting_children(j1_id, token=tok1) is True
            job = Job({"id": j2_id, "queue": qname}, q.connection, token=tok2)
            assert job.move_to_waiting_children() is True
            assert _sent(proxy, "MoveToWaitingChildren") == [
                {"cmd": "MoveToWaitingChildren", "id": j1_id, "token": tok1},
                {"cmd": "MoveToWaitingChildren", "id": j2_id, "token": tok2},
            ]
        finally:
            q.close()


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
    srv = shared_server()
    qname = unique_queue("audit-wait")

    def on_auth_err(cmd: str, _payload: Dict[str, Any]) -> Any:
        if cmd == "WaitJob":
            return ("reply", {"ok": True, "completed": False})
        return ("reply", {"ok": False, "error": "Not authenticated"})

    with RealTcpProxy(srv.port, on_request=on_auth_err) as proxy_err:
        q = Queue(qname, host="127.0.0.1", port=proxy_err.port)
        try:
            _raises(CommandError, lambda: q.wait_for_job("j1", timeout_ms=10), "Not authenticated")
        finally:
            q.close()

    def on_nf(cmd: str, _payload: Dict[str, Any]) -> Any:
        if cmd == "WaitJob":
            return ("reply", {"ok": True, "completed": False})
        return ("reply", {"ok": False, "error": "Job not found"})

    with RealTcpProxy(srv.port, on_request=on_nf) as proxy_nf:
        q_nf = Queue(qname, host="127.0.0.1", port=proxy_nf.port)
        try:
            _raises(CommandTimeoutError, lambda: q_nf.wait_for_job("j1", timeout_ms=10))
        finally:
            q_nf.close()


def test_cancel_is_idempotent_only_when_missing() -> None:
    srv = shared_server()
    qname = unique_queue("audit-cancel")

    # 1. Missing job is idempotent against the real broker.
    q = Queue(qname, host="127.0.0.1", port=srv.port)
    try:
        q.remove("missing-1")
        Job({"id": "missing-1", "queue": qname}, q.connection).remove()
    finally:
        q.close()

    # 2. Legacy broker returning generic Cancel error while GetState reports active must raise.
    def legacy_active(cmd: str, _payload: Dict[str, Any]) -> Any:
        if cmd == "Cancel":
            return ("reply", {"ok": False, "error": "Job not found or cannot be cancelled"})
        if cmd == "GetState":
            return ("reply", {"ok": True, "state": "active"})
        return "forward"

    with RealTcpProxy(srv.port, on_request=legacy_active) as proxy_act:
        q_act = Queue(qname, host="127.0.0.1", port=proxy_act.port)
        try:
            _raises(CommandError, lambda: q_act.remove("j-active"), "active")
        finally:
            q_act.close()

    # 3. Specific non-missing refusal does not issue GetState.
    def refused(cmd: str, _payload: Dict[str, Any]) -> Any:
        if cmd == "Cancel":
            return ("reply", {"ok": False, "error": "Job cannot be cancelled: not in queue (current state: failed)"})
        return "forward"

    with RealTcpProxy(srv.port, on_request=refused) as proxy_ref:
        q_ref = Queue(qname, host="127.0.0.1", port=proxy_ref.port)
        try:
            _raises(CommandError, lambda: q_ref.remove("j-failed"), "failed")
            with proxy_ref._lock:
                assert [c["cmd"] for c in proxy_ref.commands] == ["Cancel"]
        finally:
            q_ref.close()


def test_conformance_driver_camel_to_snake_and_connect_clears_queues() -> None:
    srv = shared_server()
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

    stale_q = Queue(unique_queue("conf-stale"), host="127.0.0.1", port=srv.port)
    try:
        stale_q.count()  # open real TCP connection
        assert stale_q.connection.connected is True
        mod.QUEUES["stale"] = stale_q
        mod.handle({"op": "connect", "host": "127.0.0.1", "port": srv.port})
        assert stale_q.connection.connected is False
        assert stale_q.connection._closed is True
        assert mod.QUEUES == {}
    finally:
        mod.close_queues()
        stale_q.close()
