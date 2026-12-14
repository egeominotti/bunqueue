"""Focused contracts for atomic FlowProducer commit and snapshots."""

from __future__ import annotations

import uuid
from typing import Any, Dict, List

import pytest

from bunqueue import Connection
from bunqueue.flow_commit import commit_flow, validate_flow_snapshots
from bunqueue.flow_plan_legacy import plan_chain
from tests.real_tcp_proxy import RealTcpProxy, shared_server, unique_queue


def _strip_req_id(cmd: Dict[str, Any]) -> Dict[str, Any]:
    return {k: v for k, v in cmd.items() if k != "reqId"}


def test_commit_sends_the_complete_plan_with_one_pushf_command() -> None:
    srv = shared_server()
    qname = unique_queue("flow-commit")
    prefix = uuid.uuid4().hex[:8]
    index = 0

    def next_id() -> str:
        nonlocal index
        value = f"commit-{prefix}-{index}"
        index += 1
        return value

    jobs = plan_chain(
        [
            {"name": "first", "queueName": qname},
            {"name": "second", "queueName": qname},
        ],
        next_id,
    ).jobs

    with RealTcpProxy(srv.port) as proxy:
        conn = Connection(host="127.0.0.1", port=proxy.port)
        try:
            snapshots = commit_flow(conn, jobs)
            assert len(snapshots) == 2
            with proxy._lock:
                cmds: List[Dict[str, Any]] = [_strip_req_id(c) for c in proxy.commands]
            assert cmds == [{"cmd": "PUSHF", "jobs": jobs}]
        finally:
            conn.close()


def test_commit_skips_transport_for_an_empty_plan() -> None:
    srv = shared_server()
    with RealTcpProxy(srv.port) as proxy:
        conn = Connection(host="127.0.0.1", port=proxy.port)
        try:
            assert commit_flow(conn, []) == {}
            assert not conn.connected
            with proxy._lock:
                assert proxy.commands == []
        finally:
            conn.close()


def test_snapshot_validation_rejects_every_malformed_identity_set() -> None:
    jobs = [
        {"id": "one", "queue": "queue-a", "input": {"data": {"name": "one"}}},
        {"id": "two", "queue": "queue-b", "input": {"data": {"name": "two"}}},
    ]
    valid = [
        {"id": "two", "queue": "queue-b", "state": "waiting"},
        {"id": "one", "queue": "queue-a", "state": "waiting"},
    ]
    assert list(validate_flow_snapshots(jobs, valid)) == ["two", "one"]
    malformed = [
        None,
        {},
        [valid[0]],
        [valid[0], None],
        [valid[0], valid[0]],
        [valid[0], {**valid[1], "id": "foreign"}],
        [valid[0], {"id": "foreign"}],
        [valid[0], {**valid[1], "queue": "wrong"}],
        [valid[0], {**valid[1], "id": 42}],
        [valid[0], {"id": 42}],
        [valid[0], 42],
    ]
    for snapshots in malformed:
        with pytest.raises(ValueError, match="Invalid PUSHF response"):
            validate_flow_snapshots(jobs, snapshots)


def test_commit_reports_a_missing_response_envelope() -> None:
    srv = shared_server()
    qname = unique_queue("flow-missing")

    def on_request(cmd: str, _payload: Dict[str, Any]) -> Any:
        if cmd == "PUSHF":
            return ("reply", {"ok": True})
        return "forward"

    jobs = [{"id": f"one-{uuid.uuid4().hex[:8]}", "queue": qname, "input": {"data": {"name": "one"}}}]
    with RealTcpProxy(srv.port, on_request=on_request) as proxy:
        conn = Connection(host="127.0.0.1", port=proxy.port)
        try:
            with pytest.raises(ValueError, match="committed job snapshots are missing"):
                commit_flow(conn, jobs)
        finally:
            conn.close()
