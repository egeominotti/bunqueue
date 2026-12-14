"""Wire contract tests for job name/data separation and delivery token forwarding."""

from __future__ import annotations

from typing import Any, Dict, List, Tuple

from bunqueue.job import Job
from bunqueue.queue import Queue
from tests.real_tcp_proxy import RealTcpProxy, shared_server, unique_queue


def _strip_req_id(cmd: Dict[str, Any]) -> Dict[str, Any]:
    return {k: v for k, v in cmd.items() if k != "reqId"}


def _pull_active(queue: Queue, owner: str) -> Tuple[str, str]:
    resp = queue.connection.call(
        {
            "cmd": "PULLB",
            "queue": queue.name,
            "count": 1,
            "timeout": 1000,
            "owner": owner,
            "lockTtl": 30000,
        }
    )
    assert resp["jobs"] and resp["tokens"]
    return str(resp["jobs"][0]["id"]), str(resp["tokens"][0])


def test_push_keeps_data_name_and_primitive_payloads_separate() -> None:
    srv = shared_server()
    qname = unique_queue("named")
    data = {"name": "customer-visible", "to": "a@b.c"}

    with RealTcpProxy(srv.port) as proxy:
        queue = Queue(qname, host="127.0.0.1", port=proxy.port)
        try:
            job = queue.add("send-email", data)
            ids = queue.add_bulk(
                [
                    {"name": "object-job", "data": {"name": "user-name", "value": 1}},
                    {"name": "scalar-job", "data": 42},
                ]
            )
            with proxy._lock:
                cmds: List[Dict[str, Any]] = [_strip_req_id(c) for c in proxy.commands]
            assert cmds == [
                {"cmd": "PUSH", "queue": qname, "name": "send-email", "data": data},
                {
                    "cmd": "PUSHB",
                    "queue": qname,
                    "jobs": [
                        {"name": "object-job", "data": {"name": "user-name", "value": 1}},
                        {"name": "scalar-job", "data": 42},
                    ],
                },
            ]
            assert (job.name, job.data) == ("send-email", data)
            assert len(ids) == 2 and all(isinstance(i, str) and i for i in ids)

            fetched = queue.get_job(job.id)
            assert fetched is not None
            assert (fetched.name, fetched.data) == ("send-email", data)
        finally:
            queue.close()


def test_job_prefers_top_level_name_and_only_unwraps_legacy_data() -> None:
    modern = Job({"name": "modern-op", "data": {"name": "user-name", "value": 1}})
    legacy = Job({"data": {"name": "legacy-op", "value": 2}})
    scalar = Job({"name": "scalar-op", "data": False})

    assert (modern.name, modern.data) == (
        "modern-op",
        {"name": "user-name", "value": 1},
    )
    assert (legacy.name, legacy.data) == ("legacy-op", {"value": 2})
    assert (scalar.name, scalar.data) == ("scalar-op", False)


def test_worker_owned_job_mutations_forward_the_delivery_token() -> None:
    srv = shared_server()
    qname = unique_queue("leased-job")

    with RealTcpProxy(srv.port) as proxy:
        queue = Queue(qname, host="127.0.0.1", port=proxy.port)
        try:
            for idx in range(4):
                queue.add(f"task-{idx}", {"idx": idx})
            leased = [_pull_active(queue, "w-job-mut") for _ in range(4)]

            with proxy._lock:
                proxy.commands.clear()

            j_retry = Job({"id": leased[0][0], "queue": qname}, connection=queue.connection, token=leased[0][1])
            j_change = Job({"id": leased[1][0], "queue": qname}, connection=queue.connection, token=leased[1][1])
            j_delay = Job({"id": leased[2][0], "queue": qname}, connection=queue.connection, token=leased[2][1])
            j_discard = Job({"id": leased[3][0], "queue": qname}, connection=queue.connection, token=leased[3][1])

            j_retry.retry()
            j_change.change_delay(30_000)
            j_delay.move_to_delayed(60_000)
            j_discard.discard()

            with proxy._lock:
                cmds = [_strip_req_id(c) for c in proxy.commands]
            assert cmds == [
                {"cmd": "MoveToWait", "id": leased[0][0], "token": leased[0][1]},
                {
                    "cmd": "ChangeDelay",
                    "id": leased[1][0],
                    "delay": 30_000,
                    "token": leased[1][1],
                },
                {
                    "cmd": "MoveToDelayed",
                    "id": leased[2][0],
                    "delay": 60_000,
                    "token": leased[2][1],
                },
                {"cmd": "Discard", "id": leased[3][0], "token": leased[3][1]},
            ]
        finally:
            queue.close()


def test_explicit_queue_moves_accept_the_delivery_token() -> None:
    srv = shared_server()
    qname = unique_queue("leased-queue")

    with RealTcpProxy(srv.port) as proxy:
        queue = Queue(qname, host="127.0.0.1", port=proxy.port)
        try:
            for idx in range(3):
                queue.add(f"q-task-{idx}", {"idx": idx})
            leased = [_pull_active(queue, "w-queue-mut") for _ in range(3)]

            with proxy._lock:
                proxy.commands.clear()

            queue.move_job_to_wait(leased[0][0], leased[0][1])
            queue.change_job_delay(leased[1][0], 30_000, leased[1][1])
            queue.move_job_to_delayed(leased[2][0], 60_000, leased[2][1])

            with proxy._lock:
                cmds = [_strip_req_id(c) for c in proxy.commands]
            assert cmds == [
                {"cmd": "MoveToWait", "id": leased[0][0], "token": leased[0][1]},
                {
                    "cmd": "ChangeDelay",
                    "id": leased[1][0],
                    "delay": 30_000,
                    "token": leased[1][1],
                },
                {
                    "cmd": "MoveToDelayed",
                    "id": leased[2][0],
                    "delay": 60_000,
                    "token": leased[2][1],
                },
            ]
        finally:
            queue.close()
