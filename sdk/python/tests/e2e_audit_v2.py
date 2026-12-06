"""E2E: real-broker verification for Python SDK audit v2 fixes."""

from __future__ import annotations

import threading
import time
from typing import Any, List

import msgpack
from harness import Server, test, unique_name, wait_until

from bunqueue import Bunqueue, CommandError, DelayedError, FlowProducer, Queue, Worker


@test
def audit_v2_deduplication_job_id_command(server: Server) -> None:
    with Queue(unique_name("dedup-id"), port=server.port) as queue:
        key = f"dedup-{unique_name('k')}"
        assert queue.get_deduplication_job_id(key) is None
        job = queue.add("work", {"v": 1}, deduplication={"id": key, "ttl": 60_000})
        assert queue.get_deduplication_job_id(key) == job.id
        queue.obliterate()


@test
def audit_v2_explicit_none_data_and_result(server: Server) -> None:
    with Queue(unique_name("none-wire"), port=server.port) as queue:
        job = queue.add("null-data", None)
        fetched = queue.get_job(job.id)
        assert fetched is not None and fetched.data is None
        assert not isinstance(fetched.data, msgpack.ExtType)

        j2 = queue.add("upd", {"x": 1})
        queue.update_job_data(j2.id, None)
        fetched2 = queue.get_job(j2.id)
        assert fetched2 is not None and fetched2.data is None

        done = threading.Event()
        worker = Worker(
            queue.name,
            lambda _j: (done.set() if _j.id == job.id else None) or None,
            port=server.port,
            poll_timeout_ms=200,
        )
        try:
            assert done.wait(10)
            assert wait_until(lambda: queue.get_state(job.id) == "completed", 10)
            res = queue.get_result(job.id)
            assert res is None and not isinstance(res, msgpack.ExtType)
        finally:
            worker.close(timeout=10)
        queue.obliterate()


@test
def audit_v2_delayed_error_requeues_without_failure(server: Server) -> None:
    name = unique_name("delayed-err")
    attempts: List[int] = []
    failed: List[str] = []

    def proc(_job: Any) -> str:
        attempts.append(1)
        if len(attempts) == 1:
            raise DelayedError("not ready yet", delay_ms=150)
        return "ready"

    with Queue(name, port=server.port) as queue:
        job = queue.add("task", {"v": 1}, attempts=1)
        worker = Worker(name, proc, port=server.port, poll_timeout_ms=150)
        worker.on("failed", lambda j, _e: failed.append(j.id))
        try:
            assert wait_until(lambda: queue.get_state(job.id) == "completed", 15)
            assert queue.get_result(job.id) == "ready"
            assert len(attempts) == 2 and failed == []
        finally:
            worker.close(timeout=10)
        queue.obliterate()


@test
def audit_v2_retry_completed_count_and_idempotent_cancel(server: Server) -> None:
    name = unique_name("retry-cancel")
    with Queue(name, port=server.port) as queue:
        # Idempotent cancel on missing job succeeds
        queue.remove("does-not-exist-audit-v2")

        j1 = queue.add("a", {"i": 1})
        j2 = queue.add("b", {"i": 2})
        worker = Worker(name, lambda _j: "ok", port=server.port, poll_timeout_ms=150)
        try:
            assert wait_until(
                lambda: queue.get_state(j1.id) == "completed"
                and queue.get_state(j2.id) == "completed",
                15,
            )
        finally:
            worker.close(timeout=10)

        retried = queue.retry_jobs(state="completed", count=1)
        assert retried == 1, f"expected 1 retried completed job, got {retried}"

        # Removing an active job must raise CommandError
        pulled = queue.connection.call(
            {"cmd": "PULL", "queue": name, "owner": "audit", "timeout": 1000}
        )
        active_id = pulled["job"]["id"]
        raised = False
        try:
            queue.remove(active_id)
        except CommandError:
            raised = True
        assert raised, "removing an active job must raise CommandError"
        queue.obliterate()


@test
def audit_v2_group_max_size_and_numeric_group_id(server: Server) -> None:
    with Queue(unique_name("grp-max"), port=server.port) as queue:
        first = queue.add("g1", {"v": 1}, group_id=42, group_max_size=1)  # type: ignore[arg-type]
        fetched = queue.get_job(first.id)
        assert fetched is not None and fetched.group_id == "42"
        raised = False
        try:
            queue.add("g2", {"v": 2}, group_id=42, group_max_size=1)  # type: ignore[arg-type]
        except CommandError:
            raised = True
        assert raised, "group_max_size=1 must reject the second job in group 42"
        queue.obliterate()


@test
def audit_v2_move_to_waiting_children(server: Server) -> None:
    name = unique_name("move-wc")
    with Queue(name, port=server.port) as queue:
        job = queue.add("parent", {"v": 1})
        pulled = queue.connection.call(
            {"cmd": "PULL", "queue": name, "owner": "audit", "timeout": 1000}
        )
        assert pulled.get("job")
        assert queue.move_job_to_waiting_children(job.id, token=pulled.get("token")) is True
        assert queue.get_state(job.id) == "waiting-children"
        queue.obliterate()


@test
def audit_v2_simple_batch_close_flushes_without_hanging(server: Server) -> None:
    seen: List[int] = []
    buffered = threading.Event()

    def batch_proc(jobs: List[Any]) -> List[str]:
        seen.extend(j.data["i"] for j in jobs)
        return ["ok" for _ in jobs]

    app = Bunqueue(
        unique_name("batch-close"),
        port=server.port,
        poll_timeout_ms=150,
        concurrency=4,
        batch={"size": 10, "timeout": 60_000, "processor": batch_proc},
    )
    app.on("active", lambda _j: buffered.set())
    try:
        app.add("item", {"i": 1})
        assert buffered.wait(10)
        time.sleep(0.05)
        started = time.monotonic()
        app.close()
        elapsed = time.monotonic() - started
        assert elapsed < 5.0, f"Bunqueue.close() hung on BatchAccumulator for {elapsed:.2f}s"
        assert seen == [1], seen
    finally:
        app.close()


@test
def audit_v2_flow_rejects_non_string_data_key(server: Server) -> None:
    name = unique_name("flow-key")
    with Queue(name, port=server.port) as queue, FlowProducer(port=server.port) as flow:
        raised = False
        try:
            flow.add({"name": "root", "queueName": name, "data": {1: "bad"}})
        except ValueError as exc:
            raised = "string" in str(exc)
        assert raised, "non-string dict key in flow data must raise ValueError"
        assert queue.count() == 0
        queue.obliterate()
