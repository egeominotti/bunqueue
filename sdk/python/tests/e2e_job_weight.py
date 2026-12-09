"""E2E: per-job weight (TPM rate limiting) across Queue, Worker, FlowProducer, and Simple Mode."""

from __future__ import annotations

import threading
import time
from typing import List, Tuple

from harness import Server, test, unique_name, wait_until

from bunqueue import Bunqueue, FlowProducer, Queue, Worker

MAX_SAFE_INT = (1 << 53) - 1


@test
def weighted_queue_add_bulk_and_get_job_roundtrip(server: Server) -> None:
    with Queue(unique_name("w-roundtrip"), port=server.port) as queue:
        j_default = queue.add("default-w", {"k": 0})
        j_one = queue.add("one-w", {"k": 1}, weight=1)
        j_heavy = queue.add("heavy-w", {"k": 2}, weight=700)
        j_large = queue.add("large-w", {"k": 3}, weight=5_000_000_000)

        assert j_default.weight == 1
        assert j_one.weight == 1
        assert j_heavy.weight == 700
        assert j_large.weight == 5_000_000_000

        bulk_ids = queue.add_bulk(
            [
                {"name": "b-one", "data": {"i": 0}, "weight": 1},
                {"name": "b-400", "data": {"i": 1}, "weight": 400},
                {"name": "b-800", "data": {"i": 2}, "weight": 800},
            ]
        )
        assert len(bulk_ids) == 3

        expected = [
            (j_default.id, 1),
            (j_one.id, 1),
            (j_heavy.id, 700),
            (j_large.id, 5_000_000_000),
            (bulk_ids[0], 1),
            (bulk_ids[1], 400),
            (bulk_ids[2], 800),
        ]
        for jid, want in expected:
            assert wait_until(lambda i=jid: queue.get_job(i) is not None, 10)
            loaded = queue.get_job(jid)
            assert loaded is not None
            assert loaded.weight == want, f"{jid}: expected weight {want}, got {loaded.weight}"

        for bad in (0, -1, True, 1.5, MAX_SAFE_INT + 1):
            try:
                queue.add("bad", {}, weight=bad)
            except ValueError as exc:
                assert "weight" in str(exc).lower()
            else:
                raise AssertionError(f"expected ValueError for weight={bad!r}")


@test
def server_rate_limit_enforces_job_weight_and_oversize(server: Server) -> None:
    with Queue(unique_name("w-broker-rl"), port=server.port) as queue:
        queue.set_global_rate_limit(1000, 400)
        lock = threading.Lock()
        seen: List[Tuple[str, int, float]] = []

        def proc(job) -> str:
            with lock:
                seen.append((job.name or "", job.weight, time.monotonic()))
            return "ok"

        worker = Worker(
            queue.name,
            proc,
            port=server.port,
            concurrency=2,
            batch_size=2,
            poll_timeout_ms=50,
        )
        try:
            worker.wait_until_ready()
            j1 = queue.add("p1", {"n": 1}, weight=700)
            j2 = queue.add("p2", {"n": 2}, weight=700)
            j3 = queue.add("p3", {"n": 3}, weight=1500)

            assert wait_until(lambda: len(seen) == 3, 10), seen
            for jid in (j1.id, j2.id, j3.id):
                assert wait_until(lambda i=jid: queue.get_state(i) == "completed", 10)

            assert sorted(w for _, w, _ in seen) == [700, 700, 1500], seen
            times = sorted(t for _, _, t in seen)
            # Token bucket (1000 / 400ms): j1 leaves 300 tokens -> j2 waits ~160ms (400 tokens)
            # -> j3 (oversize 1500) waits ~400ms for a full bucket.
            assert times[1] - times[0] >= 0.12, f"second weighted job ran too soon: {times}"
            assert times[2] - times[1] >= 0.30, f"oversize job ran too soon: {times}"
        finally:
            worker.close(timeout=10)


@test
def flow_producer_forwards_weight_atomically(server: Server) -> None:
    qname = unique_name("w-flow")
    with Queue(qname, port=server.port) as queue, FlowProducer(port=server.port) as flow:
        tree = flow.add(
            {
                "name": "root",
                "queueName": qname,
                "data": {"k": "root"},
                "opts": {"weight": 2048},
                "children": [
                    {
                        "name": "leaf-explicit",
                        "queueName": qname,
                        "data": {"k": "explicit"},
                        "opts": {"weight": 512},
                    },
                    {
                        "name": "leaf-default",
                        "queueName": qname,
                        "data": {"k": "default"},
                    },
                ],
            },
            {"queues_options": {qname: {"weight": 256}}},
        )
        assert tree.job.weight == 2048
        assert tree.children[0].job.weight == 512
        assert tree.children[1].job.weight == 256

        for jid, want in (
            (tree.job.id, 2048),
            (tree.children[0].job.id, 512),
            (tree.children[1].job.id, 256),
        ):
            assert wait_until(lambda i=jid: queue.get_job(i) is not None, 10)
            loaded = queue.get_job(jid)
            assert loaded is not None and loaded.weight == want

        before = queue.count()
        try:
            flow.add({"name": "bad", "queueName": qname, "opts": {"weight": 0}})
        except ValueError as exc:
            assert "weight" in str(exc).lower()
        else:
            raise AssertionError("expected ValueError for flow weight=0")
        assert queue.count() == before


@test
def simple_mode_rate_gate_enforces_weighted_jobs_and_oversize(server: Server) -> None:
    lock = threading.Lock()
    seen: List[Tuple[int, float]] = []

    def proc(job) -> str:
        with lock:
            seen.append((job.weight, time.monotonic()))
        return "ok"

    app = Bunqueue(
        unique_name("w-simple-rg"),
        port=server.port,
        processor=proc,
        concurrency=2,
        batch_size=2,
        poll_timeout_ms=50,
        rate_limit={"max": 1000, "duration": 180},
        default_job_options={"weight": 600},
    )
    try:
        app.worker.wait_until_ready()
        j1 = app.add("p1", {"n": 1})
        j2 = app.add("p2", {"n": 2}, weight=600)
        j3 = app.add("p3", {"n": 3}, weight=1500)
        assert j1.weight == 600 and j2.weight == 600 and j3.weight == 1500

        assert wait_until(lambda: len(seen) == 3, 10), seen
        for jid in (j1.id, j2.id, j3.id):
            assert wait_until(lambda i=jid: app.queue.get_state(i) == "completed", 10)

        assert sorted(w for w, _ in seen) == [600, 600, 1500], seen
        times = sorted(t for _, t in seen)
        assert times[1] - times[0] >= 0.12, f"weighted RateGate did not throttle job 2: {times}"
        assert times[2] - times[1] >= 0.12, f"weighted RateGate did not throttle oversize job: {times}"
    finally:
        app.close(timeout=10)
