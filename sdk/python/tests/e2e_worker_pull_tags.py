"""E2E: Worker and Simple Mode capability tag routing (PULLB.tags)."""

from __future__ import annotations

import threading
import time
from typing import List

from harness import Server, test, unique_name, wait_until

from bunqueue import Bunqueue, Queue, Worker


@test
def worker_tags_route_by_all_containment(server: Server) -> None:
    with Queue(unique_name("pt-route"), port=server.port) as queue:
        h100 = queue.add(
            "h100-eu",
            {"gpu": "h100"},
            tags=["gpu:h100", "region:eu", "model:llama3"],
        )
        a100 = queue.add("a100-eu", {"gpu": "a100"}, tags=["gpu:a100", "region:eu"])
        plain = queue.add("plain", {"gpu": "any"})

        lock = threading.Lock()
        claimed_h100: List[str] = []
        claimed_a100: List[str] = []
        claimed_plain: List[str] = []

        def record(bucket: List[str]):
            def proc(job) -> str:
                with lock:
                    bucket.append(job.id)
                return "ok"

            return proc

        w_h100 = Worker(
            queue.name,
            record(claimed_h100),
            port=server.port,
            concurrency=1,
            batch_size=1,
            poll_timeout_ms=100,
            tags=["gpu:h100", "region:eu", "gpu:h100"],
        )
        try:
            w_h100.wait_until_ready()
            assert wait_until(lambda: queue.get_state(h100.id) == "completed", 10)
            time.sleep(0.25)
            assert claimed_h100 == [h100.id]
            assert queue.get_state(a100.id) == "waiting"
            assert queue.get_state(plain.id) == "waiting"
        finally:
            w_h100.close(timeout=10)

        w_a100 = Worker(
            queue.name,
            record(claimed_a100),
            port=server.port,
            concurrency=1,
            batch_size=1,
            poll_timeout_ms=100,
            tags=["gpu:a100"],
        )
        try:
            w_a100.wait_until_ready()
            assert wait_until(lambda: queue.get_state(a100.id) == "completed", 10)
            time.sleep(0.25)
            assert claimed_a100 == [a100.id]
            assert queue.get_state(plain.id) == "waiting"
        finally:
            w_a100.close(timeout=10)

        w_plain = Worker(
            queue.name,
            record(claimed_plain),
            port=server.port,
            concurrency=1,
            batch_size=1,
            poll_timeout_ms=100,
            tags=[],
        )
        try:
            w_plain.wait_until_ready()
            assert wait_until(lambda: queue.get_state(plain.id) == "completed", 10)
            assert claimed_plain == [plain.id]
        finally:
            w_plain.close(timeout=10)


@test
def simple_mode_tags_forwards_to_broker(server: Server) -> None:
    lock = threading.Lock()
    claimed: List[str] = []

    def proc(job) -> str:
        with lock:
            claimed.append(job.id)
        return "ok"

    app = Bunqueue(
        unique_name("pt-simple"),
        port=server.port,
        processor=proc,
        concurrency=1,
        batch_size=1,
        poll_timeout_ms=100,
        tags=["gpu:h100", "region:eu"],
    )
    try:
        app.worker.wait_until_ready()
        unmatched = app.add("other", {"n": 1}, tags=["gpu:a100", "region:eu"])
        untagged = app.add("plain", {"n": 2})
        time.sleep(0.35)
        assert claimed == [], f"Simple Mode tagged worker claimed non-matching jobs: {claimed}"

        matched = app.add("match", {"n": 3}, tags=["gpu:h100", "region:eu", "tier:pro"])
        assert wait_until(lambda: matched.id in claimed, 10)
        assert wait_until(lambda: app.queue.get_state(matched.id) == "completed", 10)
        time.sleep(0.25)
        assert claimed == [matched.id]
        assert app.queue.get_state(unmatched.id) == "waiting"
        assert app.queue.get_state(untagged.id) == "waiting"
    finally:
        app.close(timeout=10)
