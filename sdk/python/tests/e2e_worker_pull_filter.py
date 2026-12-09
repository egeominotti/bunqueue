"""E2E: Worker and Simple Mode min_wait_ms / min_waiting pull predicates (#219)."""

from __future__ import annotations

import threading
import time
from typing import Dict, List

from harness import Server, test, unique_name, wait_until

from bunqueue import Bunqueue, Queue, Worker


@test
def min_wait_ms_fast_worker_claims_fresh_slow_claims_after_stop(server: Server) -> None:
    with Queue(unique_name("pf-wait"), port=server.port) as queue:
        lock = threading.Lock()
        fast_claimed: List[str] = []
        slow_claimed: List[str] = []
        slow_times: Dict[str, float] = {}

        def fast_proc(job) -> str:
            with lock:
                fast_claimed.append(job.id)
            return "fast"

        def slow_proc(job) -> str:
            now = time.monotonic()
            with lock:
                slow_claimed.append(job.id)
                slow_times[job.id] = now
            return "slow"

        fast = Worker(
            queue.name,
            fast_proc,
            port=server.port,
            concurrency=1,
            batch_size=1,
            poll_timeout_ms=100,
            min_wait_ms=0,
        )
        slow = Worker(
            queue.name,
            slow_proc,
            port=server.port,
            concurrency=1,
            batch_size=1,
            poll_timeout_ms=100,
            min_wait_ms=350,
        )
        try:
            fast.wait_until_ready()
            slow.wait_until_ready()

            for idx in range(5):
                queue.add("fresh", {"idx": idx})
            assert wait_until(lambda: len(fast_claimed) + len(slow_claimed) == 5, 10)
            assert len(fast_claimed) == 5, f"expected fast worker to claim all 5: {fast_claimed}"
            assert slow_claimed == [], f"slow worker claimed fresh jobs: {slow_claimed}"

            assert fast.close(timeout=10)

            enqueued_at = time.monotonic()
            fallback = queue.add("fallback", {"after": "fast-stop"})
            assert wait_until(lambda: fallback.id in slow_claimed, 10)
            assert wait_until(lambda: queue.get_state(fallback.id) == "completed", 10)
            assert slow_claimed == [fallback.id]
            elapsed = slow_times[fallback.id] - enqueued_at
            assert elapsed >= 0.28, f"slow worker claimed too early: {elapsed:.3f}s"
        finally:
            fast.close(timeout=10)
            slow.close(timeout=10)


@test
def min_waiting_overflow_worker_claims_only_at_threshold(server: Server) -> None:
    with Queue(unique_name("pf-depth"), port=server.port) as queue:
        lock = threading.Lock()
        claimed: List[str] = []

        def overflow_proc(job) -> str:
            with lock:
                claimed.append(job.id)
            return "overflow"

        overflow = Worker(
            queue.name,
            overflow_proc,
            port=server.port,
            concurrency=1,
            batch_size=1,
            poll_timeout_ms=100,
            min_waiting=3,
        )
        try:
            overflow.wait_until_ready()

            queue.add("item", {"n": 1})
            queue.add("item", {"n": 2})
            time.sleep(0.4)
            assert claimed == [], f"overflow worker claimed below min_waiting=3: {claimed}"
            assert queue.get_job_counts().get("waiting", 0) == 2

            queue.add("item", {"n": 3})
            assert wait_until(lambda: len(claimed) == 1, 10)
            time.sleep(0.3)
            assert len(claimed) == 1, f"overflow worker kept claiming below threshold: {claimed}"
            assert queue.get_job_counts().get("waiting", 0) == 2
        finally:
            overflow.close(timeout=10)


@test
def simple_mode_min_waiting_forwards_to_broker(server: Server) -> None:
    lock = threading.Lock()
    claimed: List[str] = []

    def proc(job) -> str:
        with lock:
            claimed.append(job.id)
        return "ok"

    app = Bunqueue(
        unique_name("pf-simple"),
        port=server.port,
        processor=proc,
        concurrency=1,
        batch_size=1,
        poll_timeout_ms=100,
        min_waiting=2,
    )
    try:
        app.worker.wait_until_ready()
        app.add("item", {"n": 1})
        time.sleep(0.35)
        assert claimed == [], f"Simple Mode worker claimed below min_waiting=2: {claimed}"

        app.add("item", {"n": 2})
        assert wait_until(lambda: len(claimed) == 1, 10)
        time.sleep(0.25)
        assert len(claimed) == 1, f"Simple Mode worker kept claiming below threshold: {claimed}"
    finally:
        app.close(timeout=10)
