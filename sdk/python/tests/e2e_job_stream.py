"""E2E: incremental job streaming (job.stream, get_job_stream, stream_job)."""

from __future__ import annotations

import threading
import time
from typing import Any, Dict, List

from harness import Server, test, unique_name, wait_until

from bunqueue import Bunqueue, CommandError, Queue, UnrecoverableError, Worker


@test
def job_stream_live_subscribe_replay_and_post_completion_rejection(server: Server) -> None:
    with Queue(unique_name("stream-live"), port=server.port) as queue:
        job = queue.add("llm", {"prompt": "hi"})
        started = threading.Event()
        release = threading.Event()
        live_events: List[Dict[str, Any]] = []
        sub_err: List[BaseException] = []

        def processor(active_job) -> str:
            r1 = active_job.stream("Hello", event="token")
            assert r1["seq"] == 1 and r1["event"] == "token" and r1["timestamp"] > 0
            started.set()
            assert release.wait(timeout=10.0)
            r2 = active_job.stream(" ", event="token")
            r3 = active_job.stream(None)
            r4 = active_job.stream("world", event="token")
            assert (r2["seq"], r3["seq"], r4["seq"]) == (2, 3, 4)
            assert r3["event"] == "chunk"
            return "Hello world"

        def subscriber() -> None:
            try:
                for ev in queue.stream_job(job.id, after_seq=0):
                    live_events.append(ev)
                    if ev["type"] == "chunk" and ev["seq"] == 1:
                        release.set()
            except BaseException as exc:  # noqa: BLE001
                sub_err.append(exc)
                release.set()

        worker = Worker(queue.name, processor, port=server.port, poll_timeout_ms=50)
        try:
            assert started.wait(timeout=10.0)
            t = threading.Thread(target=subscriber, daemon=True)
            t.start()
            t.join(timeout=10.0)
            assert not t.is_alive(), "live stream_job subscriber hung"
            assert not sub_err, sub_err
            assert wait_until(lambda: queue.get_state(job.id) == "completed", 10.0)

            assert [e["type"] for e in live_events] == ["chunk", "chunk", "chunk", "chunk", "done"]
            assert [(e["seq"], e["event"], e["data"]) for e in live_events[:4]] == [
                (1, "token", "Hello"),
                (2, "token", " "),
                (3, "chunk", None),
                (4, "token", "world"),
            ]
            assert live_events[4]["state"] == "completed"
            assert live_events[4]["result"] == "Hello world"

            snap = queue.get_job_stream(job.id, after_seq=1, limit=2)
            assert snap["closed"] is True and snap["state"] == "completed"
            assert snap["truncated"] is False and snap["result"] == "Hello world"
            assert [(c["seq"], c["data"]) for c in snap["chunks"]] == [(2, " "), (3, None)]

            replay = list(queue.stream_job(job.id, after_seq=2))
            assert [(e["type"], e.get("seq"), e.get("data")) for e in replay[:2]] == [
                ("chunk", 3, None),
                ("chunk", 4, "world"),
            ]
            assert replay[2]["type"] == "done" and replay[2]["state"] == "completed"

            loaded = queue.get_job(job.id)
            assert loaded is not None
            try:
                loaded.stream("late", event="token")
            except CommandError:
                pass
            else:
                raise AssertionError("expected CommandError for post-completion job.stream()")
        finally:
            release.set()
            worker.close(timeout=10)


@test
def job_stream_failed_job_and_simple_mode_passthrough(server: Server) -> None:
    def processor(job) -> str:
        job.stream({"step": 1}, event="progress")
        if job.data.get("fail"):
            raise UnrecoverableError("stream-boom")
        time.sleep(0.02)
        job.stream({"step": 2}, event="progress")
        return "done-ok"

    app = Bunqueue(
        unique_name("stream-simple"),
        port=server.port,
        processor=processor,
        poll_timeout_ms=50,
    )
    try:
        app.worker.wait_until_ready()
        j_fail = app.add("failing", {"fail": True})
        j_ok = app.add("passing", {"fail": False})

        fail_events = list(app.stream_job(j_fail.id))
        assert fail_events[-1]["type"] == "done"
        assert fail_events[-1]["state"] == "failed"
        assert "stream-boom" in str(fail_events[-1].get("error", ""))

        ok_events = list(app.stream_job(j_ok.id))
        assert [(e["seq"], e["data"]) for e in ok_events if e["type"] == "chunk"] == [
            (1, {"step": 1}),
            (2, {"step": 2}),
        ]
        assert ok_events[-1]["type"] == "done" and ok_events[-1]["result"] == "done-ok"

        snap = app.get_job_stream(j_ok.id, after_seq=1)
        assert snap["closed"] is True and len(snap["chunks"]) == 1 and snap["chunks"][0]["seq"] == 2
    finally:
        app.close(timeout=10)
