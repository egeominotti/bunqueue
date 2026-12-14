"""RED->GREEN tests for AckBatcher dynamic frontier, thread-start safety, and _poll_once against real broker."""

from __future__ import annotations

import threading
import time
from typing import Any, Dict, List, Optional

from bunqueue import Connection, Queue, Worker
from bunqueue.ack_batcher import AckBatcher, AckItem
from tests.harness import wait_until
from tests.real_tcp_proxy import RealTcpProxy, shared_server, unique_queue


def _sent(proxy: RealTcpProxy, cmd: str) -> List[Dict[str, Any]]:
    with proxy._lock:
        return [c for c in proxy.commands if c.get("cmd") == cmd]


def test_ack_batcher_dynamic_frontier_no_stall_and_single_flusher_thread() -> None:
    """concurrency=4 < max_size=50 with max_delay_ms=500 must flush each 4-job wave
    immediately (far below 10 * 500ms = 5,000ms) with <=1 flusher thread."""
    srv = shared_server()
    qname = unique_queue("q-frontier")
    total_jobs = 40
    completed: List[str] = []
    spawned_timers: List[threading.Thread] = []
    spawned_flushers: List[threading.Thread] = []
    orig_thread_start = threading.Thread.start

    def tracking_start(self: threading.Thread) -> None:
        if isinstance(self, threading.Timer):
            spawned_timers.append(self)
        elif "ack-flusher" in self.name:
            spawned_flushers.append(self)
        orig_thread_start(self)

    with RealTcpProxy(srv.port) as proxy:
        q = Queue(qname, host="127.0.0.1", port=srv.port)
        worker = Worker(
            qname,
            lambda j: f"done-{j.id}",
            host="127.0.0.1",
            port=proxy.port,
            concurrency=4,
            batch_size=10,
            poll_timeout_ms=200,
            heartbeat_interval_s=0,
            ack_batch={"enabled": True, "max_size": 50, "max_delay_ms": 500},
            autorun=False,
        )
        worker.on("completed", lambda j, _r: completed.append(j.id))

        try:
            q.add_bulk([{"name": "work", "data": {"i": i}} for i in range(total_jobs)])
            threading.Thread.start = tracking_start  # type: ignore[method-assign]
            t0 = time.monotonic()
            try:
                worker.start()
                assert wait_until(lambda: len(completed) == total_jobs, timeout=6.0, interval=0.01), (
                    f"{len(completed)}/{total_jobs}"
                )
                elapsed_ms = (time.monotonic() - t0) * 1000.0
            finally:
                threading.Thread.start = orig_thread_start  # type: ignore[method-assign]
                assert worker.close(timeout=2.0) is True

            ackb_calls = _sent(proxy, "ACKB")
            assert _sent(proxy, "ACK") == []
            assert sum(len(c["ids"]) for c in ackb_calls) == total_jobs
            assert elapsed_ms < 2000.0, f"dynamic frontier stalled: took {elapsed_ms:.1f}ms (>= 2000ms)"
            assert spawned_timers == [], f"AckBatcher still spawned Timer threads: {len(spawned_timers)}"
            assert len(spawned_flushers) <= 1, f"expected <=1 flusher thread, got {len(spawned_flushers)}"
            for flusher in spawned_flushers:
                assert not flusher.is_alive(), "flusher thread leaked after close()"
        finally:
            worker.close(timeout=2.0)
            q.close()


def test_poll_once_wakeup_race_and_no_spurious_spin() -> None:
    """_poll_once must neither spin spuriously on a stale _slot_available flag while full
    nor lose a slot release occurring between the initial free==0 check and clear()."""
    srv = shared_server()

    # 1) Stale _slot_available while active is full: wait must block until _finish_job frees slot
    w1 = Worker(
        unique_queue("q-race-1"),
        lambda _j: "ok",
        host="127.0.0.1",
        port=srv.port,
        concurrency=1,
        poll_timeout_ms=50,
        heartbeat_interval_s=0,
        autorun=False,
    )
    try:
        w1._register()
        w1._active[1] = ("j-busy", "tok-busy")
        w1._slot_available.set()  # stale set from an earlier job completion
        slot_freed_at: List[float] = []

        def release_shortly() -> None:
            time.sleep(0.015)
            slot_freed_at.append(time.monotonic())
            w1._finish_job(1)

        releaser = threading.Thread(target=release_shortly, daemon=True)
        t0 = time.monotonic()
        releaser.start()
        w1._poll_once()
        returned_at = time.monotonic()
        releaser.join(1.0)
        assert slot_freed_at and returned_at >= slot_freed_at[0] - 0.002, (
            "_poll_once returned spuriously on stale Event while concurrency was still full"
        )
        assert (returned_at - t0) < 0.045, f"missed wakeup: {(returned_at - t0) * 1000:.1f}ms"
    finally:
        w1.close(timeout=1.0)

    # 2) Concurrent _finish_job occurring right before clear() must not sleep 50ms in wait()
    with RealTcpProxy(srv.port) as proxy2:
        w2 = Worker(
            unique_queue("q-race-2"),
            lambda _j: "ok",
            host="127.0.0.1",
            port=proxy2.port,
            concurrency=1,
            poll_timeout_ms=10,
            heartbeat_interval_s=0,
            autorun=False,
        )
        try:
            w2._register()
            w2._active[1] = ("j-1", "tok-1")
            orig_clear, orig_wait = w2._slot_available.clear, w2._slot_available.wait
            wait_timeouts: List[Optional[float]] = []

            def clear_with_concurrent_release() -> None:
                w2._finish_job(1)
                orig_clear()

            def spy_wait(timeout: Optional[float] = None) -> bool:
                wait_timeouts.append(timeout)
                return orig_wait(timeout)

            w2._slot_available.clear = clear_with_concurrent_release  # type: ignore[method-assign]
            w2._slot_available.wait = spy_wait  # type: ignore[method-assign]
            t0 = time.monotonic()
            w2._poll_once()
            elapsed_ms = (time.monotonic() - t0) * 1000.0
            assert wait_timeouts == [], f"lost wakeup entered wait() despite free slot: {wait_timeouts}"
            assert len(_sent(proxy2, "PULLB")) == 1, "expected immediate PULLB after concurrent release"
            assert elapsed_ms < 80.0, f"_poll_once stalled {elapsed_ms:.1f}ms after concurrent release"
        finally:
            w2.close(timeout=1.0)


def test_ack_batcher_thread_start_failure_no_crash_drop_or_double_settle() -> None:
    """Thread.start raising RuntimeError must not break close(), drop ACKB batches, or double-settle."""
    srv = shared_server()
    orig_start = threading.Thread.start

    def fail_flusher_start(self: threading.Thread) -> None:
        if "ack-flusher" in self.name:
            raise RuntimeError("can't start new thread")
        orig_start(self)

    threading.Thread.start = fail_flusher_start  # type: ignore[method-assign]
    try:
        # 1) add() under thread-start failure: settles once, no unstarted thread, close() succeeds
        qname1 = unique_queue("q-tfail-1")
        with RealTcpProxy(srv.port) as proxy1:
            q1 = Queue(qname1, host="127.0.0.1", port=srv.port)
            conn1 = Connection(host="127.0.0.1", port=proxy1.port)
            b1 = AckBatcher(conn1, max_size=10, max_delay_ms=5000)
            try:
                j1 = q1.add("j1", {"n": 1})
                pulled1 = q1.connection.call(
                    {
                        "cmd": "PULLB",
                        "queue": qname1,
                        "count": 1,
                        "timeout": 1000,
                        "owner": "w-tf1",
                        "lockTtl": 30000,
                    }
                )
                tok1 = str(pulled1["tokens"][0])
                settled1: List[tuple[str, Optional[BaseException], bool]] = []
                b1.add(AckItem(j1.id, tok1, "ok", lambda e, a: settled1.append((j1.id, e, a))))
                assert b1._flusher_thread is None
                b1.close()
                assert settled1 == [(j1.id, None, True)], f"expected single settle, got {settled1}"
                assert sum(len(c["ids"]) for c in _sent(proxy1, "ACKB")) == 1
                assert q1.get_state(j1.id) == "completed"
            finally:
                b1.close()
                conn1.close()
                q1.close()

        # 2) _flush_batch() with remainder when Thread.start fails: no dropped batch or leaked slots
        qname2 = unique_queue("q-tfail-2")
        with RealTcpProxy(srv.port) as proxy2:
            q2 = Queue(qname2, host="127.0.0.1", port=srv.port)
            conn2 = Connection(host="127.0.0.1", port=proxy2.port)
            b2 = AckBatcher(conn2, max_size=2, max_delay_ms=5000)
            try:
                ids2 = [q2.add(f"r-{idx}", {"i": idx}).id for idx in range(3)]
                pulled2 = q2.connection.call(
                    {
                        "cmd": "PULLB",
                        "queue": qname2,
                        "count": 3,
                        "timeout": 1000,
                        "owner": "w-tf2",
                        "lockTtl": 30000,
                    }
                )
                tok2 = {str(raw["id"]): str(tok) for raw, tok in zip(pulled2["jobs"], pulled2["tokens"])}
                settled2: List[tuple[str, Optional[BaseException], bool]] = []
                for idx, jid in enumerate(ids2):
                    b2._buffer.append(
                        AckItem(jid, tok2[jid], idx, lambda e, a, i=jid: settled2.append((i, e, a)))
                    )
                assert b2._flush_batch() is True
                assert b2._flusher_thread is None
                assert b2._buffer == []
                b2.close()
                assert settled2 == [(jid, None, True) for jid in ids2], (
                    f"dropped or double-settled batch: {settled2}"
                )
                for jid in ids2:
                    assert q2.get_state(jid) == "completed"
            finally:
                b2.close()
                conn2.close()
                q2.close()

        # 3) End-to-end Worker: jobs complete once, active slots reach 0, close() does not crash
        qname3 = unique_queue("q-tfail-3")
        q3 = Queue(qname3, host="127.0.0.1", port=srv.port)
        completed: List[str] = []
        errors: List[BaseException] = []
        w = Worker(
            qname3,
            lambda j: f"res-{j.id}",
            host="127.0.0.1",
            port=srv.port,
            concurrency=4,
            batch_size=1,
            poll_timeout_ms=100,
            heartbeat_interval_s=0,
            ack_batch={"enabled": True, "max_size": 50, "max_delay_ms": 5000},
            autorun=False,
        )
        w.on("completed", lambda j, _r: completed.append(j.id))
        w.on("error", lambda err: errors.append(err))
        try:
            expected_ids = [q3.add(f"w{i}", {"i": i}).id for i in range(3)]
            w.start()
            assert wait_until(lambda: len(completed) == 3, timeout=5.0, interval=0.01), (completed, errors)
            assert wait_until(lambda: len(w._active) == 0, timeout=2.0, interval=0.01), w._active
            assert w.close(timeout=2.0) is True
            assert sorted(completed) == sorted(expected_ids)
            assert errors == []
            for jid in expected_ids:
                assert q3.get_state(jid) == "completed"
        finally:
            w.close(timeout=2.0)
            q3.close()
    finally:
        threading.Thread.start = orig_start  # type: ignore[method-assign]
