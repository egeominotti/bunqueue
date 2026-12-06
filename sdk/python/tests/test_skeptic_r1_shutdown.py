"""RED->GREEN regressions for Skeptic R1 shutdown findings (#10 force escalation, #14 batch)."""

from __future__ import annotations

import threading
import time
from typing import Any, List

from worker_fakes import ScriptedConnection, job, make_worker, wait_until

from bunqueue import Bunqueue, CancellationManager, Job
from bunqueue.simple.batch import BatchAccumulator


def test_mid_shutdown_escalation_to_force_close() -> None:
    """Finding #10: escalating to close(force=True) during graceful _shutdown takes effect immediately."""
    started, release = threading.Event(), threading.Event()
    conn = ScriptedConnection([job("j1")])

    def stuck_proc(_j: Any) -> str:
        started.set()
        release.wait(10)
        return "late"

    w = make_worker(conn, stuck_proc)
    w.start()
    try:
        assert started.wait(3)
        # Enter graceful _shutdown() (force=False), time out while executor waits
        assert w.close(timeout=0.05, force=False) is False
        # Escalate mid-shutdown: must return quickly and skip UnregisterWorker
        t0 = time.monotonic()
        assert w.close(timeout=2.0, force=True) is True
        elapsed = time.monotonic() - t0
        assert elapsed < 0.8, f"mid-shutdown force escalation blocked for {elapsed:.2f}s"
        assert w.is_closed()
        assert conn.sent("UnregisterWorker") == [], "UnregisterWorker sent after force escalation"
    finally:
        release.set()
        w.close(timeout=2, force=True)


def test_bunqueue_force_close_rejects_buffered_batch_without_flush_thread() -> None:
    """Finding #14: Bunqueue.close(force=True) rejects buffered BatchAccumulator items without flush."""
    batch_calls: List[List[str]] = []
    acc = BatchAccumulator(
        {
            "size": 5,
            "timeout": 60_000,
            "processor": lambda js: (batch_calls.append([j.id for j in js]), ["ok"] * len(js))[1],
        }
    )
    proc = acc.build_processor()
    errs: List[BaseException] = []
    entered = threading.Event()

    def run_buffered() -> None:
        entered.set()
        try:
            proc(Job(job("b1")))
        except BaseException as exc:  # noqa: BLE001
            errs.append(exc)

    t = threading.Thread(target=run_buffered, daemon=True)
    t.start()
    assert entered.wait(2)
    assert wait_until(lambda: len(acc._buffer) == 1, 2)

    spawned_flush: List[bool] = []
    orig_run_batch = acc._run_batch
    acc._run_batch = lambda b: (spawned_flush.append(True), orig_run_batch(b))[1]  # type: ignore[method-assign]

    app = Bunqueue.__new__(Bunqueue)
    app.name = "batch-force"
    app._middlewares = []
    app._retry_config = None
    app._ttl_checker = None
    app._cancellation = CancellationManager()
    app._rate_gate = None
    app._cb = None
    app._ager = None
    app._batch_acc = acc
    app._base_processor = proc

    class FakeQ:
        def close(self) -> None:
            pass

    app.queue = FakeQ()  # type: ignore[assignment]
    app.worker = make_worker(ScriptedConnection([]), app._process_job)
    app.close(force=True)
    t.join(2)
    assert not t.is_alive(), "buffered batch waiter hung after force close"
    assert len(errs) == 1 and isinstance(errs[0], RuntimeError) and "closed" in str(errs[0]).lower(), errs
    assert batch_calls == [] and spawned_flush == [], f"flush spawned on force close: {batch_calls}"

    # Verify graceful destroy(force=False) still flushes buffered jobs
    graceful_calls: List[List[str]] = []
    acc2 = BatchAccumulator(
        {
            "size": 5,
            "timeout": 60_000,
            "processor": lambda js: (graceful_calls.append([j.id for j in js]), ["done"] * len(js))[1],
        }
    )
    proc2 = acc2.build_processor()
    out2: List[Any] = []
    t2 = threading.Thread(target=lambda: out2.append(proc2(Job(job("g1")))), daemon=True)
    t2.start()
    assert wait_until(lambda: len(acc2._buffer) == 1, 2)
    acc2.destroy(force=False)
    t2.join(2)
    assert out2 == ["done"] and graceful_calls == [["g1"]]
