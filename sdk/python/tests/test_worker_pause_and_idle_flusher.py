"""RED->GREEN tests for Worker.pause() async flush, _poll_once stop wake, and idle flusher exit."""

from __future__ import annotations

import os
import sys
import threading
import time
from typing import Any, Callable, Dict, List

_SDK_ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), ".."))
if _SDK_ROOT not in sys.path:
    sys.path.insert(0, _SDK_ROOT)

from tests.real_tcp_proxy import RealTcpProxy, shared_server, unique_queue

from bunqueue import CommandError, Connection, Queue, Worker
from bunqueue.ack_batcher import AckBatcher, AckItem


def _wait_until(predicate: Callable[[], bool], timeout: float = 10.0) -> bool:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if predicate():
            return True
        time.sleep(0.01)
    return predicate()


def test_worker_pause_is_nonblocking_and_does_not_deadlock_caller_lock() -> None:
    """Worker.pause() must flush asynchronously on flusher thread, never blocking or deadlocking caller."""
    srv = shared_server()
    qname = unique_queue("pause-async")
    gate = threading.Event()
    ackb_entered = threading.Event()

    def on_request(cmd: str, _payload: Dict[str, Any]) -> Any:
        if cmd == "ACKB":
            ackb_entered.set()
            gate.wait(5.0)
        return "forward"

    caller_lock = threading.Lock()
    completed_threads: List[int] = []
    completed_ids: List[str] = []

    with RealTcpProxy(srv.port, on_request=on_request) as proxy:
        with Queue(qname, host="127.0.0.1", port=srv.port) as queue:
            j1 = queue.add("t", {"v": 1})
            worker = Worker(
                qname,
                lambda j: f"done-{j.id}",
                host="127.0.0.1",
                port=proxy.port,
                concurrency=4,
                batch_size=1,
                poll_timeout_ms=100,
                heartbeat_interval_s=0,
                ack_batch={"enabled": True, "max_size": 50, "max_delay_ms": 10_000},
                autorun=False,
            )

            def on_completed(j: Any, _res: Any) -> None:
                with caller_lock:
                    completed_threads.append(threading.get_ident())
                    completed_ids.append(j.id)

            worker.on("completed", on_completed)
            worker.start()
            try:
                batcher = worker._ack_batcher
                assert batcher is not None
                assert _wait_until(lambda: len(batcher._buffer) == 1, 5.0), "job ACK was not buffered"
                assert not ackb_entered.is_set()

                pause_done = threading.Event()
                caller_tid: List[int] = []
                pause_elapsed: List[float] = []

                def pause_while_holding_lock() -> None:
                    caller_tid.append(threading.get_ident())
                    with caller_lock:
                        t0 = time.monotonic()
                        worker.pause()
                        pause_elapsed.append(time.monotonic() - t0)
                    pause_done.set()

                t = threading.Thread(target=pause_while_holding_lock, daemon=True)
                t.start()
                assert pause_done.wait(0.25), "Worker.pause() blocked on ACKB I/O or deadlocked on caller lock"
                t.join(1.0)
                assert pause_elapsed[0] < 0.1, f"pause() stalled {pause_elapsed[0] * 1000:.1f}ms"
                assert ackb_entered.wait(2.0), "pause() did not trigger immediate async ACKB flush"
                assert completed_ids == []

                gate.set()
                assert _wait_until(lambda: completed_ids == [j1.id], 5.0), completed_ids
                assert completed_threads[0] != caller_tid[0], "completed listener ran on pause() caller thread"
                assert _wait_until(lambda: queue.get_state(j1.id) == "completed", 5.0)
            finally:
                gate.set()
                worker.close(timeout=5.0)
                queue.obliterate()


def test_worker_pause_error_listener_runs_off_caller_thread() -> None:
    """When ACKB errors after pause(), error listeners must fire off the caller's thread."""
    srv = shared_server()
    qname = unique_queue("pause-err")
    gate = threading.Event()
    ackb_entered = threading.Event()

    def on_request(cmd: str, _payload: Dict[str, Any]) -> Any:
        if cmd == "ACKB":
            ackb_entered.set()
            gate.wait(5.0)
            return ("reply", {"ok": False, "error": "Not authenticated"})
        return "forward"

    caller_lock = threading.Lock()
    err_threads: List[int] = []
    errors: List[BaseException] = []

    with RealTcpProxy(srv.port, on_request=on_request) as proxy:
        with Queue(qname, host="127.0.0.1", port=srv.port) as queue:
            queue.add("t", {"v": 1})
            worker = Worker(
                qname,
                lambda _j: "ok",
                host="127.0.0.1",
                port=proxy.port,
                concurrency=4,
                batch_size=1,
                poll_timeout_ms=100,
                heartbeat_interval_s=0,
                ack_batch={"enabled": True, "max_size": 50, "max_delay_ms": 10_000},
                autorun=False,
            )

            def on_error(err: BaseException) -> None:
                with caller_lock:
                    err_threads.append(threading.get_ident())
                    errors.append(err)

            worker.on("error", on_error)
            worker.start()
            try:
                batcher = worker._ack_batcher
                assert batcher is not None
                assert _wait_until(lambda: len(batcher._buffer) == 1, 5.0)

                pause_done = threading.Event()
                caller_tid: List[int] = []

                def call_pause() -> None:
                    caller_tid.append(threading.get_ident())
                    with caller_lock:
                        worker.pause()
                    pause_done.set()

                t = threading.Thread(target=call_pause, daemon=True)
                t.start()
                assert pause_done.wait(0.25), "Worker.pause() blocked/deadlocked with error listener"
                t.join(1.0)
                assert ackb_entered.wait(2.0)
                gate.set()
                assert _wait_until(lambda: len(errors) == 1, 5.0)
                assert isinstance(errors[0], CommandError)
                assert "Not authenticated" in str(errors[0])
                assert err_threads[0] != caller_tid[0]
            finally:
                gate.set()
                worker.close(timeout=5.0)
                queue.obliterate()


def test_poll_once_checks_stop_before_waiting_when_slots_full() -> None:
    """_poll_once() must return immediately when _stop is set, without sleeping 50ms in wait()."""
    srv = shared_server()
    qname = unique_queue("stop-fast")
    with Queue(qname, host="127.0.0.1", port=srv.port) as queue:
        job = queue.add("t", {"v": 1})
        w = Worker(
            qname,
            lambda _j: "ok",
            host="127.0.0.1",
            port=srv.port,
            concurrency=1,
            poll_timeout_ms=100,
            heartbeat_interval_s=0,
            autorun=False,
        )
        try:
            w.connection.connect()
            w._register()
            pulled = w.connection.call(
                {"cmd": "PULL", "queue": qname, "owner": w.worker_id, "timeout": 1000}
            )
            tok = str(pulled.get("token") or "")
            assert pulled.get("job") and tok
            w._active[1] = (job.id, tok)
            w._slot_available.clear()
            w._stop.set()

            t0 = time.monotonic()
            assert w._poll_once() is True
            elapsed_ms = (time.monotonic() - t0) * 1000.0
            assert elapsed_ms < 20.0, f"_poll_once stalled {elapsed_ms:.1f}ms on stop"
        finally:
            w.close(timeout=2.0)
            queue.obliterate()


def test_ack_batcher_idle_flusher_thread_exits_when_unclosed_and_restarts() -> None:
    """An unclosed idle AckBatcher must let its flusher thread exit instead of leaking forever."""
    srv = shared_server()
    qname = unique_queue("idle-flusher")
    with Queue(qname, host="127.0.0.1", port=srv.port) as queue:
        j1 = queue.add("t", {"n": 1})
        j2 = queue.add("t", {"n": 2})
        conn = Connection(host="127.0.0.1", port=srv.port)
        batcher = AckBatcher(conn, max_size=10, max_delay_ms=15, idle_timeout_s=0.05)
        try:
            pulled = conn.call(
                {"cmd": "PULLB", "queue": qname, "count": 2, "owner": "idle-test", "timeout": 1000}
            )
            jobs = pulled["jobs"]
            tokens = pulled["tokens"]
            assert len(jobs) == 2 and len(tokens) == 2
            id_to_tok = {str(raw["id"]): str(tok) for raw, tok in zip(jobs, tokens)}

            settled: List[str] = []
            batcher.add(AckItem(j1.id, id_to_tok[j1.id], "r1", lambda err, ok: settled.append(j1.id) if err is None and ok else None))
            assert _wait_until(lambda: settled == [j1.id], 5.0)
            assert _wait_until(lambda: queue.get_state(j1.id) == "completed", 5.0)
            flusher1 = batcher._flusher_thread
            assert flusher1 is not None
            assert _wait_until(lambda: not flusher1.is_alive(), 2.0), "idle flusher thread leaked when unclosed"
            assert batcher._flusher_thread is None

            # Adding another item later cleanly restarts a flusher thread and flushes it.
            batcher.add(AckItem(j2.id, id_to_tok[j2.id], "r2", lambda err, ok: settled.append(j2.id) if err is None and ok else None))
            assert _wait_until(lambda: settled == [j1.id, j2.id], 5.0)
            assert _wait_until(lambda: queue.get_state(j2.id) == "completed", 5.0)
            flusher2 = batcher._flusher_thread
            assert flusher2 is not None and flusher2 is not flusher1
            batcher.close()
            assert not flusher2.is_alive()
        finally:
            batcher.close(force=True)
            conn.close()
            queue.obliterate()
