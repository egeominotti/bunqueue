"""Registration, heartbeat and ACK failures never end a Worker thread.

Runs against the real bunqueue broker through RealTcpProxy fault injection.
Runs with pytest or standalone: ``python tests/test_worker_wire_errors.py``.
"""

from __future__ import annotations

import logging
import os
import sys
import threading
import time
import traceback
from typing import Any, Callable, Dict, List

_SDK_ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), ".."))
if _SDK_ROOT not in sys.path:
    sys.path.insert(0, _SDK_ROOT)

from tests.real_tcp_proxy import RealTcpProxy, shared_server, unique_queue

from bunqueue import CommandError, ConnectionClosedError, Queue, Worker


class _LogCapture(logging.Handler):
    def __init__(self) -> None:
        super().__init__(level=logging.DEBUG)
        self.records: List[logging.LogRecord] = []
        self._logger = logging.getLogger("bunqueue")
        self._previous_level = self._logger.level

    def emit(self, record: logging.LogRecord) -> None:
        self.records.append(record)

    def at_least(self, level: int) -> List[str]:
        return [r.getMessage() for r in self.records if r.levelno >= level]

    def __enter__(self) -> "_LogCapture":
        self._logger.addHandler(self)
        self._logger.setLevel(logging.DEBUG)
        return self

    def __exit__(self, *exc: Any) -> None:
        self._logger.removeHandler(self)
        self._logger.setLevel(self._previous_level)


def _wait_until(predicate: Callable[[], bool], timeout: float = 10.0) -> bool:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if predicate():
            return True
        time.sleep(0.01)
    return predicate()


def test_initial_registration_failure_does_not_end_the_loop() -> None:
    """Before: run() raised before its try/finally, the thread died, and
    is_running() still reported True with nothing ever pulled again."""
    srv = shared_server()
    qname = unique_queue("wire-reg")
    reg_seen = {"n": 0}

    def on_request(cmd: str, _payload: Dict[str, Any]) -> Any:
        if cmd == "RegisterWorker":
            reg_seen["n"] += 1
            if reg_seen["n"] == 1:
                return "drop"
        return "forward"

    with RealTcpProxy(srv.port, on_request=on_request) as proxy:
        with Queue(qname, host="127.0.0.1", port=srv.port) as queue:
            j1 = queue.add("t", {"v": 1})
            worker = Worker(
                qname,
                lambda _j: "ok",
                host="127.0.0.1",
                port=proxy.port,
                concurrency=1,
                poll_timeout_ms=100,
                heartbeat_interval_s=0,
                autorun=False,
            )
            errors: List[BaseException] = []
            completed: List[str] = []
            worker.on("error", errors.append)
            worker.on("completed", lambda j, _r: completed.append(j.id))
            with _LogCapture() as logs:
                worker.start()
                try:
                    assert _wait_until(
                        lambda: completed == [j1.id]
                        or (worker._run_thread is not None and not worker._run_thread.is_alive()),
                        timeout=10.0,
                    )
                    assert completed == [j1.id]
                    assert worker._run_thread is not None and worker._run_thread.is_alive()
                    assert len(errors) == 1 and isinstance(errors[0], ConnectionClosedError), errors
                    regs = [c for c in proxy.commands if c.get("cmd") == "RegisterWorker"]
                    assert len(regs) == 2, regs
                    assert _wait_until(lambda: queue.get_state(j1.id) == "completed", 5.0)
                finally:
                    assert worker.close(timeout=5.0)
                    queue.obliterate()
    assert any("RegisterWorker failed" in m for m in logs.at_least(logging.WARNING))


def test_heartbeat_thread_survives_an_unexpected_exception() -> None:
    srv = shared_server()
    qname = unique_queue("wire-hb")
    hb_seen = {"n": 0}

    def on_request(cmd: str, _payload: Dict[str, Any]) -> Any:
        if cmd == "Heartbeat":
            hb_seen["n"] += 1
            if hb_seen["n"] == 1:
                return ("reply", {"ok": False, "error": "heartbeat transport fault"})
        return "forward"

    release = threading.Event()

    def process(_job: Any) -> str:
        release.wait(10.0)
        return "ok"

    with RealTcpProxy(srv.port, on_request=on_request) as proxy:
        with Queue(qname, host="127.0.0.1", port=srv.port) as queue:
            j1 = queue.add("t", {"v": 1})
            worker = Worker(
                qname,
                process,
                host="127.0.0.1",
                port=proxy.port,
                concurrency=1,
                poll_timeout_ms=100,
                heartbeat_interval_s=0.05,
                autorun=False,
            )
            errors: List[BaseException] = []
            completed: List[str] = []
            worker.on("error", errors.append)
            worker.on("completed", lambda j, _r: completed.append(j.id))
            worker.start()
            try:
                assert _wait_until(
                    lambda: len([c for c in proxy.commands if c.get("cmd") == "Heartbeat"]) >= 3
                    and len([c for c in proxy.commands if c.get("cmd") == "JobHeartbeatB"]) >= 2,
                    timeout=10.0,
                )
                assert errors and isinstance(errors[0], CommandError)
                assert "heartbeat transport fault" in str(errors[0])
                release.set()
                assert _wait_until(lambda: completed == [j1.id], timeout=10.0)
                assert _wait_until(lambda: queue.get_state(j1.id) == "completed", 5.0)
            finally:
                release.set()
                assert worker.close(timeout=5.0)
                queue.obliterate()


def test_ack_exception_releases_the_concurrency_slot() -> None:
    """Before: the exception escaped _run_job inside the executor, the slot
    was never released, and a concurrency-1 worker stopped pulling."""
    srv = shared_server()
    qname = unique_queue("wire-ack")
    rejected_id: Dict[str, Any] = {"id": None}

    def on_request(cmd: str, payload: Dict[str, Any]) -> Any:
        if cmd == "ACK" and rejected_id["id"] is None:
            rejected_id["id"] = str(payload.get("id"))
            return ("reply", {"ok": False, "error": "ack transport fault"})
        return "forward"

    with RealTcpProxy(srv.port, on_request=on_request) as proxy:
        with Queue(qname, host="127.0.0.1", port=srv.port) as queue:
            j1 = queue.add("t", {"n": 1})
            j2 = queue.add("t", {"n": 2})
            worker = Worker(
                qname,
                lambda _j: "ok",
                host="127.0.0.1",
                port=proxy.port,
                concurrency=1,
                batch_size=1,
                poll_timeout_ms=100,
                heartbeat_interval_s=0,
                autorun=False,
            )
            errors: List[BaseException] = []
            completed: List[str] = []
            worker.on("error", errors.append)
            worker.on("completed", lambda j, _r: completed.append(j.id))
            worker.start()
            try:
                assert _wait_until(lambda: len(completed) == 1, timeout=10.0)
                assert len(errors) == 1 and isinstance(errors[0], CommandError)
                assert "ack transport fault" in str(errors[0])
                acks = [str(c.get("id")) for c in proxy.commands if c.get("cmd") == "ACK"]
                assert sorted(acks) == sorted([j1.id, j2.id]), acks
                assert completed[0] != rejected_id["id"]
                assert _wait_until(lambda: queue.get_state(completed[0]) == "completed", 5.0)
            finally:
                assert worker.close(timeout=5.0)
                queue.obliterate()


def _run_standalone() -> int:
    tests = [(n, fn) for n, fn in sorted(globals().items()) if n.startswith("test_")]
    failed = 0
    for name, fn in tests:
        try:
            fn()
            print(f"PASS {name}")
        except Exception:  # noqa: BLE001
            failed += 1
            print(f"FAIL {name}")
            traceback.print_exc()
    print(f"\n{len(tests) - failed}/{len(tests)} passed")
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(_run_standalone())
