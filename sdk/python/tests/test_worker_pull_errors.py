"""Worker pull-loop failure policy over real TCP broker + RealTcpProxy.

Mirror of the main client (src/client/worker/runtime/polling.ts
``handlePullError`` + workerPull.ts ``isTransientPullError``):

* a transient failure (lost connection, command timeout, rate limit, lock
  timeouts, redacted storage errors) is retried after 0.5, 1, 2, then 5 s,
  reset by a pull the broker answered; it is emitted as ``error``;
* a permanent refusal (auth, validation) or an unexpected exception ends the
  loop and is raised from ``run()``, as in 0.2.0, unless an ``error``
  listener is attached: then it is emitted and retried on the same schedule.

Runs with pytest or standalone: ``python tests/test_worker_pull_errors.py``.
"""

from __future__ import annotations

import _thread
import logging
import os
import signal
import sys
import threading
import time
import traceback
from typing import Any, Callable, Dict, List, Optional

_SDK_ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), ".."))
if _SDK_ROOT not in sys.path:
    sys.path.insert(0, _SDK_ROOT)

from tests.real_tcp_proxy import RealTcpProxy, shared_server, unique_queue

from bunqueue import AuthError, CommandError, CommandTimeoutError, ConnectionClosedError, Queue, Worker
from bunqueue.worker_errors import is_transient_pull_error, pull_backoff_s, report_pull_error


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

    def below(self, level: int) -> List[str]:
        return [r.getMessage() for r in self.records if r.levelno < level]

    def __enter__(self) -> "_LogCapture":
        self._logger.addHandler(self)
        self._logger.setLevel(logging.DEBUG)
        return self

    def __exit__(self, *exc: Any) -> None:
        self._logger.removeHandler(self)
        self._logger.setLevel(self._previous_level)


class _ThreadCrashes:
    def __init__(self) -> None:
        self.errors: List[BaseException] = []
        self._previous = threading.excepthook

    def __enter__(self) -> "_ThreadCrashes":
        threading.excepthook = lambda args: self.errors.append(args.exc_value)
        return self

    def __exit__(self, *exc: Any) -> None:
        threading.excepthook = self._previous


def _wait_until(predicate: Callable[[], bool], timeout: float = 10.0) -> bool:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if predicate():
            return True
        time.sleep(0.01)
    return predicate()


def _run_blocking(worker: Worker, timeout: float = 10.0) -> Optional[BaseException]:
    outcome: List[BaseException] = []

    def target() -> None:
        try:
            worker.run()
        except BaseException as exc:  # noqa: BLE001
            outcome.append(exc)

    thread = threading.Thread(target=target, daemon=True)
    thread.start()
    thread.join(timeout)
    if thread.is_alive():
        worker.close(timeout=5.0, force=True)
        thread.join(5.0)
        raise AssertionError("run() kept looping instead of ending")
    return outcome[0] if outcome else None


def test_transient_failures_are_retried_without_a_listener() -> None:
    """Before: a rate limit, lock timeout or redacted storage error ended the loop."""
    srv = shared_server()
    qname = unique_queue("pull-err-transient")
    pull_count = {"n": 0}
    pull_times: List[float] = []

    def on_request(cmd: str, _payload: Dict[str, Any]) -> Any:
        if cmd == "PULLB":
            pull_count["n"] += 1
            pull_times.append(time.monotonic())
            n = pull_count["n"]
            if n == 1:
                return ("reply", {"ok": False, "error": "Rate limit exceeded"})
            if n == 2:
                return ("reply", {"ok": False, "error": "Internal server error"})
            if n == 3:
                return "drop"
            if n == 5:
                return ("reply", {"ok": False, "error": "Write lock acquisition timed out"})
        return "forward"

    with RealTcpProxy(srv.port, on_request=on_request) as proxy:
        with Queue(qname, host="127.0.0.1", port=srv.port) as queue:
            j1 = queue.add("t", {"n": 1})
            j2 = queue.add("t", {"n": 2})
            worker = Worker(
                qname,
                lambda j: f"ok-{j.id}",
                host="127.0.0.1",
                port=proxy.port,
                concurrency=1,
                batch_size=1,
                poll_timeout_ms=100,
                heartbeat_interval_s=0,
                autorun=False,
            )
            completed: List[str] = []
            worker.on("completed", lambda j, _r: completed.append(j.id))
            with _LogCapture() as logs:
                worker.start()
                try:
                    assert _wait_until(
                        lambda: len(completed) == 2 or worker.is_closed(), timeout=15.0
                    ), f"completed={completed}, pull_count={pull_count['n']}"
                    assert sorted(completed) == sorted([j1.id, j2.id]) and worker.is_running()
                    assert _wait_until(
                        lambda: queue.get_state(j1.id) == "completed"
                        and queue.get_state(j2.id) == "completed",
                        5.0,
                    )
                    # Backoffs between 1->2 (~0.5s), 2->3 (~1.0s), 3->4 (~2.0s), reset after j1, 5->6 (~0.5s)
                    assert pull_times[1] - pull_times[0] >= 0.35
                    assert pull_times[2] - pull_times[1] >= 0.75
                    assert pull_times[3] - pull_times[2] >= 1.6
                    assert pull_times[5] - pull_times[4] >= 0.35
                finally:
                    assert worker.close(timeout=5.0)
                    queue.obliterate()
    assert logs.at_least(logging.WARNING) == [], "transient failures are reported quietly"
    assert sum("Rate limit exceeded" in m for m in logs.below(logging.WARNING)) == 1


def test_permanent_refusal_with_a_listener_is_emitted_and_retried() -> None:
    srv = shared_server()
    qname = unique_queue("pull-err-perm-listened")
    pull_count = {"n": 0}

    def on_request(cmd: str, _payload: Dict[str, Any]) -> Any:
        if cmd == "PULLB":
            pull_count["n"] += 1
            n = pull_count["n"]
            if n == 1:
                return ("reply", {"ok": False, "error": "Rate limit exceeded"})
            if n == 2:
                return ("reply", {"ok": False, "error": "Write lock acquisition timed out"})
            if n == 3:
                return ("reply", {"ok": False, "error": "Invalid token"})
            if n == 5:
                return ("reply", {"ok": False, "error": "Rate limit exceeded"})
        return "forward"

    with RealTcpProxy(srv.port, on_request=on_request) as proxy:
        with Queue(qname, host="127.0.0.1", port=srv.port) as queue:
            j1 = queue.add("t", {"n": 1})
            worker = Worker(
                qname,
                lambda j: {"done": j.id},
                host="127.0.0.1",
                port=proxy.port,
                concurrency=1,
                batch_size=1,
                poll_timeout_ms=100,
                heartbeat_interval_s=0,
                autorun=False,
            )
            errors: List[BaseException] = []
            completed: List[tuple] = []
            worker.on("error", errors.append)
            worker.on("completed", lambda j, result: completed.append((j.id, result)))
            with _LogCapture() as logs:
                worker.start()
                try:
                    assert _wait_until(
                        lambda: len(errors) >= 4 or worker.is_closed(), timeout=15.0
                    ), errors
                    assert not worker.is_closed(), "a listened refusal must not shut the worker down"
                    assert worker.is_running() and worker._run_thread is not None and worker._run_thread.is_alive()
                    assert [str(e) for e in errors[:4]] == [
                        "Rate limit exceeded",
                        "Write lock acquisition timed out",
                        "Invalid token",
                        "Rate limit exceeded",
                    ]
                    assert completed == [(j1.id, {"done": j1.id})]
                    acks = [c for c in proxy.commands if c.get("cmd") == "ACK"]
                    assert len(acks) == 1 and acks[0]["id"] == j1.id and acks[0].get("token")
                    assert _wait_until(lambda: queue.get_state(j1.id) == "completed", 5.0)
                finally:
                    assert worker.close(timeout=5.0)
                    queue.obliterate()
    warnings = logs.at_least(logging.WARNING)
    assert len(warnings) == 1 and "Invalid token" in warnings[0], warnings


def test_permanent_refusal_without_a_listener_ends_run() -> None:
    """0.2.0 behavior: a validation or auth refusal is raised from run()."""
    srv = shared_server()
    qname = unique_queue("pull-err-perm-stop")

    def on_request(cmd: str, _payload: Dict[str, Any]) -> Any:
        if cmd == "PULLB":
            return ("reply", {"ok": False, "error": "Not authenticated"})
        return "forward"

    with RealTcpProxy(srv.port, on_request=on_request) as proxy:
        with Queue(qname, host="127.0.0.1", port=srv.port) as queue:
            j1 = queue.add("t", {"never": True})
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
            closed: List[bool] = []
            worker.on("closed", lambda: closed.append(True))
            try:
                err = _run_blocking(worker)
                assert isinstance(err, CommandError) and "Not authenticated" in str(err), err
                assert worker.is_closed() and closed == [True] and not worker.is_running()
                pullbs = [c for c in proxy.commands if c.get("cmd") == "PULLB"]
                unregs = [c for c in proxy.commands if c.get("cmd") == "UnregisterWorker"]
                assert len(pullbs) == 1, "the refused pull is not retried"
                assert len(unregs) == 1
                assert queue.get_state(j1.id) == "waiting"
            finally:
                worker.close(timeout=2.0)
                queue.obliterate()


def test_auth_error_without_a_listener_ends_the_background_loop() -> None:
    srv = shared_server()
    qname = unique_queue("pull-err-auth-bg")

    def on_request(cmd: str, _payload: Dict[str, Any]) -> Any:
        if cmd == "Auth":
            return ("reply", {"ok": False, "error": "Invalid token"})
        return "forward"

    with RealTcpProxy(srv.port, on_request=on_request) as proxy:
        worker = Worker(
            qname,
            lambda _j: "ok",
            host="127.0.0.1",
            port=proxy.port,
            token="bad-token",
            concurrency=1,
            poll_timeout_ms=100,
            heartbeat_interval_s=0,
            autorun=False,
        )
        with _ThreadCrashes() as crashes:
            worker.start()
            ended = _wait_until(worker.is_closed, timeout=10.0)
            if not ended:
                worker.close(timeout=5.0)
            elif worker._run_thread is not None:
                worker._run_thread.join(5.0)
        assert ended, "the background loop kept running"
        assert len(crashes.errors) == 1 and isinstance(crashes.errors[0], AuthError), crashes.errors
        assert "Invalid token" in str(crashes.errors[0])
        assert not worker.is_running()
        assert [c for c in proxy.commands if c.get("cmd") == "PULLB"] == []


def test_unexpected_exception_without_a_listener_ends_run() -> None:
    srv = shared_server()
    qname = unique_queue("pull-err-malformed-stop")

    def on_request(cmd: str, _payload: Dict[str, Any]) -> Any:
        if cmd == "PULLB":
            return ("reply", {"ok": True, "jobs": "not-a-list"})
        return "forward"

    with RealTcpProxy(srv.port, on_request=on_request) as proxy:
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
        try:
            err = _run_blocking(worker)
            assert isinstance(err, CommandError) and "Invalid PULLB response" in str(err), err
            assert worker.is_closed()
            assert len([c for c in proxy.commands if c.get("cmd") == "PULLB"]) == 1
        finally:
            worker.close(timeout=2.0)

    # Non-BunqueueError unexpected exception with no error listener also signals run() to stop.
    w_check = Worker(qname, lambda _j: "ok", host="127.0.0.1", port=srv.port, autorun=False)
    try:
        assert report_pull_error(w_check, RuntimeError("unexpected pull defect"), 1) is None
    finally:
        w_check.close(timeout=2.0)


def test_unexpected_exception_with_a_listener_is_reported_and_retried() -> None:
    srv = shared_server()
    qname = unique_queue("pull-err-malformed-retry")
    pull_count = {"n": 0}

    def on_request(cmd: str, _payload: Dict[str, Any]) -> Any:
        if cmd == "PULLB":
            pull_count["n"] += 1
            if pull_count["n"] == 1:
                return ("reply", {"ok": True, "jobs": "not-a-list"})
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
            worker.start()
            try:
                assert _wait_until(lambda: completed == [j1.id] or worker.is_closed(), timeout=10.0)
                assert completed == [j1.id] and worker.is_running()
                assert len(errors) == 1 and isinstance(errors[0], CommandError)
                assert "Invalid PULLB response" in str(errors[0])
                assert _wait_until(lambda: queue.get_state(j1.id) == "completed", 5.0)
            finally:
                assert worker.close(timeout=5.0)
                queue.obliterate()

    # Non-BunqueueError with a listener logs at ERROR with exc_info and returns backoff delay.
    w_log = Worker(qname, lambda _j: "ok", host="127.0.0.1", port=srv.port, autorun=False)
    seen_boom: List[BaseException] = []
    w_log.on("error", seen_boom.append)
    boom = RuntimeError("malformed PULLB response")
    try:
        with _LogCapture() as logs:
            delay = report_pull_error(w_log, boom, 1)
        assert delay == 0.5
        assert seen_boom == [boom]
        records = [r for r in logs.records if r.levelno >= logging.ERROR]
        assert len(records) == 1 and records[0].exc_info is not None
        assert "malformed PULLB response" in records[0].getMessage()
    finally:
        w_log.close(timeout=2.0)


def test_a_once_listener_covers_a_single_failure() -> None:
    srv = shared_server()
    qname = unique_queue("pull-err-once")

    def on_request(cmd: str, _payload: Dict[str, Any]) -> Any:
        if cmd == "PULLB":
            return ("reply", {"ok": False, "error": "Not authenticated"})
        return "forward"

    with RealTcpProxy(srv.port, on_request=on_request) as proxy:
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
        seen: List[BaseException] = []
        worker.once("error", seen.append)
        try:
            err = _run_blocking(worker)
            assert isinstance(err, CommandError) and "Not authenticated" in str(err), err
            assert len(seen) == 1 and isinstance(seen[0], CommandError)
            assert worker.is_closed()
            assert len([c for c in proxy.commands if c.get("cmd") == "PULLB"]) == 2
        finally:
            worker.close(timeout=2.0)


def test_base_exception_still_ends_a_blocking_run() -> None:
    """KeyboardInterrupt/SystemExit are not pull failures: Ctrl-C stops run()."""
    srv = shared_server()
    qname = unique_queue("pull-err-sigint")
    pullb_seen = threading.Event()
    done_run = threading.Event()

    def on_request(cmd: str, _payload: Dict[str, Any]) -> Any:
        if cmd == "PULLB":
            pullb_seen.set()
        return "forward"

    # Non-interactive CI background subshells inherit SIGINT=SIG_IGN, which makes
    # _thread.interrupt_main() a silent no-op unless default_int_handler is active.
    prev_sigint = signal.getsignal(signal.SIGINT)
    signal.signal(signal.SIGINT, signal.default_int_handler)
    try:
        with RealTcpProxy(srv.port, on_request=on_request) as proxy:
            worker = Worker(
                qname,
                lambda _j: "ok",
                host="127.0.0.1",
                port=proxy.port,
                concurrency=1,
                poll_timeout_ms=200,
                heartbeat_interval_s=0,
                autorun=False,
            )
            worker.on("error", lambda _e: None)
            closed: List[bool] = []
            worker.on("closed", lambda: closed.append(True))

            def trigger_interrupt() -> None:
                if pullb_seen.wait(5.0) and not done_run.is_set():
                    time.sleep(0.05)
                    if not done_run.is_set():
                        _thread.interrupt_main()
                    if not done_run.wait(3.0):
                        worker.close(timeout=1.0, force=True)

            interrupter = threading.Thread(target=trigger_interrupt, daemon=True)
            interrupter.start()
            try:
                try:
                    worker.run()
                    raise AssertionError("run() must propagate KeyboardInterrupt")
                except KeyboardInterrupt:
                    pass
                finally:
                    done_run.set()
                assert worker.is_closed() and closed == [True]
                unregs = [c for c in proxy.commands if c.get("cmd") == "UnregisterWorker"]
                assert len(unregs) == 1
            finally:
                done_run.set()
                interrupter.join(2.0)
                worker.close(timeout=2.0)
    finally:
        signal.signal(signal.SIGINT, prev_sigint)


def test_classification_and_backoff_schedule() -> None:
    transient = [
        ConnectionClosedError("connection lost"),
        CommandTimeoutError("no response for PULLB within timeout"),
        CommandError("Rate limit exceeded"),
        CommandError("Internal server error"),
        CommandError("Lock acquisition timed out"),
        CommandError("Read lock acquisition timed out"),
        CommandError("Write lock acquisition timed out"),
    ]
    permanent = [
        AuthError("Invalid token"),
        CommandError("Not authenticated"),
        CommandError("Invalid queue name"),
        RuntimeError("Rate limit exceeded"),  # not a broker refusal
    ]
    assert all(is_transient_pull_error(e) for e in transient)
    assert not any(is_transient_pull_error(e) for e in permanent)
    assert [pull_backoff_s(n) for n in range(1, 7)] == [0.5, 1.0, 2.0, 5.0, 5.0, 5.0]
    assert pull_backoff_s(10**6) == 5.0  # bounded: no OverflowError, no IndexError
    assert pull_backoff_s(0) == 0.5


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
