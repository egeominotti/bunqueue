"""Worker, Connection and Queue option values keep their 0.2.0 result.

Each case is a value 0.2.0 handled without a crash, a hang, a hot loop or
an overflow, and that the release candidate rejected or changed. Values
0.2.0 could not handle stay rejected or clamped: those cases are asserted
too, so the compatibility rule never reopens a fixed failure.

Runs with pytest or standalone:
``python tests/test_compat_options.py``.
"""

from __future__ import annotations

import os
import sys
import time
import traceback
from typing import Any, Callable, Dict, List

sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))

from bunqueue import CancellationManager, Queue, Worker  # noqa: E402
from bunqueue.connection import Connection  # noqa: E402
from tests.real_tcp_proxy import RealTcpProxy, shared_server, unique_queue  # noqa: E402

NAN = float("nan")
INF = float("inf")


def _worker(**options: Any) -> Worker:
    return Worker("compat", lambda job: None, autorun=False, **options)


def _raises(build: Callable[[], Any], kind: type) -> bool:
    try:
        build()
    except kind:
        return True
    return False


def _sent(proxy: RealTcpProxy, cmd: str) -> List[Dict[str, Any]]:
    with proxy._lock:
        return [c for c in proxy.commands if c.get("cmd") == cmd]


def test_lock_ttl_none_sends_null_for_the_broker_default() -> None:
    """0.2.0 sent ``lockTtl: null`` and the broker used its 30000 ms default."""
    srv = shared_server()
    with RealTcpProxy(srv.port) as proxy:
        worker = Worker(
            unique_queue("compat-ttl"),
            lambda _j: None,
            host="127.0.0.1",
            port=proxy.port,
            poll_timeout_ms=50,
            heartbeat_interval_s=0,
            lock_ttl_ms=None,
            autorun=False,
        )
        try:
            assert worker.lock_ttl_ms is None
            assert worker._poll_once() is False
            pulls = _sent(proxy, "PULLB")
            assert pulls and pulls[0].get("lockTtl") is None
        finally:
            worker.close()
    for broken in (NAN, INF, 0, 0.5, -1, "30000", True):  # leases 0.2.0 could not honor
        assert _raises(lambda b=broken: _worker(lock_ttl_ms=b), (TypeError, ValueError)), broken


def test_heartbeat_bool_keeps_its_numeric_meaning() -> None:
    """``False`` disabled heartbeats and ``True`` beat every second."""
    disabled = _worker(heartbeat_interval_s=False)
    every_second = _worker(heartbeat_interval_s=True)
    try:
        assert disabled.heartbeat_interval_s == 0 and not disabled.heartbeat_interval_s > 0
        assert every_second.heartbeat_interval_s == 1.0
        assert not isinstance(every_second.heartbeat_interval_s, bool)
    finally:
        disabled.close()
        every_second.close()


def test_batch_size_keeps_the_0_2_0_clamp() -> None:
    """``max(1, min(batch_size, 1000))``: NaN gave 1 and infinity 1000."""
    cases = [(NAN, 1), (INF, 1000), (-INF, 1), (True, 1), (False, 1), (0, 1), (5000, 1000)]
    for given, expected in cases:
        w = _worker(batch_size=given)
        try:
            size = w.batch_size
            assert size == expected and not isinstance(size, bool), (given, size)
        finally:
            w.close()


def test_connect_timeout_none_means_a_blocking_connect() -> None:
    srv = shared_server()
    connection = Connection(host="127.0.0.1", port=srv.port, connect_timeout=None)
    try:
        assert connection.connect_timeout is None
        connection.connect()
        assert connection.connected
        assert connection.ping() is True
    finally:
        connection.close()


def test_timeouts_accept_every_positive_number_and_bools() -> None:
    c1 = Connection(connect_timeout=0.0005)
    c2 = Connection(command_timeout=0.0005)
    c3 = Connection(connect_timeout=True)
    c4 = Connection(command_timeout=True)
    q = Queue("compat", command_timeout=True)
    try:
        assert c1.connect_timeout == 0.0005
        assert c2.command_timeout == 0.0005
        assert c3.connect_timeout == 1.0
        assert c4.command_timeout == 1.0
        assert q.connection.command_timeout == 1.0
    finally:
        q.close()
        for c in (c1, c2, c3, c4):
            c.close()
    # 0.2.0 never connected (0) or failed every command at once (0, NaN, < 0).
    for broken in (0, False, -1, NAN, "5"):
        assert _raises(lambda b=broken: Connection(connect_timeout=b), (TypeError, ValueError))
        assert _raises(lambda b=broken: Connection(command_timeout=b), (TypeError, ValueError))


def test_ack_max_delay_keeps_the_float_coercion() -> None:
    """``float(max_delay_ms)``: a negative or NaN delay flushed at once."""
    cases = [(-1, 0.0), (NAN, 0.0), ("5", 0.005), (True, 0.001), (False, 0.0), (5, 0.005)]
    for given, expected in cases:
        w = _worker(ack_batch={"max_delay_ms": given})
        try:
            batcher = w._ack_batcher
            assert batcher is not None and batcher._max_delay_s == expected, (given, expected)
        finally:
            w.close()
    assert _raises(lambda: _worker(ack_batch={"max_delay_ms": "abc"}), ValueError)
    assert _raises(lambda: _worker(ack_batch={"max_delay_ms": None}), TypeError)
    # Infinity crashed the timer thread and stranded the ACKs: still rejected.
    assert _raises(lambda: _worker(ack_batch={"max_delay_ms": INF}), ValueError)


def _cancel(grace: Any) -> tuple:
    manager = CancellationManager()
    manager.register("job")
    manager.cancel("job", grace)
    timer = manager._timers.get("job")
    try:
        return manager.is_cancelled("job"), (timer.interval if timer else None)
    finally:
        manager.destroy_all()


def test_cancel_grace_keeps_its_0_2_0_meaning() -> None:
    """``grace > 0`` armed a timer; anything else aborted at once."""
    for now in (-1, NAN, False, 0):
        assert _cancel(now) == (True, None), now
    assert _cancel(True) == (False, 0.001)
    assert _cancel(250) == (False, 0.25)
    # An infinite grace crashed the Timer thread and never aborted.
    assert _raises(lambda: _cancel(INF), ValueError)


def test_wait_for_job_nan_and_false_wait_zero() -> None:
    """``max(0, min(ttl, 600000))``: NaN and False both meant a 0 ms wait."""
    srv = shared_server()
    qname = unique_queue("compat-wait")
    with RealTcpProxy(srv.port) as proxy:
        queue = Queue(qname, host="127.0.0.1", port=proxy.port)
        try:
            job = queue.add("work", {"x": 1})
            pulled = queue.connection.call(
                {
                    "cmd": "PULLB",
                    "queue": qname,
                    "count": 1,
                    "timeout": 1000,
                    "owner": "compat-w",
                    "lockTtl": 30000,
                }
            )
            tok = pulled["tokens"][0]
            queue.connection.call({"cmd": "ACK", "id": job.id, "token": tok, "result": "done"})

            for given in (NAN, False):
                with proxy._lock:
                    proxy.commands.clear()
                assert queue.wait_for_job(job.id, given) == "done"
                waits = _sent(proxy, "WaitJob")
                assert waits
                timeout = waits[0]["timeout"]
                assert timeout == 0 and not isinstance(timeout, bool), (given, timeout)
        finally:
            queue.close()


if __name__ == "__main__":
    tests = [(n, fn) for n, fn in sorted(globals().items()) if n.startswith("test_")]
    failed = 0
    for name, fn in tests:
        started = time.monotonic()
        try:
            fn()
            print(f"PASS {__name__}.{name} ({(time.monotonic() - started) * 1000:.1f}ms)")
        except Exception:  # noqa: BLE001
            failed += 1
            print(f"FAIL {__name__}.{name}")
            traceback.print_exc()
    print(f"\n{len(tests) - failed}/{len(tests)} passed")
    sys.exit(1 if failed else 0)
