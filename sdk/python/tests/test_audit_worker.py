"""RED->GREEN regressions for Worker heartbeats, duplicate delivery, retries, and run() against real broker."""

from __future__ import annotations

import threading
from typing import Any, Dict, List, Optional

from bunqueue import DelayedError, Queue, Worker
from tests.harness import wait_until
from tests.real_tcp_proxy import RealTcpProxy, shared_server, unique_queue


def _sent(proxy: RealTcpProxy, cmd: str) -> List[Dict[str, Any]]:
    with proxy._lock:
        return [c for c in proxy.commands if c.get("cmd") == cmd]


def test_graceful_close_keeps_heartbeats_alive_and_joins_thread() -> None:
    """Heartbeats must continue while an in-flight job drains during close(),
    and the heartbeat thread must be joined before the connection closes."""
    srv = shared_server()
    qname = unique_queue("audit-hb-close")
    release = threading.Event()
    started = threading.Event()
    closed_after_hb_exit: List[bool] = []
    hb_thread_ref: List[Optional[threading.Thread]] = []

    def on_telemetry(ev: Dict[str, Any]) -> None:
        if ev.get("type") == "disconnect":
            t = hb_thread_ref[0] if hb_thread_ref else None
            closed_after_hb_exit.append(t is None or not t.is_alive())

    def process(_j: Any) -> str:
        started.set()
        release.wait(5)
        return "ok"

    with RealTcpProxy(srv.port) as proxy:
        q = Queue(qname, host="127.0.0.1", port=srv.port)
        worker = Worker(
            qname,
            process,
            host="127.0.0.1",
            port=proxy.port,
            concurrency=1,
            poll_timeout_ms=50,
            heartbeat_interval_s=0.02,
            on_telemetry=on_telemetry,
            autorun=False,
        )
        try:
            job = q.add("slow", {"x": 1})
            worker.start()
            assert started.wait(3)
            hb_thread_ref.append(getattr(worker, "_heartbeat_thread", None))
            assert hb_thread_ref[0] is not None
            before_close_hb = len(_sent(proxy, "JobHeartbeatB"))
            closer = threading.Thread(target=worker.close, kwargs={"timeout": 5}, daemon=True)
            closer.start()
            assert wait_until(lambda: worker._stop.is_set(), timeout=2.0, interval=0.01)
            assert wait_until(
                lambda: len(_sent(proxy, "JobHeartbeatB")) >= before_close_hb + 2,
                timeout=3.0,
                interval=0.01,
            )
            release.set()
            closer.join(5)
            assert not closer.is_alive()
            assert closed_after_hb_exit == [True]
            assert q.get_state(job.id) == "completed"
        finally:
            release.set()
            worker.close(timeout=5)
            q.close()


def test_duplicate_delivery_active_tracking_does_not_collide() -> None:
    """Re-delivering the same job_id with a new token must not overwrite or lose
    the second delivery's concurrency slot or heartbeat when delivery 1 ends."""
    srv = shared_server()
    qname = unique_queue("audit-dup-deliv")
    gate1, gate2 = threading.Event(), threading.Event()
    entered: List[str] = []
    state: Dict[str, Any] = {"job": None, "tok1": None, "tok2": None, "redelivered": False}
    state_lock = threading.Lock()

    def on_request(cmd: str, payload: Dict[str, Any]) -> Any:
        with state_lock:
            real_job = state["job"]
            tok2 = state["tok2"]
            redelivered = state["redelivered"]
        if cmd == "PULLB" and real_job is not None and not redelivered:
            with state_lock:
                state["redelivered"] = True
            return ("reply", {"ok": True, "jobs": [real_job], "tokens": [tok2]})
        if cmd == "JobHeartbeatB" and tok2 and tok2 in (payload.get("tokens") or []):
            return ("reply", {"ok": True, "data": {"ok": True, "count": len(payload.get("ids") or [])}})
        if cmd == "ACK" and tok2 and payload.get("token") == tok2:
            return ("reply", {"ok": True})
        return "forward"

    def on_response(payload: Dict[str, Any]) -> str:
        jobs = payload.get("jobs")
        tokens = payload.get("tokens")
        if isinstance(jobs, list) and jobs and isinstance(tokens, list) and tokens:
            with state_lock:
                if state["job"] is None:
                    state["job"] = jobs[0]
                    state["tok1"] = tokens[0]
                    state["tok2"] = f"{tokens[0]}-redeliv"
        return "forward"

    def proc(j: Any) -> str:
        entered.append(j.token)
        with state_lock:
            tok1 = state["tok1"]
        (gate1 if j.token == tok1 else gate2).wait(5)
        return j.token

    with RealTcpProxy(srv.port, on_request=on_request, on_response=on_response) as proxy:
        q = Queue(qname, host="127.0.0.1", port=srv.port)
        worker = Worker(
            qname,
            proc,
            host="127.0.0.1",
            port=proxy.port,
            concurrency=2,
            poll_timeout_ms=50,
            heartbeat_interval_s=0.02,
            autorun=False,
        )
        try:
            q.add("dup", {"x": 1})
            worker.start()
            assert wait_until(lambda: len(entered) == 2, timeout=5.0, interval=0.01)
            tok2 = state["tok2"]
            gate1.set()
            assert wait_until(lambda: len(_sent(proxy, "ACK")) == 1, timeout=3.0, interval=0.01)
            before = len(_sent(proxy, "JobHeartbeatB"))
            assert wait_until(
                lambda: any(tok2 in hb["tokens"] for hb in _sent(proxy, "JobHeartbeatB")[before:]),
                timeout=3.0,
                interval=0.01,
            )
            assert len(worker._active) == 1
            gate2.set()
            assert wait_until(lambda: len(_sent(proxy, "ACK")) == 2, timeout=3.0, interval=0.01)
        finally:
            gate1.set()
            gate2.set()
            worker.close(timeout=5)
            q.close()


def test_transient_retry_on_ack_and_fail_fast_on_permanent() -> None:
    srv = shared_server()
    qname1 = unique_queue("audit-ack-retry")
    ack_calls = {"n": 0}

    def on_transient_ack(cmd: str, _payload: Dict[str, Any]) -> Any:
        if cmd == "ACK":
            ack_calls["n"] += 1
            if ack_calls["n"] == 1:
                return ("reply", {"ok": False, "error": "PostgreSQL operation queue is saturated"})
            if ack_calls["n"] == 2:
                return "hold"  # triggers real CommandTimeoutError without dropping broker lease
        return "forward"

    with RealTcpProxy(srv.port, on_request=on_transient_ack) as proxy:
        q = Queue(qname1, host="127.0.0.1", port=srv.port)
        worker = Worker(
            qname1,
            lambda _j: None,
            host="127.0.0.1",
            port=proxy.port,
            command_timeout=0.15,
            concurrency=1,
            poll_timeout_ms=50,
            heartbeat_interval_s=0,
            autorun=False,
        )
        completed: List[Any] = []
        worker.on("completed", lambda j, r: completed.append((j.id, r)))
        try:
            job = q.add("t1", {"a": 1})
            worker.start()
            assert wait_until(lambda: completed == [(job.id, None)], timeout=5.0, interval=0.01)
            acks = _sent(proxy, "ACK")
            assert len(acks) == 3 and "result" in acks[0] and acks[0]["result"] is None
            assert len({a["token"] for a in acks}) == 1
            assert q.get_state(job.id) == "completed"
        finally:
            worker.close(timeout=5)
            q.close()

    # Dropping the TCP socket mid-ACK raises real ConnectionClosedError and retries the same ACK token.
    qname_drop = unique_queue("audit-ack-drop")
    drop_calls = {"n": 0}

    def on_drop_ack(cmd: str, _payload: Dict[str, Any]) -> Any:
        if cmd == "ACK":
            drop_calls["n"] += 1
            if drop_calls["n"] == 1:
                return "drop"
        return "forward"

    with RealTcpProxy(srv.port, on_request=on_drop_ack) as proxy_drop:
        qd = Queue(qname_drop, host="127.0.0.1", port=srv.port)
        worker_d = Worker(
            qname_drop,
            lambda _j: "ok",
            host="127.0.0.1",
            port=proxy_drop.port,
            concurrency=1,
            poll_timeout_ms=50,
            heartbeat_interval_s=0,
            autorun=False,
        )
        worker_d.on("error", lambda _e: None)
        try:
            jd = qd.add("t-drop", {"a": 1})
            worker_d.start()
            assert wait_until(lambda: len(_sent(proxy_drop, "ACK")) >= 2, timeout=5.0, interval=0.01)
            acks_drop = _sent(proxy_drop, "ACK")
            assert acks_drop[0]["id"] == jd.id and acks_drop[1]["id"] == jd.id
            assert acks_drop[0]["token"] == acks_drop[1]["token"]
        finally:
            worker_d.close(timeout=5)
            qd.close()

    qname2 = unique_queue("audit-ack-perm")
    with RealTcpProxy(
        srv.port,
        on_request=lambda cmd, _p: ("reply", {"ok": False, "error": "Invalid lock token"}) if cmd == "ACK" else "forward",
    ) as proxy_perm:
        q2 = Queue(qname2, host="127.0.0.1", port=srv.port)
        worker_p = Worker(
            qname2,
            lambda _j: "ok",
            host="127.0.0.1",
            port=proxy_perm.port,
            concurrency=1,
            poll_timeout_ms=50,
            heartbeat_interval_s=0,
            autorun=False,
        )
        errs: List[Any] = []
        worker_p.on("error", errs.append)
        try:
            q2.add("t2", {"a": 2})
            worker_p.start()
            assert wait_until(lambda: len(errs) == 1, timeout=5.0, interval=0.01)
            assert len(_sent(proxy_perm, "ACK")) == 1
        finally:
            worker_p.close(timeout=5)
            q2.close()


def test_delayed_error_moves_job_to_delayed_without_failing() -> None:
    srv = shared_server()
    qname = unique_queue("audit-delayed")
    failed: List[Any] = []

    with RealTcpProxy(srv.port) as proxy:
        q = Queue(qname, host="127.0.0.1", port=srv.port)
        worker = Worker(
            qname,
            lambda _j: (_ for _ in ()).throw(DelayedError("wait")),
            host="127.0.0.1",
            port=proxy.port,
            concurrency=1,
            poll_timeout_ms=50,
            heartbeat_interval_s=0,
            autorun=False,
        )
        worker.on("failed", lambda j, _e: failed.append(j.id))
        try:
            job = q.add("wait-job", {"x": 1}, backoff=250)
            worker.start()
            assert wait_until(lambda: len(_sent(proxy, "MoveToDelayed")) == 1, timeout=5.0, interval=0.01)
            assert _sent(proxy, "FAIL") == [] and failed == []
            moved = _sent(proxy, "MoveToDelayed")[0]
            assert moved["delay"] == 250 and moved["id"] == job.id and isinstance(moved["token"], str) and moved["token"]
            assert q.get_state(job.id) == "delayed"
        finally:
            worker.close(timeout=5)
            q.close()


def test_fail_and_move_to_delayed_retry_contextual_transient_errors() -> None:
    """FAIL and MoveToDelayed must retry case-insensitive/suffixed transient refusals
    and fail fast on permanent errors."""
    srv = shared_server()
    qname_f = unique_queue("audit-fail-retry")
    fail_calls = {"n": 0}

    def on_fail(cmd: str, _payload: Dict[str, Any]) -> Any:
        if cmd == "FAIL":
            fail_calls["n"] += 1
            if fail_calls["n"] == 1:
                return ("reply", {"ok": False, "error": "Storage unavailable: pool busy"})
            if fail_calls["n"] == 2:
                return ("reply", {"ok": False, "error": "WRITE LOCK ACQUISITION TIMED OUT on shard 2"})
        return "forward"

    with RealTcpProxy(srv.port, on_request=on_fail) as proxy_f:
        qf = Queue(qname_f, host="127.0.0.1", port=srv.port)
        failed: List[str] = []
        worker_f = Worker(
            qname_f,
            lambda _j: (_ for _ in ()).throw(RuntimeError("boom")),
            host="127.0.0.1",
            port=proxy_f.port,
            concurrency=1,
            poll_timeout_ms=50,
            heartbeat_interval_s=0,
            autorun=False,
        )
        worker_f.on("failed", lambda j, _e: failed.append(j.id))
        try:
            jf = qf.add("boom", {}, attempts=1)
            worker_f.start()
            assert wait_until(lambda: failed == [jf.id], timeout=5.0, interval=0.01)
            assert len(_sent(proxy_f, "FAIL")) == 3
            assert qf.get_state(jf.id) == "failed"
        finally:
            worker_f.close(timeout=5)
            qf.close()

    qname_d = unique_queue("audit-delay-retry")
    delay_calls = {"n": 0}

    def on_delay(cmd: str, _payload: Dict[str, Any]) -> Any:
        if cmd == "MoveToDelayed":
            delay_calls["n"] += 1
            if delay_calls["n"] == 1:
                return ("reply", {"ok": False, "error": "Rate limit exceeded (retry after 50ms)"})
            if delay_calls["n"] == 2:
                return "hold"
        return "forward"

    with RealTcpProxy(srv.port, on_request=on_delay) as proxy_d:
        qd = Queue(qname_d, host="127.0.0.1", port=srv.port)
        errs: List[Any] = []
        worker_d = Worker(
            qname_d,
            lambda _j: (_ for _ in ()).throw(DelayedError("wait", 1000)),
            host="127.0.0.1",
            port=proxy_d.port,
            command_timeout=0.15,
            concurrency=1,
            poll_timeout_ms=50,
            heartbeat_interval_s=0,
            autorun=False,
        )
        worker_d.on("error", errs.append)
        try:
            jd = qd.add("wait", {})
            worker_d.start()
            assert wait_until(lambda: len(_sent(proxy_d, "MoveToDelayed")) == 3, timeout=5.0, interval=0.01)
            assert wait_until(lambda: qd.get_state(jd.id) == "delayed", timeout=3.0, interval=0.01)
            assert errs == []
            assert len({c["token"] for c in _sent(proxy_d, "MoveToDelayed")}) == 1
        finally:
            worker_d.close(timeout=5)
            qd.close()


def test_blocking_run_reports_is_running_and_close_waits_for_drain() -> None:
    srv = shared_server()
    qname = unique_queue("audit-blocking-run")
    started, release = threading.Event(), threading.Event()

    def proc(_j: Any) -> str:
        started.set()
        release.wait(5)
        return "ok"

    q = Queue(qname, host="127.0.0.1", port=srv.port)
    worker = Worker(
        qname,
        proc,
        host="127.0.0.1",
        port=srv.port,
        concurrency=1,
        poll_timeout_ms=50,
        heartbeat_interval_s=0,
        autorun=False,
    )
    runner = threading.Thread(target=worker.run, daemon=True)
    try:
        job = q.add("run-job", {"x": 1})
        runner.start()
        assert started.wait(3)
        assert worker.is_running() is True
        assert worker.close(timeout=0.05) is False
        release.set()
        assert worker.close(timeout=5) is True
        runner.join(3)
        assert worker.is_closed() and not worker.is_running()
        assert q.get_state(job.id) == "completed"
    finally:
        release.set()
        worker.close(timeout=5)
        runner.join(3)
        q.close()
