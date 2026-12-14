"""RED->GREEN regressions for Worker registration, PULLB validation, transitions, ACKB fallback, options."""

from __future__ import annotations

import threading
import time
from typing import Any, Dict, List

from bunqueue import CommandError, Connection, Queue, SerializationError, Worker
from bunqueue.ack_batcher import AckBatcher, AckItem
from bunqueue.worker_errors import call_with_transient_retry
from tests.harness import wait_until
from tests.real_tcp_proxy import RealTcpProxy, shared_server, unique_queue


def _raises(exc_type: Any, fn: Any, match: str = "") -> None:
    try:
        fn()
    except exc_type as exc:
        if match and match not in str(exc):
            raise AssertionError(f"{match!r} not in {str(exc)!r}") from exc
        return
    raise AssertionError(f"expected {exc_type}")


def _sent(proxy: RealTcpProxy, cmd: str) -> List[Dict[str, Any]]:
    with proxy._lock:
        return [c for c in proxy.commands if c.get("cmd") == cmd]


def test_register_captures_post_connect_generation_and_recovers_worker_not_found() -> None:
    srv = shared_server()
    qname = unique_queue("v2-reg-gen")
    hb_not_found = {"once": True}

    def on_request(cmd: str, _payload: Dict[str, Any]) -> Any:
        if cmd == "Heartbeat" and hb_not_found["once"]:
            hb_not_found["once"] = False
            return ("reply", {"ok": False, "error": "Worker not found"})
        return "forward"

    with RealTcpProxy(srv.port, on_request=on_request) as proxy:
        conn = Connection(host="127.0.0.1", port=proxy.port)
        worker = Worker(
            qname,
            lambda _j: "ok",
            connection=conn,
            poll_timeout_ms=50,
            heartbeat_interval_s=0.02,
            autorun=False,
        )
        try:
            worker._register()
            # Must record post-connect generation (1), NOT stale pre-connect generation (0)
            assert worker._registered_generation == 1
            worker._poll_once()
            assert len(_sent(proxy, "RegisterWorker")) == 1

            # Real disconnect: next _poll_once MUST reconnect and re-register BEFORE PULLB
            conn._teardown()
            with proxy._lock:
                proxy.commands.clear()
            worker._poll_once()
            with proxy._lock:
                cmds = [c["cmd"] for c in proxy.commands]
            assert cmds[:2] == ["RegisterWorker", "PULLB"], cmds

            # Heartbeat "Worker not found" triggers re-registration
            worker.start()
            assert wait_until(lambda: len(_sent(proxy, "RegisterWorker")) >= 2, timeout=3.0, interval=0.01)
            worker.close(timeout=3)
            # Caller-owned connection must NOT be closed by Worker.close()
            assert conn.connected is True
        finally:
            worker.close(timeout=3)
            conn.close()


def test_shutdown_skips_unregister_when_disconnected_and_chunks_job_heartbeat() -> None:
    srv = shared_server()
    qname = unique_queue("v2-hb-chunk")

    with RealTcpProxy(srv.port) as proxy:
        worker = Worker(
            qname,
            lambda _j: "ok",
            host="127.0.0.1",
            port=proxy.port,
            poll_timeout_ms=50,
            heartbeat_interval_s=0.01,
            autorun=False,
        )
        # Populate 10,005 active entries to verify JobHeartbeatB chunking <= 10,000
        with worker._active_lock:
            for i in range(10_005):
                worker._active[i + 1] = (f"j{i}", f"t{i}")
        worker._heartbeat_stop.clear()
        hb = threading.Thread(target=worker._heartbeat_loop, daemon=True)
        hb.start()
        try:
            assert wait_until(lambda: len(_sent(proxy, "JobHeartbeatB")) >= 2, timeout=5.0, interval=0.01)
            worker._heartbeat_stop.set()
            hb.join(3)
            batches = [len(c["ids"]) for c in _sent(proxy, "JobHeartbeatB")[:2]]
            assert batches == [10_000, 5], batches
        finally:
            worker._heartbeat_stop.set()
            hb.join(2)
            with worker._active_lock:
                worker._active.clear()
            worker.close(timeout=3)

    # Disconnected worker must not send UnregisterWorker on shutdown
    with RealTcpProxy(srv.port) as proxy2:
        w2 = Worker(
            unique_queue("v2-unreg-disc"),
            lambda _j: "ok",
            host="127.0.0.1",
            port=proxy2.port,
            heartbeat_interval_s=0,
            autorun=False,
        )
        try:
            assert not w2.connection.connected
            w2._registered_generation = 1
            w2._shutdown()
            assert _sent(proxy2, "UnregisterWorker") == []
        finally:
            w2.close(timeout=2)


def test_manual_job_transitions_suppress_auto_ack() -> None:
    srv = shared_server()
    for action, expected_cmd in (
        (lambda j: j.move_to_waiting_children(), "MoveToWaitingChildren"),
        (lambda j: j.move_to_delayed(500), "MoveToDelayed"),
        (lambda j: j.retry(), "MoveToWait"),
        (lambda j: j.discard(), "Discard"),
    ):
        qname = unique_queue(f"v2-manual-{expected_cmd.lower()}")
        with RealTcpProxy(srv.port) as proxy:
            q = Queue(qname, host="127.0.0.1", port=srv.port)
            completed: List[str] = []
            worker_ref: List[Worker] = []

            def proc(j: Any, a: Any = action) -> Any:
                # Pause before re-enqueuing (e.g. MoveToWait) so the same job is not pulled a second time.
                worker_ref[0].pause()
                return a(j)

            worker = Worker(
                qname,
                proc,
                host="127.0.0.1",
                port=proxy.port,
                concurrency=1,
                poll_timeout_ms=50,
                heartbeat_interval_s=0,
                autorun=False,
            )
            worker_ref.append(worker)
            worker.on("completed", lambda j, _r: completed.append(j.id))
            try:
                q.add("manual", {"x": 1})
                worker.start()
                assert wait_until(lambda: len(_sent(proxy, expected_cmd)) == 1, timeout=5.0, interval=0.01)
                assert wait_until(lambda: worker._active == {}, timeout=3.0, interval=0.01)
                time.sleep(0.05)
                assert _sent(proxy, "ACK") == [], f"{expected_cmd} did not suppress auto-ACK"
                assert completed == []
            finally:
                worker.close(timeout=3)
                q.close()


def test_ack_batcher_slices_max_size_and_falls_back_per_item() -> None:
    srv = shared_server()
    qname = unique_queue("v2-ackb-slice")

    with RealTcpProxy(srv.port) as proxy:
        q = Queue(qname, host="127.0.0.1", port=srv.port)
        conn = Connection(host="127.0.0.1", port=proxy.port)
        batcher = AckBatcher(conn, max_size=2, max_delay_ms=60_000)
        try:
            j_g1 = q.add("good1", {"n": 1})
            j_bad = q.add("bad", {"n": 2})
            j_g2 = q.add("good2", {"n": 3})
            pulled = q.connection.call(
                {
                    "cmd": "PULLB",
                    "queue": qname,
                    "count": 3,
                    "timeout": 1000,
                    "owner": "w-slice",
                    "lockTtl": 30000,
                }
            )
            tok_by_id = {str(raw["id"]): str(tok) for raw, tok in zip(pulled["jobs"], pulled["tokens"])}

            settled: List[tuple] = []
            # Enqueue 3 items directly into buffer to test max_size=2 slicing;
            # object() raises a real SerializationError on ACKB and per-item ACK.
            with batcher._cond:
                batcher._buffer = [
                    AckItem(j_g1.id, tok_by_id[j_g1.id], {"ok": 1}, lambda e, a: settled.append(("good1", e, a))),
                    AckItem(j_bad.id, tok_by_id[j_bad.id], object(), lambda e, a: settled.append(("bad", e, a))),
                    AckItem(j_g2.id, tok_by_id[j_g2.id], {"ok": 2}, lambda e, a: settled.append(("good2", e, a))),
                ]
            batcher.flush()
            with proxy._lock:
                wire_cmds = list(proxy.commands)
            # Batch 1 [good1, bad] fails serialization client-side -> per-item ACK sends good1,
            # fails bad locally; Batch 2 [good2] sends a 1-item ACKB to the real broker.
            assert [c["cmd"] for c in wire_cmds] == ["ACK", "ACKB"]
            assert wire_cmds[0]["id"] == j_g1.id
            assert wire_cmds[1]["ids"] == [j_g2.id]
            by_id = {jid: (err, applied) for jid, err, applied in settled}
            assert by_id["good1"] == (None, True)
            assert by_id["good2"] == (None, True)
            assert isinstance(by_id["bad"][0], SerializationError) and by_id["bad"][1] is False
            assert q.get_state(j_g1.id) == "completed"
            assert q.get_state(j_g2.id) == "completed"
        finally:
            batcher.close()
            conn.close()
            q.close()


def test_pullb_strict_validation_and_worker_options_and_retry_cooldown() -> None:
    srv = shared_server()
    sample_job = {"id": "j1", "queue": "q", "name": "t", "data": {}}

    for bad_resp in (
        {"ok": True, "jobs": "not-a-list", "tokens": []},
        {"ok": True, "jobs": [sample_job], "tokens": []},
        {"ok": True, "jobs": ["not-a-dict"], "tokens": ["t1"]},
        {"ok": True, "jobs": [{"id": "", "queue": "q"}], "tokens": ["t1"]},
        {"ok": True, "jobs": [sample_job], "tokens": [""]},
    ):
        submitted: List[str] = []
        with RealTcpProxy(
            srv.port,
            on_request=lambda cmd, _p, br=bad_resp: ("reply", br) if cmd == "PULLB" else "forward",
        ) as proxy:
            w = Worker(
                unique_queue("v2-bad-pull"),
                lambda j: submitted.append(j.id),
                host="127.0.0.1",
                port=proxy.port,
                concurrency=1,
                poll_timeout_ms=50,
                heartbeat_interval_s=0,
                autorun=False,
            )
            try:
                _raises(CommandError, w._poll_once)
                assert submitted == [] and w._active == {}
            finally:
                w.close(timeout=2)

    # Worker group + connect_timeout/command_timeout forwarding
    with RealTcpProxy(srv.port) as proxy_g:
        wg = Worker(
            unique_queue("v2-group"),
            lambda _j: "ok",
            host="127.0.0.1",
            port=proxy_g.port,
            connect_timeout=2.5,
            command_timeout=4.5,
            poll_timeout_ms=50,
            heartbeat_interval_s=0,
            group={"affinity": "g1", "concurrency": 2},
            autorun=False,
        )
        try:
            assert wg.connection.connect_timeout == 2.5 and wg.connection.command_timeout == 4.5
            wg._poll_once()
            assert _sent(proxy_g, "PULLB")[0]["group"] == {"affinity": "g1", "concurrency": 2}
        finally:
            wg.close(timeout=2)

    # call_with_transient_retry aligns with real Connection.reconnect_delay_s instead of burning retries in 0ms
    with RealTcpProxy(srv.port) as proxy_cd:
        conn_cd = Connection(host="127.0.0.1", port=proxy_cd.port)
        try:
            conn_cd._next_attempt_at = time.monotonic() + 0.12
            t0 = time.monotonic()
            res = call_with_transient_retry(conn_cd, {"cmd": "Ping"}, max_retries=2)
            elapsed = time.monotonic() - t0
            assert res["ok"] is True and conn_cd.connected is True
            assert elapsed >= 0.10, f"did not honor reconnect_delay_s cooldown ({elapsed:.3f}s)"
            assert len(_sent(proxy_cd, "Ping")) == 1
        finally:
            conn_cd.close()
