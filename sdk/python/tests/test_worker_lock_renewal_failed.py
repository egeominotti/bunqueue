"""Unit and real-broker tests for Python SDK Worker lockRenewalFailed (#223) and lifecycle events."""

from __future__ import annotations

from typing import Any, Dict, List, Tuple

from bunqueue import Queue, Worker
from tests.real_tcp_proxy import RealTcpProxy, shared_server, unique_queue


def _pull_active(queue: Queue, owner: str) -> Tuple[str, str]:
    resp = queue.connection.call(
        {
            "cmd": "PULLB",
            "queue": queue.name,
            "count": 1,
            "timeout": 1000,
            "owner": owner,
            "lockTtl": 30000,
        }
    )
    assert resp["jobs"] and resp["tokens"]
    return str(resp["jobs"][0]["id"]), str(resp["tokens"][0])


def test_lock_renewal_failed_once_race_transient_and_legacy_fallback() -> None:
    srv = shared_server()
    qname = unique_queue("q-223")
    failed: List[List[str]] = []
    renewed: List[Dict[str, Any]] = []
    errors: List[Exception] = []
    mode = {"kind": "real"}
    worker_ref: List[Worker] = []

    def on_request(cmd: str, _payload: Dict[str, Any]) -> Any:
        if mode["kind"] == "race" and cmd == "JobHeartbeatB":
            with worker_ref[0]._active_lock:
                worker_ref[0]._active.pop(3, None)
            return "forward"
        if mode["kind"] == "transient" and cmd == "JobHeartbeatB":
            return "drop"
        return "forward"

    def on_response(payload: Dict[str, Any]) -> Any:
        if mode["kind"] == "legacy" and isinstance(payload.get("data"), dict) and "stale" in payload["data"]:
            stripped = {k: v for k, v in payload["data"].items() if k != "stale"}
            return ("reply", {**payload, "data": stripped})
        return "forward"

    with RealTcpProxy(srv.port, on_request=on_request, on_response=on_response) as proxy:
        q = Queue(qname, host="127.0.0.1", port=srv.port)
        w = Worker(
            qname,
            lambda _job: "ok",
            host="127.0.0.1",
            port=proxy.port,
            autorun=False,
            heartbeat_interval_s=0,
        )
        worker_ref.append(w)
        w.on("lockRenewalFailed", lambda ids: failed.append(list(ids)))
        w.on("locksRenewed", lambda info: renewed.append(dict(info)))
        w.on("error", lambda err: errors.append(err))
        try:
            # 1. Explicit stale from real broker marks delivery lost once; second tick ignores it
            q.add("j1", {"n": 1})
            q.add("j2", {"n": 2})
            j1, t1 = _pull_active(q, "w-223")
            j2, t2 = _pull_active(q, "w-223")
            q.connection.call({"cmd": "ACK", "id": j2, "token": t2, "result": "done"})

            with w._active_lock:
                w._active[1] = (j1, t1)
                w._active[2] = (j2, t2)
            w._renew_heartbeat_chunk([1, 2], [j1, j2], [t1, t2])
            assert failed == [[j2]]
            assert renewed == [{"count": 1, "jobIds": [j1]}]
            assert errors == []

            w._renew_heartbeat_chunk([1, 2], [j1, j2], [t1, t2])
            assert failed == [[j2]]
            assert len(renewed) == 2

            # 2. Completion race: delivery finishes mid-heartbeat -> zero emission
            q.add("j-race", {"n": 3})
            j3, t3 = _pull_active(q, "w-223")
            q.connection.call({"cmd": "ACK", "id": j3, "token": t3, "result": "done"})
            mode["kind"] = "race"
            with w._active_lock:
                w._active[3] = (j3, t3)
            w._renew_heartbeat_chunk([3], [j3], [t3])
            assert failed == [[j2]]

            # 3. Transient network error -> error only, never lockRenewalFailed
            mode["kind"] = "transient"
            with w._active_lock:
                w._active[4] = ("j-net", "t4")
            w._renew_heartbeat_chunk([4], ["j-net"], ["t4"])
            assert len(errors) == 1
            assert failed == [[j2]]
            assert 4 not in w._lost_deliveries

            # 4. Older broker omits stale with count < len -> fallback probe to real broker catches j_old_lost
            q.add("j-old-ok", {"n": 5})
            q.add("j-old-lost", {"n": 6})
            j5, t5 = _pull_active(q, "w-223")
            j6, t6 = _pull_active(q, "w-223")
            q.connection.call({"cmd": "ACK", "id": j6, "token": t6, "result": "done"})
            mode["kind"] = "legacy"
            with w._active_lock:
                w._active[5] = (j5, t5)
                w._active[6] = (j6, t6)
            w._renew_heartbeat_chunk([5, 6], [j5, j6], [t5, t6])
            assert failed == [[j2], [j6]]
            assert renewed[-1] == {"count": 1, "jobIds": [j5]}

            # 5. Same-jobId redelivery in one chunk: stale old token must NOT kill healthy new token
            q.add("j-dup", {"n": 7})
            j_dup, tok_new = _pull_active(q, "w-223")
            w_dup = Worker(
                qname,
                lambda _job: "ok",
                host="127.0.0.1",
                port=srv.port,
                autorun=False,
                heartbeat_interval_s=0,
            )
            try:
                dup_failed: List[List[str]] = []
                dup_renewed: List[Dict[str, Any]] = []
                w_dup.on("lockRenewalFailed", lambda ids: dup_failed.append(list(ids)))
                w_dup.on("locksRenewed", lambda info: dup_renewed.append(dict(info)))
                with w_dup._active_lock:
                    w_dup._active[10] = (j_dup, "tok-old")
                    w_dup._active[11] = (j_dup, tok_new)
                w_dup._renew_heartbeat_chunk([10, 11], [j_dup, j_dup], ["tok-old", tok_new])
                assert 10 in w_dup._lost_deliveries
                assert 11 not in w_dup._lost_deliveries
                assert dup_failed == [[j_dup]]
                assert dup_renewed == [{"count": 1, "jobIds": [j_dup]}]
            finally:
                w_dup.close()
        finally:
            w.close()
            q.close()

    # 6. Older-broker fallback probe transient CommandError must NOT mark lock_lost
    def on_probe_err(cmd: str, _payload: Dict[str, Any]) -> Any:
        if cmd == "JobHeartbeatB":
            return ("reply", {"ok": True, "data": {"ok": True, "count": 1}})
        if cmd == "JobHeartbeat":
            return ("reply", {"ok": False, "error": "Internal server error"})
        return "forward"

    with RealTcpProxy(srv.port, on_request=on_probe_err) as proxy_pe:
        w_pe = Worker(
            qname,
            lambda _job: "ok",
            host="127.0.0.1",
            port=proxy_pe.port,
            autorun=False,
            heartbeat_interval_s=0,
        )
        pe_failed: List[List[str]] = []
        pe_errors: List[Exception] = []
        w_pe.on("lockRenewalFailed", lambda ids: pe_failed.append(list(ids)))
        w_pe.on("error", lambda err: pe_errors.append(err))
        try:
            with w_pe._active_lock:
                w_pe._active[1] = ("j-a", "t1")
                w_pe._active[2] = ("j-b", "t2")
            w_pe._renew_heartbeat_chunk([1, 2], ["j-a", "j-b"], ["t1", "t2"])
            assert pe_failed == []
            assert len(pe_errors) == 1
            assert w_pe._lost_deliveries == set()
        finally:
            w_pe.close()


def test_worker_id_and_lifecycle_events() -> None:
    srv = shared_server()
    w = Worker(
        unique_queue("q-lc-events"),
        lambda _job: "ok",
        host="127.0.0.1",
        port=srv.port,
        autorun=False,
        heartbeat_interval_s=0,
    )
    try:
        assert w.id == w.worker_id
        events: List[str] = []
        w.on("paused", lambda: events.append("paused"))
        w.on("resumed", lambda: events.append("resumed"))
        w.on("closing", lambda msg: events.append(f"closing:{msg}"))
        w.on("closed", lambda: events.append("closed"))

        w.pause()
        w.pause()
        w.resume()
        w.resume()
        w.close()
        assert events == ["paused", "resumed", "closing:closing queue", "closed"]
    finally:
        w.close()
