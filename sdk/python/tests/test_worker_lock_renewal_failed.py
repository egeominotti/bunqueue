"""Unit tests for Python SDK Worker lockRenewalFailed (#223) and lifecycle events."""

from __future__ import annotations

from typing import Any, Dict, List

from bunqueue import Worker
from bunqueue.errors import CommandError, ConnectionClosedError


class FakeConn:
    def __init__(self, handler) -> None:
        self._handler = handler
        self.connected = True
        self.generation = 1
        self.calls: List[Dict[str, Any]] = []

    def call(self, cmd: Dict[str, Any]) -> Dict[str, Any]:
        self.calls.append(cmd)
        return self._handler(cmd)

    def close(self) -> None:
        self.connected = False


def _make_worker(handler) -> Worker:
    conn = FakeConn(handler)
    w = Worker("q-223", lambda job: "ok", autorun=False, heartbeat_interval_s=0)
    w.connection = conn  # type: ignore[assignment]
    w._owns_connection = False
    return w


def test_lock_renewal_failed_once_race_transient_and_legacy_fallback() -> None:
    failed: List[List[str]] = []
    renewed: List[Dict[str, Any]] = []
    errors: List[Exception] = []

    mode = {"kind": "explicit"}

    def handler(cmd: Dict[str, Any]) -> Dict[str, Any]:
        if mode["kind"] == "explicit":
            return {"ok": True, "data": {"ok": True, "count": 1, "stale": ["j2"]}}
        if mode["kind"] == "race":
            with w._active_lock:
                w._active.pop(3, None)
            return {"ok": True, "data": {"ok": True, "count": 0, "stale": ["j-race"]}}
        if mode["kind"] == "transient":
            raise ConnectionClosedError("socket dropped")
        if mode["kind"] == "legacy":
            if cmd["cmd"] == "JobHeartbeatB":
                return {"ok": True, "data": {"ok": True, "count": 1}}
            if cmd.get("id") == "j-old-lost":
                raise CommandError("invalid token")
            return {"ok": True}
        return {"ok": True}

    w = _make_worker(handler)
    w.on("lockRenewalFailed", lambda ids: failed.append(list(ids)))
    w.on("locksRenewed", lambda info: renewed.append(dict(info)))
    w.on("error", lambda err: errors.append(err))

    # 1. Explicit stale marks delivery lost once; second tick ignores it
    with w._active_lock:
        w._active[1] = ("j1", "t1")
        w._active[2] = ("j2", "t2")
    w._renew_heartbeat_chunk([1, 2], ["j1", "j2"], ["t1", "t2"])
    assert failed == [["j2"]]
    assert renewed == [{"count": 1, "jobIds": ["j1"]}]
    assert errors == []

    w._renew_heartbeat_chunk([1, 2], ["j1", "j2"], ["t1", "t2"])
    assert failed == [["j2"]]
    assert len(renewed) == 2

    # 2. Completion race: delivery finishes mid-heartbeat -> zero emission
    mode["kind"] = "race"
    with w._active_lock:
        w._active[3] = ("j-race", "t3")
    w._renew_heartbeat_chunk([3], ["j-race"], ["t3"])
    assert failed == [["j2"]]

    # 3. Transient network error -> error only, never lockRenewalFailed
    mode["kind"] = "transient"
    with w._active_lock:
        w._active[4] = ("j-net", "t4")
    w._renew_heartbeat_chunk([4], ["j-net"], ["t4"])
    assert len(errors) == 1
    assert failed == [["j2"]]
    assert 4 not in w._lost_deliveries

    # 4. Older broker omits stale with count < len -> fallback probe catches j-old-lost
    mode["kind"] = "legacy"
    with w._active_lock:
        w._active[5] = ("j-old-ok", "t5")
        w._active[6] = ("j-old-lost", "t6")
    w._renew_heartbeat_chunk([5, 6], ["j-old-ok", "j-old-lost"], ["t5", "t6"])
    assert failed == [["j2"], ["j-old-lost"]]
    assert renewed[-1] == {"count": 1, "jobIds": ["j-old-ok"]}

    # 5. Same-jobId redelivery in one chunk: stale old token must NOT kill healthy new token
    def dup_handler(cmd: Dict[str, Any]) -> Dict[str, Any]:
        ids = cmd.get("ids", [])
        toks = cmd.get("tokens", [])
        stale = [jid for jid, tok in zip(ids, toks) if tok == "tok-old"]
        data: Dict[str, Any] = {"ok": True, "count": len(ids) - len(stale)}
        if stale:
            data["stale"] = stale
        return {"ok": True, "data": data}

    w_dup = _make_worker(dup_handler)
    dup_failed: List[List[str]] = []
    dup_renewed: List[Dict[str, Any]] = []
    w_dup.on("lockRenewalFailed", lambda ids: dup_failed.append(list(ids)))
    w_dup.on("locksRenewed", lambda info: dup_renewed.append(dict(info)))
    with w_dup._active_lock:
        w_dup._active[10] = ("j-dup", "tok-old")
        w_dup._active[11] = ("j-dup", "tok-new")
    w_dup._renew_heartbeat_chunk([10, 11], ["j-dup", "j-dup"], ["tok-old", "tok-new"])
    assert 10 in w_dup._lost_deliveries
    assert 11 not in w_dup._lost_deliveries
    assert dup_failed == [["j-dup"]]
    assert dup_renewed == [{"count": 1, "jobIds": ["j-dup"]}]

    # 6. Older-broker fallback probe transient CommandError must NOT mark lock_lost
    def probe_err_handler(cmd: Dict[str, Any]) -> Dict[str, Any]:
        if cmd["cmd"] == "JobHeartbeatB":
            return {"ok": True, "data": {"ok": True, "count": 1}}
        raise CommandError("Internal server error")

    w_pe = _make_worker(probe_err_handler)
    pe_failed: List[List[str]] = []
    pe_errors: List[Exception] = []
    w_pe.on("lockRenewalFailed", lambda ids: pe_failed.append(list(ids)))
    w_pe.on("error", lambda err: pe_errors.append(err))
    with w_pe._active_lock:
        w_pe._active[1] = ("j-a", "t1")
        w_pe._active[2] = ("j-b", "t2")
    w_pe._renew_heartbeat_chunk([1, 2], ["j-a", "j-b"], ["t1", "t2"])
    assert pe_failed == []
    assert len(pe_errors) == 1
    assert w_pe._lost_deliveries == set()


def test_worker_id_and_lifecycle_events() -> None:
    w = _make_worker(lambda cmd: {"ok": True})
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
