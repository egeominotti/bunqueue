"""RED->GREEN regressions for Skeptic R1 worker findings (#6 transitions, #7 register/hb)."""

from __future__ import annotations

import socket
import struct
import threading
import time
from typing import Any, Dict, List, Optional

import msgpack

from worker_fakes import ScriptedConnection, job, make_worker, wait_until

from bunqueue import Connection, DelayedError, Worker


def _pack(payload: bytes) -> bytes:
    return struct.pack(">I", len(payload)) + payload


def test_manual_transitions_change_delay_and_raise_suppress_double_settle() -> None:
    """Finding #6: change_delay suppresses auto-ACK; raising after manual transition suppresses MoveToDelayed/FAIL."""
    # 1) job.change_delay() suppresses auto-ACK
    conn1 = ScriptedConnection([job("j1")])
    completed1: List[str] = []
    w1 = make_worker(conn1, lambda j: (j.change_delay(500), "ok")[1])
    w1.on("completed", lambda j, _r: completed1.append(j.id))
    w1.start()
    try:
        assert wait_until(lambda: len(conn1.sent("ChangeDelay")) == 1, 3)
        time.sleep(0.05)
        assert conn1.sent("ACK") == [], "change_delay did not suppress auto-ACK"
        assert completed1 == [] and w1._active == {}
    finally:
        w1.close(timeout=3)

    # 2) move_to_delayed() followed by raising DelayedError must NOT send duplicate MoveToDelayed
    conn2 = ScriptedConnection([job("j2")])

    def delay_then_raise(j: Any) -> None:
        j.move_to_delayed(500)
        raise DelayedError("already moved", delay_ms=500)

    w2 = make_worker(conn2, delay_then_raise)
    w2.start()
    try:
        assert wait_until(lambda: len(conn2.sent("MoveToDelayed")) >= 1, 3)
        assert wait_until(lambda: w2._active == {}, 3)
        time.sleep(0.05)
        assert len(conn2.sent("MoveToDelayed")) == 1, conn2.sent("MoveToDelayed")
        assert conn2.sent("FAIL") == [] and conn2.sent("ACK") == []
    finally:
        w2.close(timeout=3)

    # 3) Manual transition followed by raising RuntimeError must NOT send FAIL or increment _failed
    for action, expected_cmd in (
        (lambda j: j.discard(), "Discard"),
        (lambda j: j.retry(), "MoveToWait"),
        (lambda j: j.change_delay(250), "ChangeDelay"),
        (lambda j: j.move_to_waiting_children(), "MoveToWaitingChildren"),
    ):
        conn3 = ScriptedConnection([job("j3")])
        failed3: List[str] = []

        def transition_and_raise(j: Any, a: Any = action) -> None:
            a(j)
            raise RuntimeError("abort after manual transition")

        w3 = make_worker(conn3, transition_and_raise)
        w3.on("failed", lambda j, _e: failed3.append(j.id))
        w3.start()
        try:
            assert wait_until(lambda: len(conn3.sent(expected_cmd)) == 1, 3)
            assert wait_until(lambda: w3._active == {}, 3)
            time.sleep(0.05)
            assert conn3.sent("FAIL") == [], f"{expected_cmd} + raise sent FAIL"
            assert failed3 == [] and w3._failed == 0
        finally:
            w3.close(timeout=3)


def test_register_stamps_exact_sent_generation_and_close_blocks_heartbeat_spawn() -> None:
    """Finding #7: _register() uses sent generation under lock; close(force=True) blocks heartbeat spawn."""
    # 1) Real Connection: concurrent reconnect right after gen-1 RegisterWorker must NOT stamp gen 2
    srv = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    srv.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    srv.bind(("127.0.0.1", 0))
    srv.listen(8)
    port = srv.getsockname()[1]
    stop_srv = threading.Event()
    reg_per_conn: List[int] = []
    peers: List[socket.socket] = []

    def serve() -> None:
        while not stop_srv.is_set():
            srv.settimeout(0.1)
            try:
                peer, _ = srv.accept()
            except TimeoutError:
                continue
            except OSError:
                return
            peers.append(peer)
            idx = len(reg_per_conn)
            reg_per_conn.append(0)

            def handle(p: socket.socket, conn_idx: int) -> None:
                buf = bytearray()
                try:
                    while True:
                        chunk = p.recv(4096)
                        if not chunk:
                            return
                        buf.extend(chunk)
                        while len(buf) >= 4:
                            (n,) = struct.unpack_from(">I", buf)
                            if len(buf) < 4 + n:
                                break
                            msg = msgpack.unpackb(bytes(buf[4 : 4 + n]), raw=False)
                            del buf[: 4 + n]
                            if msg["cmd"] == "RegisterWorker":
                                reg_per_conn[conn_idx] += 1
                            rep: Dict[str, Any] = {"ok": True, "reqId": msg["reqId"]}
                            if msg["cmd"] == "PULLB":
                                rep["jobs"], rep["tokens"] = [], []
                            p.sendall(_pack(msgpack.packb(rep, use_bin_type=True)))
                except OSError:
                    pass

            threading.Thread(target=handle, args=(peer, idx), daemon=True).start()

    threading.Thread(target=serve, daemon=True).start()

    class ReconnectAfterFirstRegConn(Connection):
        def __init__(self, *args: Any, **kwargs: Any) -> None:
            super().__init__(*args, **kwargs)
            self._bumped = False

        def _send(self, command: Dict[str, Any], *args: Any, **kwargs: Any) -> Dict[str, Any]:
            resp = super()._send(command, *args, **kwargs)
            if command.get("cmd") == "RegisterWorker" and not self._bumped:
                self._bumped = True
                self._teardown()
                self.connect()
            return resp

    conn = ReconnectAfterFirstRegConn(host="127.0.0.1", port=port, command_timeout=3.0)
    w = Worker("q", lambda _j: "ok", connection=conn, heartbeat_interval_s=0, autorun=False)
    try:
        assert hasattr(w, "_register_lock"), "Worker must initialize _register_lock"
        w._register()
        assert conn.generation == 2
        assert w._registered_generation == 1, w._registered_generation
        w._poll_once()
        assert w._registered_generation == 2 and reg_per_conn == [1, 1], reg_per_conn
    finally:
        w.close(timeout=2)
        conn.close()
        stop_srv.set()
        for p in peers:
            p.close()
        srv.close()

    # 2) close(force=True) racing with initial _register() must NOT clear _heartbeat_stop or spawn hb thread
    in_reg, release_reg = threading.Event(), threading.Event()

    class BlockingRegConn(ScriptedConnection):
        def call(self, command: Dict[str, Any], timeout: Optional[float] = None) -> Dict[str, Any]:
            if command["cmd"] == "RegisterWorker":
                in_reg.set()
                release_reg.wait(3)
            return super().call(command, timeout)

    conn2 = BlockingRegConn([])
    w2 = make_worker(conn2, heartbeat_interval_s=0.02)
    hb_entered: List[bool] = []
    orig_hb_loop = w2._heartbeat_loop
    w2._heartbeat_loop = lambda: (hb_entered.append(True), orig_hb_loop())[1]  # type: ignore[method-assign]
    w2.start()
    try:
        assert in_reg.wait(2)
        closer = threading.Thread(target=w2.close, kwargs={"timeout": 3.0, "force": True}, daemon=True)
        closer.start()
        assert wait_until(lambda: w2._stop.is_set(), 2)
        release_reg.set()
        closer.join(3)
        assert not closer.is_alive() and w2.is_closed()
        assert hb_entered == [], "heartbeat thread spawned despite close(force=True) during _register()"
    finally:
        release_reg.set()
        w2.close(timeout=2, force=True)
