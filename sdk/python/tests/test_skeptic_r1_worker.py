"""RED->GREEN regressions for Skeptic R1 worker findings (#6 transitions, #7 register/hb)."""

from __future__ import annotations

import threading
import time
from typing import Any, Dict, List

from bunqueue import Connection, DelayedError, Queue, Worker
from tests.harness import wait_until
from tests.real_tcp_proxy import RealTcpProxy, shared_server, unique_queue


def _sent(proxy: RealTcpProxy, cmd: str) -> List[Dict[str, Any]]:
    with proxy._lock:
        return [c for c in proxy.commands if c.get("cmd") == cmd]


def test_manual_transitions_change_delay_and_raise_suppress_double_settle() -> None:
    """Finding #6: change_delay suppresses auto-ACK; raising after manual transition suppresses MoveToDelayed/FAIL."""
    srv = shared_server()

    # 1) job.change_delay() suppresses auto-ACK
    qname1 = unique_queue("r1-cd")
    with RealTcpProxy(srv.port) as proxy1:
        q1 = Queue(qname1, host="127.0.0.1", port=srv.port)
        completed1: List[str] = []
        w1 = Worker(
            qname1,
            lambda j: (j.change_delay(500), "ok")[1],
            host="127.0.0.1",
            port=proxy1.port,
            concurrency=1,
            poll_timeout_ms=50,
            heartbeat_interval_s=0,
            autorun=False,
        )
        w1.on("completed", lambda j, _r: completed1.append(j.id))
        try:
            q1.add("j1", {"x": 1})
            w1.start()
            assert wait_until(lambda: len(_sent(proxy1, "ChangeDelay")) == 1, timeout=5.0, interval=0.01)
            assert wait_until(lambda: w1._active == {}, timeout=3.0, interval=0.01)
            time.sleep(0.05)
            assert _sent(proxy1, "ACK") == [], "change_delay did not suppress auto-ACK"
            assert completed1 == [] and w1._active == {}
        finally:
            w1.close(timeout=3)
            q1.close()

    # 2) move_to_delayed() followed by raising DelayedError must NOT send duplicate MoveToDelayed
    qname2 = unique_queue("r1-mtd")

    def delay_then_raise(j: Any) -> None:
        j.move_to_delayed(5000)
        raise DelayedError("already moved", delay_ms=5000)

    with RealTcpProxy(srv.port) as proxy2:
        q2 = Queue(qname2, host="127.0.0.1", port=srv.port)
        w2 = Worker(
            qname2,
            delay_then_raise,
            host="127.0.0.1",
            port=proxy2.port,
            concurrency=1,
            poll_timeout_ms=50,
            heartbeat_interval_s=0,
            autorun=False,
        )
        try:
            q2.add("j2", {"x": 2})
            w2.start()
            assert wait_until(lambda: len(_sent(proxy2, "MoveToDelayed")) >= 1, timeout=5.0, interval=0.01)
            assert wait_until(lambda: w2._active == {}, timeout=3.0, interval=0.01)
            time.sleep(0.05)
            assert len(_sent(proxy2, "MoveToDelayed")) == 1, _sent(proxy2, "MoveToDelayed")
            assert _sent(proxy2, "FAIL") == [] and _sent(proxy2, "ACK") == []
        finally:
            w2.close(timeout=3)
            q2.close()

    # 3) Manual transition followed by raising RuntimeError must NOT send FAIL or increment _failed
    for action, expected_cmd in (
        (lambda j: j.discard(), "Discard"),
        (lambda j: j.retry(), "MoveToWait"),
        (lambda j: j.change_delay(5000), "ChangeDelay"),
        (lambda j: j.move_to_waiting_children(), "MoveToWaitingChildren"),
    ):
        qname3 = unique_queue(f"r1-raise-{expected_cmd.lower()}")
        with RealTcpProxy(srv.port) as proxy3:
            q3 = Queue(qname3, host="127.0.0.1", port=srv.port)
            failed3: List[str] = []
            w3_ref: List[Worker] = []

            def transition_and_raise(j: Any, a: Any = action) -> None:
                w3_ref[0].pause()
                a(j)
                raise RuntimeError("abort after manual transition")

            w3 = Worker(
                qname3,
                transition_and_raise,
                host="127.0.0.1",
                port=proxy3.port,
                concurrency=1,
                poll_timeout_ms=50,
                heartbeat_interval_s=0,
                autorun=False,
            )
            w3_ref.append(w3)
            w3.on("failed", lambda j, _e: failed3.append(j.id))
            try:
                q3.add("j3", {"x": 3})
                w3.start()
                assert wait_until(lambda: len(_sent(proxy3, expected_cmd)) == 1, timeout=5.0, interval=0.01)
                assert wait_until(lambda: w3._active == {}, timeout=3.0, interval=0.01)
                time.sleep(0.05)
                assert _sent(proxy3, "FAIL") == [], f"{expected_cmd} + raise sent FAIL"
                assert failed3 == [] and w3._failed == 0
            finally:
                w3.close(timeout=3)
                q3.close()


def test_register_stamps_exact_sent_generation_and_close_blocks_heartbeat_spawn() -> None:
    """Finding #7: _register() uses sent generation under lock; close(force=True) blocks heartbeat spawn."""
    srv = shared_server()

    # 1) Real Connection: concurrent reconnect right after gen-1 RegisterWorker must NOT stamp gen 2.
    # Trigger teardown+reconnect inside the official on_telemetry callback fired before _send() returns.
    bumped = {"done": False}
    conn_ref: List[Connection] = []

    def on_telemetry(ev: Dict[str, Any]) -> None:
        if ev.get("type") == "command" and ev.get("cmd") == "RegisterWorker" and not bumped["done"]:
            bumped["done"] = True
            c = conn_ref[0]
            c._teardown()
            c.connect()

    with RealTcpProxy(srv.port) as proxy:
        conn = Connection(
            host="127.0.0.1", port=proxy.port, command_timeout=3.0, on_telemetry=on_telemetry
        )
        conn_ref.append(conn)
        w = Worker(
            unique_queue("r1-gen"),
            lambda _j: "ok",
            connection=conn,
            poll_timeout_ms=50,
            heartbeat_interval_s=0,
            autorun=False,
        )
        try:
            assert hasattr(w, "_register_lock"), "Worker must initialize _register_lock"
            w._register()
            assert conn.generation == 2
            assert w._registered_generation == 1, w._registered_generation
            w._poll_once()
            assert w._registered_generation == 2
            assert len(_sent(proxy, "RegisterWorker")) == 2
        finally:
            w.close(timeout=2)
            conn.close()

    # 2) close(force=True) racing with initial _register() must NOT clear _heartbeat_stop or spawn hb thread
    in_reg, release_reg = threading.Event(), threading.Event()

    def on_reg_request(cmd: str, _payload: Dict[str, Any]) -> str:
        if cmd == "RegisterWorker":
            in_reg.set()
            release_reg.wait(3)
        return "forward"

    with RealTcpProxy(srv.port, on_request=on_reg_request) as proxy2:
        w2 = Worker(
            unique_queue("r1-hb-race"),
            lambda _j: "ok",
            host="127.0.0.1",
            port=proxy2.port,
            concurrency=1,
            poll_timeout_ms=50,
            heartbeat_interval_s=0.02,
            autorun=False,
        )
        try:
            w2.start()
            assert in_reg.wait(3)
            closer = threading.Thread(target=w2.close, kwargs={"timeout": 3.0, "force": True}, daemon=True)
            closer.start()
            assert wait_until(lambda: w2._stop.is_set(), timeout=2.0, interval=0.01)
            release_reg.set()
            closer.join(3)
            assert not closer.is_alive() and w2.is_closed()
            assert w2._heartbeat_thread is None and w2._heartbeat_stop.is_set()
            assert _sent(proxy2, "Heartbeat") == [], "heartbeat spawned despite close(force=True) during _register()"
        finally:
            release_reg.set()
            w2.close(timeout=2, force=True)
