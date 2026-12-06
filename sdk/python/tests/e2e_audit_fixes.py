"""Audit-fix repro suite entrypoint: registers 0.1.1/0.1.2 shared-server tests
and runs standalone audit checks (dedicated fixtures)."""

from __future__ import annotations

import socket
import threading
from concurrent.futures import ThreadPoolExecutor

import e2e_audit_011  # noqa: F401 - registers 0.1.1 shared-server @test cases
import e2e_audit_012  # noqa: F401 - registers 0.1.2 shared-server @test cases
from harness import Server, unique_name

from bunqueue import Connection, Queue
from bunqueue.errors import BunqueueError


def _blackhole() -> tuple[socket.socket, int]:
    """A listener that accepts connections then never replies (half-open sim)."""
    srv = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    srv.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    srv.bind(("127.0.0.1", 0))
    srv.listen(8)
    port = srv.getsockname()[1]
    accepted: list = []

    def accept_loop() -> None:
        while True:
            try:
                conn, _ = srv.accept()
                accepted.append(conn)
            except OSError:
                return

    threading.Thread(target=accept_loop, daemon=True).start()
    return srv, port


def run_h2_timeout_teardown() -> int:
    """After repeated command timeouts on a dead link the connection tears down."""
    srv, port = _blackhole()
    conn = Connection(host="127.0.0.1", port=port, command_timeout=0.3)
    try:
        for _ in range(conn._max_command_timeouts):
            try:
                conn.call({"cmd": "Ping"})
            except BunqueueError:
                pass
        assert not conn.connected, "connection must tear down after repeated timeouts"
        print("PASS e2e_audit_fixes.h2_timeout_teardown")
        return 0
    except Exception as exc:  # noqa: BLE001
        print(f"FAIL e2e_audit_fixes.h2_timeout_teardown: {exc}")
        return 1
    finally:
        conn.close()
        srv.close()


def run_h3_auth_race() -> int:
    """Concurrent commands at boot on a shared tokened connection never race Auth."""
    server = Server(extra_env={"AUTH_TOKENS": "secret-token"}).start()
    failed = 0
    try:
        for attempt in range(5):
            q = Queue(unique_name("h3"), port=server.port, token="secret-token")
            errors: list[str] = []

            def do_add(i: int, queue: Queue = q, sink: list = errors) -> None:
                try:
                    queue.add("t", {"i": i})
                except Exception as exc:  # noqa: BLE001
                    sink.append(str(exc))

            with ThreadPoolExecutor(max_workers=40) as ex:
                list(ex.map(do_add, range(40)))
            q.close()
            if errors:
                failed += 1
                print(f"FAIL e2e_audit_fixes.h3_auth_race (attempt {attempt}): {errors[:2]}")
                break
        if not failed:
            print("PASS e2e_audit_fixes.h3_auth_race")
    finally:
        server.stop()
    return failed


def run_m3_cron_option_mapping() -> int:
    """Cron job-option template maps snake->camel (attempts->maxAttempts, etc.)."""
    try:
        from bunqueue.options import build_cron_job_options

        out = build_cron_job_options(
            {
                "attempts": 5,
                "backoff": 2000,
                "timeout": 60000,
                "delay": 100,
                "stall_timeout": 1000,
                "remove_on_complete": True,
                "remove_on_fail": False,
            }
        )
        assert out is not None
        assert out["maxAttempts"] == 5 and out["backoff"] == 2000
        assert out["timeout"] == 60000 and out["delay"] == 100
        assert out["stallTimeout"] == 1000
        assert out["removeOnComplete"] is True and out["removeOnFail"] is False
        assert "attempts" not in out and "stall_timeout" not in out
        assert build_cron_job_options(None) is None
        assert build_cron_job_options({}) is None
        print("PASS e2e_audit_fixes.m3_cron_option_mapping")
        return 0
    except Exception as exc:  # noqa: BLE001
        print(f"FAIL e2e_audit_fixes.m3_cron_option_mapping: {exc}")
        return 1


def run_standalone_audit_tests() -> int:
    """Run audit tests that need their own fixtures (not the shared server)."""
    failed = 0
    failed += run_m3_cron_option_mapping()
    failed += run_h2_timeout_teardown()
    failed += run_h3_auth_race()
    return failed
