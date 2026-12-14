"""Shared e2e harness: real-server fixture + tiny test runner."""

from __future__ import annotations

import logging
import os
import shutil
import socket
import subprocess
import sys
import tempfile
import threading
import time
import traceback
import uuid
from typing import Any, Callable, Dict, List, Optional, Tuple

sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))

REPO_ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), "..", "..", ".."))


def free_port() -> int:
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        return sock.getsockname()[1]


class Server:
    """Spawns `bun src/main.ts` on a random port; waits until accepting TCP."""

    def __init__(self, extra_env: Optional[Dict[str, str]] = None) -> None:
        self.port = free_port()
        self.data_dir = tempfile.mkdtemp(prefix="bunqueue-e2e-")
        self.proc: Optional[subprocess.Popen] = None
        self.extra_env = extra_env or {}

    def start(self) -> "Server":
        env = {
            **os.environ,
            "TCP_PORT": str(self.port),
            "HTTP_PORT": str(free_port()),
            "BUNQUEUE_DATA_PATH": os.path.join(self.data_dir, "bunq.db"),
            **self.extra_env,
        }
        self.proc = subprocess.Popen(
            ["bun", "src/main.ts"],
            cwd=REPO_ROOT,
            env=env,
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
        )
        deadline = time.time() + 15
        while time.time() < deadline:
            if self.proc.poll() is not None:
                break
            try:
                with socket.create_connection(("127.0.0.1", self.port), timeout=0.5):
                    return self
            except OSError:
                time.sleep(0.1)
        self.stop()  # don't leak the spawned process on startup timeout
        raise RuntimeError("bunqueue server did not start within 15s")

    def stop(self) -> None:
        if self.proc is not None:
            self.proc.terminate()
            try:
                self.proc.wait(timeout=10)
            except subprocess.TimeoutExpired:
                self.proc.kill()
                try:
                    self.proc.wait(timeout=5)
                except subprocess.TimeoutExpired:
                    pass
            self.proc = None
        shutil.rmtree(self.data_dir, ignore_errors=True)


# ------------------------------------------------------------------ registry

TESTS: List[Tuple[str, Callable[[Server], None]]] = []


def test(fn: Callable[[Server], None]) -> Callable[[Server], None]:
    TESTS.append((f"{fn.__module__}.{fn.__name__}", fn))
    return fn


def unique_name(prefix: str) -> str:
    return f"{prefix}-{uuid.uuid4().hex[:8]}"


def wait_until(predicate: Callable[[], bool], timeout: float = 15.0, interval: float = 0.1) -> bool:
    deadline = time.time() + timeout
    while time.time() < deadline:
        if predicate():
            return True
        time.sleep(interval)
    return False


def run_registered(server: Server) -> int:
    failed = 0
    for name, fn in TESTS:
        started = time.monotonic()
        try:
            fn(server)
            duration_ms = (time.monotonic() - started) * 1000
            print(f"PASS {name} ({duration_ms:.1f}ms)")
        except Exception:  # noqa: BLE001
            failed += 1
            duration_ms = (time.monotonic() - started) * 1000
            print(f"FAIL {name} ({duration_ms:.1f}ms)")
            traceback.print_exc()
    return failed


class LogCapture(logging.Handler):
    """Collects every record of the ``bunqueue`` logger while active."""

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

    def __enter__(self) -> "LogCapture":
        self._logger.addHandler(self)
        self._logger.setLevel(logging.DEBUG)
        return self

    def __exit__(self, *exc: Any) -> None:
        self._logger.removeHandler(self)
        self._logger.setLevel(self._previous_level)


def run_blocking(worker: Any, timeout: float = 5.0) -> Optional[BaseException]:
    """Run ``worker.run()`` in a helper thread and return what it raised."""
    outcome: List[BaseException] = []

    def target() -> None:
        try:
            worker.run()
        except BaseException as exc:  # noqa: BLE001 - reported to the caller
            outcome.append(exc)

    thread = threading.Thread(target=target, daemon=True)
    thread.start()
    thread.join(timeout)
    if thread.is_alive():
        worker._stop.set()
        thread.join(timeout)
        raise AssertionError("run() kept looping instead of ending")
    return outcome[0] if outcome else None


def run_module(module: Any) -> "tuple[int, int]":
    """Standalone runner (for ``run_e2e.py``): returns (total, failed)."""
    tests = [(name, fn) for name, fn in sorted(vars(module).items()) if name.startswith("test_")]
    failed = 0
    for name, fn in tests:
        started = time.monotonic()
        try:
            fn()
            print(f"PASS {module.__name__}.{name} ({(time.monotonic() - started) * 1000:.1f}ms)")
        except Exception:  # noqa: BLE001
            failed += 1
            print(f"FAIL {module.__name__}.{name}")
            traceback.print_exc()
    return len(tests), failed
