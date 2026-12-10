"""Hot-path parity and order-independent job_options regressions."""

from __future__ import annotations

import socket
import struct
from typing import Any, Callable, Dict, List

import msgpack

from bunqueue import EventEmitter, SerializationError
from bunqueue.msgpack_validate import MAX_MSGPACK_DEPTH, validate_msgpack_frame
from bunqueue.options import job_options
from bunqueue.transport import _set_send_timeout, send_all_bounded
from bunqueue.wire import _js_safe


def _raises(exc_type: Any, fn: Callable[[], Any], match: str = "") -> None:
    try:
        fn()
    except exc_type as exc:
        if match and match not in str(exc):
            raise AssertionError(f"expected {match!r} in {str(exc)!r}") from exc
        return
    raise AssertionError(f"expected {exc_type}")


def test_hotpath_parity_js_safe_msgpack_options_and_sndtimeo_cache() -> None:
    """Verify _js_safe path errors, msgpack UTF-8/bounds, job_options(None), and SO_SNDTIMEO cache."""
    _raises(
        SerializationError,
        lambda: _js_safe({"items": ["ok", 42, {"bad": 2**53 + 1}]}, _path="payload"),
        "payload.items[2].bad",
    )
    _raises(
        SerializationError,
        lambda: _js_safe({"payload": {"items": [0, {7: "bad-key"}]}}),
        "map key at $.payload.items[1] must be a string",
    )
    cyc: Dict[str, Any] = {}
    cyc["self"] = cyc
    _raises(SerializationError, lambda: _js_safe({"wrap": [cyc]}), "cyclic container at $.wrap[0].self")
    shared = [1, "two", True, None, 3.25, 2**40]
    norm = _js_safe({"a": shared, "b": (shared,)})
    assert norm["a"][5] == float(2**40) and norm["b"][0][2] is True and norm["a"][0] == 1

    valid = msgpack.packb({"s": " café ", "bin": b"\xff\xfe\x00", "arr": [1, -2, True, None]}, use_bin_type=True)
    validate_msgpack_frame(valid)
    _raises(ValueError, lambda: validate_msgpack_frame(b"\x81\xa1k\xa2\xff\xfe"))
    _raises(ValueError, lambda: validate_msgpack_frame(b"\x81\xa1k\xd9\x02\xc3\x28"))
    _raises(ValueError, lambda: validate_msgpack_frame(b"\x81\xa1a" * (MAX_MSGPACK_DEPTH + 2) + b"\x01"))
    _raises(ValueError, lambda: validate_msgpack_frame(msgpack.packb({"a": [1, 2, 3]}), max_elements=3))
    _raises(ValueError, lambda: validate_msgpack_frame(msgpack.packb({"a": {"b": {}}}), max_containers=2))
    _raises(ValueError, lambda: validate_msgpack_frame(b"\x81\xa3abc"))

    assert job_options(None) == {}  # type: ignore[arg-type]
    assert job_options() == {}
    assert job_options(priority=3, weight=1, attempts=2) == {"priority": 3, "maxAttempts": 2}
    emitter = EventEmitter()
    emitter.emit("unwatched", 1, 2, 3)

    calls: List[bytes] = []

    class TrackingSock(socket.socket):
        def setsockopt(self, level: int, optname: int, value: Any, *extra: Any) -> None:
            if level == socket.SOL_SOCKET and optname == getattr(socket, "SO_SNDTIMEO", -1):
                calls.append(bytes(value))
            super().setsockopt(level, optname, value, *extra)

    s1 = TrackingSock(socket.AF_INET, socket.SOCK_STREAM)
    try:
        _set_send_timeout(s1, 5.0)
        _set_send_timeout(s1, 5.0)
        _set_send_timeout(s1, 4.9999)
        assert len(calls) == 1, f"expected 1 setsockopt for unchanged 5.0s timeout, got {len(calls)}"
        _set_send_timeout(s1, 2.0)
        assert len(calls) == 2, f"expected setsockopt update on changed timeout, got {len(calls)}"
    finally:
        s1.close()

    a, b = socket.socketpair()
    frame = struct.pack(">I", 2) + b"{}"
    try:
        send_all_bounded(a, frame, 5.0)
        tracked = TrackingSock(a.family, a.type, a.proto, fileno=socket.dup(a.fileno()))
        calls.clear()
        try:
            for _ in range(3):
                send_all_bounded(tracked, frame, 5.0)
            assert len(calls) == 1, f"expected 1 SO_SNDTIMEO setsockopt across 3 frames, got {len(calls)}"
        finally:
            tracked.close()
    finally:
        a.close()
        b.close()


def test_job_options_unique_key_and_deduplication_are_order_independent() -> None:
    """job_options() must produce identical wire output regardless of kwarg/dict key order."""
    # Empty unique_key + deduplication.id -> deduplication.id wins regardless of order
    a = job_options(deduplication={"id": "d1", "ttl": 1000}, unique_key="")
    b = job_options(unique_key="", deduplication={"id": "d1", "ttl": 1000})
    assert a == {"uniqueKey": "d1", "dedup": {"ttl": 1000}}
    assert a == b

    # Dict argument orders also match
    c = job_options({"deduplication": {"id": "d1", "ttl": 1000}, "unique_key": ""})
    d = job_options({"unique_key": "", "deduplication": {"id": "d1", "ttl": 1000}})
    assert c == d == a

    # Explicit non-empty unique_key takes precedence over deduplication.id in both orders
    e = job_options(deduplication={"id": "d1", "ttl": 1000}, unique_key="u1")
    f = job_options(unique_key="u1", deduplication={"id": "d1", "ttl": 1000})
    assert e == {"uniqueKey": "u1", "dedup": {"ttl": 1000}}
    assert e == f

    # Empty unique_key with deduplication lacking id omits uniqueKey in both orders (matches pre-refactor)
    g = job_options(deduplication={"ttl": 1000}, unique_key="")
    h = job_options(unique_key="", deduplication={"ttl": 1000})
    assert g == {"dedup": {"ttl": 1000}}
    assert g == h

    # Empty unique_key alone still passes through as ""
    assert job_options(unique_key="") == {"uniqueKey": ""}
