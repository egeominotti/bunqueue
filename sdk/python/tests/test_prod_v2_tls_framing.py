"""RED->GREEN regressions for TLS safety, MessagePack pre-validation, and frame teardown."""

from __future__ import annotations

import shutil
import socket
import ssl
import struct
import subprocess
import tempfile
import threading
import time
from concurrent.futures import Future, ThreadPoolExecutor
from pathlib import Path
from typing import Any, List

import msgpack

from bunqueue import Connection, ConnectionClosedError
from bunqueue.transport import decode_frame, shutdown_socket
from bunqueue.wire import _build_ssl_context


def _raises(exc_type: Any, fn: Any, match: str = "") -> None:
    try:
        fn()
    except exc_type as exc:
        if match and match not in str(exc):
            raise AssertionError(f"{match!r} not in {str(exc)!r}") from exc
        return
    raise AssertionError(f"expected {exc_type}")


def _pack(payload: bytes) -> bytes:
    return struct.pack(">I", len(payload)) + payload


def _make_self_signed_cert(tmp_dir: str) -> tuple[str, str]:
    cert = str(Path(tmp_dir) / "cert.pem")
    key = str(Path(tmp_dir) / "key.pem")
    subprocess.run(
        [
            "openssl", "req", "-x509", "-newkey", "rsa:2048",
            "-keyout", key, "-out", cert, "-days", "1", "-nodes",
            "-subj", "/CN=localhost",
            "-addext", "subjectAltName=IP:127.0.0.1,DNS:localhost",
        ],
        check=True,
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
    )
    return cert, key


def test_build_ssl_context_enforces_tls12_and_validates_options() -> None:
    ctx_true = _build_ssl_context(True, "localhost")
    assert ctx_true is not None and ctx_true.minimum_version == ssl.TLSVersion.TLSv1_2
    ctx_dict = _build_ssl_context({"verify": False}, "localhost")
    assert ctx_dict is not None and ctx_dict.minimum_version == ssl.TLSVersion.TLSv1_2
    assert ctx_dict.verify_mode == ssl.CERT_NONE
    _raises(ValueError, lambda: _build_ssl_context({"cafile": "/tmp/x.pem"}, "localhost"), "unknown")
    for bad in ("yes", 1, ["ca"]):
        _raises(TypeError, lambda b=bad: _build_ssl_context(b, "localhost"))  # type: ignore[arg-type]
    _raises(TypeError, lambda: _build_ssl_context({"verify": "no"}, "localhost"))
    _raises(TypeError, lambda: _build_ssl_context({"ca_file": 123}, "localhost"))


def test_shutdown_socket_preserves_sslobj_no_plaintext_leak() -> None:
    if not shutil.which("openssl"):
        return
    with tempfile.TemporaryDirectory() as tmp:
        cert, key = _make_self_signed_cert(tmp)
        srv_ctx = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
        srv_ctx.load_cert_chain(certfile=cert, keyfile=key)
        cli_ctx = ssl.create_default_context(cafile=cert)
        a, b = socket.socketpair()
        srv_err: List[BaseException] = []
        srv_ssl: List[ssl.SSLSocket] = []

        def accept_tls() -> None:
            try:
                srv_ssl.append(srv_ctx.wrap_socket(a, server_side=True))
            except BaseException as exc:  # noqa: BLE001
                srv_err.append(exc)

        t = threading.Thread(target=accept_tls, daemon=True)
        t.start()
        cli = cli_ctx.wrap_socket(b, server_hostname="localhost")
        t.join(3)
        assert not srv_err and srv_ssl
        try:
            shutdown_socket(cli)
            # CPython SSLSocket.shutdown() sets _sslobj = None and turns send() into plaintext!
            assert getattr(cli, "_sslobj", None) is not None, "SSLSocket._sslobj cleared (plaintext leak risk)"
        finally:
            cli.close()
            srv_ssl[0].close()


def test_concurrent_tls_read_write_stress_and_clean_teardown() -> None:
    if not shutil.which("openssl"):
        return
    with tempfile.TemporaryDirectory() as tmp:
        cert, key = _make_self_signed_cert(tmp)
        srv_ctx = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
        srv_ctx.load_cert_chain(certfile=cert, keyfile=key)
        listener = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        listener.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        listener.bind(("127.0.0.1", 0))
        listener.listen(4)
        port = listener.getsockname()[1]
        stop_srv = threading.Event()

        def tls_echo_server() -> None:
            while not stop_srv.is_set():
                listener.settimeout(0.2)
                try:
                    raw_peer, _ = listener.accept()
                except TimeoutError:
                    continue
                except OSError:
                    return
                try:
                    peer = srv_ctx.wrap_socket(raw_peer, server_side=True)
                except OSError:
                    raw_peer.close()
                    continue
                buf = bytearray()
                try:
                    while True:
                        chunk = peer.recv(65536)
                        if not chunk:
                            break
                        buf.extend(chunk)
                        while len(buf) >= 4:
                            (n,) = struct.unpack_from(">I", buf)
                            if len(buf) < 4 + n:
                                break
                            req = msgpack.unpackb(bytes(buf[4 : 4 + n]), raw=False)
                            del buf[: 4 + n]
                            rep = msgpack.packb(
                                {"ok": True, "reqId": req["reqId"], "echo": req.get("seq")},
                                use_bin_type=True,
                            )
                            peer.sendall(_pack(rep))
                except OSError:
                    pass
                finally:
                    peer.close()

        t_srv = threading.Thread(target=tls_echo_server, daemon=True)
        t_srv.start()
        crashes: List[BaseException] = []
        prev_hook = threading.excepthook
        threading.excepthook = lambda args: crashes.append(args.exc_value)
        conn = Connection(
            host="127.0.0.1", port=port, tls={"ca_file": cert}, command_timeout=5.0
        )
        try:
            conn.connect()
            with ThreadPoolExecutor(max_workers=8) as pool:
                futs = [
                    pool.submit(conn.call, {"cmd": "Ping", "seq": i, "pad": "x" * 2048})
                    for i in range(120)
                ]
                results = [f.result(timeout=10) for f in futs]
            assert sorted(r["echo"] for r in results) == list(range(120))
            conn.close()
            time.sleep(0.05)
            assert not crashes, f"reader/TLS thread crashed: {crashes}"
        finally:
            threading.excepthook = prev_hook
            stop_srv.set()
            conn.close()
            listener.close()
            t_srv.join(3)


def test_malformed_zero_nil_nonmap_and_amplification_frames_tear_down() -> None:
    from bunqueue.msgpack_validate import MAX_MSGPACK_DEPTH, validate_msgpack_frame

    # Zero-length frame must tear down the stream
    a, b = socket.socketpair()
    conn = Connection(command_timeout=2.0)
    conn._sock = a
    conn._connected = True
    conn._generation = 1
    fut: Future = Future()
    conn._pending["1"] = fut
    conn._pending_gen["1"] = 0
    reader = threading.Thread(target=conn._read_loop, args=(a, 0), daemon=True)
    reader.start()
    try:
        b.sendall(struct.pack(">I", 0))
        res = fut.result(timeout=2)
        assert isinstance(res, ConnectionClosedError)
        reader.join(2)
        assert not reader.is_alive() and not conn.connected
    finally:
        b.close()
        conn.close()

    # Nil (0xc0), non-map array, malformed msgpack, trailing bytes, non-event missing reqId
    for bad_frame in (
        b"\xc0",
        msgpack.packb([1, 2, 3]),
        msgpack.packb("not-a-map"),
        b"\xc1",
        b"\x81\xa1a",  # truncated map
        msgpack.packb({"ok": True, "reqId": "1"}) + b"\x00",  # trailing garbage
        msgpack.packb({"ok": True}),  # missing reqId and not event
    ):
        _raises(ConnectionClosedError, lambda f=bad_frame: conn._dispatch(f))

    # Valid server-push event envelope is skipped without raising
    conn._dispatch(msgpack.packb({"type": "event", "event": "ping"}))

    # Depth bomb (> MAX_MSGPACK_DEPTH) and container amplification bomb rejected before unpackb
    deep = b"\x81\xa1a" * (MAX_MSGPACK_DEPTH + 5) + b"\x01"
    _raises((ValueError, ConnectionClosedError), lambda: decode_frame(deep))

    # 100k empty dicts in an array inside a map: 100 KB wire -> ~24 MB RAM amplification
    amp_payload = b"\x81\xa1x\xdd" + struct.pack(">I", 100_000) + (b"\x80" * 100_000)
    _raises(ValueError, lambda: validate_msgpack_frame(amp_payload))
    _raises(ConnectionClosedError, lambda: decode_frame(amp_payload))

    # Truncated container declaration claiming 10M items in 10 bytes
    fake_huge = b"\x81\xa1x\xdd" + struct.pack(">I", 10_000_000)
    _raises(ValueError, lambda: validate_msgpack_frame(fake_huge))
