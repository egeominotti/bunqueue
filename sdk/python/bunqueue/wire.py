"""Wire-level helpers: payload compaction, JS-safe numbers, TLS contexts."""

from __future__ import annotations

import ssl
from typing import Any, Dict, Optional, Sequence, Union

from .errors import SerializationError

PROTOCOL_VERSION = 3
MAX_FRAME_SIZE = 64 * 1024 * 1024  # mirror server-side limit

TlsOption = Union[bool, ssl.SSLContext, Dict[str, Any], None]


def _compact(command: Dict[str, Any], keep: Sequence[str] = ()) -> Dict[str, Any]:
    """Drop None-valued keys so the msgpack frame stays minimal."""
    if not keep:
        return {k: v for k, v in command.items() if v is not None}
    return {k: v for k, v in command.items() if v is not None or k in keep}


# msgpackr (server side) decodes int64/uint64 as BigInt, which crashes JS
# arithmetic (e.g. `now - startedAt`). JS clients never hit this because large
# Numbers serialize as float64. Mirror that: encode ints outside the int32
# range as float64 only when exact (|v| <= 2^53); reject larger integers.
_INT32_MIN, _INT32_MAX = -(2**31), 2**31 - 1
_JS_MAX_SAFE_INT = 2**53


def _js_safe(
    value: Any,
    _active: Optional[set[int]] = None,
    _path: str = "$",
) -> Any:
    """Normalize a command for msgpackr without silently changing map keys.

    Only containers on the active recursion path are tracked. Reusing the same
    list or map in two independent branches is valid, while an actual cycle is
    rejected before msgpack serialization or socket writes.
    """
    if isinstance(value, bool):
        return value
    if isinstance(value, int) and not (_INT32_MIN <= value <= _INT32_MAX):
        if abs(value) > _JS_MAX_SAFE_INT:
            raise SerializationError(f"integer at {_path} exceeds float64 safe precision (2**53)")
        return float(value)
    if _active is None:
        _active = set()
    if isinstance(value, dict):
        identity = id(value)
        if identity in _active:
            raise SerializationError(f"cyclic container at {_path}")
        _active.add(identity)
        try:
            normalized = {}
            for key, item in value.items():
                if not isinstance(key, str):
                    raise SerializationError(f"map key at {_path} must be a string")
                normalized[key] = _js_safe(item, _active, f"{_path}.{key}")
            return normalized
        finally:
            _active.remove(identity)
    if isinstance(value, list):
        identity = id(value)
        if identity in _active:
            raise SerializationError(f"cyclic container at {_path}")
        _active.add(identity)
        try:
            return [_js_safe(item, _active, f"{_path}[{index}]") for index, item in enumerate(value)]
        finally:
            _active.remove(identity)
    if isinstance(value, tuple):
        identity = id(value)
        if identity in _active:
            raise SerializationError(f"cyclic container at {_path}")
        _active.add(identity)
        try:
            return tuple(
                _js_safe(item, _active, f"{_path}[{index}]")
                for index, item in enumerate(value)
            )
        finally:
            _active.remove(identity)
    return value


_TLS_DICT_KEYS = frozenset({"ca_file", "verify"})


def _build_ssl_context(tls: TlsOption, host: str) -> Optional[ssl.SSLContext]:
    del host
    if tls is None or tls is False:
        return None
    if isinstance(tls, ssl.SSLContext):
        return tls
    if tls is True:
        ctx = ssl.create_default_context()
        ctx.minimum_version = ssl.TLSVersion.TLSv1_2
        return ctx
    if isinstance(tls, dict):
        unknown = sorted(set(tls) - _TLS_DICT_KEYS)
        if unknown:
            raise ValueError(f"unknown tls option(s): {', '.join(unknown)}")
        ca_file = tls.get("ca_file")
        if ca_file is not None and not isinstance(ca_file, str):
            raise TypeError("tls.ca_file must be a string")
        verify = tls.get("verify", True)
        if not isinstance(verify, bool):
            raise TypeError("tls.verify must be a bool")
        ctx = ssl.create_default_context(cafile=ca_file) if ca_file else ssl.create_default_context()
        ctx.minimum_version = ssl.TLSVersion.TLSv1_2
        if verify is False:
            ctx.check_hostname = False
            ctx.verify_mode = ssl.CERT_NONE
        return ctx
    raise TypeError(
        f"tls must be a bool, dict, ssl.SSLContext, or None (got {type(tls).__name__})"
    )
