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


class _JsSafePathError(Exception):
    __slots__ = ("template", "parts")

    def __init__(self, template: str) -> None:
        self.template = template
        self.parts: list[str] = []


def _norm_js(value: Any, active: Optional[set[int]]) -> Any:
    t = type(value)
    if t is str or value is None or t is bool or t is float or t is bytes:
        return value
    if t is int:
        if _INT32_MIN <= value <= _INT32_MAX:
            return value
        if -_JS_MAX_SAFE_INT <= value <= _JS_MAX_SAFE_INT:
            return float(value)
        raise _JsSafePathError("integer at {path} exceeds float64 safe precision (2**53)")
    if t is dict or isinstance(value, dict):
        identity = id(value)
        if active is None:
            active = {identity}
        elif identity in active:
            raise _JsSafePathError("cyclic container at {path}")
        else:
            active.add(identity)
        try:
            normalized: Dict[str, Any] = {}
            for key, item in value.items():
                if type(key) is not str and not isinstance(key, str):
                    raise _JsSafePathError("map key at {path} must be a string")
                it = type(item)
                if it is str or item is None or it is bool or it is float or it is bytes:
                    normalized[key] = item
                elif it is int and _INT32_MIN <= item <= _INT32_MAX:
                    normalized[key] = item
                else:
                    try:
                        normalized[key] = _norm_js(item, active)
                    except _JsSafePathError as err:
                        err.parts.append(f".{key}")
                        raise
            return normalized
        finally:
            active.remove(identity)
    if t is list or isinstance(value, list):
        identity = id(value)
        if active is None:
            active = {identity}
        elif identity in active:
            raise _JsSafePathError("cyclic container at {path}")
        else:
            active.add(identity)
        try:
            out: list[Any] = []
            append = out.append
            for index, item in enumerate(value):
                it = type(item)
                if it is str or item is None or it is bool or it is float or it is bytes:
                    append(item)
                elif it is int and _INT32_MIN <= item <= _INT32_MAX:
                    append(item)
                else:
                    try:
                        append(_norm_js(item, active))
                    except _JsSafePathError as err:
                        err.parts.append(f"[{index}]")
                        raise
            return out
        finally:
            active.remove(identity)
    if t is tuple or isinstance(value, tuple):
        identity = id(value)
        if active is None:
            active = {identity}
        elif identity in active:
            raise _JsSafePathError("cyclic container at {path}")
        else:
            active.add(identity)
        try:
            out_t: list[Any] = []
            append_t = out_t.append
            for index, item in enumerate(value):
                try:
                    append_t(_norm_js(item, active))
                except _JsSafePathError as err:
                    err.parts.append(f"[{index}]")
                    raise
            return tuple(out_t)
        finally:
            active.remove(identity)
    if isinstance(value, int):
        if _INT32_MIN <= value <= _INT32_MAX:
            return value
        if -_JS_MAX_SAFE_INT <= value <= _JS_MAX_SAFE_INT:
            return float(value)
        raise _JsSafePathError("integer at {path} exceeds float64 safe precision (2**53)")
    return value


def _js_safe(
    value: Any,
    _active: Optional[set[int]] = None,
    _path: str = "$",
) -> Any:
    """Normalize a command for msgpackr without silently changing map keys."""
    try:
        return _norm_js(value, _active)
    except _JsSafePathError as err:
        full_path = _path + "".join(reversed(err.parts)) if err.parts else _path
        raise SerializationError(err.template.format(path=full_path)) from None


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
