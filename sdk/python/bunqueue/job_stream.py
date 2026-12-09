"""Incremental per-job streaming validation and RPC helpers."""

from __future__ import annotations

import json
import math
from typing import TYPE_CHECKING, Any, Dict, List, Optional

from .connection import _compact
from .errors import CommandError

if TYPE_CHECKING:
    from .connection import Connection

DEFAULT_STREAM_EVENT = "chunk"
RESERVED_STREAM_EVENTS = frozenset({"done"})
MAX_STREAM_EVENT_LENGTH = 64
MAX_STREAM_CHUNK_BYTES = 64 * 1024
MAX_STREAM_CHUNKS_PER_JOB = 1024
MAX_STREAM_JOB_ID_LENGTH = 256
_MAX_SAFE_INT = (1 << 53) - 1


def _utf16_len(value: str) -> int:
    """Return UTF-16 code unit length matching JavaScript String.length."""
    return len(value.encode("utf-16-le")) // 2


def normalize_job_id(job_id: Any) -> str:
    """Validate a job identifier before any I/O."""
    if not isinstance(job_id, str) or not job_id or _utf16_len(job_id) > MAX_STREAM_JOB_ID_LENGTH:
        raise ValueError(
            f"Job ID must be a non-empty string (1..{MAX_STREAM_JOB_ID_LENGTH} chars)"
        )
    return job_id


def normalize_stream_event(event: Any) -> str:
    """Validate and trim a stream event name before any I/O."""
    if event is None:
        return DEFAULT_STREAM_EVENT
    if not isinstance(event, str):
        raise ValueError("Stream event name must be a string")
    trimmed = event.strip()
    if not trimmed or _utf16_len(trimmed) > MAX_STREAM_EVENT_LENGTH:
        raise ValueError(f"Stream event name must be 1 to {MAX_STREAM_EVENT_LENGTH} characters")
    if "\r" in event or "\n" in event or "\0" in event:
        raise ValueError("Stream event name cannot contain CR, LF, or NUL characters")
    if trimmed in RESERVED_STREAM_EVENTS:
        raise ValueError(f'Stream event name "{trimmed}" is reserved')
    return trimmed


def validate_stream_data(data: Any) -> int:
    """Ensure chunk data is JSON-serializable and <= 65536 UTF-8 bytes."""
    try:
        serialized = json.dumps(
            data, ensure_ascii=False, separators=(",", ":"), allow_nan=False
        )
        byte_len = len(serialized.encode("utf-8"))
    except (TypeError, ValueError) as exc:
        raise ValueError(f"Stream chunk data must be JSON-serializable: {exc}") from exc
    if byte_len > MAX_STREAM_CHUNK_BYTES:
        raise ValueError(
            f"Stream chunk data ({byte_len} bytes) exceeds maximum {MAX_STREAM_CHUNK_BYTES} bytes"
        )
    return byte_len


def normalize_after_seq(after_seq: Any) -> int:
    """Validate after_seq is a non-negative safe integer (not bool)."""
    if (
        isinstance(after_seq, bool)
        or not isinstance(after_seq, int)
        or after_seq < 0
        or after_seq > _MAX_SAFE_INT
    ):
        raise ValueError("after_seq must be a non-negative safe integer")
    return after_seq


def normalize_stream_limit(limit: Any) -> Optional[int]:
    """Validate optional limit is a positive safe integer (not bool), clamped to broker cap."""
    if limit is None:
        return None
    if (
        isinstance(limit, bool)
        or not isinstance(limit, int)
        or limit < 1
        or limit > _MAX_SAFE_INT
    ):
        raise ValueError("limit must be a positive safe integer")
    return min(limit, MAX_STREAM_CHUNKS_PER_JOB)


def as_stream_int(value: Any, default: int = 0) -> int:
    """Decode wire integer or integral float64 (e.g. JS timestamp) to int."""
    if isinstance(value, bool):
        return default
    if isinstance(value, int):
        return value
    if isinstance(value, float) and math.isfinite(value):
        return int(value)
    return default


def normalize_stream_chunk(raw: Dict[str, Any]) -> Dict[str, Any]:
    """Normalize one wire JobStreamChunk map."""
    ev = raw.get("event")
    return {
        "seq": as_stream_int(raw.get("seq"), 0),
        "event": ev if isinstance(ev, str) else DEFAULT_STREAM_EVENT,
        "data": raw.get("data"),
        "timestamp": as_stream_int(raw.get("timestamp"), 0),
    }


def send_stream_chunk(
    conn: Optional["Connection"],
    job_id: str,
    data: Any,
    *,
    event: Optional[str] = None,
    token: Optional[str] = None,
) -> Dict[str, Any]:
    """Validate inputs and send a StreamChunk command."""
    valid_id = normalize_job_id(job_id)
    valid_event = normalize_stream_event(event)
    validate_stream_data(data)
    if conn is None:
        raise RuntimeError("Job is not bound to a connection")
    cmd = _compact(
        {
            "cmd": "StreamChunk",
            "id": valid_id,
            "data": data,
            "event": valid_event,
            "token": token,
        },
        keep=("data",),
    )
    response = conn.call(cmd)
    payload = response.get("data")
    if not isinstance(payload, dict):
        raise CommandError("Invalid StreamChunk response: missing data")
    ev = payload.get("event")
    return {
        "seq": as_stream_int(payload.get("seq"), 0),
        "event": ev if isinstance(ev, str) else valid_event,
        "timestamp": as_stream_int(payload.get("timestamp"), 0),
    }


def fetch_job_stream(
    conn: "Connection",
    job_id: str,
    *,
    after_seq: int = 0,
    limit: Optional[int] = None,
) -> Dict[str, Any]:
    """Validate inputs and send a GetJobStream command."""
    valid_id = normalize_job_id(job_id)
    valid_after = normalize_after_seq(after_seq)
    valid_limit = normalize_stream_limit(limit)
    cmd = _compact(
        {
            "cmd": "GetJobStream",
            "id": valid_id,
            "afterSeq": valid_after,
            "limit": valid_limit,
        }
    )
    response = conn.call(cmd)
    payload = response.get("data")
    if not isinstance(payload, dict):
        raise CommandError("Invalid GetJobStream response: missing data")
    raw_chunks = payload.get("chunks")
    chunks: List[Dict[str, Any]] = (
        [normalize_stream_chunk(c) for c in raw_chunks if isinstance(c, dict)]
        if isinstance(raw_chunks, list)
        else []
    )
    state = payload.get("state")
    error = payload.get("error")
    return {
        "chunks": chunks,
        "closed": payload.get("closed") is True,
        "state": state if isinstance(state, str) else None,
        "result": payload.get("result"),
        "error": error if isinstance(error, str) else None,
        "truncated": payload.get("truncated") is True,
    }
