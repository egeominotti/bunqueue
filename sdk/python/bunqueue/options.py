"""Job option mapping: pythonic kwargs -> wire fields (parity with TS client)."""

from __future__ import annotations

import math
from typing import Any, Dict, Optional, Sequence, Union

from .connection import _compact
from .retention import normalize_keep_jobs, validate_keep_jobs

Backoff = Union[int, Dict[str, Any]]  # ms or {"type": str, "delay"?, "maxDelay"?, "jitter"?}
_MAX_SAFE_INT = (1 << 53) - 1
_CRON_JOB_OPT_KEYS = frozenset(
    {
        "attempts",
        "backoff",
        "timeout",
        "delay",
        "stall_timeout",
        "remove_on_complete",
        "remove_on_fail",
    }
)
_CRON_ALLOWED_OPT_KEYS = _CRON_JOB_OPT_KEYS | frozenset(
    {"priority", "deduplication", "unique_key"}
)


def _normalize_group_id(group_id: Optional[Union[str, int]]) -> Optional[str]:
    if group_id is None:
        return None
    if isinstance(group_id, bool):
        raise TypeError("group_id must be a string or safe integer")
    if isinstance(group_id, int):
        if abs(group_id) > _MAX_SAFE_INT:
            raise ValueError("numeric group_id must be a safe integer")
        return str(group_id)
    if isinstance(group_id, str):
        return group_id
    raise TypeError("group_id must be a string or safe integer")


def normalize_weight(weight: Any) -> Optional[int]:
    """Validate optional per-job weight (1..MAX_SAFE_INT); omit default 1."""
    if weight is None:
        return None
    if isinstance(weight, bool) or not isinstance(weight, int):
        raise ValueError(
            f"weight must be a positive safe integer (1..{_MAX_SAFE_INT}), got {weight!r}"
        )
    if weight <= 0 or weight > _MAX_SAFE_INT:
        raise ValueError(
            f"weight must be a positive safe integer (1..{_MAX_SAFE_INT}), got {weight!r}"
        )
    return None if weight == 1 else int(weight)


def resolve_weight(value: Any) -> int:
    """Resolve raw/wire job weight to an effective positive safe integer (default 1)."""
    if isinstance(value, bool) or value is None:
        return 1
    if isinstance(value, int):
        return int(value) if 1 < value <= _MAX_SAFE_INT else 1
    if isinstance(value, float) and math.isfinite(value) and value.is_integer():
        iv = int(value)
        return iv if 1 < iv <= _MAX_SAFE_INT else 1
    return 1


def validate_backoff(value: Any) -> Any:
    """Validate optional backoff option (numeric ms or BullMQ backoff dict)."""
    if value is None or not isinstance(value, dict):
        return value
    btype = value.get("type")
    if not isinstance(btype, str) or not btype.strip():
        raise ValueError(f"backoff.type must be a non-empty string (got {btype!r})")
    out: Dict[str, Any] = {"type": btype}
    delay = value.get("delay")
    if delay is not None:
        out["delay"] = delay
    max_delay = value.get("maxDelay")
    if max_delay is None:
        max_delay = value.get("max_delay")
    if max_delay is not None:
        out["maxDelay"] = max_delay
    jitter = value.get("jitter")
    if jitter is not None:
        if (
            isinstance(jitter, bool)
            or not isinstance(jitter, (int, float))
            or not math.isfinite(jitter)
            or jitter < 0
            or jitter > 1
        ):
            raise ValueError(
                f"backoff.jitter must be a finite number between 0 and 1 (got {jitter!r})"
            )
        out["jitter"] = 0 if jitter == 0 else jitter
    return out


def job_payload(name: str, data: Any) -> Dict[str, Any]:
    """Build protocol-owned name and data fields without changing user data."""
    return {"name": name, "data": data}


def build_cron_job_options(job_opts: Optional[Dict[str, Any]]) -> Optional[Dict[str, Any]]:
    """Map a cron template's Pythonic job options to the wire ``CronJobOptions``.

    Mirrors the TS reference ``buildCronJobOptions`` (issue #86): the server
    reads only camelCase keys (``maxAttempts``/``removeOnComplete``/…), so
    SDK-native names (``attempts``/``remove_on_complete``/…) must be renamed
    or the cron-spawned jobs silently fall back to JOB_DEFAULTS. Returns
    ``None`` when nothing relevant is set (server keeps its own defaults).
    """
    if not job_opts:
        return None
    unknown = sorted(set(job_opts) - _CRON_ALLOWED_OPT_KEYS)
    if unknown:
        raise ValueError(f"unsupported cron template option(s): {', '.join(unknown)}")
    out: Dict[str, Any] = {}
    if job_opts.get("attempts") is not None:
        out["maxAttempts"] = job_opts["attempts"]
    if job_opts.get("backoff") is not None:
        out["backoff"] = validate_backoff(job_opts["backoff"])
    if job_opts.get("timeout") is not None:
        out["timeout"] = job_opts["timeout"]
    if job_opts.get("delay") is not None:
        out["delay"] = job_opts["delay"]
    if job_opts.get("stall_timeout") is not None:
        out["stallTimeout"] = job_opts["stall_timeout"]
    if job_opts.get("remove_on_complete") is not None:
        validate_keep_jobs(job_opts["remove_on_complete"], "remove_on_complete")
        out["removeOnComplete"] = normalize_keep_jobs(job_opts["remove_on_complete"])
    if job_opts.get("remove_on_fail") is not None:
        validate_keep_jobs(job_opts["remove_on_fail"], "remove_on_fail")
        out["removeOnFail"] = normalize_keep_jobs(job_opts["remove_on_fail"])
    return out or None


_DIRECT_JOB_OPT_MAP: Dict[str, str] = {
    "priority": "priority",
    "delay": "delay",
    "attempts": "maxAttempts",
    "ttl": "ttl",
    "timeout": "timeout",
    "job_id": "jobId",
    "parent_id": "parentId",
    "group_max_size": "groupMaxSize",
    "lifo": "lifo",
    "stall_timeout": "stallTimeout",
    "durable": "durable",
    "repeat": "repeat",
    "stack_trace_limit": "stackTraceLimit",
    "keep_logs": "keepLogs",
    "size_limit": "sizeLimit",
    "timestamp": "timestamp",
    "fail_parent_on_failure": "failParentOnFailure",
    "remove_dependency_on_failure": "removeDependencyOnFailure",
    "ignore_dependency_on_failure": "ignoreDependencyOnFailure",
    "continue_parent_on_failure": "continueParentOnFailure",
}
_SEQ_JOB_OPT_MAP: Dict[str, str] = {
    "depends_on": "dependsOn",
    "children_ids": "childrenIds",
    "tags": "tags",
}


def job_options(
    _options: Optional[Dict[str, Any]] = None,
    /,
    **kwargs: Any,
) -> Dict[str, Any]:
    """Translate SDK options into the TCP PUSH field set (see buildPushPayload #88/#90)."""
    if _options is None:
        if not kwargs:
            return {}
        src = kwargs
    else:
        if not isinstance(_options, dict):
            raise TypeError(f"job_options expected dict or None, got {type(_options).__name__}")
        src = {**_options, **kwargs} if kwargs else _options
        if not src:
            return {}

    out: Dict[str, Any] = {}
    unique_key: Optional[str] = None
    deduplication: Optional[Dict[str, Any]] = None
    for key, val in src.items():
        wire = _DIRECT_JOB_OPT_MAP.get(key)
        if wire is not None:
            if val is not None:
                out[wire] = val
        elif key in _SEQ_JOB_OPT_MAP:
            if val is not None:
                out[_SEQ_JOB_OPT_MAP[key]] = list(val)
        elif key == "unique_key":
            unique_key = val
        elif key == "deduplication":
            deduplication = val
        elif key == "group_id":
            gid = _normalize_group_id(val)
            if gid is not None:
                out["groupId"] = gid
        elif key == "backoff":
            if val is not None:
                out["backoff"] = validate_backoff(val)
        elif key == "weight":
            w = normalize_weight(val)
            if w is not None:
                out["weight"] = w
        elif key == "remove_on_complete":
            if val is not None:
                validate_keep_jobs(val, "remove_on_complete")
                out["removeOnComplete"] = normalize_keep_jobs(val)
        elif key == "remove_on_fail":
            if val is not None:
                validate_keep_jobs(val, "remove_on_fail")
                out["removeOnFail"] = normalize_keep_jobs(val)
        elif key == "debounce":
            if val:
                if val.get("id") is not None:
                    out["debounceId"] = val["id"]
                if val.get("ttl") is not None:
                    out["debounceTtl"] = val["ttl"]
        else:
            raise TypeError(f"job_options() got an unexpected keyword argument {key!r}")
    if deduplication:
        unique_key = unique_key or deduplication.get("id")
        dedup = _compact({
            "ttl": deduplication.get("ttl"),
            "extend": deduplication.get("extend"),
            "replace": deduplication.get("replace"),
        })
        if dedup:
            out["dedup"] = dedup
    if unique_key is not None:
        out["uniqueKey"] = unique_key
    return out
