"""Job option mapping: pythonic kwargs -> wire fields (parity with TS client)."""

from __future__ import annotations

import math
from typing import Any, Dict, Optional, Sequence, Union

from .connection import _compact

Backoff = Union[int, Dict[str, Any]]  # ms or {"type": "fixed"|"exponential", "delay", "maxDelay"}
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
        out["backoff"] = job_opts["backoff"]
    if job_opts.get("timeout") is not None:
        out["timeout"] = job_opts["timeout"]
    if job_opts.get("delay") is not None:
        out["delay"] = job_opts["delay"]
    if job_opts.get("stall_timeout") is not None:
        out["stallTimeout"] = job_opts["stall_timeout"]
    if job_opts.get("remove_on_complete") is not None:
        if not isinstance(job_opts["remove_on_complete"], bool):
            raise TypeError("remove_on_complete must be a bool")
        out["removeOnComplete"] = job_opts["remove_on_complete"]
    if job_opts.get("remove_on_fail") is not None:
        if not isinstance(job_opts["remove_on_fail"], bool):
            raise TypeError("remove_on_fail must be a bool")
        out["removeOnFail"] = job_opts["remove_on_fail"]
    return out or None


def job_options(
    *,
    priority: Optional[int] = None,
    delay: Optional[int] = None,
    attempts: Optional[int] = None,
    backoff: Optional[Backoff] = None,
    ttl: Optional[int] = None,
    timeout: Optional[int] = None,
    job_id: Optional[str] = None,
    unique_key: Optional[str] = None,
    deduplication: Optional[Dict[str, Any]] = None,  # {"id", "ttl", "extend", "replace"}
    depends_on: Optional[Sequence[str]] = None,
    parent_id: Optional[str] = None,
    children_ids: Optional[Sequence[str]] = None,
    tags: Optional[Sequence[str]] = None,
    group_id: Optional[Union[str, int]] = None,
    group_max_size: Optional[int] = None,
    lifo: Optional[bool] = None,
    remove_on_complete: Optional[bool] = None,
    remove_on_fail: Optional[bool] = None,
    stall_timeout: Optional[int] = None,
    durable: Optional[bool] = None,
    repeat: Optional[Dict[str, Any]] = None,  # {"every", "limit", "pattern", ...} camelCase wire keys
    debounce: Optional[Dict[str, Any]] = None,  # {"id", "ttl"}
    stack_trace_limit: Optional[int] = None,
    keep_logs: Optional[int] = None,
    size_limit: Optional[int] = None,
    timestamp: Optional[int] = None,
    weight: Optional[int] = None,
    fail_parent_on_failure: Optional[bool] = None,
    remove_dependency_on_failure: Optional[bool] = None,
    ignore_dependency_on_failure: Optional[bool] = None,
    continue_parent_on_failure: Optional[bool] = None,
) -> Dict[str, Any]:
    """Translate SDK options into the TCP PUSH field set (see buildPushPayload #88/#90)."""
    dedup = None
    if deduplication:
        unique_key = unique_key or deduplication.get("id")
        dedup = _compact(
            {
                "ttl": deduplication.get("ttl"),
                "extend": deduplication.get("extend"),
                "replace": deduplication.get("replace"),
            }
        ) or None
    return _compact(
        {
            "priority": priority,
            "delay": delay,
            "maxAttempts": attempts,
            "backoff": backoff,
            "ttl": ttl,
            "timeout": timeout,
            "jobId": job_id,
            "uniqueKey": unique_key,
            "dedup": dedup,
            "dependsOn": list(depends_on) if depends_on is not None else None,
            "parentId": parent_id,
            "childrenIds": list(children_ids) if children_ids is not None else None,
            "tags": list(tags) if tags is not None else None,
            "groupId": _normalize_group_id(group_id),
            "groupMaxSize": group_max_size,
            "lifo": lifo,
            "removeOnComplete": remove_on_complete,
            "removeOnFail": remove_on_fail,
            "stallTimeout": stall_timeout,
            "durable": durable,
            "repeat": repeat,
            "debounceId": debounce.get("id") if debounce else None,
            "debounceTtl": debounce.get("ttl") if debounce else None,
            "stackTraceLimit": stack_trace_limit,
            "keepLogs": keep_logs,
            "sizeLimit": size_limit,
            "timestamp": timestamp,
            "weight": normalize_weight(weight),
            "failParentOnFailure": fail_parent_on_failure,
            "removeDependencyOnFailure": remove_dependency_on_failure,
            "ignoreDependencyOnFailure": ignore_dependency_on_failure,
            "continueParentOnFailure": continue_parent_on_failure,
        }
    )
