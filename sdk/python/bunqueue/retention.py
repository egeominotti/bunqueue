"""BullMQ-compatible KeepJobs retention policy helpers (`removeOnComplete` / `removeOnFail`).

Semantics mirror ``src/domain/types/jobs/retention.ts``:

* ``None``, ``False``, ``-1``: keep all finished jobs (normalized to ``False``).
* ``True``, ``0``, or ``{"count": 0}``: remove the finished job immediately.
* ``int`` (``N > 0``): keep at most the newest ``N`` finished jobs per queue.
* ``dict`` (``{"age"?, "count"?, "limit"?}``): prune finished jobs older than
  ``age`` seconds (up to ``limit``, default 1000) and/or beyond the newest
  ``count`` jobs.
"""

from __future__ import annotations

import math
from typing import Any, Dict, Optional, TypedDict, Union

_MAX_SAFE_INT = (1 << 53) - 1
DEFAULT_KEEP_JOBS_LIMIT = 1000


class KeepJobs(TypedDict, total=False):
    """BullMQ KeepJobs retention object (``{ age?, count?, limit? }``)."""

    age: Union[int, float]
    count: int
    limit: int


KeepJobsPolicy = Union[bool, int, KeepJobs]


def _is_safe_int(value: Any) -> bool:
    return (
        not isinstance(value, bool)
        and isinstance(value, int)
        and -_MAX_SAFE_INT <= value <= _MAX_SAFE_INT
    )


def validate_keep_jobs(value: Any, field: str, prefix: str = "") -> None:
    """Validate a ``remove_on_complete`` / ``remove_on_fail`` value.

    Raises :class:`ValueError` if invalid.
    """
    if value is None or isinstance(value, bool):
        return
    if isinstance(value, int):
        if -1 <= value <= _MAX_SAFE_INT:
            return
        raise ValueError(
            f"{prefix}{field} must be a boolean, integer >= -1, or {{ age?, count?, limit? }} dict"
        )
    if not isinstance(value, dict):
        raise ValueError(
            f"{prefix}{field} must be a boolean, integer >= -1, or {{ age?, count?, limit? }} dict"
        )
    if "age" in value:
        age = value["age"]
        if (
            isinstance(age, bool)
            or not isinstance(age, (int, float))
            or not math.isfinite(age)
            or age < 0
        ):
            raise ValueError(
                f"{prefix}{field}.age must be a non-negative finite number of seconds"
            )
    if "count" in value:
        count = value["count"]
        if not _is_safe_int(count) or count < -1:
            raise ValueError(f"{prefix}{field}.count must be an integer >= -1")
    if "limit" in value:
        limit = value["limit"]
        if not _is_safe_int(limit) or limit < 1:
            raise ValueError(f"{prefix}{field}.limit must be an integer >= 1")


def normalize_keep_jobs(value: Any) -> KeepJobsPolicy:
    """Normalize a ``KeepJobsPolicy`` without mutating caller dicts.

    * ``None``, ``False``, ``-1`` (or invalid) -> ``False``
    * ``True`` -> ``True``
    * safe ``int >= 0`` -> ``int``
    * ``dict`` -> fresh dict containing only present valid ``age``/``count``/``limit`` keys
    """
    if value is None or value is False:
        return False
    if value is True:
        return True
    if isinstance(value, int):
        if 0 <= value <= _MAX_SAFE_INT:
            return int(value)
        return False
    if isinstance(value, float):
        if math.isfinite(value) and value.is_integer() and 0 <= value <= _MAX_SAFE_INT:
            return int(value)
        return False
    if not isinstance(value, dict):
        return False
    out: KeepJobs = {}
    age = value.get("age")
    if (
        not isinstance(age, bool)
        and isinstance(age, (int, float))
        and math.isfinite(age)
        and age >= 0
    ):
        out["age"] = int(age) if isinstance(age, int) else float(age)
    count = value.get("count")
    if _is_safe_int(count) and count >= -1:
        out["count"] = int(count)
    elif (
        isinstance(count, float)
        and math.isfinite(count)
        and count.is_integer()
        and -1 <= count <= _MAX_SAFE_INT
    ):
        out["count"] = int(count)
    limit = value.get("limit")
    if _is_safe_int(limit) and limit >= 1:
        out["limit"] = int(limit)
    elif (
        isinstance(limit, float)
        and math.isfinite(limit)
        and limit.is_integer()
        and 1 <= limit <= _MAX_SAFE_INT
    ):
        out["limit"] = int(limit)
    return out


def has_active_keep_jobs(policy: Optional[KeepJobsPolicy]) -> bool:
    """True when a policy is explicitly active (anything other than ``None`` or ``False``)."""
    return policy is not None and policy is not False
