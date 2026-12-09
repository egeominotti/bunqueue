"""Worker options, resolved before anything is armed or sent.

Before this module a bad value failed late:

* ``lock_ttl_ms`` that the broker rejects made the first PULLB raise a
  CommandError, and the worker shut down after 'ready'.
* An infinite heartbeat crashed the heartbeat thread with OverflowError.

The batch size, poll timeout and heartbeat follow the SDK clamps of
``sdk/CLAUDE.md`` rule 4 (:mod:`bunqueue.sdk_clamps`). A number is clamped,
never rejected; a non-number raises TypeError. ``lock_ttl_ms=None`` keeps
its 0.2.0 meaning: ``lockTtl: null`` on the wire, the broker's default lease.
"""

from __future__ import annotations

from collections.abc import Sequence
from typing import Any, Dict, Optional, Tuple

from .durations import MAX_DELAY_MS, require_duration
from .sdk_clamps import MAX_POLL_TIMEOUT_MS, clamp_poll_timeout, heartbeat_interval

__all__ = [
    "EMPTY_LONG_POLL_WAIT_S",
    "EMPTY_POLL_WAIT_S",
    "MAX_POLL_TIMEOUT_MS",
    "MAX_PULL_FILTER_TAG_LENGTH",
    "MAX_PULL_FILTER_TAGS",
    "MAX_WORKER_NAME_LENGTH",
    "empty_pull_wait_s",
    "resolve_pull_filter",
    "resolve_pull_tags",
    "resolve_worker_durations",
    "resolve_worker_name",
]

_MAX_PULL_FILTER_INT = int(MAX_DELAY_MS)  # 2**53 - 1
MAX_PULL_FILTER_TAGS = 64
MAX_PULL_FILTER_TAG_LENGTH = 256
MAX_WORKER_NAME_LENGTH = 256

Number = Any  # int or float, kept as given so whole numbers stay ints on the wire

#: Wait after a pull that returned no jobs, mirroring the main client
#: (src/client/worker/runtime/polling.ts: ``pollTimeout > 0 ? 10 : drainDelay``).
#: Without it the loop re-polled once per round trip: thousands of PULLB per
#: second at ``poll_timeout_ms=0``, about 700 at 1 ms.
EMPTY_POLL_WAIT_S = 0.05  # non-blocking pull (poll_timeout_ms=0): default drainDelay
EMPTY_LONG_POLL_WAIT_S = 0.01  # long-poll (poll_timeout_ms > 0)


def empty_pull_wait_s(poll_timeout_ms: Number) -> float:
    """Seconds to wait after an empty pull before the next one."""
    return EMPTY_LONG_POLL_WAIT_S if poll_timeout_ms > 0 else EMPTY_POLL_WAIT_S


def resolve_worker_durations(
    poll_timeout_ms: Any, lock_ttl_ms: Any, heartbeat_interval_s: Any
) -> Tuple[Number, Optional[Number], float]:
    """Return ``(poll_timeout_ms, lock_ttl_ms, heartbeat_interval_s)``.

    * ``poll_timeout_ms`` (rule 4): clamped to [0, 30000]; NaN or None means
      5000. 0 is a non-blocking pull. An empty pull is followed by
      ``empty_pull_wait_s`` (10 ms, or 50 ms at 0).
    * ``lock_ttl_ms``: a finite number >= 1, the lease TTL; ValueError
      otherwise. Values above 2**53 - 1 are clamped to it. None stays None:
      the PULLB carries ``lockTtl: null`` and the broker leases for its
      default 30000 ms, as in 0.2.0.
    * ``heartbeat_interval_s`` (rule 4): zero, negative and non-finite values
      disable heartbeats and come back as 0.0. None means 10, and a bool
      keeps its 0.2.0 meaning (False disables, True beats every second).
      Positive values are capped at the runtime wait limit.

    Raises TypeError for a non-number.
    """
    lock_ms = lock_ttl_ms
    if lock_ttl_ms is not None:
        lock = require_duration(lock_ttl_ms, "lock_ttl_ms", minimum=1)
        lock_ms = int(MAX_DELAY_MS) if lock > MAX_DELAY_MS else lock_ttl_ms
    return clamp_poll_timeout(poll_timeout_ms), lock_ms, heartbeat_interval(heartbeat_interval_s)


def _require_pull_filter_int(value: Any, name: str) -> int:
    if isinstance(value, bool) or not isinstance(value, int):
        raise TypeError(f"{name} must be a non-negative safe integer (got {value!r})")
    if value < 0 or value > _MAX_PULL_FILTER_INT:
        raise ValueError(
            f"{name} must be an integer between 0 and {_MAX_PULL_FILTER_INT} (got {value!r})"
        )
    return int(value)


def resolve_pull_filter(min_wait_ms: Any = 0, min_waiting: Any = 0) -> Tuple[int, int]:
    """Validate Worker pull predicates as non-bool integers in [0, 2**53 - 1]."""
    return (
        _require_pull_filter_int(min_wait_ms, "min_wait_ms"),
        _require_pull_filter_int(min_waiting, "min_waiting"),
    )


def _utf16_len(value: str) -> int:
    """Count UTF-16 code units without failing on lone surrogates (JS .length parity)."""
    return sum(2 if ord(ch) > 0xFFFF else 1 for ch in value)


def resolve_pull_tags(tags: Any = None) -> Optional[Tuple[str, ...]]:
    """Validate and deduplicate Worker capability tags (1..64 strings, 1..256 UTF-16 units)."""
    if tags is None:
        return None
    if isinstance(tags, (str, bytes, bytearray, memoryview, range)) or not isinstance(
        tags, Sequence
    ):
        raise TypeError(
            f"tags must be a sequence of non-empty strings or None (got {type(tags).__name__})"
        )
    if len(tags) > MAX_PULL_FILTER_TAGS:
        raise ValueError(
            f"tags must contain at most {MAX_PULL_FILTER_TAGS} entries (got {len(tags)})"
        )
    items = tuple(tags)
    if len(items) > MAX_PULL_FILTER_TAGS:
        raise ValueError(
            f"tags must contain at most {MAX_PULL_FILTER_TAGS} entries (got {len(items)})"
        )
    deduped: Dict[str, None] = {}
    for idx, tag in enumerate(items):
        if not isinstance(tag, str):
            raise TypeError(
                f"tags[{idx}] must be a non-empty string (got {type(tag).__name__})"
            )
        utf16_len = _utf16_len(tag)
        if utf16_len == 0 or utf16_len > MAX_PULL_FILTER_TAG_LENGTH:
            raise ValueError(
                f"tags[{idx}] must be 1..{MAX_PULL_FILTER_TAG_LENGTH} UTF-16 code units "
                f"(got length {utf16_len})"
            )
        if "\x00" in tag:
            raise ValueError(f"tags[{idx}] must not contain NUL characters")
        deduped[str(tag) if type(tag) is not str else tag] = None
    return tuple(deduped) if deduped else None


def resolve_worker_name(name: Any = None) -> Optional[str]:
    """Validate and trim an optional Worker display name (1..256 UTF-16 units, no NUL)."""
    if name is None:
        return None
    if not isinstance(name, str):
        raise TypeError("name must be a non-empty string (max 256 chars)")
    trimmed = name.strip()
    if not trimmed or "\x00" in trimmed or _utf16_len(trimmed) > MAX_WORKER_NAME_LENGTH:
        raise ValueError("name must be a non-empty string (max 256 chars)")
    return str(trimmed) if type(trimmed) is not str else trimmed
