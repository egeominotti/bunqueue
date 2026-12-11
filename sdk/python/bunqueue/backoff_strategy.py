"""BullMQ-compatible Worker custom backoff strategy resolution and evaluation.

Mirrors ``src/client/worker/backoffStrategy.ts``:
``backoff_strategy(attempts_made, backoff_type, err, job)`` runs on retryable
processor failures whose ``backoffConfig.type`` is custom (not ``"fixed"`` or
``"exponential"``). Returning ``-1`` marks the failure unrecoverable; a finite
non-negative number sets ``FAIL.retryDelay`` (rounded to int ms); throwing or
returning an invalid value emits ``"error"`` on the worker and falls back to
normal ``FAIL`` without ``retryDelay``.
"""

from __future__ import annotations

import logging
import math
from typing import Any, Callable, Optional, Tuple, Union

from .errors import UnrecoverableError
from .job import Job

logger = logging.getLogger("bunqueue")

BackoffStrategy = Callable[[int, Optional[str], BaseException, Job], Union[int, float]]

_BUILTIN_BACKOFF_TYPES = frozenset({"fixed", "exponential"})


def resolve_backoff_strategy(
    backoff_strategy: Any = None,
    settings: Any = None,
) -> Optional[BackoffStrategy]:
    """Validate and resolve custom backoff strategy from kwargs and ``settings``."""
    if settings is not None and not isinstance(settings, dict):
        raise TypeError(f"settings must be a dict or None (got {type(settings).__name__})")
    settings_strategy: Any = None
    if settings is not None:
        if settings.get("backoff_strategy") is not None:
            settings_strategy = settings["backoff_strategy"]
        elif settings.get("backoffStrategy") is not None:
            settings_strategy = settings["backoffStrategy"]
    if settings_strategy is not None and not callable(settings_strategy):
        raise TypeError(
            "settings.backoff_strategy must be callable "
            f"(got {type(settings_strategy).__name__})"
        )
    if backoff_strategy is not None:
        if not callable(backoff_strategy):
            raise TypeError(
                f"backoff_strategy must be callable (got {type(backoff_strategy).__name__})"
            )
        return backoff_strategy
    return settings_strategy


def resolve_custom_backoff(
    worker: Any,
    job: Job,
    exc: BaseException,
    strategy: Optional[BackoffStrategy],
) -> Tuple[Optional[int], bool]:
    """Evaluate a custom worker backoff strategy for a failed job.

    Returns ``(retry_delay, force_unrecoverable)``. Never raises.
    """
    if strategy is None or isinstance(exc, UnrecoverableError):
        return None, False
    attempts_made = job.attempts + 1
    raw_max = job.raw.get("maxAttempts")
    max_attempts = int(raw_max) if raw_max is not None else 3
    if attempts_made >= max_attempts:
        return None, False
    backoff_cfg = job.raw.get("backoffConfig")
    if not isinstance(backoff_cfg, dict):
        return None, False
    btype = backoff_cfg.get("type")
    if not isinstance(btype, str) or not btype.strip() or btype in _BUILTIN_BACKOFF_TYPES:
        return None, False

    try:
        delay = strategy(attempts_made, btype, exc, job)
    except Exception as strategy_err:  # noqa: BLE001
        logger.warning(
            "backoff_strategy raised for job %s: %s", job.id, strategy_err, exc_info=True
        )
        worker.emit("error", strategy_err)
        return None, False

    if not isinstance(delay, bool) and isinstance(delay, (int, float)):
        if delay == -1:
            return None, True
        if math.isfinite(delay) and delay >= 0:
            return (0 if delay == 0 else int(round(delay))), False

    err = ValueError(
        f"backoff_strategy must return a non-negative finite number or -1 (got {delay!r})"
    )
    logger.warning("%s (job %s)", err, job.id)
    worker.emit("error", err)
    return None, False
