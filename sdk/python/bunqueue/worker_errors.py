"""Worker failure policy: the pull loop and the wire-failure reports.

A failed pull is classified as in the main client (``isTransientPullError``
in ``src/client/worker/workerPull.ts``, ``handlePullError`` in
``src/client/worker/runtime/polling.ts``):

* transient: a lost connection, a command timeout, the broker's rate limit,
  a lock wait that outlasted LOCK_TIMEOUT_MS, or a storage failure redacted
  to ``Internal server error``. These pass with time. The loop emits
  ``error`` and retries after 0.5, 1, 2, then 5 s (the 0.2.0 reconnect
  schedule; a pull the broker answers resets it). The ``bunqueue`` logger
  reports them at debug level.
* permanent: any other ``BunqueueError`` (auth, validation), or any other
  exception (an SDK or protocol defect). With no ``error`` listener the loop
  ends and ``run()`` raises it, as in 0.2.0; in the main client the same
  unhandled ``error`` emit ends the process. With a listener the failure is
  emitted and retried on the same schedule, so a fixed token or broker
  setting recovers the Worker without a restart. The logger reports a
  refusal as a warning and an unexpected exception as an error with its
  traceback.
"""

from __future__ import annotations

import logging
import math
import random
import threading
import time
import traceback
from typing import Any, Dict, Optional, Union

from .errors import (
    BunqueueError,
    CommandError,
    CommandTimeoutError,
    ConnectionClosedError,
    DelayedError,
    UnrecoverableError,
)
from .retention import KeepJobsPolicy, has_active_keep_jobs
from .wire import _compact

logger = logging.getLogger("bunqueue")

#: Broker refusals that pass with time, verbatim from the broker
#: (``src/client/job-wait/types.ts``, ``src/shared/lockError.ts``,
#: ``src/infrastructure/server/errors.ts``).
TRANSIENT_REFUSALS = frozenset(
    {
        "Rate limit exceeded",
        "Internal server error",
        "Lock acquisition timed out",
        "Read lock acquisition timed out",
        "Write lock acquisition timed out",
    }
)

TRANSIENT_TRANSITION_REFUSALS = TRANSIENT_REFUSALS | frozenset(
    {
        "PostgreSQL operation queue is saturated",
        "PostgreSQL queue manager is shutting down",
        "Storage unavailable",
    }
)
_TRANSIENT_TRANSITION_SUBSTRINGS = tuple(s.lower() for s in TRANSIENT_TRANSITION_REFUSALS)

#: The 0.2.0 retry schedule after consecutive failed pulls, in seconds.
RECONNECT_BACKOFF_S = (0.5, 1.0, 2.0, 5.0)
#: Short capped exponential backoff for transient ACK/ACKB/FAIL/MoveToDelayed retries.
TRANSITION_RETRY_BACKOFF_S = (0.05, 0.1, 0.2, 0.4, 0.5)
DEFAULT_MAX_BACKOFF_MS = 3_600_000
MAX_STACK_LINES = 10


def is_transient_pull_error(exc: BaseException) -> bool:
    """True for a pull failure that passes with time (retried quietly)."""
    if isinstance(exc, (ConnectionClosedError, CommandTimeoutError)):
        return True
    return isinstance(exc, CommandError) and str(exc) in TRANSIENT_REFUSALS


def pull_backoff_s(consecutive_failures: int) -> float:
    """Seconds before the next pull after ``consecutive_failures`` failures."""
    index = min(max(consecutive_failures - 1, 0), len(RECONNECT_BACKOFF_S) - 1)
    return RECONNECT_BACKOFF_S[index]


def report_pull_error(worker: Any, exc: Exception, consecutive_failures: int) -> Optional[float]:
    """Report one pull failure; return the wait before the retry.

    ``None`` means the loop must end and re-raise ``exc``: a permanent
    failure that no ``error`` listener handles (the 0.2.0 behavior).
    """
    delay = pull_backoff_s(consecutive_failures)
    if is_transient_pull_error(exc):
        logger.debug("pull failed, retry in %.1fs: %s", delay, exc)
    elif not worker._has_listeners("error"):
        return None
    elif isinstance(exc, BunqueueError):
        logger.warning(
            "pull refused on queue %r (%s), retry in %.1fs: %s",
            worker.queue,
            type(exc).__name__,
            delay,
            exc,
        )
    else:
        logger.error(
            "unexpected pull failure on queue %r, retry in %.1fs: %r",
            worker.queue,
            delay,
            exc,
            exc_info=exc,
        )
    worker.emit("error", exc)
    return delay


def report_wire_failure(worker: Any, message: str, exc: Exception) -> None:
    """Report a swallowed RegisterWorker/Heartbeat/ACK/FAIL failure.

    Logged at warning level and emitted as ``error``. An exception that is
    not a ``BunqueueError`` (an SDK or protocol defect) also logs its
    traceback. The caller carries on: a heartbeat thread keeps beating, an
    ACK/FAIL path still releases the job's concurrency slot, and a failed
    registration is retried by the next poll (the pull itself then decides,
    under the policy above, whether the loop goes on).
    """
    logger.warning("%s: %s", message, exc, exc_info=not isinstance(exc, BunqueueError))
    worker.emit("error", exc)


def is_transient_transition_error(exc: BaseException) -> bool:
    """True for transient ACK/ACKB/FAIL/MoveToDelayed failures safe to retry."""
    if isinstance(exc, ConnectionClosedError):
        return "closed by client" not in str(exc).lower()
    if isinstance(exc, CommandTimeoutError):
        return True
    if not isinstance(exc, CommandError):
        return False
    msg = str(exc).lower()
    return any(token in msg for token in _TRANSIENT_TRANSITION_SUBSTRINGS)


def call_with_transient_retry(
    connection: Any,
    command: Dict[str, Any],
    max_retries: int = 5,
    stop_event: Optional[threading.Event] = None,
) -> Dict[str, Any]:
    """Send a job-transition command, retrying bounded transient errors."""
    attempt = 0
    while True:
        try:
            return connection.call(command)
        except Exception as exc:
            if (
                attempt >= max_retries
                or getattr(connection, "_closed", False)
                or (stop_event is not None and stop_event.is_set())
                or not is_transient_transition_error(exc)
            ):
                raise
            base = TRANSITION_RETRY_BACKOFF_S[min(attempt, len(TRANSITION_RETRY_BACKOFF_S) - 1)]
            jittered = base * random.uniform(0.8, 1.2)
            cooldown_fn = getattr(connection, "reconnect_delay_s", None)
            cooldown = cooldown_fn() if callable(cooldown_fn) else 0.0
            delay = max(jittered, cooldown)
            if stop_event is not None:
                if stop_event.wait(delay):
                    raise
            else:
                time.sleep(delay)
            attempt += 1


def delayed_error_delay_ms(raw: Dict[str, Any], exc: DelayedError) -> int:
    """Compute MoveToDelayed delay for ``DelayedError`` (mirror of domain/job/state.ts)."""
    if (
        exc.delay_ms is not None
        and isinstance(exc.delay_ms, (int, float))
        and not isinstance(exc.delay_ms, bool)
        and math.isfinite(exc.delay_ms)
        and exc.delay_ms > 0
    ):
        return int(exc.delay_ms)
    backoff_cfg = raw.get("backoffConfig")
    base = backoff_cfg.get("delay") if isinstance(backoff_cfg, dict) else raw.get("backoff")
    max_delay = backoff_cfg.get("maxDelay") if isinstance(backoff_cfg, dict) else None
    cap = (
        max_delay
        if isinstance(max_delay, (int, float))
        and not isinstance(max_delay, bool)
        and math.isfinite(max_delay)
        and max_delay > 0
        else DEFAULT_MAX_BACKOFF_MS
    )
    wait = (
        base
        if isinstance(base, (int, float))
        and not isinstance(base, bool)
        and math.isfinite(base)
        and base > 0
        else 1000
    )
    return int(min(wait, cap))


def is_already_delayed_error(exc: BaseException) -> bool:
    """True when MoveToDelayed failed because the job was already moved/missing."""
    if not isinstance(exc, CommandError):
        return False
    msg = str(exc).lower()
    return "not found" in msg or "not in processing" in msg or "current state: delayed" in msg


def build_fail_command(
    job_id: str,
    error: Union[BaseException, str],
    token: Optional[str] = None,
    stack_limit: int = MAX_STACK_LINES,
    remove_on_fail: Optional[KeepJobsPolicy] = None,
    retry_delay: Optional[int] = None,
    force_unrecoverable: bool = False,
) -> Dict[str, Any]:
    """Build a FAIL command with bounded traceback, retryDelay, and unrecoverable flag."""
    if isinstance(error, BaseException):
        message = str(error) or error.__class__.__name__
        cap = stack_limit if isinstance(stack_limit, int) and stack_limit > 0 else MAX_STACK_LINES
        stack = "".join(
            traceback.format_exception(type(error), error, error.__traceback__)
        ).splitlines()[-cap:]
        unrecoverable = (
            True if (force_unrecoverable or isinstance(error, UnrecoverableError)) else None
        )
    else:
        message, stack = error, None
        unrecoverable = True if force_unrecoverable else None
    cmd = _compact(
        {
            "cmd": "FAIL",
            "id": job_id,
            "error": message,
            "stack": stack,
            "unrecoverable": unrecoverable,
            "token": token,
        }
    )
    if not unrecoverable and retry_delay is not None:
        cmd["retryDelay"] = retry_delay
    if has_active_keep_jobs(remove_on_fail):
        cmd["removeOnFail"] = remove_on_fail
    return cmd
