"""Validation helpers for authoritative ACK, ACKB, and FAIL outcomes."""

from __future__ import annotations

import logging
import math
import threading
from typing import Any, Callable, Dict, List, Optional, Sequence, Set

from .errors import AuthError, CommandError, ConnectionClosedError, SerializationError
from .retention import KeepJobsPolicy, has_active_keep_jobs
from .wire import _compact
from .worker_errors import call_with_transient_retry

logger = logging.getLogger("bunqueue")
MAX_ACK_BATCH_SIZE = 10_000
DEFAULT_ACK_BATCH_SIZE = 50
SettleCallback = Callable[[Optional[BaseException], bool], None]


class AckItem:
    """One buffered ACK: job id, lock token, result, settle callback."""

    __slots__ = ("id", "token", "result", "on_settled", "on_queued", "remove_on_complete")

    def __init__(
        self,
        id: str,
        token: str,
        result: Any,
        on_settled: SettleCallback,
        on_queued: Optional[Callable[[], None]] = None,
        remove_on_complete: Optional[KeepJobsPolicy] = None,
    ) -> None:
        self.id, self.token, self.result = id, token, result
        self.on_settled, self.on_queued = on_settled, on_queued
        self.remove_on_complete = remove_on_complete


def settle_ack_item(item: AckItem, err: Optional[BaseException], applied: bool) -> None:
    try:
        item.on_settled(err, applied)
    except Exception:  # noqa: BLE001
        logger.warning("ACKB settle callback for job %s raised", item.id, exc_info=True)


def settle_force_closed(items: Sequence[AckItem]) -> None:
    err = ConnectionClosedError("worker force-closed")
    for item in items:
        settle_ack_item(item, err, False)


def join_started_thread(thread: Optional[threading.Thread], timeout: float) -> None:
    if thread is not None and thread.ident is not None and thread is not threading.current_thread():
        thread.join(timeout=timeout)


def clamp_ack_batch_size(value: Any) -> int:
    if value is None:
        return DEFAULT_ACK_BATCH_SIZE
    if isinstance(value, bool):
        return 1
    num = float(value)
    if math.isnan(num) or num <= 1:
        return 1
    if num >= MAX_ACK_BATCH_SIZE:
        return MAX_ACK_BATCH_SIZE
    return int(num)


def should_fallback_ack_per_item(exc: BaseException) -> bool:
    if isinstance(exc, SerializationError):
        return True
    if not isinstance(exc, CommandError):
        return False
    if isinstance(exc, AuthError):
        return False
    msg = str(exc).lower()
    return not ("not authenticated" in msg or "invalid token" in msg or "unauthorized" in msg)


def transition_was_applied(response: Dict[str, Any]) -> bool:
    """Return whether a successful single-job transition changed broker state."""
    if "data" not in response:
        return True
    data = response["data"]
    if (
        isinstance(data, dict)
        and data.get("applied") is False
        and data.get("reason") == "already-finalized"
    ):
        return False
    raise CommandError("invalid ACK/FAIL outcome from broker")


def ignored_ack_indices(response: Dict[str, Any], batch_ids: Sequence[str]) -> Set[int]:
    """Validate ACKB evidence and return ignored input positions.

    ``ignoredIndices`` is authoritative because duplicate job IDs can occupy
    different lease generations in one batch. Historical responses without a
    ``data`` field mean that every position applied; structured ignored
    evidence must include exact indices.
    """
    if "data" not in response:
        return set()
    data = response["data"]
    if not isinstance(data, dict):
        raise CommandError("invalid ACKB outcome from broker")

    has_indices = "ignoredIndices" in data
    has_ids = "ignoredIds" in data
    if not has_indices and not has_ids:
        return set()
    if not has_indices:
        raise CommandError("invalid ACKB outcome: ignoredIndices are required")

    ids = _validated_ids(data.get("ignoredIds")) if has_ids else None
    indices = _validated_indices(data.get("ignoredIndices"), len(batch_ids))
    if ids is not None:
        if len(ids) != len(indices):
            raise CommandError("mismatched ACKB ignored evidence")
        for offset, index in enumerate(indices):
            if batch_ids[index] != ids[offset]:
                raise CommandError("mismatched ACKB ignored evidence")
    return set(indices)


def _validated_ids(value: Any) -> List[str]:
    if not isinstance(value, list) or any(not isinstance(item, str) for item in value):
        raise CommandError("invalid ACKB ignoredIds response")
    return value


def _validated_indices(value: Any, size: int) -> List[int]:
    if not isinstance(value, list):
        raise CommandError("invalid ACKB ignoredIndices response")
    seen: Set[int] = set()
    for index in value:
        if (
            isinstance(index, bool)
            or not isinstance(index, int)
            or index < 0
            or index >= size
            or index in seen
        ):
            raise CommandError("invalid ACKB ignoredIndices response")
        seen.add(index)
    return list(value)


def send_ack_batch(
    connection: Any,
    batch: Sequence[Any],
    stop_event: threading.Event,
    settle_item: Callable[[Any, Optional[BaseException], bool], None],
) -> None:
    """Execute one ACKB command with per-item ACK fallback and authoritative positional settle."""
    try:
        policies = [
            item.remove_on_complete
            if has_active_keep_jobs(getattr(item, "remove_on_complete", None))
            else None
            for item in batch
        ]
        raw_cmd: Dict[str, Any] = {
            "cmd": "ACKB",
            "ids": [item.id for item in batch],
            "tokens": [item.token for item in batch],
            "results": [item.result for item in batch],
        }
        if any(policy is not None for policy in policies):
            raw_cmd["removeOnCompletes"] = policies
        cmd = _compact(raw_cmd)
        response = call_with_transient_retry(connection, cmd, stop_event=stop_event)
    except BaseException as exc:  # noqa: BLE001 - settle every item, always
        if len(batch) > 1 and not stop_event.is_set() and should_fallback_ack_per_item(exc):
            for item in batch:
                if stop_event.is_set():
                    settle_item(item, ConnectionClosedError("worker force-closed"), False)
                    continue
                try:
                    ack_cmd: Dict[str, Any] = {
                        "cmd": "ACK",
                        "id": item.id,
                        "token": item.token,
                        "result": item.result,
                    }
                    item_policy = getattr(item, "remove_on_complete", None)
                    if has_active_keep_jobs(item_policy):
                        ack_cmd["removeOnComplete"] = item_policy
                    resp = call_with_transient_retry(
                        connection,
                        ack_cmd,
                        stop_event=stop_event,
                    )
                    applied = transition_was_applied(resp)
                except BaseException as item_exc:  # noqa: BLE001
                    settle_item(item, item_exc, False)
                else:
                    settle_item(item, None, applied)
        else:
            for item in batch:
                settle_item(item, exc, False)
        return
    try:
        ignored = ignored_ack_indices(response, [item.id for item in batch])
    except BaseException as exc:  # noqa: BLE001
        for item in batch:
            settle_item(item, exc, False)
    else:
        for index, item in enumerate(batch):
            settle_item(item, None, index not in ignored)
