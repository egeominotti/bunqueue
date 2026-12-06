"""Event triggers: when a job completes/fails, create another job (mirror of
triggers.ts)."""

from __future__ import annotations

import logging
import threading
from typing import Any, Dict, List

from ..queue import Queue
from ..worker import Worker

logger = logging.getLogger("bunqueue")


class TriggerManager:
    def __init__(self, queue: Queue, worker: Worker) -> None:
        self._queue = queue
        self._worker = worker
        self._rules: List[Dict[str, Any]] = []
        self._active = False
        self._lock = threading.Lock()

    def add(self, rule: Dict[str, Any]) -> None:
        """Rule keys: on, create, data(result, job), event ('completed'
        default | 'failed'), condition(result, job), opts (job options)."""
        with self._lock:
            self._rules.append(rule)
            should_attach = not self._active
            if should_attach:
                self._active = True
        if should_attach:
            self._worker.on("completed", lambda job, result: self._fire("completed", job, result))
            self._worker.on("failed", lambda job, error: self._fire("failed", job, error))

    def _fire(self, event: str, job: Any, result_or_error: Any) -> None:
        with self._lock:
            rules = list(self._rules)
        for rule in rules:
            if rule["on"] != job.name:
                continue
            if rule.get("event", "completed") != event:
                continue
            try:
                condition = rule.get("condition")
                if condition and not condition(result_or_error, job):
                    continue
                data = rule["data"](result_or_error, job)
                self._queue.add(rule["create"], data, **(rule.get("opts") or {}))
            except Exception as exc:  # noqa: BLE001 - isolate trigger errors from dispatch
                logger.warning(
                    "trigger %r failed for job %r: %s",
                    rule.get("on"),
                    rule.get("create"),
                    exc,
                    exc_info=True,
                )
                self._worker.emit("error", exc)
