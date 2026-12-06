"""Admin operations mixin for Queue: DLQ, configs, rate limits, schedulers,
webhooks, monitoring. Mirrors the TS client's management surface (TCP mode)."""

from __future__ import annotations

from typing import Any, Dict, List, Optional

from .connection import _compact
from .errors import CommandError
from .options import build_cron_job_options


_REPEAT_ALLOWED_KEYS = frozenset(
    {
        "pattern",
        "every",
        "tz",
        "timezone",
        "immediately",
        "limit",
        "skip_if_no_worker",
        "skip_missed_on_restart",
        "prevent_overlap",
    }
)


class QueueAdminOps:
    """Mixin: requires ``self.name`` and ``self.connection``."""

    # ------------------------------------------------------------------- dlq

    def get_dlq(self, count: Optional[int] = None) -> List[Dict[str, Any]]:
        response = self.connection.call(_compact({"cmd": "Dlq", "queue": self.name, "count": count}))
        return list(response.get("jobs") or response.get("data") or [])

    def retry_dlq(self, job_id: Optional[str] = None, count: Optional[int] = None) -> int:
        # `count` caps how many DLQ entries are retried when no `job_id` is
        # given (server >= 2.8.29); older servers ignore it (forward-compatible).
        response = self.connection.call(
            _compact({"cmd": "RetryDlq", "queue": self.name, "jobId": job_id, "count": count})
        )
        return int(response.get("count", 0))

    def purge_dlq(self) -> int:
        response = self.connection.call({"cmd": "PurgeDlq", "queue": self.name})
        return int(response.get("count", 0))

    def set_dlq_config(self, config: Dict[str, Any]) -> None:
        self.connection.call({"cmd": "SetDlqConfig", "queue": self.name, "config": config})

    def get_dlq_config(self) -> Dict[str, Any]:
        response = self.connection.call({"cmd": "GetDlqConfig", "queue": self.name})
        return dict(response.get("config") or response.get("data") or {})

    # ----------------------------------------------------------------- stall

    def set_stall_config(self, config: Dict[str, Any]) -> None:
        self.connection.call({"cmd": "SetStallConfig", "queue": self.name, "config": config})

    def get_stall_config(self) -> Dict[str, Any]:
        response = self.connection.call({"cmd": "GetStallConfig", "queue": self.name})
        return dict(response.get("config") or response.get("data") or {})

    # ------------------------------------------------- rate limit/concurrency

    def set_global_rate_limit(
        self, max_jobs: int, duration_ms: Optional[int] = None, ttl: Optional[int] = None
    ) -> None:
        self.connection.call(
            _compact(
                {
                    "cmd": "RateLimit",
                    "queue": self.name,
                    "limit": max_jobs,
                    "duration": duration_ms,
                    "ttl": ttl,
                }
            )
        )

    def remove_global_rate_limit(self) -> None:
        self.connection.call({"cmd": "RateLimitClear", "queue": self.name})

    def set_global_concurrency(self, concurrency: int) -> None:
        self.connection.call({"cmd": "SetConcurrency", "queue": self.name, "limit": concurrency})

    def remove_global_concurrency(self) -> None:
        self.connection.call({"cmd": "ClearConcurrency", "queue": self.name})

    # -------------------------------------------------------------- scheduler

    def upsert_job_scheduler(
        self,
        scheduler_id: str,
        repeat: Dict[str, Any],
        template: Optional[Dict[str, Any]] = None,
    ) -> None:
        """BullMQ-style scheduler.

        ``repeat``: {"pattern": cron, "every": ms, "tz": timezone,
        "immediately": bool, "limit": n}. ``template``: {"name", "data", "opts"}.
        """
        if not isinstance(repeat, dict):
            raise TypeError(f"repeat must be a dict (got {type(repeat).__name__})")
        unknown = sorted(set(repeat) - _REPEAT_ALLOWED_KEYS)
        if unknown:
            raise ValueError(f"unknown repeat option(s): {', '.join(unknown)}")
        tz = repeat.get("tz") if repeat.get("tz") is not None else repeat.get("timezone")
        template = template or {}
        opts = template.get("opts") or {}
        job_name = template.get("name", scheduler_id)
        data = template["data"] if "data" in template else {}
        # Priority and deduplication of spawned jobs travel as TOP-LEVEL Cron
        # fields (the handler reads cmd.priority/uniqueKey/dedup); inside
        # jobOptions the server's CronJobOptions silently ignores them (#111).
        dedup = opts.get("deduplication") or {}
        dedup_fields = _compact(
            {"ttl": dedup.get("ttl"), "extend": dedup.get("extend"), "replace": dedup.get("replace")}
        )
        command = _compact(
            {
                "cmd": "Cron",
                "name": scheduler_id,
                "jobName": job_name,
                "queue": self.name,
                "data": data,
                "schedule": repeat.get("pattern"),
                "repeatEvery": repeat.get("every"),
                "priority": opts.get("priority"),
                "timezone": tz,
                "immediately": repeat.get("immediately"),
                "maxLimit": repeat.get("limit"),
                "uniqueKey": opts.get("unique_key") or dedup.get("id"),
                "dedup": dedup_fields if dedup_fields else None,
                "skipIfNoWorker": repeat.get("skip_if_no_worker"),
                "skipMissedOnRestart": repeat.get("skip_missed_on_restart"),
                "preventOverlap": repeat.get("prevent_overlap"),
                # Map Pythonic template opts (attempts, remove_on_complete, ...)
                # to the wire CronJobOptions, else the server silently drops
                # them and cron-spawned jobs fall back to JOB_DEFAULTS.
                "jobOptions": build_cron_job_options(opts),
            },
            keep=("data",),
        )
        self.connection.call(command)

    def remove_job_scheduler(self, scheduler_id: str) -> None:
        self.connection.call({"cmd": "CronDelete", "name": scheduler_id})

    def get_job_scheduler(self, scheduler_id: str) -> Optional[Dict[str, Any]]:
        try:
            response = self.connection.call({"cmd": "CronGet", "name": scheduler_id})
        except CommandError as exc:
            if "not found" in str(exc).lower():
                return None
            raise
        cron = response.get("cron") or response.get("data")
        return dict(cron) if cron else None

    def get_job_schedulers(self) -> List[Dict[str, Any]]:
        response = self.connection.call({"cmd": "CronList"})
        crons = response.get("crons", [])
        return [dict(c) for c in crons if c.get("queue") == self.name]

    def get_job_schedulers_count(self) -> int:
        return len(self.get_job_schedulers())

    def add_cron(self, name: str, schedule: str, data: Any = None, **repeat: Any) -> None:
        """Shorthand: cron-pattern scheduler (mirrors Bunqueue.cron)."""
        self.upsert_job_scheduler(name, {"pattern": schedule, **repeat}, {"name": name, "data": data})

    def every(self, name: str, interval_ms: int, data: Any = None, **repeat: Any) -> None:
        """Shorthand: fixed-interval scheduler (mirrors Bunqueue.every)."""
        self.upsert_job_scheduler(name, {"every": interval_ms, **repeat}, {"name": name, "data": data})

    # --------------------------------------------------------------- webhooks

    def add_webhook(
        self,
        url: str,
        events: List[str],
        queue: Optional[str] = None,
        secret: Optional[str] = None,
    ) -> Optional[str]:
        response = self.connection.call(
            _compact({"cmd": "AddWebhook", "url": url, "events": events, "queue": queue, "secret": secret})
        )
        data = response.get("data") if isinstance(response.get("data"), dict) else response
        webhook_id = data.get("webhookId") or data.get("id")
        return str(webhook_id) if webhook_id else None

    def remove_webhook(self, webhook_id: str) -> None:
        self.connection.call({"cmd": "RemoveWebhook", "webhookId": webhook_id})

    def list_webhooks(self) -> List[Dict[str, Any]]:
        response = self.connection.call({"cmd": "ListWebhooks"})
        data = response.get("data")
        if isinstance(data, dict):
            return list(data.get("webhooks") or [])
        return list(response.get("webhooks") or [])

    def set_webhook_enabled(self, webhook_id: str, enabled: bool) -> None:
        # wire field is `id` (SetWebhookEnabledCommand), unlike RemoveWebhook's `webhookId`
        self.connection.call({"cmd": "SetWebhookEnabled", "id": webhook_id, "enabled": enabled})

    # ------------------------------------------------------------- monitoring

    def get_workers(self) -> List[Dict[str, Any]]:
        response = self.connection.call({"cmd": "ListWorkers"})
        data = response.get("data")
        if isinstance(data, dict):
            return list(data.get("workers") or [])
        return list(response.get("workers") or [])

    def get_workers_count(self) -> int:
        return len(self.get_workers())

    def get_stats(self) -> Dict[str, Any]:
        response = self.connection.call({"cmd": "Stats"})
        return dict(response.get("stats", {}))

    def get_metrics(self) -> Dict[str, Any]:
        response = self.connection.call({"cmd": "Metrics"})
        return dict(response.get("metrics", {}))

    def list_queues(self) -> List[Any]:
        """Returns the server's queue list (names or info dicts)."""
        response = self.connection.call({"cmd": "ListQueues"})
        return list(response.get("queues") or response.get("data") or [])
