"""Queue: producer + control API over the bunqueue TCP protocol.

Feature parity with the TypeScript client's Queue (TCP mode). Query and
admin surfaces live in :mod:`queue_query` / :mod:`queue_admin` mixins.
"""

from __future__ import annotations

from typing import Any, Dict, List, Optional, Sequence, Union

from .connection import Connection, TlsOption, _compact
from .errors import CommandError
from .job import Job, cancel_job
from .options import job_options, job_payload
from .queue_admin import QueueAdminOps
from .queue_query import QueueQueryOps
from .retention import KeepJobsPolicy, has_active_keep_jobs, normalize_keep_jobs, validate_keep_jobs
from .telemetry import TelemetryHandler
from .worker_errors import build_fail_command

_UNSET: Any = object()


class Queue(QueueQueryOps, QueueAdminOps):
    """Producer and management client for one named queue."""

    def __init__(
        self,
        name: str,
        host: str = "localhost",
        port: int = 6789,
        token: Optional[str] = None,
        tls: TlsOption = None,
        connection: Optional[Connection] = None,
        command_timeout: Optional[float] = 10.0,
        connect_timeout: Optional[float] = 5.0,
        prefix_key: str = "",
        on_telemetry: Optional[TelemetryHandler] = None,
    ) -> None:
        self.name = prefix_key + name
        self.connection = connection or Connection(
            host=host,
            port=port,
            token=token,
            tls=tls,
            connect_timeout=connect_timeout,
            command_timeout=command_timeout,
            on_telemetry=on_telemetry,
        )
        self._owns_connection = connection is None

    # --------------------------------------------------------------- produce

    def add(self, name: str, data: Any = None, **options: Any) -> Job:
        """Add a job; returns a Job stub carrying the assigned id."""
        payload = job_payload(name, data)
        opts = job_options(**options) if options else {}
        response = self.connection.call({"cmd": "PUSH", "queue": self.name, **payload, **opts})
        job_id = response.get("id")
        if job_id is None or isinstance(job_id, bool) or not isinstance(job_id, (str, int)) or not str(job_id):
            raise CommandError("Invalid PUSH response: missing job id")
        raw = {"id": str(job_id), "queue": self.name, **payload, **opts}
        if "jobId" in opts and "customId" not in raw:
            raw["customId"] = opts["jobId"]
        return Job(raw, self.connection)

    def add_bulk(self, jobs: Sequence[Dict[str, Any]]) -> List[str]:
        """Add many jobs in one round-trip."""
        inputs = []
        for idx, raw_entry in enumerate(jobs):
            if not isinstance(raw_entry, dict):
                raise TypeError(f"add_bulk entry {idx} must be a dict (got {type(raw_entry).__name__})")
            if "name" not in raw_entry:
                raise ValueError(f"add_bulk entry {idx} missing required 'name'")
            name = raw_entry["name"]
            if not isinstance(name, str) or not name:
                raise ValueError(f"add_bulk entry {idx} 'name' must be a non-empty string")
            if len(raw_entry) <= 2 and (len(raw_entry) == 1 or "data" in raw_entry):
                inputs.append(job_payload(name, raw_entry.get("data")))
                continue
            entry = dict(raw_entry)
            entry.pop("name")
            data = entry.pop("data", None)
            opts = job_options(**entry) if entry else {}
            if "jobId" in opts:
                opts["customId"] = opts.pop("jobId")
            inputs.append({**job_payload(name, data), **opts})
        response = self.connection.call({"cmd": "PUSHB", "queue": self.name, "jobs": inputs})
        raw_ids = response.get("ids")
        if not isinstance(raw_ids, list) or len(raw_ids) != len(inputs):
            raise CommandError(
                f"Invalid PUSHB response: expected {len(inputs)} ids, got "
                f"{len(raw_ids) if isinstance(raw_ids, list) else type(raw_ids).__name__}"
            )
        ids: List[str] = []
        for job_id in raw_ids:
            if job_id is None or isinstance(job_id, bool) or not isinstance(job_id, (str, int)) or not str(job_id):
                raise CommandError("Invalid PUSHB response: invalid job id")
            ids.append(str(job_id))
        return ids

    # --------------------------------------------------------------- control

    def pause(self) -> None:
        self.connection.call({"cmd": "Pause", "queue": self.name})

    def resume(self) -> None:
        self.connection.call({"cmd": "Resume", "queue": self.name})

    def is_paused(self) -> bool:
        response = self.connection.call({"cmd": "IsPaused", "queue": self.name})
        return bool(response.get("paused"))

    def drain(self) -> int:
        """Remove all waiting/delayed jobs; returns how many were dropped."""
        response = self.connection.call({"cmd": "Drain", "queue": self.name})
        return int(response.get("count", 0))

    def obliterate(self) -> None:
        self.connection.call({"cmd": "Obliterate", "queue": self.name})

    def clean(self, grace_ms: int, limit: Optional[int] = None, state: Optional[str] = None) -> int:
        response = self.connection.call(
            _compact({"cmd": "Clean", "queue": self.name, "grace": grace_ms, "state": state, "limit": limit})
        )
        return int(response.get("count", 0))

    def remove(self, job_id: str) -> None:
        cancel_job(self.connection, job_id)

    # `cancel` kept as an alias of remove (bunqueue-native name)
    cancel = remove

    def discard(self, job_id: str) -> None:
        self.connection.call({"cmd": "Discard", "id": job_id})

    def promote_job(self, job_id: str) -> None:
        self.connection.call({"cmd": "Promote", "id": job_id})

    def promote_jobs(self, count: Optional[int] = None) -> int:
        response = self.connection.call(
            _compact({"cmd": "PromoteJobs", "queue": self.name, "count": count})
        )
        return int(response.get("count", 0))

    def retry_job(self, job_id: str) -> None:
        """BullMQ contract: failed -> waiting (MoveToWait over TCP)."""
        self.connection.call({"cmd": "MoveToWait", "id": job_id})

    def retry_jobs(
        self, state: str = "failed", count: Optional[int] = None, timestamp: Optional[int] = None
    ) -> int:
        if state == "failed":
            cmd = _compact({"cmd": "RetryDlq", "queue": self.name, "count": count})
        elif state == "completed":
            cmd = _compact(
                {"cmd": "RetryCompleted", "queue": self.name, "count": count, "timestamp": timestamp}
            )
        else:
            raise ValueError("state must be 'failed' or 'completed'")
        return int(self.connection.call(cmd).get("count", 0))

    def retry_completed(
        self, job_id: Optional[str] = None, count: Optional[int] = None, timestamp: Optional[int] = None,
    ) -> int:
        cmd = _compact(
            {"cmd": "RetryCompleted", "queue": self.name, "id": job_id, "count": count, "timestamp": timestamp}
        )
        return int(self.connection.call(cmd).get("count", 0))

    # ----------------------------------------------------- job state changes

    def update_job_progress(self, job_id: str, progress: int, message: Optional[str] = None) -> None:
        self.connection.call(_compact({"cmd": "Progress", "id": job_id, "progress": progress, "message": message}))

    def update_job_data(self, job_id: str, data: Any) -> None:
        self.connection.call({"cmd": "Update", "id": job_id, "data": data})

    def change_job_priority(self, job_id: str, priority: int, lifo: Optional[bool] = None) -> None:
        self.connection.call(_compact({"cmd": "ChangePriority", "id": job_id, "priority": priority, "lifo": lifo}))

    def change_job_delay(self, job_id: str, delay_ms: int, token: Optional[str] = None) -> None:
        self.connection.call(_compact({"cmd": "ChangeDelay", "id": job_id, "delay": delay_ms, "token": token}))

    def move_job_to_wait(self, job_id: str, token: Optional[str] = None) -> None:
        self.connection.call(_compact({"cmd": "MoveToWait", "id": job_id, "token": token}))

    def move_job_to_delayed(self, job_id: str, delay_ms: int, token: Optional[str] = None) -> None:
        self.connection.call(_compact({"cmd": "MoveToDelayed", "id": job_id, "delay": delay_ms, "token": token}))

    def move_job_to_waiting_children(
        self, job_id: str, token: Optional[str] = None
    ) -> bool:
        response = self.connection.call(
            _compact({"cmd": "MoveToWaitingChildren", "id": job_id, "token": token})
        )
        data = response.get("data")
        return bool(data.get("moved", True) if isinstance(data, dict) else True)

    def extend_job_lock(self, job_id: str, token: str, duration_ms: int) -> None:
        self.connection.call(
            {"cmd": "ExtendLock", "id": job_id, "token": token, "duration": duration_ms}
        )

    def move_job_to_completed(
        self,
        job_id: str,
        result: Any = _UNSET,
        token: Optional[str] = None,
        *,
        remove_on_complete: Optional[KeepJobsPolicy] = None,
    ) -> None:
        validate_keep_jobs(remove_on_complete, "remove_on_complete")
        cmd = _compact({"cmd": "ACK", "id": job_id, "token": token})
        if result is not _UNSET:
            cmd["result"] = result
        policy = normalize_keep_jobs(remove_on_complete) if remove_on_complete is not None else None
        if has_active_keep_jobs(policy):
            cmd["removeOnComplete"] = policy
        self.connection.call(cmd)

    def move_job_to_failed(
        self,
        job_id: str,
        error: Union[BaseException, str],
        token: Optional[str] = None,
        *,
        remove_on_fail: Optional[KeepJobsPolicy] = None,
    ) -> None:
        """Explicit failure path: mirrors the worker's FAIL wire."""
        validate_keep_jobs(remove_on_fail, "remove_on_fail")
        policy = normalize_keep_jobs(remove_on_fail) if remove_on_fail is not None else None
        self.connection.call(
            build_fail_command(job_id, error, token=token, remove_on_fail=policy)
        )

    # ------------------------------------------------------------- lifecycle

    def ping(self) -> bool:
        return self.connection.ping()

    def wait_until_ready(self) -> None:
        self.connection.connect()

    def close(self) -> None:
        if self._owns_connection:
            self.connection.close()

    def disconnect(self) -> None:
        """BullMQ-parity alias for :meth:`close`."""
        self.close()

    def __enter__(self) -> "Queue":
        return self

    def __exit__(self, *exc: Any) -> None:
        self.close()
