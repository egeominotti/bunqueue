"""Idempotent Cancel RPC helper shared by Job.remove() and Queue.remove()."""

from __future__ import annotations

from .connection import Connection
from .errors import CommandError

_LEGACY_CANCEL_NOT_FOUND = "Job not found or cannot be cancelled"


def cancel_job(conn: Connection, job_id: str) -> None:
    """Idempotent Cancel: missing jobs succeed; active/failed refusals raise."""
    try:
        conn.call({"cmd": "Cancel", "id": job_id})
        return
    except CommandError as exc:
        message = str(exc)
        if message == _LEGACY_CANCEL_NOT_FOUND:
            state = conn.call({"cmd": "GetState", "id": job_id}).get("state")
            if state == "unknown":
                return
            if isinstance(state, str) and state:
                raise CommandError(
                    f"Job {job_id} cannot be removed (current state: {state})"
                ) from exc
            raise
        if "not found" in message.lower():
            return
        raise
