"""Protocol helpers for Worker: PULLB validation, registration, heartbeat chunking."""

from __future__ import annotations

import os
import socket as _socket
import time
from typing import Any, Dict, Iterator, List, Tuple

from .errors import CommandError

MAX_HEARTBEAT_BATCH = 10_000


def validate_pull_batch(response: Dict[str, Any]) -> List[Tuple[Dict[str, Any], str, str]]:
    """Validate PULLB payload before creating active entries or submitting jobs.

    Returns a list of ``(raw_job_dict, job_id_str, lock_token_str)`` tuples.
    """
    jobs = response.get("jobs")
    if jobs is None:
        return []
    if not isinstance(jobs, list):
        raise CommandError("Invalid PULLB response: jobs must be a list")
    if not jobs:
        return []
    tokens = response.get("tokens")
    if not isinstance(tokens, list) or len(tokens) != len(jobs):
        raise CommandError(
            f"Invalid PULLB response: expected {len(jobs)} tokens, got "
            f"{len(tokens) if isinstance(tokens, list) else type(tokens).__name__}"
        )
    validated: List[Tuple[Dict[str, Any], str, str]] = []
    for raw, tok in zip(jobs, tokens):
        if not isinstance(raw, dict):
            raise CommandError("Invalid PULLB response: job entry must be a map")
        raw_id = raw.get("id")
        if (
            raw_id is None
            or isinstance(raw_id, bool)
            or not isinstance(raw_id, (str, int))
            or not str(raw_id)
        ):
            raise CommandError("Invalid PULLB response: job missing non-empty id")
        if not isinstance(tok, str) or not tok:
            raise CommandError("Invalid PULLB response: token must be a non-empty string")
        validated.append((raw, str(raw_id), tok))
    return validated


def build_register_command(
    name: str, queue: str, concurrency: int, worker_id: str
) -> Dict[str, Any]:
    return {
        "cmd": "RegisterWorker",
        "name": name,
        "queues": [queue],
        "concurrency": concurrency,
        "workerId": worker_id,
        "hostname": _socket.gethostname(),
        "pid": os.getpid(),
        "startedAt": int(time.time() * 1000),
    }


def iter_heartbeat_chunks(
    ids: List[str], tokens: List[str], limit: int = MAX_HEARTBEAT_BATCH
) -> Iterator[Tuple[List[str], List[str]]]:
    for idx in range(0, len(ids), limit):
        yield ids[idx : idx + limit], tokens[idx : idx + limit]
