"""Focused ACK outcome validation, including duplicate-ID ACKB positions."""

from __future__ import annotations

from typing import Any, Dict, List, Optional, Tuple

import pytest

from bunqueue import Connection
from bunqueue.ack_batcher import AckBatcher, AckItem
from bunqueue.ack_outcome import ignored_ack_indices, transition_was_applied
from bunqueue.errors import CommandError
from tests.real_tcp_proxy import RealTcpProxy, shared_server


def test_single_transition_accepts_historical_and_ignored_outcomes() -> None:
    assert transition_was_applied({"ok": True}) is True
    assert transition_was_applied(
        {"ok": True, "data": {"applied": False, "reason": "already-finalized"}}
    ) is False


@pytest.mark.parametrize("data", [None, {}, {"applied": True}, {"applied": False}])
def test_single_transition_rejects_unknown_evidence(data: Any) -> None:
    with pytest.raises(CommandError):
        transition_was_applied({"ok": True, "data": data})


def test_ackb_uses_ignored_indices_for_duplicate_ids() -> None:
    response = {
        "ok": True,
        "data": {"ignoredIds": ["same"], "ignoredIndices": [1]},
    }
    assert ignored_ack_indices(response, ["same", "same"]) == {1}


def test_ackb_accepts_historical_response_without_data() -> None:
    assert ignored_ack_indices({"ok": True}, ["same", "same"]) == set()


def test_ackb_rejects_mismatched_or_duplicate_evidence() -> None:
    with pytest.raises(CommandError):
        ignored_ack_indices(
            {"ok": True, "data": {"ignoredIds": ["other"], "ignoredIndices": [0]}},
            ["same"],
        )
    with pytest.raises(CommandError):
        ignored_ack_indices(
            {"ok": True, "data": {"ignoredIndices": [0, 0]}},
            ["same"],
        )


def test_ackb_rejects_ambiguous_ignored_ids_only_evidence() -> None:
    with pytest.raises(CommandError, match="ignoredIndices"):
        ignored_ack_indices(
            {"ok": True, "data": {"ignoredIds": ["same"]}},
            ["same"],
        )


def test_ack_batcher_settles_ignored_position_without_error() -> None:
    srv = shared_server()

    def on_request(cmd: str, _payload: Dict[str, Any]) -> Any:
        if cmd == "ACKB":
            return (
                "reply",
                {
                    "ok": True,
                    "data": {"ignoredIds": ["same"], "ignoredIndices": [1]},
                },
            )
        return "forward"

    with RealTcpProxy(srv.port, on_request=on_request) as proxy:
        conn = Connection(host="127.0.0.1", port=proxy.port)
        batcher = AckBatcher(conn, max_size=2, max_delay_ms=60_000)
        settled: List[Tuple[Optional[BaseException], bool]] = []
        try:
            batcher.add(AckItem("same", "old", None, lambda err, applied: settled.append((err, applied))))
            batcher.add(AckItem("same", "new", None, lambda err, applied: settled.append((err, applied))))
            assert settled == [(None, True), (None, False)]
        finally:
            batcher.close()
            conn.close()


def test_ack_batcher_rejects_ids_only_evidence_for_every_position() -> None:
    srv = shared_server()

    def on_request(cmd: str, _payload: Dict[str, Any]) -> Any:
        if cmd == "ACKB":
            return ("reply", {"ok": True, "data": {"ignoredIds": ["same"]}})
        return "forward"

    with RealTcpProxy(srv.port, on_request=on_request) as proxy:
        conn = Connection(host="127.0.0.1", port=proxy.port)
        batcher = AckBatcher(conn, max_size=2, max_delay_ms=60_000)
        settled: List[Tuple[Optional[BaseException], bool]] = []
        try:
            batcher.add(AckItem("same", "old", None, lambda err, applied: settled.append((err, applied))))
            batcher.add(AckItem("same", "new", None, lambda err, applied: settled.append((err, applied))))
            assert len(settled) == 2
            assert all(isinstance(error, CommandError) and applied is False for error, applied in settled)
        finally:
            batcher.close()
            conn.close()
