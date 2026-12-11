"""Conformance driver for the Python SDK (bunqueue-client).

JSON lines on stdin/stdout; see ../README.md for the contract.
"""

from __future__ import annotations

import json
import os
import re
import sys
import threading
import time

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "..", "python"))

from bunqueue import FlowProducer, Queue, UnrecoverableError, Worker  # noqa: E402

CONNECTION: dict = {"host": "127.0.0.1", "port": 6789}
QUEUES: dict = {}


def close_queues() -> None:
    for queue in QUEUES.values():
        queue.close()
    QUEUES.clear()


def queue_for(name: str) -> Queue:
    if name not in QUEUES:
        QUEUES[name] = Queue(name, **CONNECTION)
    return QUEUES[name]


def deep_throw(n: int) -> None:
    if n <= 0:
        raise RuntimeError("BOOM-CONFORMANCE")
    deep_throw(n - 1)


def process_until(req: dict) -> None:
    queue = queue_for(req["queue"])
    behavior = req["behavior"]
    until = req.get("until") or {}
    timeout_s = float(req.get("timeoutMs", 20000)) / 1000
    failed_once: set = set()

    def processor(job):
        if behavior == "unrecoverable":
            raise UnrecoverableError("conformance poison")
        if behavior == "deepThrow":
            deep_throw(25)
        if behavior == "failOnce" and job.id not in failed_once:
            failed_once.add(job.id)
            raise RuntimeError("conformance transient")
        for item in req.get("streamChunks") or ():
            job.stream(item["data"], event=item.get("event"))
        if behavior == "returnProcessedBy":
            return job.processed_by
        return req.get("result", "ok")

    worker_opts: dict = {
        "port": CONNECTION["port"],
        "host": CONNECTION["host"],
        "poll_timeout_ms": 300,
        "autorun": False,
    }
    if CONNECTION.get("token"):
        worker_opts["token"] = CONNECTION["token"]
    for wire, opt in (
        ("batchSize", "batch_size"),
        ("minWaitMs", "min_wait_ms"),
        ("minWaiting", "min_waiting"),
    ):
        if req.get(wire) is not None:
            worker_opts[opt] = int(req[wire])
    if req.get("tags") is not None:
        worker_opts["tags"] = list(req["tags"])
    if req.get("workerName") is not None:
        worker_opts["name"] = req["workerName"]
    if req.get("removeOnComplete") is not None:
        worker_opts["remove_on_complete"] = req["removeOnComplete"]
    if req.get("removeOnFail") is not None:
        worker_opts["remove_on_fail"] = req["removeOnFail"]
    strategy_name = req.get("backoffStrategy")
    if strategy_name is not None:
        strategies = {
            "linear150": lambda attempts, _t, _e, _j: attempts * 150,
            "zero": lambda _a, _t, _e, _j: 0,
            "abort": lambda _a, _t, _e, _j: -1,
        }
        if strategy_name not in strategies:
            raise RuntimeError(f"unknown backoffStrategy: {strategy_name}")
        worker_opts["backoff_strategy"] = strategies[strategy_name]
    worker = Worker(req["queue"], processor, **worker_opts)
    worker.on("error", lambda e: None)

    processed_lock = threading.Lock()
    processed_count = 0

    def on_settled(*_args) -> None:
        nonlocal processed_count
        with processed_lock:
            processed_count += 1

    worker.on("completed", on_settled)
    worker.on("failed", on_settled)

    def reached() -> bool:
        if "processed" in until:
            with processed_lock:
                if processed_count < until["processed"]:
                    return False
        counts = queue.get_job_counts()
        if "completed" in until and counts.get("completed", 0) < until["completed"]:
            return False
        if "failed" in until and counts.get("failed", 0) < until["failed"]:
            return False
        if "dlq" in until and len(queue.get_dlq()) < until["dlq"]:
            return False
        return True

    worker.start()
    try:
        deadline = time.monotonic() + timeout_s
        while time.monotonic() < deadline:
            if reached():
                return
            time.sleep(0.1)
        raise RuntimeError("until condition not reached before timeoutMs")
    finally:
        worker.close(timeout=10)


_OPTION_ALIASES = {"maxAttempts": "attempts"}
_CAMEL_RE = re.compile(r"([A-Z])")


def _to_snake(key: str) -> str:
    if key in _OPTION_ALIASES:
        return _OPTION_ALIASES[key]
    return _CAMEL_RE.sub(r"_\1", key).lower()


def snake_opts(opts: dict | None) -> dict:
    """The wire contract uses camelCase; this SDK's kwargs are snake_case."""
    return {_to_snake(k): v for k, v in (opts or {}).items()}


def job_view(job) -> dict:
    view = {"id": job.id, "name": job.name, "data": job.data, "stacktrace": job.stacktrace}
    if job.weight > 1:
        view["weight"] = job.weight
    if job.processed_by is not None:
        view["processedBy"] = job.processed_by
    return view


def observe_lock_renewal_failed(req: dict) -> dict:
    lock_ttl_ms = int(req.get("lockTtlMs", 120))
    hb_ms = float(req.get("heartbeatIntervalMs", 320))
    extra_s = float(req.get("extraWaitMs", 450)) / 1000.0
    timeout_s = float(req.get("timeoutMs", 15000)) / 1000.0
    release = threading.Event()
    got_event = threading.Event()
    events: list[list[str]] = []
    lock = threading.Lock()

    def processor(job):
        release.wait(timeout=timeout_s + 5.0)
        return "done"

    worker_opts: dict = {
        "port": CONNECTION["port"],
        "host": CONNECTION["host"],
        "concurrency": 1,
        "poll_timeout_ms": 300,
        "lock_ttl_ms": lock_ttl_ms,
        "heartbeat_interval_s": hb_ms / 1000.0,
        "autorun": False,
    }
    if CONNECTION.get("token"):
        worker_opts["token"] = CONNECTION["token"]
    worker = Worker(req["queue"], processor, **worker_opts)
    worker.on("error", lambda e: None)
    worker.on("failed", lambda j, e: None)

    def on_lost(ids):
        with lock:
            events.append([str(x) for x in ids])
        got_event.set()

    worker.on("lockRenewalFailed", on_lost)
    worker.start()
    try:
        if not got_event.wait(timeout=timeout_s):
            raise RuntimeError("lockRenewalFailed was not emitted before timeoutMs")
        time.sleep(extra_s)
        with lock:
            return {"events": list(events)}
    finally:
        release.set()
        worker.close(force=True, timeout=5)


def handle(req: dict) -> dict:
    op = req["op"]
    if op == "connect":
        close_queues()
        CONNECTION.clear()
        CONNECTION.update({"host": req["host"], "port": int(req["port"])})
        if req.get("token"):
            CONNECTION["token"] = req["token"]
        return {}
    if op == "add":
        opts = snake_opts(req.get("opts"))
        if req.get("weight") is not None and opts.get("weight") is None:
            opts["weight"] = req["weight"]
        job = queue_for(req["queue"]).add(req["name"], req.get("data"), **opts)
        return {"jobId": job.id}
    if op == "addBulk":
        entries = []
        for e in req["entries"]:
            opts = snake_opts(e.get("opts"))
            if e.get("weight") is not None and opts.get("weight") is None:
                opts["weight"] = e["weight"]
            entries.append({"name": e["name"], "data": e.get("data"), **opts})
        return {"ids": queue_for(req["queue"]).add_bulk(entries)}
    if op == "addFlow":
        with FlowProducer(**CONNECTION) as producer:
            node = producer.add(
                {
                    "name": "parent", "queueName": req["queue"],
                    "data": {"kind": "parent"}, "opts": {"job_id": req["parentId"]},
                    "children": [{
                        "name": "child", "queueName": req["queue"],
                        "data": {"kind": "child"}, "opts": {"job_id": req["childId"]},
                    }],
                }
            )
            return {"parentId": node.job.id, "childId": node.children[0].job.id}
    if op == "getJob":
        job = queue_for("conf-lookup").get_job(req["jobId"])
        return {"job": job_view(job) if job else None}
    if op == "getJobByCustomId":
        job = queue_for(req["queue"]).get_job_by_custom_id(req["customId"])
        return {"job": {"id": job.id} if job else None}
    if op == "getState":
        return {"state": queue_for("conf-lookup").get_state(req["jobId"])}
    if op == "getResult":
        return {"result": queue_for("conf-lookup").get_result(req["jobId"])}
    if op == "count":
        return {"count": queue_for(req["queue"]).count()}
    if op == "isPaused":
        return {"paused": queue_for(req["queue"]).is_paused()}
    if op == "pause":
        queue_for(req["queue"]).pause()
        return {}
    if op == "resume":
        queue_for(req["queue"]).resume()
        return {}
    if op == "drain":
        return {"count": queue_for(req["queue"]).drain()}
    if op == "promote":
        queue_for("conf-lookup").promote_job(req["jobId"])
        return {}
    if op == "upsertScheduler":
        repeat = snake_opts(req.get("repeat"))
        template = dict(req.get("template") or {})
        if isinstance(template.get("opts"), dict):
            template["opts"] = snake_opts(template["opts"])
        queue_for(req["queue"]).upsert_job_scheduler(req["schedulerId"], repeat, template)
        return {}
    if op == "getScheduler":
        return {"scheduler": queue_for("conf-lookup").get_job_scheduler(req["schedulerId"])}
    if op == "removeScheduler":
        queue_for("conf-lookup").remove_job_scheduler(req["schedulerId"])
        return {}
    if op == "waitForJob":
        return {"result": queue_for("conf-lookup").wait_for_job(req["jobId"], timeout_ms=int(req["timeoutMs"]))}
    if op == "getDlqCount":
        return {"count": len(queue_for(req["queue"]).get_dlq())}
    if op == "retryDlq":
        return {"count": queue_for(req["queue"]).retry_dlq()}
    if op == "hello":
        hello = queue_for("conf-lookup").connection.hello()
        return {"protocolVersion": hello.get("protocolVersion"), "capabilities": hello.get("capabilities")}
    if op == "process":
        process_until(req)
        return {}
    if op == "observeLockRenewalFailed":
        return observe_lock_renewal_failed(req)
    if op == "getJobStream":
        after_seq = 0 if req.get("afterSeq") is None else int(req["afterSeq"])
        return queue_for(req["queue"]).get_job_stream(
            req["jobId"], after_seq=after_seq, limit=req.get("limit")
        )
    if op == "streamJob":
        after_seq = 0 if req.get("afterSeq") is None else int(req["afterSeq"])
        return {"events": list(queue_for(req["queue"]).stream_job(req["jobId"], after_seq=after_seq))}
    if op == "close":
        close_queues()
        sys.stdout.write(json.dumps({"id": req["id"], "ok": True}) + "\n")
        sys.stdout.flush()
        sys.exit(0)
    raise RuntimeError(f"unknown op: {op}")


def main() -> None:
    for line in sys.stdin:
        line = line.strip()
        if not line:
            continue
        req = json.loads(line)
        try:
            result = handle(req)
            answer = {"id": req["id"], "ok": True, **result}
        except SystemExit:
            raise
        except Exception as exc:  # noqa: BLE001 - report to the runner
            answer = {"id": req["id"], "ok": False, "error": str(exc)}
        sys.stdout.write(json.dumps(answer) + "\n")
        sys.stdout.flush()


if __name__ == "__main__":
    main()
