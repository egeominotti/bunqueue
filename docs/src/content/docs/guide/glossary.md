---
title: 'bunqueue Glossary: Job Queue, Workflow & MCP Terms'
description: 'Plain-language definitions of core bunqueue concepts: jobs, queues, workers, leases, DLQ, workflows, saga compensation, MCP toolsets, and storage backends.'
head:
  - tag: meta
    attrs:
      property: og:image
      content: https://bunqueue.dev/og/guide/glossary.png
---

<div class="bq-wrap bq-hero">
  <span class="bq-eyebrow">reference · glossary</span>
  <h1 class="bq-hero-h1 bq-bench-h1">Every bunqueue term, <em>defined.</em></h1>
  <p class="bq-hero-sub">Short, plain-English definitions linking directly to the guide that covers each concept in depth.</p>
</div>

## Core queue concepts

### Job

One unit of work carrying a name, JSON payload, and options such as priority or delay. Jobs transition through `waiting`, `prioritized`, `delayed`, `waiting-children`, `active`, `completed`, and `failed`. See [Queue API](/guide/queue/).

### Queue

A named list holding jobs of one kind (for example `emails`). Queues can be paused, drained, rate limited, or concurrency-capped independently. See [Queue API](/guide/queue/).

### Worker & producer

A **producer** adds jobs with `queue.add()`. A **worker** pulls jobs from a queue and runs your handler with configurable concurrency. See [Worker API](/guide/worker/).

### Embedded mode vs server mode

**Embedded mode** runs the queue inside your Bun process (in memory or backed by local SQLite). **Server mode** runs bunqueue as a standalone TCP/HTTP broker shared by multiple services and polyglot SDKs, using SQLite for one broker or PostgreSQL 16-19 for a broker fleet. See [Server Mode](/guide/server/).

### Ack & lease (lock)

A **lease** grants temporary, fenced ownership of an active job to one worker (renewed by heartbeats). An **ack** confirms completion; `Worker` acks automatically when your handler resolves. If a lease expires, the broker requeues the job and fences stale ACKs so two generations cannot both complete it. See [Production Readiness](/guide/production/).

### Simple mode

The `Bunqueue` class bundling a Queue, Worker, named job routes, and middleware into a single object. See [Simple Mode](/guide/simple-mode/).

## Reliability and failures

### Retry & backoff

Re-running a failed job up to `attempts` total tries (default `3`). **Backoff** spaces retries apart (exponential with jitter by default, or fixed) to protect struggling downstream services. See [Errors & Retries](/guide/worker/errors/).

### DLQ (Dead Letter Queue)

The holding area for jobs that exhausted all retries, preserving their error and history for inspection or replay. See [Dead Letter Queue](/guide/dlq/).

### Stall detection & heartbeat

Workers send periodic **heartbeats** while running jobs. If heartbeats stop (process crash or blocked event loop), **stall detection** reclaims and requeues the job. See [Heartbeats, Locks & Stalls](/guide/worker/reliability/).

### Durable write

Setting `durable: true` on a job bypasses SQLite's ~10 ms write buffer and commits before `add()` resolves. PostgreSQL admissions are always transactional. See [Production Readiness](/guide/production/).

### Deduplication and idempotency

Setting a custom `jobId` suppresses duplicate enqueue calls while that job is still unfinished (before completion or DLQ). Because delivery is at-least-once, external side effects (payments, emails) still require application-level idempotency keys. See [Deduplication](/guide/queue/deduplication/#custom-id-limits).

## Scheduling, limits, and composition

### Priority, delay, promote & cron

**Priority** runs higher-numbered jobs first. **Delayed jobs** wait until a scheduled timestamp; **promote** moves one to `waiting` immediately. **Cron** schedules enqueue recurring jobs via cron expressions or fixed intervals with timezone support. See [Cron & Schedulers](/guide/cron/).

### Concurrency & rate limiting

**Concurrency** caps parallel active jobs per worker or queue. **Rate limiting** caps job throughput per time window to protect external APIs. See [Rate Limiting](/guide/rate-limiting/).

### Flow (`FlowProducer`)

Parent-child job DAGs where child jobs finish before their parent becomes runnable. See [Flow Producer](/guide/flow/).

### Queue group & webhooks

A **queue group** manages related queues (such as per-tenant queues) under one namespace. **Webhooks** deliver HMAC-SHA256 signed HTTP POST notifications on job events. See [Job Groups & Namespacing](/guide/queue/groups/) and [Webhooks](/guide/webhooks/).

### Pause, drain, and obliterate

**Pause** stops new deliveries while active jobs finish. **Drain** removes waiting/delayed jobs. **Obliterate** deletes the queue and all its data. See [Inspect & Control Queues](/guide/queue/manage/).

## Workflow Engine

### Workflow & execution

A **workflow** defines a durable multi-step process with branching, parallel steps, retries, and sleep timers. Each run creates a persisted **execution** whose completed step results are checkpointed so crashes resume instead of repeating finished steps. See [Workflow Engine](/guide/workflow/).

### Saga compensation

An optional undo handler (`compensate`) attached to workflow steps. If a later step fails, the engine automatically runs compensations for prior completed steps in reverse order. See [Rollback (Saga)](/guide/workflow/rollback/).

### Signal & human approval

A durable pause point (`waitFor`) that suspends a workflow execution until an external event or human approval signal (`engine.signal(...)`, `bunqueue top`, or MCP `signal_workflow`) resumes it with a payload. See [Human Approval](/guide/workflow/approval/).

## AI Agents & MCP

### MCP Server (`bunqueue-mcp`)

The bundled Model Context Protocol server exposing bunqueue queues, jobs, DLQs, crons, monitoring, and optional workflow controls to AI coding assistants (Claude, Cursor, Windsurf) over `stdio` or Streamable HTTP. See [MCP Server](/guide/mcp/).

### Toolsets & dynamic discovery

Logical groups of MCP tools (`queues`, `jobs`, `dlq`, `cron`, `monitoring`, `workflows`, etc.). Setting `BUNQUEUE_MCP_TOOLSETS=dynamic` (or `BUNQUEUE_MCP_PROFILE=agent`) keeps the initial tool footprint small and lets agents load toolsets on demand. See [MCP Toolsets](/guide/mcp/#load-only-the-tools-the-agent-needs).

### Confirmation guard & decision model

Safety controls (`BUNQUEUE_MCP_CONFIRM=destructive`) requiring explicit confirmation before an AI agent executes destructive operations (drain, clean, obliterate, DLQ purge), optionally assisted by a lightweight intent classifier. See [Confirm Destructive Operations](/guide/mcp/#confirm-destructive-operations).

## Storage and transport

### Sharding, WAL, MessagePack & store-and-forward

- **Sharding:** Automatic in-memory partitioning in SQLite/memory mode that reduces lock contention across queues.
- **WAL (Write-Ahead Logging):** SQLite mode enabling concurrent reads and writes via `-wal` and `-shm` sidecar files.
- **MessagePack:** Compact binary wire framing used over bunqueue TCP (`:6789`).
- **Store-and-forward:** Buffering jobs in a local embedded SQLite spool on an edge host and draining to a central broker with `queue.forward()`. See [IoT & Edge](/guide/iot-edge/).
