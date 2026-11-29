---
title: 'Client SDK Architecture: Pooling & Worker Modes'
description: 'bunqueue Client SDK internals: TCP connection pooling, embedded vs server mode, worker heartbeats, ACK batching, and auto-batching.'
head:
  - tag: meta
    attrs:
      property: og:image
      content: https://bunqueue.dev/og/architecture/client-sdk.png
---

<div class="bq-wrap bq-hero">
  <span class="bq-eyebrow">architecture · client sdk</span>
  <h1 class="bq-hero-h1 bq-bench-h1">Thin client, <em>smart server.</em></h1>
  <p class="bq-hero-sub">The client layer provides the interface for applications to interact with bunqueue. It supports both embedded (in-process) and TCP (server) modes.</p>
</div>

## Module Structure

```
src/client/
├── queue/          # Job submission (Queue class)
├── worker/         # Job processing (Worker class)
├── sandboxed/      # Isolated worker-thread runner (SandboxedWorker)
├── workflow/       # Workflow Engine (Workflow, Engine)
├── tcp/            # Network transport and framing
├── tcpPool.ts      # Connection pooling and shared pool registry
├── bunqueue.ts     # Simple Mode (Bunqueue class)
├── events.ts       # Real-time event subscriptions (QueueEvents)
├── flow.ts         # Job dependencies (FlowProducer)
├── forwarder.ts    # Store-and-forward edge forwarding
└── queueGroup.ts   # Namespace isolation (QueueGroup)
```

## Dual-Mode Architecture

<div class="bq-diag">
  <div class="bq-diag-head"><b>Dual-mode architecture</b><span>one API, two transports</span></div>
  <div class="bq-diag-layer bq-diag-accent">Application <i>Queue.add(), Worker(queue, processor)</i></div>
  <div class="bq-diag-arrow">↓</div>
  <div class="bq-diag-row">
    <div class="bq-diag-cell">Embedded mode <i>direct calls to QueueManager</i></div>
    <div class="bq-diag-cell">TCP mode <i>TcpPool → Server, msgpack protocol</i></div>
  </div>
</div>

| Mode              |                Published workload median | Use case                        |
| ----------------- | ---------------------------------------: | ------------------------------- |
| Embedded + SQLite | 186,384 jobs/s, public on-disk `addBulk` | Single process                  |
| TCP + SQLite      |                  158,779 jobs/s, `PUSHB` | Distributed clients, one broker |
| TCP + PostgreSQL  |    See the multi-broker benchmark matrix | Distributed clients and brokers |

These are workload-specific ingestion medians, not a universal per-job rate.
See [Engineering Benchmarks](/guide/benchmarks/) for distributions and lifecycle
throughput.

## Job Submission Flow

<div class="bq-diag">
  <div class="bq-diag-head"><b>Job submission</b><span>Queue.add(name, data, options)</span></div>
  <div class="bq-diag-layer">Merge options with defaults</div>
  <div class="bq-diag-arrow">↓</div>
  <div class="bq-diag-layer">Mode check</div>
  <div class="bq-diag-arrow">↓</div>
  <div class="bq-diag-row">
    <div class="bq-diag-cell">Embedded <i>direct manager.push()</i></div>
    <div class="bq-diag-cell bq-diag-accent">TCP <i>tcpPool.send({ cmd: 'PUSH', queue, data, priority, delay, ...options })</i></div>
  </div>
  <div class="bq-diag-arrow">↓</div>
  <div class="bq-diag-layer">Return Job with methods</div>
  <p class="bq-diag-note">Auto-batching (TCP mode, on by default): concurrent add() calls are transparently coalesced into a single PUSHB round-trip (defaults: maxSize 50, maxDelayMs 5). Sequential awaits send immediately with no penalty; durable jobs bypass the batcher and go out as individual PUSH.</p>
</div>

## Worker Processing Flow

<div class="bq-diag">
  <div class="bq-diag-head"><b>Worker processing loop</b><span>Worker(queue, processor, options)</span></div>
  <div class="bq-diag-layer">Start heartbeat timer <i>default: 10s interval</i></div>
  <div class="bq-diag-arrow">↓</div>
  <div class="bq-diag-layer">Poll loop <i>respects concurrency limit</i></div>
  <div class="bq-diag-arrow">↓</div>
  <div class="bq-diag-layer">Pull batch from server <i>PULLB command</i></div>
  <div class="bq-diag-arrow">↓</div>
  <div class="bq-diag-group">
    <span class="bq-diag-group-label">for each job</span>
    <div class="bq-diag-row">
      <div class="bq-diag-cell">1. Mark active</div>
      <div class="bq-diag-cell bq-diag-accent">2. Execute processor(job)</div>
      <div class="bq-diag-cell">3. On success: ACK batch</div>
      <div class="bq-diag-cell">4. On failure: FAIL</div>
    </div>
  </div>
  <p class="bq-diag-note">After each batch the worker returns to the poll loop.</p>
</div>

## Connection Pool Architecture

<div class="bq-diag">
  <div class="bq-diag-head"><b>TcpConnectionPool</b><span>4 connections per pool, default</span></div>
  <div class="bq-diag-row">
    <div class="bq-diag-cell">Client 1 <i>socket, parser, health</i></div>
    <div class="bq-diag-cell">Client 2 <i>socket, parser, health</i></div>
    <div class="bq-diag-cell">Client 3 <i>socket, parser, health</i></div>
    <div class="bq-diag-cell">Client 4 <i>socket, parser, health</i></div>
  </div>
  <div class="bq-diag-layer bq-diag-accent">Round-robin selection, health tracking, auto-reconnect, shared pool management</div>
</div>

**Key Features:**

- 4 connections per Queue pool by default; each Worker owns a dedicated pool of
  `min(concurrency, 8)` connections
- Round-robin selection that skips disconnected clients
- Automatic reconnection with exponential backoff
- Reference-counted shared pools across Queue instances that keep the default
  `poolSize` and no token

## Heartbeat & Stall Detection

<div class="bq-diag">
  <div class="bq-diag-head"><b>Heartbeat and stall detection</b><span>worker to server</span></div>
  <div class="bq-diag-group">
    <span class="bq-diag-group-label">worker</span>
    <div class="bq-diag-layer">heartbeatTimer <i>every 10s sends JobHeartbeatB { ids, tokens } to the server</i></div>
    <div class="bq-diag-row">
      <div class="bq-diag-cell">pulledJobIds <i>all pulled jobs get heartbeat</i></div>
      <div class="bq-diag-cell">activeJobs <i>count of jobs being processed</i></div>
      <div class="bq-diag-cell">jobTokens <i>lock tokens for verification</i></div>
    </div>
  </div>
  <div class="bq-diag-arrow">↓</div>
  <div class="bq-diag-group">
    <span class="bq-diag-group-label">server</span>
    <div class="bq-diag-layer bq-diag-accent">No heartbeat for stallInterval (30s): 1. mark job as stalled, 2. increment stallCount, 3. after maxStalls (3) move to DLQ</div>
  </div>
</div>

## ACK Batching Flow

<div class="bq-diag">
  <div class="bq-diag-head"><b>ACK batching</b><span>job completes</span></div>
  <div class="bq-diag-layer">AckBatcher.queue(id, result)</div>
  <div class="bq-diag-arrow">↓</div>
  <div class="bq-diag-layer">Buffer pending ACKs <i>min(configured size, reachable-outcome frontier), or 50ms timeout</i></div>
  <div class="bq-diag-arrow">↓</div>
  <div class="bq-diag-row">
    <div class="bq-diag-cell">Batch full</div>
    <div class="bq-diag-cell">Timer fires</div>
  </div>
  <div class="bq-diag-arrow">↓</div>
  <div class="bq-diag-layer bq-diag-accent">Send ACKB { ids, results, tokens }</div>
</div>

**Benefits:**

- Reduces network round-trips
- Batches lock verification
- Handles retry on failure

## FlowProducer (Dependencies)

The Bun client plans the complete graph and commits it through one `PUSHF`
operation in both embedded and TCP modes. Validation occurs before mutation;
in memory/SQLite mode all affected shard locks are held through publication,
and configured SQLite commits every node before workers are notified. A
PostgreSQL server instead commits the complete graph and ownership edges in one
database transaction, then refreshes its projection; it does not use the base
manager's shard locks. All six current external SDKs use the same atomic
command. `PUSH` plus `UpdateParent` remains compatible for previously published
clients; a predeclared late edge is a child-only durable back-patch and never
rewrites an active or terminal parent.

<div class="bq-diag">
  <div class="bq-diag-head"><b>Dependency chain</b><span>addChain([A, B, C])</span></div>
  <div class="bq-diag-flow">
    <div class="bq-diag-cell">A <i>no dependencies, queued</i></div>
    <div class="bq-diag-arrow">→</div>
    <div class="bq-diag-cell">B <i>dependsOn: [A]</i></div>
    <div class="bq-diag-arrow">→</div>
    <div class="bq-diag-cell">C <i>dependsOn: [B]</i></div>
  </div>
  <div class="bq-diag-arrow">↓</div>
  <div class="bq-diag-layer bq-diag-accent">Server tracks in waitingDeps until dependencies complete</div>
</div>

## Graceful Shutdown

<div class="bq-diag">
  <div class="bq-diag-head"><b>Graceful shutdown</b><span>worker.close()</span></div>
  <div class="bq-diag-layer">1. Stop poll loop <i>close(true) stops heartbeats immediately</i></div>
  <div class="bq-diag-arrow">↓</div>
  <div class="bq-diag-layer">2. Release unstarted buffered jobs</div>
  <div class="bq-diag-arrow">↓</div>
  <div class="bq-diag-layer bq-diag-accent">3. Wait for active jobs to finish <i>heartbeats stay active during drain</i></div>
  <div class="bq-diag-arrow">↓</div>
  <div class="bq-diag-layer">4. Flush pending ACKs and wait for in-flight flushes</div>
  <div class="bq-diag-arrow">↓</div>
  <div class="bq-diag-layer">5. Stop heartbeats</div>
  <div class="bq-diag-arrow">↓</div>
  <div class="bq-diag-layer">6. UnregisterWorker and close TCP connections</div>
</div>

:::tip[Related]

- [Architecture Overview](/architecture/) - How every component fits together
- [TCP Protocol](/architecture/tcp-protocol/) - The wire format the connection pool speaks
- [Application Layer](/architecture/application-layer/) - What the server does with pulled jobs
- [Queue API](/guide/queue/) - The client-facing API built on this pool
  :::
