---
title: 'Memory/SQLite Domain Layer: Sharding, Queues & States'
description: 'bunqueue memory/SQLite domain internals: auto-scaled sharding, 4-ary priority queues, job state machine, DLQ flow, and rate limiting logic.'
head:
  - tag: meta
    attrs:
      property: og:image
      content: https://bunqueue.dev/og/architecture/domain-layer.png
---

<div class="bq-wrap bq-hero">
  <span class="bq-eyebrow">architecture · domain layer</span>
  <h1 class="bq-hero-h1 bq-bench-h1">The domain layer, no <em>I/O.</em></h1>
  <p class="bq-hero-sub">The memory/SQLite domain layer contains pure queue logic: no I/O, just core algorithms and data structures. PostgreSQL shares the public job model but owns ordering and coordination in database transactions.</p>
</div>

This page describes the base memory/SQLite engine. PostgreSQL servers use the
same public states and payload types, but authoritative queues, limits, leases,
and claims live in PostgreSQL rather than these in-memory shards. See
[Storage backends](/guide/databases/) and the [application layer](/architecture/application-layer/).

## Module Structure

```
src/domain/
├── types/           # Type definitions
└── queue/           # Core queue logic
    ├── shard.ts             # Shard container
    ├── priorityQueue.ts     # 4-ary indexed heap
    ├── dlqShard.ts          # Dead letter queue
    ├── uniqueKeyManager.ts  # Deduplication
    ├── limiterManager.ts    # Rate/concurrency
    ├── groupLimiterManager.ts # Per-group rate/concurrency
    ├── groupScheduler.ts    # Secondary priority/FIFO lanes + rotation
    ├── dependencyTracker.ts # Job dependencies
    ├── temporalManager.ts   # Temporal index + delayed jobs
    ├── waiterManager.ts     # Long-poll waiters
    └── shardCounters.ts     # Running shard totals
```

## Sharding Architecture

In memory/SQLite mode, jobs are distributed across N shards (auto-detected from CPU cores) for parallelism:

<div class="bq-diag">
  <div class="bq-diag-head"><b>QueueManager</b><span>N independent shards, auto-detected</span></div>
  <div class="bq-diag-flow">
    <div class="bq-diag-cell">queueName</div>
    <div class="bq-diag-arrow">→</div>
    <div class="bq-diag-cell">fnv1a()</div>
    <div class="bq-diag-arrow">→</div>
    <div class="bq-diag-cell">&amp; SHARD_MASK</div>
    <div class="bq-diag-arrow">→</div>
    <div class="bq-diag-cell">idx</div>
  </div>
  <div class="bq-diag-arrow">↓</div>
  <div class="bq-diag-row">
    <div class="bq-diag-cell bq-diag-accent">Shard 0 <i>queues, unique, dlq, limits</i></div>
    <div class="bq-diag-cell">Shard 1 <i>queues, unique, dlq, limits</i></div>
    <div class="bq-diag-cell">Shard 2 <i>queues, unique, dlq, limits</i></div>
    <div class="bq-diag-cell">Shard N-1 <i>queues, unique, dlq, limits</i></div>
  </div>
  <p class="bq-diag-note">Shard count is a power of 2, based on CPU cores, max 64.</p>
</div>

### Shard Composition

Each shard is a composition of managers:

<div class="bq-diag">
  <div class="bq-diag-head"><b>Shard</b><span>composition of managers</span></div>
  <div class="bq-diag-layer bq-diag-accent">queues <i>Map&lt;string, PriorityQueue&gt;</i></div>
  <div class="bq-diag-row">
    <div class="bq-diag-cell">UniqueKeyManager <i>deduplication with TTL</i></div>
    <div class="bq-diag-cell">DlqShard <i>failed job storage</i></div>
    <div class="bq-diag-cell">LimiterManager <i>rate and concurrency control</i></div>
  </div>
  <div class="bq-diag-row">
    <div class="bq-diag-cell">DependencyTracker <i>waitingDeps + dependencyIndex</i></div>
    <div class="bq-diag-cell">TemporalManager <i>delayed jobs, MinHeap</i></div>
  </div>
  <div class="bq-diag-row">
    <div class="bq-diag-cell">stats <i>running shard totals: queued, delayed, dlq</i></div>
    <div class="bq-diag-cell">group ownership <i>active set + authoritative counts</i></div>
    <div class="bq-diag-cell">waiters <i>queue-local cursor deques, long-poll support</i></div>
  </div>
</div>

The shard counters make aggregate queued, delayed, and DLQ totals constant-time.
Per-queue `waiting`, `prioritized`, and `delayed` splits are maintained
incrementally by `PriorityQueueCounters` after lazy initialization on the first
read, promoting newly due delayed jobs from a `runAt` heap and falling back to a
full scan only if the clock moves backward. Multi-queue summary calls batch that
work and traverse global processing/completed/dependency collections once,
instead of once per queue.

## Priority Queue Flow

4-ary indexed heap with lazy deletion:

<div class="bq-diag">
  <div class="bq-diag-head"><b>PriorityQueue</b><span>4-ary indexed heap with lazy deletion</span></div>
  <div class="bq-diag-group">
    <span class="bq-diag-group-label">PUSH</span>
    <div class="bq-diag-layer">1. Generate generation number, 2. add to index <i>Map&lt;jobId, {job, generation}&gt;</i>, 3. push to heap <i>{jobId, priority, runAt, generation}</i>, 4. bubbleUp <i>O(log₄ n)</i></div>
  </div>
  <div class="bq-diag-group">
    <span class="bq-diag-group-label">POP</span>
    <div class="bq-diag-layer bq-diag-accent">Loop: 1. peek heap top, 2. check index for matching generation, 3. if generation mismatch, stale entry: removeTop, continue, 4. if match: removeTop, delete from index, return job <i>O(log₄ n) amortized</i></div>
  </div>
  <div class="bq-diag-group">
    <span class="bq-diag-group-label">REMOVE, by jobId</span>
    <div class="bq-diag-layer">1. Delete from index <i>O(1)</i>, 2. heap entry becomes stale <i>skipped on pop</i>, 3. compact heap when stale ratio &gt; 20%</div>
  </div>
</div>

## Long-Poll Waiters

Waiters are isolated by queue. Each queue keeps an append-only entry array with
a head cursor, an active count, and one coalesced pending-notification bit.
Notification clears a waiter's timer immediately and advances the cursor; it
does not repeatedly filter or splice the full array. Consumed prefixes are
compacted once the head reaches 1,024 entries and at least half the array is
stale. Surplus batch notifications collapse into one retry hint rather than
accumulating credits that would cause repeated empty pulls.

## Job State Machine

<div class="bq-diag">
  <div class="bq-diag-head"><b>Job state machine</b></div>
  <div class="bq-diag-layer">WAITING <i>re-entered when a retryable fail triggers retry</i></div>
  <div class="bq-diag-arrow">↓</div>
  <div class="bq-diag-row">
    <div class="bq-diag-cell">DELAYED <i>delay &gt; 0, becomes ready when runAt is reached</i></div>
    <div class="bq-diag-cell">ready <i>delay = 0</i></div>
  </div>
  <div class="bq-diag-arrow">↓</div>
  <div class="bq-diag-layer bq-diag-accent">ACTIVE <i>on retryable fail, back to WAITING</i></div>
  <div class="bq-diag-arrow">↓</div>
  <div class="bq-diag-row">
    <div class="bq-diag-cell">COMPLETED <i>success</i></div>
    <div class="bq-diag-cell">DLQ <i>fail at max retries, or timeout</i></div>
  </div>
</div>

## Dependency Resolution Flow

<div class="bq-diag">
  <div class="bq-diag-head"><b>Dependency resolution</b><span>Job B, dependsOn: [A]</span></div>
  <div class="bq-diag-group">
    <span class="bq-diag-group-label">push B, job with dependencies</span>
    <div class="bq-diag-layer">1. Push B, check: is A completed?</div>
    <div class="bq-diag-arrow">↓</div>
    <div class="bq-diag-row">
      <div class="bq-diag-cell">NO <i>add B to waitingDeps, register B in dependencyIndex[A]</i></div>
      <div class="bq-diag-cell">YES <i>push B to active queue</i></div>
    </div>
  </div>
  <div class="bq-diag-group">
    <span class="bq-diag-group-label">when A completes</span>
    <div class="bq-diag-layer">1. Add A.id to pendingDepChecks</div>
    <div class="bq-diag-arrow">↓</div>
    <div class="bq-diag-layer">2. Event-driven flush <i>scheduled on the next microtask, coalescing completions from the same tick; a 30s interval acts as safety fallback only</i></div>
    <div class="bq-diag-arrow">↓</div>
    <div class="bq-diag-layer">3. For each completedId, get dependencyIndex[completedId] <i>Set&lt;jobIds&gt;</i></div>
    <div class="bq-diag-arrow">↓</div>
    <div class="bq-diag-layer bq-diag-accent">4. For each waiting job, check all deps in completedJobs, if YES move from waitingDeps to queue</div>
  </div>
</div>

**Reverse Index:**

<div class="bq-diag">
  <div class="bq-diag-head"><b>Reverse index</b><span><code>dependencyIndex: Map&lt;JobId, Set&lt;JobId&gt;&gt;</code></span></div>
  <div class="bq-diag-flow">
    <div class="bq-diag-cell">A</div>
    <div class="bq-diag-arrow">→</div>
    <div class="bq-diag-cell bq-diag-accent">{B, C} <i>B and C wait for A</i></div>
  </div>
  <div class="bq-diag-flow">
    <div class="bq-diag-cell">D</div>
    <div class="bq-diag-arrow">→</div>
    <div class="bq-diag-cell">{E} <i>E waits for D</i></div>
  </div>
</div>

## DLQ (Dead Letter Queue) Flow

<div class="bq-diag">
  <div class="bq-diag-head"><b>Move to DLQ</b><span>job fails with attempts &gt;= maxAttempts</span></div>
  <div class="bq-diag-group">
    <span class="bq-diag-group-label">DlqEntry</span>
    <div class="bq-diag-row">
      <div class="bq-diag-cell">job <i>original job</i></div>
      <div class="bq-diag-cell bq-diag-accent">reason <i>explicit_fail, max_attempts_exceeded, timeout, stalled, ttl_expired, worker_lost, unknown</i></div>
      <div class="bq-diag-cell">error <i>error message</i></div>
    </div>
    <div class="bq-diag-row">
      <div class="bq-diag-cell">attempts <i>full history: attempt, error, duration</i></div>
      <div class="bq-diag-cell">enteredAt <i>timestamp</i></div>
      <div class="bq-diag-cell">nextRetryAt <i>if autoRetry enabled</i></div>
      <div class="bq-diag-cell">expiresAt <i>7 days default</i></div>
    </div>
  </div>
  <div class="bq-diag-arrow">↓</div>
  <div class="bq-diag-group">
    <span class="bq-diag-group-label">DLQ maintenance, every 60s</span>
    <div class="bq-diag-row">
      <div class="bq-diag-cell">1. Auto-retry eligible entries <i>nextRetryAt &lt;= now &amp;&amp; retryCount &lt; maxAutoRetries</i></div>
      <div class="bq-diag-cell">2. Purge expired entries <i>expiresAt &lt;= now</i></div>
      <div class="bq-diag-cell">maxEntries per queue <i>10k default, enforced on every DLQ insert and DLQ config change (not by this task), FIFO eviction when full</i></div>
    </div>
  </div>
</div>

## Rate & Concurrency Limiting

<div class="bq-diag">
  <div class="bq-diag-head"><b>Pull request</b><span>rate and concurrency limiting</span></div>
  <div class="bq-diag-layer">1. Select eligible ready candidate <i>drop TTL-expired jobs, skip delayed jobs, check group eligibility; empty or delayed queues consume no tokens</i></div>
  <div class="bq-diag-arrow">↓</div>
  <div class="bq-diag-group">
    <span class="bq-diag-group-label">2. acquire concurrency slot, one slot per active job</span>
    <div class="bq-diag-row">
      <div class="bq-diag-cell">active &lt; limit <i>record job.id as slot holder, proceed</i></div>
      <div class="bq-diag-cell">At limit <i>return null</i></div>
    </div>
  </div>
  <div class="bq-diag-arrow">↓</div>
  <div class="bq-diag-group">
    <span class="bq-diag-group-label">3. acquire rate-limit token and group capacity</span>
    <div class="bq-diag-row">
      <div class="bq-diag-cell">Tokens &amp; group available <i>consume 1 token, claim group slot</i></div>
      <div class="bq-diag-cell">Denied <i>release job.id concurrency slot, return null</i></div>
    </div>
  </div>
  <div class="bq-diag-arrow">↓</div>
  <div class="bq-diag-layer bq-diag-accent">4. Pop / remove job from priority queue</div>
  <div class="bq-diag-group">
    <span class="bq-diag-group-label">token bucket</span>
    <div class="bq-diag-row">
      <div class="bq-diag-cell">capacity <i>limit tokens</i></div>
      <div class="bq-diag-cell">refillRate <i>limit / (durationMs / 1000), default durationMs = 1000, optional lazy-expiring ttlMs</i></div>
      <div class="bq-diag-cell">tryAcquire() <i>1. expire limit if ttlMs elapsed, 2. refill based on elapsed time, 3. if tokens &gt;= 1 consume and return true, else return false</i></div>
    </div>
  </div>
</div>

The concurrency limiter records which jobs hold a slot, and the count is the
number of active jobs of the queue. Jobs that are already active when a limit is
set, or set again after a clear, are counted from the start, as in BullMQ: with
one job running, a limit of 2 admits one more. Each job frees only its own slot
when it leaves the active state, so a late or repeated release cannot open a
spare slot.

## FIFO Groups

Groups preserve claim order within each group without making group execution
serial by default. Active ownership is per job: `activeGroupHolders` records
which active job holds a slot of which group, `activeGroupCounts` is the
per-group count derived from it, and `activeGroups` is its set-shaped view for
telemetry and membership. A job frees only the slot it holds, so a late or
repeated release (for example the late ACK of an attempt that was already
retried) cannot open a spare slot in the group, and jobs already active when an
override is set count toward it. With no group concurrency option, the limit is
unbounded. A Worker can supply a default per-group concurrency cap, and an
explicit server-side override can replace it for one group. Per-group fixed
window rate limits are checked by the same eligibility path.

<div class="bq-diag">
  <div class="bq-diag-head"><b>Priority/FIFO groups</b><span>secondary lanes over the authoritative queue</span></div>
  <div class="bq-diag-group">
    <span class="bq-diag-group-label">PULL</span>
    <div class="bq-diag-layer">1. Promote due secondary entries, 2. serve ready ungrouped work first, 3. otherwise inspect the next group in circular rotation</div>
    <div class="bq-diag-arrow">↓</div>
    <div class="bq-diag-row">
      <div class="bq-diag-cell">Ineligible group <i>keep its priority/FIFO head in place and rotate to another group</i></div>
      <div class="bq-diag-cell bq-diag-accent">Eligible group <i>claim its priority/FIFO head, increment ownership, advance the round-robin cursor</i></div>
    </div>
  </div>
  <div class="bq-diag-group">
    <span class="bq-diag-group-label">ACK / FAIL</span>
    <div class="bq-diag-layer">1. Decrement the authoritative ownership count, 2. remove set membership only when the count reaches zero, 3. notify waiting pulls</div>
  </div>
</div>

The primary priority queue remains authoritative. `GroupScheduler` is a lazy
secondary view built only when grouped work appears: one heap for ready
ungrouped jobs, one delayed/TTL heap, and one immutable priority/FIFO lane per
group. Lower BullMQ Pro group priorities run first; equal-priority entries keep
their durable admission order.
These indexes let a rate- or concurrency-blocked group remain parked while
other groups continue round-robin, avoiding queue-head blocking and temporary
pop/reinsert cycles. Primary and secondary membership change together under the
same synchronous shard lock.

:::tip[Related]

- [Architecture Overview](/architecture/) - Full component map
- [Data Structures](/architecture/data-structures/) - The 4-ary MinHeap and skip list behind these queues
- [Application Layer](/architecture/application-layer/) - Operations that drive these state transitions
  :::
