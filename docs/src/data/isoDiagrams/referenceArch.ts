import type { DocIsoSpec } from '../../components/diagrams/isoTypes';

export const REFERENCE_ARCH_ISO = {
  architecture: {
    eyebrow: 'Layered Clean Architecture',
    title:
      'Requests flow from Client SDKs through TCP/HTTP transport into sharded QueueManager & storage',
    caption:
      '<strong>Strict boundaries:</strong> domain types stay pure, application managers enforce shard lock order, and persistence drivers swap cleanly between SQLite and PostgreSQL.',
    scene: {
      kind: 'pipeline',
      steps: [
        { badge: 'SDK', label: 'Client / CLI', sub: 'TS · Py · Go · Rust', tone: 'neutral' },
        { badge: 'NET', label: 'TCP / HTTP', sub: 'MsgPack :6789 · :6790', tone: 'indigo' },
        { badge: 'APP', label: 'QueueManager', sub: 'N shards + lock order', tone: 'pink' },
        {
          badge: 'DB',
          label: 'Persistence',
          sub: 'SQLite WAL or PG 17-19',
          tone: 'teal',
          shape: 'cylinder',
        },
      ],
      edges: ['wire frame', 'dispatch', 'commit'],
      footer: 'Strict lock hierarchy: jobIndex → completedJobs → shards[N] → processingShards[N]',
    },
  },
  'architecture/client-sdk': {
    eyebrow: 'Client SDK Internals',
    title:
      'How connection pools, auto-batching, heartbeats, and reconnect loops work under the hood',
    caption:
      '<strong>Resilient clients:</strong> SDKs pipeline framed MessagePack commands over pooled TCP sockets, track pending promises by <code>reqId</code>, and auto-reauthenticate on reconnect.',
    scene: {
      kind: 'pipeline',
      steps: [
        { badge: 'API', label: 'Queue / Worker', sub: 'public TS/Py/Go/Rs', tone: 'indigo' },
        { badge: 'BAT', label: 'Auto-Batcher', sub: 'coalesces PUSH/ACK', tone: 'amber' },
        { badge: 'POOL', label: 'TCP Pool', sub: 'pipelined reqId map', tone: 'pink' },
        { badge: 'SRV', label: 'Broker :6789', sub: 'TLS + Auth framing', tone: 'teal' },
      ],
      edges: ['buffer', 'encode', 'stream'],
      returnArc: {
        label: 'Disconnect triggers exponential backoff reconnect & re-auth',
        tone: 'amber',
      },
    },
  },
  'architecture/domain-layer': {
    eyebrow: 'Pure Domain Layer',
    title: 'Immutable job models, queue states, error classes, and deterministic shard routing',
    caption:
      '<strong>Zero I/O dependencies:</strong> domain modules define jobs, state transitions, backoff math, and validation rules so both SQLite and PostgreSQL enforce identical semantics.',
    scene: {
      kind: 'hub',
      left: [
        { label: 'Job & Options', sub: 'UUID v7 · priority · ttl', tone: 'indigo' },
        { label: 'State Machine', sub: 'waiting → active → done', tone: 'teal' },
      ],
      center: { label: 'src/domain/', sub: 'Pure TS · Zero I/O', tone: 'pink' },
      right: [
        { label: 'Validation', sub: 'bounds + error types', tone: 'amber' },
        { label: 'Shard Hash', sub: 'queue → shard[N]', tone: 'neutral' },
      ],
      leftEdge: 'models',
      rightEdge: 'invariants',
      footer: 'Shared across embedded runtime, standalone server, and storage adapters',
    },
  },
  'architecture/application-layer': {
    eyebrow: 'Application Engine & Lock Order',
    title:
      'Synchronous hot paths inside QueueManager coordinate shards, background tasks, and events',
    caption:
      '<strong>Zero deadlocks:</strong> hot shard critical sections stay strictly synchronous (never <code>await</code> while holding a shard lock) and always follow one global lock hierarchy.',
    scene: {
      kind: 'hub',
      left: [
        { label: 'Push / Pull / Ack', sub: 'sync hot paths', tone: 'teal' },
        { label: 'Sweepers & Cron', sub: 'stall · cleanup · tick', tone: 'amber' },
      ],
      center: { label: 'QueueManager', sub: 'Shards + jobIndex', tone: 'pink' },
      right: [
        { label: 'Event Emitter', sub: 'WS · SSE · webhooks', tone: 'indigo' },
        { label: 'Storage Adapter', sub: 'WAL batcher / PG pool', tone: 'teal', shape: 'cylinder' },
      ],
      leftEdge: 'operations',
      rightEdge: 'side effects',
      footer: 'Every counter, heap, jobIndex, and processing map updates atomically together',
    },
  },
  'architecture/tcp-protocol': {
    eyebrow: 'Wire Framing & Pipelining',
    title: 'Length-prefixed MessagePack framing over Bun.listen with backpressure and frame guards',
    caption:
      '<strong>High-density I/O:</strong> each frame carries a 4-byte length prefix and compact MessagePack payload, capped at 64 MiB with per-connection auth state and clean teardown.',
    scene: {
      kind: 'pipeline',
      steps: [
        { badge: 'SOCK', label: 'TCP Socket', sub: 'Bun.listen + TLS', tone: 'indigo' },
        { badge: 'BUF', label: 'Frame Parser', sub: '4B header · 64MiB cap', tone: 'pink' },
        { badge: 'DEC', label: 'MsgPack Router', sub: 'cmd + auth check', tone: 'amber' },
        { badge: 'OUT', label: 'Pipelined Write', sub: 'matched by reqId', tone: 'teal' },
      ],
      edges: ['slice', 'decode', 'reply'],
      footer:
        'Socket close immediately releases eligible un-acked deliveries owned by that connection',
    },
  },
  'architecture/persistence': {
    eyebrow: 'Dual Persistence Backends',
    title:
      'Choose between low-latency SQLite WAL write batching and transactional PostgreSQL 17-19',
    caption:
      '<strong>Pluggable durability:</strong> SQLite batches writes (~10 ms default or instant <code>durable: true</code>) into a local WAL file, while PostgreSQL commits every transition atomically.',
    scene: {
      kind: 'compare',
      optionA: {
        badge: 'SQLITE WAL ENGINE',
        tone: 'teal',
        left: { label: 'Write Batcher', tone: 'pink' },
        right: { label: 'bun:sqlite WAL', tone: 'teal', shape: 'cylinder' },
        headline: 'In-memory hot indexes + async WAL batch commits.',
        detail: 'durable: true flushes immediately; S3 hot snapshots.',
        takeaway: 'Ultra-fast single-node persistence',
      },
      optionB: {
        badge: 'POSTGRESQL 17-19 ENGINE',
        tone: 'indigo',
        left: { label: 'PG Manager', tone: 'indigo' },
        right: { label: 'Schema v27', tone: 'indigo', shape: 'cylinder' },
        headline: 'SKIP LOCKED + DB leases + LISTEN/NOTIFY.',
        detail: 'Bounded pools, statement timeouts & partial FIFO index.',
        takeaway: 'Authoritative multi-broker coordination',
      },
    },
  },
  'architecture/model-based-testing': {
    eyebrow: 'Formal & Model Verification',
    title:
      'Verify state-machine invariants with TLA+ / TLC specs and fast-check campaigns against real DBs',
    caption:
      '<strong>Bugs caught mathematically:</strong> randomized command sequences hammer real TCP brokers and SQLite/PostgreSQL while asserting exact counters, leases, and zero lost jobs.',
    scene: {
      kind: 'pipeline',
      steps: [
        { badge: 'TLA+', label: 'Formal Specs', sub: 'TLC model checker', tone: 'indigo' },
        { badge: 'GEN', label: 'fast-check', sub: 'random op sequences', tone: 'pink' },
        {
          badge: 'SUT',
          label: 'Real Broker',
          sub: 'TCP + SQLite / PG',
          tone: 'amber',
          shape: 'cylinder',
        },
        { badge: 'INV', label: 'Invariant Check', sub: '0 lost · 0 drift', tone: 'teal' },
      ],
      edges: ['explore', 'execute', 'assert'],
      returnArc: {
        label: 'Any counterexample shrinks to a deterministic repro-model-*.test.ts',
        tone: 'rose',
      },
    },
  },
  'architecture/data-structures': {
    eyebrow: 'Hot-Path Data Structures',
    title: 'CompactJob, parallel-column 4-ary heaps, Float64Array temporal chunks, and bounded LRUs',
    caption:
      '<strong>Predictable O(log₄ n) &amp; O(1) ops:</strong> queues hash across shards via FNV-1a, pairing parallel-column 4-ary min-heaps with 128-entry Float64Array temporal chunks and O(1) bounded caches.',
    scene: {
      kind: 'dag',
      root: { label: 'FNV-1a Hash', sub: 'queue → shard[N]', tone: 'pink' },
      branches: [
        { label: '4-ary Col Heap', tone: 'indigo' },
        { label: 'F64 Temporal + LRU', tone: 'teal' },
        { label: 'O(1) jobIndex', tone: 'amber' },
      ],
      sink: { label: 'Shard[N] State', sub: 'bounded O(log₄ n) pull', tone: 'teal' },
      leftEdge: 'route to shard',
      rightEdge: 'updated together',
      footer: 'Heap membership, jobIndex, processing maps, and counters transition exactly once',
    },
  },
  'architecture/cron-scheduler': {
    eyebrow: 'Native Cron Engine',
    title:
      'Parse expressions with Bun.cron.parse(), track next-run heap, and fire overlap-safe ticks',
    caption:
      '<strong>Zero third-party cron deps:</strong> computes exact timezone-aware timestamps, skips stale ticks safely on restart, and persists execution counts.',
    scene: {
      kind: 'pipeline',
      steps: [
        { badge: 'PARSE', label: 'Bun.cron.parse', sub: '5-field + timezone', tone: 'indigo' },
        { badge: 'HEAP', label: 'Next-Run Queue', sub: 'min-timestamp order', tone: 'pink' },
        { badge: 'TICK', label: 'Due Check', sub: 'overlap + maxLimit', tone: 'amber' },
        { badge: 'PUSH', label: 'Enqueue Job', sub: 'persists nextRun', tone: 'teal' },
      ],
      edges: ['compute', 'schedule', 'dispatch'],
      returnArc: { label: 'Advances nextRun atomically before unlocking next cycle', tone: 'teal' },
    },
  },
} as const satisfies Record<string, DocIsoSpec>;
