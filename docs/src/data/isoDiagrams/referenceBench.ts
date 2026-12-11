import type { DocIsoSpec } from '../../components/diagrams/isoTypes';

export const REFERENCE_BENCH_ISO = {
  'guide/benchmarks': {
    eyebrow: 'Measured Native Throughput',
    title: 'Compare embedded SQLite, TCP MessagePack, and PostgreSQL 17-19 throughput',
    caption:
      '<strong>Real native measurements:</strong> every number records exact medians, p95/p99 latency, and durability mode so you pick the right backend with real data.',
    scene: {
      kind: 'compare',
      optionA: {
        badge: 'SQLITE WAL (EMBEDDED / TCP)',
        tone: 'teal',
        left: { label: 'addBulk()', tone: 'pink' },
        right: { label: 'SQLite WAL', tone: 'teal', shape: 'cylinder' },
        headline: '186,384 jobs/s embedded · 158,779 jobs/s TCP.',
        detail: '60,835 ops/s sequential durable embedded.',
        takeaway: 'Maximum throughput on 1 host',
      },
      optionB: {
        badge: 'POSTGRESQL 17-19 (HA FLEET)',
        tone: 'indigo',
        left: { label: 'N Brokers', tone: 'indigo' },
        right: { label: 'PG 19.0', tone: 'indigo', shape: 'cylinder' },
        headline: 'Transactional durability + active-active failover.',
        detail: 'Schema v22 partial FIFO index cuts heap fetches 99.9%.',
        takeaway: 'Predictable scale across Kubernetes pods',
      },
    },
  },
  'guide/bullmq-benchmark': {
    eyebrow: 'Head-to-Head Methodology',
    title: 'Isolated-CPU benchmarks comparing bunqueue directly against BullMQ + Redis',
    caption:
      '<strong>Apples-to-apples harness:</strong> identical job payloads, isolated broker and client CPUs, open-loop latency pacing, and strict exact-once delivery checks.',
    scene: {
      kind: 'compare',
      optionA: {
        badge: 'BUNQUEUE (MSGPACK / SQLITE)',
        tone: 'teal',
        left: { label: 'Bun Engine', tone: 'pink' },
        right: { label: 'RAM / WAL', tone: 'teal', shape: 'cylinder' },
        headline: 'Binary MessagePack TCP + event-driven scheduler.',
        detail: 'Faster bulk/concurrent ingest, tighter delayed timers.',
        takeaway: 'Zero Redis ops · honest SQLite trade-offs',
      },
      optionB: {
        badge: 'BULLMQ (NODE/BUN + REDIS 8)',
        tone: 'indigo',
        left: { label: 'ioredis Client', tone: 'neutral' },
        right: { label: 'Redis 8.10', tone: 'indigo', shape: 'cylinder' },
        headline: 'RESP protocol + multi-key Lua + C memory & AOF.',
        detail: 'Faster sustained AOF disk drain & smaller 1M-job RSS.',
        takeaway: 'Requires Redis daemon sizing & tuning',
      },
    },
  },
  'guide/sdk-benchmarks': {
    eyebrow: 'Cross-Language SDK Speed',
    title: 'Measure throughput and p99 latency across TypeScript, Python, Go, and Rust clients',
    caption:
      '<strong>One server, four native runtimes:</strong> benchmarks test pipelined batching, pooled connections, and concurrent workers against the same broker.',
    scene: {
      kind: 'hub',
      left: [
        { label: 'TS & Rust', sub: 'high-speed async I/O', tone: 'teal' },
        { label: 'Go & Python', sub: 'goroutines & threads', tone: 'indigo' },
      ],
      center: { label: 'MsgPack :6789', sub: 'Same binary protocol', tone: 'pink' },
      right: [
        { label: 'PUSHB / PULLB', sub: 'batched throughput', tone: 'amber' },
        { label: 'p50 / p95 / p99', sub: 'latency distributions', tone: 'teal' },
      ],
      leftEdge: 'pooled sockets',
      rightEdge: 'measured results',
      footer: 'All SDK benchmarks run on native host hardware with reproducible scripts',
    },
  },
  'guide/version-performance-2-9-4': {
    eyebrow: 'v2.9.4 Release Study',
    title: 'How flushing the reachable ACK frontier lifted TCP + SQLite lifecycle 10.87x',
    caption:
      '<strong>Eliminated partial-wave stalls:</strong> flushing ACKs as soon as every reachable active job buffers dropped median TCP elapsed time 90.8% (4,453 ms → 410 ms).',
    scene: {
      kind: 'pipeline',
      steps: [
        { badge: 'v2.9.3', label: '50ms ACK Wait', sub: '134.74 jobs/s TCP', tone: 'rose' },
        { badge: 'FIX', label: 'Frontier Flush', sub: 'no idle batch wait', tone: 'pink' },
        {
          badge: 'WAL',
          label: 'SQLite Commit',
          sub: '0 schema changes',
          tone: 'indigo',
          shape: 'cylinder',
        },
        { badge: 'v2.9.4', label: '10.87x Faster', sub: '1,465.14 jobs/s TCP', tone: 'teal' },
      ],
      edges: ['remove stall', 'commit', 'measure'],
      footer: 'All 88,000 jobs & 1,760 planned retries completed exactly once across 11 releases',
    },
  },
  'guide/glossary': {
    eyebrow: 'Mental Model Map',
    title: 'How core bunqueue terms—Queue, Job, Lease, Shard, DLQ, Saga—connect together',
    caption:
      '<strong>Quick vocabulary:</strong> read this page whenever you encounter a queue or distributed-systems term in the guides.',
    scene: {
      kind: 'hub',
      left: [
        { label: 'Queue & Job', sub: 'priority · delay · group', tone: 'indigo' },
        { label: 'Worker & Lease', sub: 'lock token · heartbeat', tone: 'teal' },
      ],
      center: { label: 'Core Terms', sub: 'bunqueue Glossary', tone: 'pink' },
      right: [
        { label: 'DLQ & Fencing', sub: 'at-least-once safety', tone: 'rose' },
        { label: 'Flow & Saga', sub: 'DAGs · compensation', tone: 'amber' },
      ],
      leftEdge: 'execution',
      rightEdge: 'reliability',
      footer: 'Every term links straight to the guide where it is used in practice',
    },
  },
  contributing: {
    eyebrow: 'Contributor Workflow',
    title: 'Branch, write a failing regression test, run Docker/model gates, and open a PR',
    caption:
      '<strong>Quality first:</strong> bunqueue validates every code change with Bun typecheck/format, fast-check model tests, isolated Docker sandboxes, and SDK conformance.',
    scene: {
      kind: 'pipeline',
      steps: [
        { badge: 'TEST', label: 'Repro Test', sub: 'fails before fix', tone: 'rose' },
        { badge: 'CODE', label: 'Minimal Fix', sub: 'files <= 300 lines', tone: 'pink' },
        { badge: 'GATE', label: 'Sandbox + Model', sub: 'test:sandbox + docs', tone: 'indigo' },
        { badge: 'PR', label: 'Green CI', sub: 'merged to main', tone: 'teal' },
      ],
      edges: ['implement', 'validate', 'review'],
      footer: 'Uses Bun-native tooling only: bun check, bun fmt, and bun test',
    },
  },
} as const satisfies Record<string, DocIsoSpec>;
