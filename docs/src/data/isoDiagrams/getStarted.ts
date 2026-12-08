import type { DocIsoSpec } from '../../components/diagrams/isoTypes';

export const GET_STARTED_ISO = {
  'guide/quickstart': {
    eyebrow: '60-Second Mental Model',
    title: 'Add a job, persist to SQLite WAL, and process it in one Bun file',
    caption:
      '<strong>Zero external services:</strong> pass <code>embedded: true</code> to run Queue, SQLite WAL storage, and Worker in a single process—no Redis or Docker needed.',
    scene: {
      kind: 'pipeline',
      steps: [
        { badge: 'APP', label: 'Your Code', sub: 'queue.add()', tone: 'neutral' },
        { badge: 'QUEUE', label: 'bunqueue', sub: 'priority + retry', tone: 'pink' },
        {
          badge: 'WAL',
          label: 'SQLite File',
          sub: 'optional dataPath',
          tone: 'indigo',
          shape: 'cylinder',
        },
        { badge: 'RUN', label: 'Worker', sub: 'async (job) => {}', tone: 'teal' },
      ],
      edges: ['push', 'persist', 'pull'],
      footer: 'Drop embedded: true later to point the exact same code at a standalone server',
    },
  },
  'guide/introduction': {
    eyebrow: 'Core Architecture',
    title: 'Producers enqueue work, bunqueue schedules and persists it, workers process it',
    caption:
      '<strong>One unified engine:</strong> queues, retries, cron schedules, flows, and dead letters all share the same core whether embedded in Bun or served over TCP.',
    scene: {
      kind: 'hub',
      left: [
        { label: 'Producers', sub: 'API · SDKs · HTTP', tone: 'neutral' },
        { label: 'Cron & Flows', sub: 'schedules · DAGs', tone: 'amber' },
      ],
      center: { label: 'bunqueue Core', sub: 'Shards · Leases · DLQ', tone: 'pink' },
      right: [
        { label: 'Workers', sub: 'pull · heartbeat · ack', tone: 'teal' },
        { label: 'SQLite / PG', sub: 'WAL file or PG 17-19', tone: 'indigo', shape: 'cylinder' },
      ],
      leftEdge: 'enqueue',
      rightEdge: 'dispatch & persist',
      footer: 'BullMQ-compatible API with memory, SQLite WAL, or PostgreSQL 17-19 storage',
    },
  },
  'guide/installation': {
    eyebrow: 'Pick Your Package',
    title: 'Install bunqueue on Bun, or connect any language over TCP :6789',
    caption:
      '<strong>Two simple paths:</strong> Bun apps install <code>bunqueue</code> directly; Node.js, Deno, Python, Go, and Rust connect to a running server with their native SDK.',
    scene: {
      kind: 'compare',
      optionA: {
        badge: 'PATH A · BUN RUNTIME',
        tone: 'teal',
        left: { label: 'bun add', tone: 'neutral' },
        right: { label: 'bunqueue', tone: 'teal' },
        headline: 'Embedded engine + standalone server + CLI.',
        detail: 'Requires Bun 1.4.0+; 1 runtime dep (msgpackr).',
        takeaway: 'Best for Bun apps & local server',
      },
      optionB: {
        badge: 'PATH B · POLYGLOT CLIENT',
        tone: 'indigo',
        left: { label: 'TS/Py/Go/Rs', tone: 'indigo' },
        right: { label: 'Server :6789', tone: 'pink', shape: 'cylinder' },
        headline: 'Connect from Node.js, Deno, Python, Go, or Rust.',
        detail: 'Run server via Docker image or standalone binary.',
        takeaway: 'Best for multi-language teams & K8s',
      },
    },
  },
  'guide/migration': {
    eyebrow: 'Drop-In Upgrade',
    title: 'Keep your BullMQ Queue, Worker, and FlowProducer code; drop Redis',
    caption:
      '<strong>Minimal diff:</strong> swap the import path, replace Redis connection options with <code>embedded: true</code> or TCP <code>connection</code>, and keep your job handlers.',
    scene: {
      kind: 'compare',
      optionA: {
        badge: 'BEFORE · BULLMQ + REDIS',
        tone: 'rose',
        left: { label: 'App + Workers', tone: 'neutral' },
        right: { label: 'Redis Cluster', tone: 'rose', shape: 'cylinder' },
        headline: 'Separate Redis cluster, memory limits & tuning.',
        detail: 'Extra network hops, sentinel/cluster ops & paid add-ons.',
        takeaway: 'Higher infra footprint to operate',
      },
      optionB: {
        badge: 'AFTER · BUNQUEUE',
        tone: 'teal',
        left: { label: 'Same API', tone: 'pink' },
        right: { label: 'SQLite / PG', tone: 'teal', shape: 'cylinder' },
        headline: 'Same Queue, Worker, QueueEvents & FlowProducer.',
        detail: 'Built-in DLQ, workflows, cron, MCP & terminal UI.',
        takeaway: 'Zero Redis to patch or bill',
      },
    },
  },
  'guide/comparison': {
    eyebrow: 'Side-By-Side Architecture',
    title: 'Zero-infra SQLite (or HA PostgreSQL) vs Redis-backed BullMQ',
    caption:
      '<strong>Different tradeoffs:</strong> bunqueue eliminates Redis for single-node speed and uses PostgreSQL 17-19 for multi-broker HA, while keeping a familiar BullMQ-style API.',
    scene: {
      kind: 'compare',
      optionA: {
        badge: 'BUNQUEUE',
        tone: 'teal',
        left: { label: '1 Binary', tone: 'pink' },
        right: { label: 'SQLite / PG', tone: 'teal', shape: 'cylinder' },
        headline: '186k bulk/s embedded · 158k/s TCP · 0 Redis.',
        detail: 'MIT license: DLQ, Workflows, MCP, TUI & S3 built in.',
        takeaway: 'Single stack from laptop to Kubernetes',
      },
      optionB: {
        badge: 'BULLMQ',
        tone: 'indigo',
        left: { label: 'Node.js App', tone: 'neutral' },
        right: { label: 'Redis 7+', tone: 'indigo', shape: 'cylinder' },
        headline: 'Mature Node.js ecosystem tied to Redis.',
        detail: 'Groups, rate-limit Pro features & UI require extras.',
        takeaway: 'Requires always-on Redis infrastructure',
      },
    },
  },
  'guide/bun-background-jobs': {
    eyebrow: 'Background Process Architecture',
    title: 'Fragile timers & scripts vs a crash-safe Bun background job queue',
    caption:
      '<strong>Persist before returning:</strong> bunqueue backs background jobs with SQLite WAL or PostgreSQL so crashes never drop in-flight work.',
    scene: {
      kind: 'compare',
      optionA: {
        badge: 'AD-HOC · TIMERS / PM2',
        tone: 'rose',
        left: { label: 'HTTP / App', tone: 'neutral' },
        right: { label: 'setInterval', tone: 'rose' },
        headline: 'In-memory tasks vanish on restart or SIGKILL.',
        detail: 'No backoff, concurrency caps, DLQ, or stall recovery.',
        takeaway: 'Process manager != durable task queue',
      },
      optionB: {
        badge: 'DURABLE · BUNQUEUE',
        tone: 'teal',
        left: { label: 'Queue.add()', tone: 'pink' },
        right: { label: 'SQLite / PG', tone: 'teal', shape: 'cylinder' },
        headline: 'Embedded 1-file SQLite or standalone TCP broker.',
        detail: 'Retries, heartbeats, cron, DLQ & bunqueue top built in.',
        takeaway: 'Zero Redis, survives restarts cleanly',
      },
    },
  },
} as const satisfies Record<string, DocIsoSpec>;
