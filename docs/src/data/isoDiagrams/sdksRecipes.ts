import type { DocIsoSpec } from '../../components/diagrams/isoTypes';

export const SDKS_RECIPES_ISO = {
  'guide/sdks': {
    eyebrow: 'Polyglot Wire Protocol',
    title: 'Connect TypeScript, Python, Go, and Rust over one fast binary MessagePack TCP socket',
    caption:
      '<strong>One server, four languages:</strong> push a job from a TypeScript API and process it in a Python ML worker or Rust service with zero translation glue.',
    scene: {
      kind: 'hub',
      left: [
        { label: 'TS / Python', sub: 'Node · Deno · Bun · Py', tone: 'indigo' },
        { label: 'Go / Rust', sub: 'native async clients', tone: 'amber' },
      ],
      center: { label: 'bunqueue :6789', sub: 'MessagePack TCP + TLS', tone: 'pink' },
      right: [
        { label: 'Shared Queues', sub: 'same jobs · DLQ · flows', tone: 'teal' },
        { label: 'SQLite / PG', sub: 'durable persistence', tone: 'indigo', shape: 'cylinder' },
      ],
      leftEdge: 'binary frames',
      rightEdge: 'unified state',
      footer: 'All 4 official SDKs pass the shared conformance suite against real brokers',
    },
  },
  'guide/sdks/typescript': {
    eyebrow: 'TypeScript SDK',
    title: 'Use bunqueue/client on Bun or bunqueue-client on Node.js, Deno, and Workers',
    caption:
      '<strong>Identical TypeScript API:</strong> same <code>Queue</code>, <code>Worker</code>, <code>FlowProducer</code>, <code>QueueEvents</code>, and Simple Mode across every JS runtime.',
    scene: {
      kind: 'compare',
      optionA: {
        badge: 'BUN · bunqueue/client',
        tone: 'teal',
        left: { label: 'Bun App', tone: 'teal' },
        right: { label: 'Embedded/TCP', tone: 'pink', shape: 'cylinder' },
        headline: 'Runs embedded SQLite or connects over TCP :6789.',
        detail: 'Zero-config local dev; swap to server with 1 option.',
        takeaway: 'Best for Bun backends & embedded queues',
      },
      optionB: {
        badge: 'NODE / DENO · bunqueue-client',
        tone: 'indigo',
        left: { label: 'Node / Deno', tone: 'indigo' },
        right: { label: 'Server :6789', tone: 'pink', shape: 'cylinder' },
        headline: 'Connection pool, auto-reconnect, TLS & pipelining.',
        detail: 'Full Queue, Worker, Flows & Simple Mode over TCP.',
        takeaway: 'Best for Node.js, Deno & edge runtimes',
      },
    },
  },
  'guide/sdks/python': {
    eyebrow: 'Python SDK (Protocol v3)',
    title: 'Run threaded Workers, ACK batching, atomic flows, and Simple Mode over TCP',
    caption:
      '<strong>Built for Python AI &amp; backend teams:</strong> install <code>bunqueue-client</code> (Python 3.10+) with concurrent workers, automatic heartbeats, and verified TLS.',
    scene: {
      kind: 'pipeline',
      steps: [
        { badge: 'PY', label: 'Python App', sub: 'Queue / Bunqueue', tone: 'indigo' },
        { badge: 'TCP', label: 'MsgPack v3', sub: 'TCP :6789 + TLS', tone: 'pink' },
        {
          badge: 'SRV',
          label: 'bunqueue',
          sub: 'SQLite or PG 17-19',
          tone: 'amber',
          shape: 'cylinder',
        },
        { badge: 'ML', label: 'Threaded Worker', sub: 'ack_batch + retries', tone: 'teal' },
      ],
      edges: ['push', 'persist', 'pull + ack'],
      footer: 'pip install bunqueue-client · Python 3.10+ · Simple Mode & FlowProducer included',
    },
  },
  'guide/sdks/go': {
    eyebrow: 'Go SDK (Protocol v3)',
    title: 'Dispatch goroutine workers with panic recovery, atomic flows, and verified TLS',
    caption:
      '<strong>Idiomatic Go 1.26.5+:</strong> bounded goroutine pools, full panic recovery, typed <code>errors.As</code> handling, and optional <code>HeartbeatIntervalS</code> lock renewal.',
    scene: {
      kind: 'pipeline',
      steps: [
        { badge: 'GO', label: 'Go Service', sub: 'NewQueue / Add', tone: 'teal' },
        { badge: 'TCP', label: 'MsgPack v3', sub: '4-byte len + TLS', tone: 'pink' },
        {
          badge: 'SRV',
          label: 'bunqueue',
          sub: 'SQLite or PG 17-19',
          tone: 'indigo',
          shape: 'cylinder',
        },
        { badge: 'RUN', label: 'Goroutines', sub: 'panic-safe pool', tone: 'amber' },
      ],
      edges: ['enqueue', 'store', 'claim + ack'],
      footer: 'go get github.com/egeominotti/bunqueue/sdk/go · zero CGO dependencies',
    },
  },
  'guide/sdks/rust': {
    eyebrow: 'Rust SDK (Protocol v3)',
    title: 'Synchronous MessagePack TCP client with bounded threaded Workers and rustls TLS',
    caption:
      '<strong>Safe &amp; predictable systems client:</strong> Rust 1.85+ crate with always-verified <code>rustls</code> TLS, independent heartbeat connection, and panic-isolated telemetry.',
    scene: {
      kind: 'pipeline',
      steps: [
        { badge: 'RS', label: 'Rust Crate', sub: 'Queue / FlowProducer', tone: 'amber' },
        { badge: 'TLS', label: 'rustls + MP v3', sub: 'always verified', tone: 'pink' },
        { badge: 'SRV', label: 'bunqueue', sub: 'port :6789', tone: 'indigo', shape: 'cylinder' },
        { badge: 'THR', label: 'Thread Pool', sub: 'auto lock renewal', tone: 'teal' },
      ],
      edges: ['push', 'commit', 'pull + ack'],
      footer: 'cargo add bunqueue-client · Rust 1.85+ · ProcessError retryable vs unrecoverable',
    },
  },
  'guide/cli': {
    eyebrow: 'Single-Binary CLI',
    title: 'Start brokers, inspect queues, replay DLQs, run doctor, and launch bunqueue top',
    caption:
      '<strong>One command surface:</strong> manage local or remote TLS brokers from your terminal or CI pipelines with human-readable tables or <code>--json</code> output.',
    scene: {
      kind: 'hub',
      left: [
        { label: 'start · doctor', sub: 'boot & diagnostics', tone: 'teal' },
        { label: 'top · backup', sub: 'live TUI & S3 restore', tone: 'amber' },
      ],
      center: { label: 'bunqueue CLI', sub: 'TCP :6789 + --json', tone: 'pink' },
      right: [
        { label: 'queue · job · dlq', sub: 'push · retry · clean', tone: 'indigo' },
        { label: 'cron · webhook', sub: 'schedules & hooks', tone: 'teal' },
      ],
      leftEdge: 'ops commands',
      rightEdge: 'broker API',
      footer: 'Global flags (-H, -p, -t, --tls, --json) work consistently across subcommands',
    },
  },
  'guide/integrations': {
    eyebrow: 'Web Framework Pattern',
    title: 'Keep HTTP handlers under 5 ms by offloading slow work to bunqueue',
    caption:
      '<strong>Fast API responses:</strong> validate the request, enqueue a job, return <code>202 Accepted</code> immediately, and let background workers handle emails, PDFs, or AI calls.',
    scene: {
      kind: 'pipeline',
      steps: [
        { badge: 'HTTP', label: 'API Request', sub: 'POST /orders', tone: 'neutral' },
        { badge: '202', label: 'Route Handler', sub: 'queue.add() < 1ms', tone: 'teal' },
        { badge: 'BQ', label: 'bunqueue', sub: 'durable queue', tone: 'pink', shape: 'cylinder' },
        { badge: 'BG', label: 'Async Worker', sub: 'email · PDF · webhook', tone: 'indigo' },
      ],
      edges: ['validate', 'enqueue', 'process'],
      footer: 'Share one Queue singleton across routes and close workers cleanly on SIGTERM',
    },
  },
  'guide/hono': {
    eyebrow: 'Hono + bunqueue',
    title: 'Inject typed Queues into Hono context and return instant 202 responses',
    caption:
      '<strong>Lightweight & fast:</strong> wire bunqueue into Hono middleware once, enqueue work in route handlers, and expose a job-status endpoint in a few lines.',
    scene: {
      kind: 'pipeline',
      steps: [
        { badge: 'REQ', label: 'Hono Route', sub: 'app.post("/jobs")', tone: 'amber' },
        { badge: 'CTX', label: 'Queue Hook', sub: 'c.get("queue").add()', tone: 'pink' },
        {
          badge: 'DB',
          label: 'SQLite / PG',
          sub: 'persisted job ID',
          tone: 'indigo',
          shape: 'cylinder',
        },
        { badge: 'WRK', label: 'Worker Pool', sub: 'runs in background', tone: 'teal' },
      ],
      edges: ['202 + jobId', 'persist', 'execute'],
      footer: 'Works in embedded Bun mode or over TCP with bunqueue-client on Node/Deno',
    },
  },
  'guide/elysia': {
    eyebrow: 'Elysia + bunqueue',
    title: 'Decorate Elysia apps with end-to-end typed queues and background workers',
    caption:
      '<strong>Native Bun duo:</strong> attach your queues via <code>.decorate()</code>, validate payloads with Elysia schemas, and process jobs without blocking HTTP routes.',
    scene: {
      kind: 'pipeline',
      steps: [
        { badge: 'REQ', label: 'Elysia Route', sub: 'TypeBox schema check', tone: 'indigo' },
        { badge: 'DEC', label: '.decorate()', sub: 'typed queue instance', tone: 'pink' },
        {
          badge: 'WAL',
          label: 'bunqueue',
          sub: 'embedded or TCP',
          tone: 'teal',
          shape: 'cylinder',
        },
        { badge: 'WRK', label: 'Worker', sub: 'retries + DLQ safe', tone: 'amber' },
      ],
      edges: ['validated body', 'enqueue', 'run'],
      footer: 'Hook app.onStop() to call worker.close() and queue.close() gracefully',
    },
  },
  'guide/use-cases': {
    eyebrow: 'Production Blueprints',
    title: 'Map real workloads—email, webhooks, AI pipelines, billing—to the right feature',
    caption:
      '<strong>Pick the right primitive:</strong> combine rate limits, FIFO groups, cron schedules, flows, and Saga rollbacks without bolting on extra services.',
    scene: {
      kind: 'hub',
      left: [
        { label: 'Emails & Billing', sub: 'durable + idempotency', tone: 'teal' },
        { label: 'AI & Media Jobs', sub: 'flows + workflows', tone: 'indigo' },
      ],
      center: { label: 'bunqueue Patterns', sub: '1 engine, many shapes', tone: 'pink' },
      right: [
        { label: 'Multi-Tenant SaaS', sub: 'FIFO groups + caps', tone: 'amber' },
        { label: 'Scheduled & Edge', sub: 'cron + MQTT spool', tone: 'teal' },
      ],
      leftEdge: 'workloads',
      rightEdge: 'built-in features',
      footer: 'Every pattern below uses copy-pasteable TypeScript you can run right away',
    },
  },
  examples: {
    eyebrow: 'Runnable Examples',
    title: 'Explore tested examples from 10-line scripts to multi-broker PostgreSQL clusters',
    caption:
      '<strong>Copy and run:</strong> every snippet matches runnable scripts in the repository covering queues, workers, flows, sagas, MQTT edge bridges, and Kubernetes.',
    scene: {
      kind: 'hub',
      left: [
        { label: 'Core Scripts', sub: 'queues · retries · cron', tone: 'teal' },
        { label: 'Flows & Sagas', sub: 'DAGs · approvals · AI', tone: 'pink' },
      ],
      center: { label: 'examples/', sub: 'Verified runnable code', tone: 'indigo' },
      right: [
        { label: 'Polyglot SDKs', sub: 'TS · Py · Go · Rust', tone: 'amber' },
        { label: 'PG Multi-Broker', sub: 'Docker + failover', tone: 'teal' },
      ],
      leftEdge: 'basics',
      rightEdge: 'production',
      footer: 'Clone the repo and run any example locally with bun run examples/<file>.ts',
    },
  },
  simulator: {
    eyebrow: 'Interactive Sandbox',
    title: 'Watch jobs move through waiting, active, retry, and DLQ states in real time',
    caption:
      '<strong>Learn visually:</strong> tweak producer rate, worker concurrency, priorities, and failure odds below to see how backpressure and retries behave live.',
    scene: {
      kind: 'pipeline',
      steps: [
        { badge: 'GEN', label: 'Producers', sub: 'burst & priority', tone: 'indigo' },
        { badge: 'WAIT', label: 'Queue Depth', sub: 'waiting + delayed', tone: 'pink' },
        { badge: 'WORK', label: 'Workers', sub: 'concurrency slots', tone: 'teal' },
        { badge: 'END', label: 'Done / DLQ', sub: 'throughput + p99', tone: 'amber' },
      ],
      edges: ['push', 'pull', 'ack / fail'],
      returnArc: { label: 'Failed jobs retry with backoff before entering DLQ', tone: 'rose' },
    },
  },
  academy: {
    eyebrow: 'Guided Learning Path',
    title: 'Go from your first embedded job to production workflows and HA operations',
    caption:
      '<strong>Step-by-step curriculum:</strong> short, practical episodes pairing video walkthroughs with runnable code and reference guides.',
    scene: {
      kind: 'pipeline',
      steps: [
        { badge: 'L1', label: 'Foundations', sub: 'Queue · Worker · WAL', tone: 'teal' },
        { badge: 'L2', label: 'Reliability', sub: 'Retries · DLQ · Groups', tone: 'indigo' },
        { badge: 'L3', label: 'Orchestration', sub: 'Flows · Sagas · MCP', tone: 'pink' },
        { badge: 'L4', label: 'Production HA', sub: 'K8s · PG · Telemetry', tone: 'amber' },
      ],
      edges: ['build', 'harden', 'scale'],
      footer: 'Every episode links straight to the matching guide and runnable example',
    },
  },
} as const satisfies Record<string, DocIsoSpec>;
