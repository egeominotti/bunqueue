import type { DocIsoSpec } from '../../components/diagrams/isoTypes';

export const REFERENCE_TCP_ISO = {
  'api/tcp': {
    eyebrow: 'Binary Wire Protocol (:6789)',
    title: '4-byte length-prefixed MessagePack frames with pipelining, auth, and native TLS',
    caption:
      '<strong>Built for speed:</strong> every official SDK speaks this compact framed binary protocol over persistent sockets with request IDs for out-of-order pipelining.',
    scene: {
      kind: 'pipeline',
      steps: [
        { badge: 'HDR', label: '4B Length', sub: 'big-endian uint32', tone: 'indigo' },
        { badge: 'MSG', label: 'MsgPack Frame', sub: '{ cmd, reqId, ... }', tone: 'pink' },
        { badge: 'AUTH', label: 'TLS + Token', sub: '64 MiB frame cap', tone: 'amber' },
        { badge: 'RES', label: 'JSON/MP Reply', sub: '{ ok, reqId, ... }', tone: 'teal' },
      ],
      edges: ['frame', 'dispatch', 'pipeline'],
      footer:
        'Send Auth as first frame when AUTH_TOKENS is enabled; reuse connections with pooling',
    },
  },
  'api/tcp/jobs': {
    eyebrow: 'TCP Job Commands',
    title: 'PUSH, PUSHB, PUSHF, PULL, ACK, FAIL, logs, and lock extensions over one socket',
    caption:
      '<strong>Hot path commands:</strong> push single jobs, batches, or atomic flow graphs; pull with fenced owner lock tokens; extend locks and settle cleanly.',
    scene: {
      kind: 'pipeline',
      steps: [
        { badge: 'PUSH', label: 'PUSH / PUSHB', sub: 'or atomic PUSHF', tone: 'indigo' },
        { badge: 'PULL', label: 'PULL / PULLB', sub: 'returns job + token', tone: 'pink' },
        { badge: 'LOCK', label: 'ExtendLock', sub: 'AddLog + Progress', tone: 'amber' },
        { badge: 'ACK', label: 'ACK / FAIL', sub: 'fenced settlement', tone: 'teal' },
      ],
      edges: ['admit', 'claim', 'settle'],
      returnArc: {
        label: 'Stale lock token on ACK/FAIL returns safe no-op (fenced)',
        tone: 'teal',
      },
    },
  },
  'api/tcp/queries': {
    eyebrow: 'TCP Read-Only Queries',
    title:
      'Fetch jobs, states, results, progress, counts, and child outputs without mutating state',
    caption:
      '<strong>Low-latency reads:</strong> query individual jobs by ID or custom ID, paginate queues deterministically, or read completed flow child results.',
    scene: {
      kind: 'hub',
      left: [
        { label: 'Single Job', sub: 'GetJob · GetState', tone: 'indigo' },
        { label: 'Queue Scans', sub: 'GetJobs · GetCounts', tone: 'teal' },
      ],
      center: { label: 'Read Queries', sub: 'Zero lock mutation', tone: 'pink' },
      right: [
        { label: 'Results & Logs', sub: 'GetResult · GetProgress', tone: 'amber' },
        { label: 'Flow Results', sub: 'GetChildrenValues', tone: 'teal' },
      ],
      leftEdge: 'reqId query',
      rightEdge: 'structured data',
      footer: 'Paginated queries use deterministic ordering across memory, SQLite, and PostgreSQL',
    },
  },
  'api/tcp/control': {
    eyebrow: 'TCP Control, Limits & Groups',
    title: 'Pause, drain, clean, update limits, and manage 14 FIFO job-group commands',
    caption:
      '<strong>Full administrative power:</strong> cancel or promote jobs, tune rate and concurrency limits live, configure stall/DLQ policy, and control per-tenant groups.',
    scene: {
      kind: 'hub',
      left: [
        { label: 'Queue Control', sub: 'Pause · Drain · Clean', tone: 'amber' },
        { label: 'Limits & Policy', sub: 'Rate · Stall · DLQCfg', tone: 'indigo' },
      ],
      center: { label: 'Control Plane', sub: 'Atomic broker mutations', tone: 'pink' },
      right: [
        { label: '14 Group Cmds', sub: 'Pause · Rate · Priority', tone: 'teal' },
        { label: 'Job Edits', sub: 'Cancel · Promote · Data', tone: 'neutral' },
      ],
      leftEdge: 'control frames',
      rightEdge: 'live state update',
      footer: 'All mutations take effect immediately and persist cleanly across restarts',
    },
  },
  'api/tcp/dlq': {
    eyebrow: 'TCP Dead Letter Commands',
    title: 'List DLQ entries, check failure stats, replay by filter, or purge dead letters',
    caption:
      '<strong>Exact triage over TCP:</strong> inspect DLQ reasons, run targeted replays with <code>filter.limit</code>/<code>offset</code>, or replay completed jobs safely.',
    scene: {
      kind: 'pipeline',
      steps: [
        { badge: 'STAT', label: 'GetDlqStats', sub: 'counts by reason', tone: 'amber' },
        { badge: 'LIST', label: 'Dlq Query', sub: 'filter + paginate', tone: 'indigo' },
        { badge: 'ACT', label: 'RetryDlq', sub: 'by ID or filter', tone: 'teal' },
        { badge: 'PRG', label: 'Purge / Clean', sub: 'reclaim storage', tone: 'rose' },
      ],
      edges: ['triage', 'select', 'resolve'],
      footer: 'Used under the hood by both bunqueue top and bunqueue dlq CLI commands',
    },
  },
  'api/tcp/cron': {
    eyebrow: 'TCP Cron Commands',
    title: 'Create, update, inspect, and delete recurring cron or interval jobs over TCP',
    caption:
      '<strong>Durable schedules:</strong> pass standard cron strings or fixed <code>repeatEvery</code> intervals with timezone, max-run limits, and custom job options.',
    scene: {
      kind: 'pipeline',
      steps: [
        { badge: 'ADD', label: 'Cron (Upsert)', sub: 'schedule + timezone', tone: 'indigo' },
        { badge: 'LIST', label: 'CronList / Get', sub: 'nextRun + executions', tone: 'pink' },
        { badge: 'FIRE', label: 'Auto Enqueue', sub: 'standard queue job', tone: 'teal' },
        { badge: 'DEL', label: 'CronDelete', sub: 'clean removal', tone: 'neutral' },
      ],
      edges: ['persist', 'tick', 'manage'],
      footer: 'Validated with the exact same jobOptions rules as PUSH before persisting',
    },
  },
  'api/tcp/flows': {
    eyebrow: 'TCP Flow Dependency Commands',
    title: 'Build atomic multi-queue job DAGs with PUSHF and read child results on completion',
    caption:
      '<strong>Zero partial trees:</strong> modern SDKs submit the entire DAG in one atomic <code>PUSHF</code> frame; <code>MoveToWaitingChildren</code> and <code>UpdateParent</code> support dynamic and legacy flows.',
    scene: {
      kind: 'dag',
      root: { label: 'PUSHF Frame', sub: 'atomic DAG commit', tone: 'pink' },
      branches: [
        { label: 'Child Job 1', tone: 'indigo' },
        { label: 'Child Job 2', tone: 'teal' },
      ],
      sink: { label: 'Parent Job', sub: 'GetChildrenValues', tone: 'amber' },
      leftEdge: 'waiting-children',
      rightEdge: 'all children ACK',
      footer: 'Children and parents can live in different queues and still synchronize atomically',
    },
  },
  'api/tcp/monitoring': {
    eyebrow: 'TCP Monitoring & Dashboard Commands',
    title: 'Stream Stats, Metrics, Prometheus, and Dashboard snapshots over port 6789',
    caption:
      '<strong>Powers bunqueue top:</strong> fetch aggregated queue summaries, throughput EMA rates, latency percentiles, and per-queue limits over a single socket.',
    scene: {
      kind: 'hub',
      left: [
        { label: 'bunqueue top', sub: 'live TUI polling', tone: 'teal' },
        { label: 'CLI & SDKs', sub: 'doctor · metrics', tone: 'indigo' },
      ],
      center: { label: 'TCP Telemetry', sub: 'Stats · Dashboard*', tone: 'pink' },
      right: [
        { label: 'Queue Health', sub: 'waiting · active · dlq', tone: 'amber' },
        { label: 'Latency & Mem', sub: 'EMA rates · heap', tone: 'neutral' },
      ],
      leftEdge: 'read frames',
      rightEdge: 'zero-copy stats',
      footer: 'Reuses the same authenticated TCP connection as normal client operations',
    },
  },
  'api/tcp/workers': {
    eyebrow: 'TCP Workers, Heartbeats & Webhooks',
    title: 'Register worker heartbeats for liveness visibility and manage webhooks over TCP',
    caption:
      '<strong>Live fleet visibility:</strong> SDK workers send periodic heartbeats so <code>ListWorkers</code> and <code>bunqueue top</code> show active concurrency and last-seen time.',
    scene: {
      kind: 'hub',
      left: [
        { label: 'Worker Fleet', sub: 'Register · Heartbeat', tone: 'teal' },
        { label: 'Webhook Admin', sub: 'Add · List · Remove', tone: 'indigo' },
      ],
      center: { label: 'Registry State', sub: 'Live workers + hooks', tone: 'pink' },
      right: [
        { label: 'Liveness View', sub: 'ListWorkers · top', tone: 'amber' },
        { label: 'Event Dispatch', sub: 'Signed HTTP POST', tone: 'teal' },
      ],
      leftEdge: 'keepalive & config',
      rightEdge: 'visibility & hooks',
      footer: 'UnregisterWorker cleanly removes a worker during graceful SIGTERM shutdown',
    },
  },
  'api/types': {
    eyebrow: 'Shared TypeScript Contracts',
    title: 'End-to-end strict types across Jobs, Queues, Workers, Flows, and Workflows',
    caption:
      '<strong>Catch bugs at compile time:</strong> parameterize <code>Queue&lt;Data, Result&gt;</code> and <code>Worker&lt;Data, Result&gt;</code> once so payloads and return values stay type-safe everywhere.',
    scene: {
      kind: 'pipeline',
      steps: [
        { badge: 'T', label: 'Job<Data, Res>', sub: 'generic payload', tone: 'indigo' },
        { badge: 'Q', label: 'QueueOptions', sub: 'embedded / TCP / TLS', tone: 'pink' },
        { badge: 'W', label: 'WorkerOptions', sub: 'concurrency · lock', tone: 'teal' },
        { badge: 'EV', label: 'Events & DLQ', sub: 'typed listeners', tone: 'amber' },
      ],
      edges: ['add<T>', 'process<T,R>', 'on(event)'],
      footer: 'Exported from both bunqueue/client (Bun) and bunqueue-client (Node.js / Deno)',
    },
  },
} as const satisfies Record<string, DocIsoSpec>;
