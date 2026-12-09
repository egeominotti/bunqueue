import type { DocIsoSpec } from '../../components/diagrams/isoTypes';

export const REFERENCE_HTTP_ISO = {
  reference: {
    eyebrow: 'Generated API Surface',
    title: 'Browse every exported TypeScript class, option type, and method from source',
    caption:
      '<strong>Always in sync with releases:</strong> generated via TypeDoc straight from the published TypeScript declarations for <code>bunqueue</code>, <code>bunqueue/client</code>, and <code>bunqueue/workflow</code>.',
    scene: {
      kind: 'hub',
      left: [
        { label: 'Queue & Worker', sub: 'bunqueue/client', tone: 'teal' },
        { label: 'Workflow Engine', sub: 'bunqueue/workflow', tone: 'indigo' },
      ],
      center: { label: 'TypeDoc API', sub: 'Versioned Reference', tone: 'pink' },
      right: [
        { label: 'Options & Events', sub: 'strict TS types', tone: 'amber' },
        { label: 'Server & Config', sub: 'defineConfig()', tone: 'neutral' },
      ],
      leftEdge: 'public exports',
      rightEdge: 'full signatures',
      footer: 'Select any symbol below to inspect parameters, return types, and examples',
    },
  },
  'api/http': {
    eyebrow: 'HTTP REST & Realtime (:6790)',
    title: 'Access queues, jobs, DLQ, crons, metrics, and SSE/WS streams over plain HTTP',
    caption:
      '<strong>Zero SDK required:</strong> every HTTP route shares <code>AUTH_TOKENS</code> bearer auth and native TLS with the TCP listener, returning consistent JSON envelopes.',
    scene: {
      kind: 'hub',
      left: [
        { label: 'REST Clients', sub: 'curl · fetch · proxies', tone: 'neutral' },
        { label: 'Live Streams', sub: 'SSE /events · WS /ws', tone: 'indigo' },
      ],
      center: { label: 'HTTP :6790', sub: '84 REST + 5 streams', tone: 'pink' },
      right: [
        { label: 'Jobs & Queues', sub: 'push · pull · limits', tone: 'teal' },
        { label: 'Ops & Metrics', sub: '/ready · /prometheus', tone: 'amber' },
      ],
      leftEdge: 'Bearer + TLS',
      rightEdge: 'JSON envelopes',
      footer: 'For high-throughput SDK workers prefer binary MessagePack TCP on port :6789',
    },
  },
  'api/http/jobs': {
    eyebrow: 'HTTP Job Lifecycle',
    title: 'Push single or bulk jobs, pull work, update progress, and ACK or FAIL over REST',
    caption:
      '<strong>31 job endpoints + SSE stream:</strong> enqueue with priority, delay, weight, tags, dedup, or groups, pull statelessly or with lock tokens, stream chunks, append logs, and inspect results.',
    scene: {
      kind: 'pipeline',
      steps: [
        { badge: 'POST', label: '/jobs & /bulk', sub: 'enqueue payload', tone: 'indigo' },
        { badge: 'GET', label: 'Pull / Batch', sub: 'optional lock token', tone: 'pink' },
        { badge: 'LOG', label: 'Progress & Lock', sub: 'extend + addLog', tone: 'amber' },
        { badge: 'END', label: '/ack or /fail', sub: 'settle or DLQ', tone: 'teal' },
      ],
      edges: ['admit', 'claim', 'settle'],
      footer:
        'Consistent { "ok": true, ... } envelopes across all /queues/:q/jobs and /jobs/:id routes',
    },
  },
  'api/http/queues': {
    eyebrow: 'HTTP Queue Administration',
    title: 'List queues, read per-state counts, pause/resume, and tune rate or stall limits',
    caption:
      '<strong>21 queue endpoints:</strong> inspect exact counts by state, manage paused queues, update rate/concurrency caps live, and configure stall detection.',
    scene: {
      kind: 'hub',
      left: [
        { label: 'Inspect Routes', sub: '/queues · /counts', tone: 'indigo' },
        { label: 'Limit Routes', sub: 'rate · concurrency', tone: 'amber' },
      ],
      center: { label: '/queues/:q/*', sub: '21 admin routes', tone: 'pink' },
      right: [
        { label: 'Lifecycle', sub: 'pause · drain · clean', tone: 'teal' },
        { label: 'Stall & Groups', sub: 'config + group rules', tone: 'neutral' },
      ],
      leftEdge: 'Bearer auth',
      rightEdge: 'atomic changes',
      footer: 'For push-based count updates without polling, subscribe to queue:counts over WS/SSE',
    },
  },
  'api/http/dlq-cron': {
    eyebrow: 'HTTP DLQ, Cron & Webhooks',
    title: 'Inspect and replay dead letters, schedule recurring crons, and manage webhooks',
    caption:
      '<strong>14 operational routes:</strong> triage DLQ entries with filters, create or remove cron schedules, and register HMAC-signed webhook endpoints.',
    scene: {
      kind: 'hub',
      left: [
        { label: '/dlq/*', sub: 'stats · retry · purge', tone: 'rose' },
        { label: '/crons', sub: 'create · list · delete', tone: 'indigo' },
      ],
      center: { label: 'HTTP :6790', sub: '14 ops endpoints', tone: 'pink' },
      right: [
        { label: '/webhooks', sub: 'register + counters', tone: 'teal' },
        { label: 'Durable Store', sub: 'SQLite or PG 17-19', tone: 'amber', shape: 'cylinder' },
      ],
      leftEdge: 'REST mutations',
      rightEdge: 'persisted state',
      footer: 'All mutations validate payloads strictly and return actionable 400 error details',
    },
  },
  'api/http/monitoring': {
    eyebrow: 'HTTP Health & Telemetry',
    title: 'Wire /healthz and /ready probes, scrape /prometheus, and inspect heap or storage',
    caption:
      '<strong>18 telemetry endpoints:</strong> probes stay fast and public for Kubernetes/Docker, while <code>/stats</code>, <code>/storage</code>, and optional <code>METRICS_AUTH</code> protect internals.',
    scene: {
      kind: 'hub',
      left: [
        { label: 'Probes (Public)', sub: '/healthz · /ready', tone: 'teal' },
        { label: 'Metrics Scrape', sub: '/prometheus · /stats', tone: 'amber' },
      ],
      center: { label: 'Telemetry API', sub: '18 HTTP routes', tone: 'pink' },
      right: [
        { label: 'Workers & Heap', sub: '/workers · /heapstats', tone: 'indigo' },
        { label: 'Storage Health', sub: '/storage · /dashboard', tone: 'neutral' },
      ],
      leftEdge: 'K8s & Prom',
      rightEdge: 'live snapshots',
      footer: 'Returns HTTP 503 on /ready when storage degrades or during graceful SIGTERM drain',
    },
  },
  'api/http/realtime-events': {
    eyebrow: 'SSE & WebSocket Pub/Sub',
    title: 'Stream 86 job/queue events live over SSE or dispatch commands over WebSocket',
    caption:
      '<strong>Zero polling:</strong> subscribe to <code>GET /events</code> for one-way browser feeds, or connect <code>WS /ws</code> for wildcard pub/sub plus JSON command execution.',
    scene: {
      kind: 'compare',
      optionA: {
        badge: 'SERVER-SENT EVENTS (SSE)',
        tone: 'teal',
        left: { label: 'GET /events', tone: 'teal' },
        right: { label: 'EventSource', tone: 'neutral' },
        headline: 'Lightweight one-way push stream over standard HTTP.',
        detail: 'Global or per-queue (/events/queues/:q) auto-reconnect.',
        takeaway: 'Best for dashboards & live activity feeds',
      },
      optionB: {
        badge: 'WEBSOCKET (/ws)',
        tone: 'indigo',
        left: { label: 'WS /ws', tone: 'indigo' },
        right: { label: 'Bidirectional', tone: 'pink' },
        headline: '86 events + wildcards and JSON commands.',
        detail: 'Runs any TCP protocol command as JSON on one socket.',
        takeaway: 'Best for interactive consoles & live control',
      },
    },
  },
} as const satisfies Record<string, DocIsoSpec>;
