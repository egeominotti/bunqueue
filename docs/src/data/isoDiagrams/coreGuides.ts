import type { DocIsoSpec } from '../../components/diagrams/isoTypes';

export const CORE_GUIDES_ISO = {
  'guide/queue': {
    eyebrow: 'Job Admission Flow',
    title: 'Add single or bulk jobs with priority, delay, and durable persistence',
    caption:
      '<strong>Fast by default:</strong> <code>add()</code> and <code>addBulk()</code> sort jobs into a priority/delay index, persist to SQLite or PostgreSQL, and wake idle workers immediately.',
    scene: {
      kind: 'pipeline',
      steps: [
        { badge: 'PUSH', label: 'queue.add()', sub: 'priority · delay · ttl', tone: 'neutral' },
        { badge: 'HEAP', label: 'Queue Index', sub: 'waiting or delayed', tone: 'pink' },
        {
          badge: 'DISK',
          label: 'SQLite / PG',
          sub: 'buffered or durable',
          tone: 'indigo',
          shape: 'cylinder',
        },
        { badge: 'WAKE', label: 'Ready Worker', sub: 'instant delivery', tone: 'teal' },
      ],
      edges: ['validate', 'commit', 'notify'],
      footer: 'Pass durable: true on SQLite for zero-buffer fsync before add() resolves',
    },
  },
  'guide/queue/deduplication': {
    eyebrow: 'Idempotency Guards',
    title: 'Prevent duplicate jobs with active jobId checks or TTL dedup keys',
    caption:
      '<strong>Two simple tools:</strong> pass <code>jobId</code> to block duplicate active jobs, or <code>dedup: &#123; id, ttl &#125;</code> for sliding-window suppression and debouncing.',
    scene: {
      kind: 'hub',
      left: [
        { label: 'Custom jobId', sub: 'active-job lock', tone: 'pink' },
        { label: 'dedup.id + ttl', sub: 'window & debounce', tone: 'indigo' },
      ],
      center: { label: 'Dedup Guard', sub: 'O(1) key check', tone: 'amber' },
      right: [
        { label: 'Duplicate Hit', sub: 'return existing / replace', tone: 'neutral' },
        { label: 'Unique Job', sub: 'enqueue once safely', tone: 'teal' },
      ],
      leftEdge: 'incoming add()',
      rightEdge: 'decision',
      footer: 'Always pair queue dedup with idempotent downstream writes',
    },
  },
  'guide/queue/manage': {
    eyebrow: 'Queue Operations',
    title: 'Inspect counts, pause intake, promote delayed jobs, or clean old rows',
    caption:
      '<strong>Full lifecycle control:</strong> every inspection and maintenance action works identically from TypeScript, Python, Go, Rust, HTTP, and the CLI.',
    scene: {
      kind: 'hub',
      left: [
        { label: 'Inspect APIs', sub: 'counts · getJobs · state', tone: 'indigo' },
        { label: 'Control APIs', sub: 'pause · promote · clean', tone: 'amber' },
      ],
      center: { label: 'Queue State', sub: 'live counters & rows', tone: 'pink' },
      right: [
        { label: 'Hot Memory', sub: 'instant O(1) counts', tone: 'teal' },
        { label: 'Durable Store', sub: 'SQLite / PG cleanup', tone: 'indigo', shape: 'cylinder' },
      ],
      leftEdge: 'admin commands',
      rightEdge: 'atomic update',
      footer: 'Use cleanAsync() to prune old completed rows directly from storage',
    },
  },
  'guide/rate-limiting': {
    eyebrow: 'Traffic Shaping',
    title: 'Smooth bursty traffic with per-queue rate limits and concurrency caps',
    caption:
      '<strong>Protect downstream APIs:</strong> rate limits bound jobs started per time window, while concurrency caps bound how many jobs run simultaneously.',
    scene: {
      kind: 'pipeline',
      steps: [
        { badge: 'BURST', label: 'Queued Jobs', sub: 'spike of 10k jobs', tone: 'amber' },
        { badge: 'RATE', label: 'Rate Limiter', sub: 'max N / duration', tone: 'pink' },
        { badge: 'CAP', label: 'Concurrency', sub: 'max active slots', tone: 'indigo' },
        { badge: 'API', label: 'Safe Workers', sub: 'zero 429 overload', tone: 'teal' },
      ],
      edges: ['throttle', 'slot check', 'run'],
      footer: 'Update limits live with setGlobalRateLimit() or per-group caps without restarting',
    },
  },
  'guide/queue/groups': {
    eyebrow: 'Fair Multi-Tenant FIFO',
    title: 'Keep jobs ordered per tenant group while round-robin prevents starvation',
    caption:
      '<strong>No noisy neighbor:</strong> jobs with the same <code>groupId</code> execute strictly in order, while workers cycle fairly across active tenant groups.',
    scene: {
      kind: 'dag',
      root: { label: 'Incoming Jobs', sub: 'tagged by groupId', tone: 'neutral' },
      branches: [
        { label: 'Tenant A (FIFO)', tone: 'pink' },
        { label: 'Tenant B (FIFO)', tone: 'indigo' },
        { label: 'Tenant C (FIFO)', tone: 'teal' },
      ],
      sink: { label: 'Worker Pool', sub: 'fair round-robin', tone: 'teal' },
      leftEdge: 'group partition',
      rightEdge: '1 active / group',
      footer: 'Use prefixKey for soft org isolation; pause or drain any single group on demand',
    },
  },
  'guide/worker': {
    eyebrow: 'Worker Execution Loop',
    title: 'Pull a job with a lease, run your async handler, and ACK with a result',
    caption:
      '<strong>Pull-based backpressure:</strong> workers fetch only up to their configured <code>concurrency</code>, renew leases automatically, and return results atomically.',
    scene: {
      kind: 'pipeline',
      steps: [
        { badge: 'PULL', label: 'Claim Job', sub: 'lease token issued', tone: 'indigo' },
        { badge: 'EXEC', label: 'Your Handler', sub: 'async (job) => res', tone: 'pink' },
        { badge: 'PING', label: 'Heartbeat', sub: 'extends lock TTL', tone: 'amber' },
        { badge: 'ACK', label: 'Completed', sub: 'result stored', tone: 'teal' },
      ],
      edges: ['claim', 'run', 'settle'],
      returnArc: { label: 'Throw error → retry with backoff or route to DLQ', tone: 'rose' },
    },
  },
  'guide/worker/errors': {
    eyebrow: 'Failure & Retry Loop',
    title: 'Transient errors retry with backoff; exhausted jobs land safely in the DLQ',
    caption:
      '<strong>Never silently dropped:</strong> tune <code>attempts</code> and exponential/fixed <code>backoff</code> for transient outages, or throw <code>UnrecoverableError</code> to skip straight to DLQ.',
    scene: {
      kind: 'pipeline',
      steps: [
        { badge: 'ERR', label: 'Handler Throws', sub: 'network / 5xx', tone: 'rose' },
        { badge: 'WAIT', label: 'Backoff Delay', sub: 'fixed or exponential', tone: 'amber' },
        { badge: 'TRY', label: 'Retry Attempt', sub: 'attempts < max', tone: 'indigo' },
        {
          badge: 'DLQ',
          label: 'Dead Letters',
          sub: 'inspect & replay',
          tone: 'pink',
          shape: 'cylinder',
        },
      ],
      edges: ['schedule', 're-pull', 'exhausted'],
      returnArc: {
        label: 'UnrecoverableError skips remaining retries directly to DLQ',
        tone: 'rose',
      },
    },
  },
  'guide/worker/reliability': {
    eyebrow: 'Lease & Stall Protection',
    title: 'Heartbeats keep active locks alive; dead workers are fenced and requeued',
    caption:
      '<strong>At-least-once safety:</strong> if a worker freezes or crashes without heartbeating, the stall sweeper reclaims the job and fences any late ACK from the old owner.',
    scene: {
      kind: 'pipeline',
      steps: [
        { badge: 'LOCK', label: 'Active Lease', sub: 'lockDuration (30s)', tone: 'teal' },
        { badge: 'HB', label: 'Heartbeat', sub: 'auto-renews lock', tone: 'indigo' },
        { badge: 'DEAD', label: 'Crash / Hang', sub: 'lock expires', tone: 'rose' },
        { badge: 'SWEEP', label: 'Fenced Requeue', sub: 'new owner claims', tone: 'amber' },
      ],
      edges: ['renew', 'missed', 'reclaim'],
      returnArc: {
        label: 'Stale ACK from old worker token is rejected safely (fenced)',
        tone: 'teal',
      },
    },
  },
  'guide/cpu-intensive-workers': {
    eyebrow: 'Keep Heartbeats Alive',
    title: 'Offload heavy CPU work to threads so the main event loop stays responsive',
    caption:
      '<strong>Prevent false stalls:</strong> synchronous CPU loops block heartbeats and TCP pings; run heavy compute inside worker threads or dedicated subprocesses.',
    scene: {
      kind: 'compare',
      optionA: {
        badge: 'BLOCKING MAIN THREAD',
        tone: 'rose',
        left: { label: 'Heavy CPU', tone: 'rose' },
        right: { label: 'Missed Ping', tone: 'amber' },
        headline: 'Event loop freezes during image/PDF/crypto work.',
        detail: 'Heartbeats stall → broker assumes crash & redelivers.',
        takeaway: 'Causes duplicate runs & timeout storms',
      },
      optionB: {
        badge: 'OFFLOADED COMPUTE POOL',
        tone: 'teal',
        left: { label: 'Async Loop', tone: 'teal' },
        right: { label: 'Worker Thread', tone: 'indigo' },
        headline: 'Main thread sends heartbeats while threads compute.',
        detail: 'Isolated CPU work, clean cancellation & steady latency.',
        takeaway: 'Zero false stalls under heavy CPU load',
      },
    },
  },
  'guide/cron': {
    eyebrow: 'Built-In Scheduler',
    title: 'Run recurring cron or interval jobs with timezone support and overlap guards',
    caption:
      '<strong>Zero external crontab:</strong> bunqueue tracks next-run timestamps in a native scheduler (using <code>Bun.cron.parse()</code>) and enqueues standard durable jobs on tick.',
    scene: {
      kind: 'pipeline',
      steps: [
        { badge: 'CRON', label: 'Schedule Rule', sub: 'cron or repeatEvery', tone: 'indigo' },
        { badge: 'TICK', label: 'Scheduler', sub: 'timezone + maxLimit', tone: 'pink' },
        { badge: 'JOB', label: 'Queue Push', sub: 'overlap-safe', tone: 'amber' },
        { badge: 'WORK', label: 'Worker Runs', sub: 'full retry & DLQ', tone: 'teal' },
      ],
      edges: ['due time', 'enqueue', 'execute'],
      returnArc: {
        label: 'Computes next run automatically and persists across restarts',
        tone: 'teal',
      },
    },
  },
  'guide/dlq': {
    eyebrow: 'Dead Letter Lifecycle',
    title: 'Capture failed jobs with full error history, filter root causes, and replay',
    caption:
      '<strong>Built-in safety net:</strong> every failed job keeps its payload, stack trace, and failure reason so you can fix the bug and replay selectively or in bulk.',
    scene: {
      kind: 'pipeline',
      steps: [
        { badge: 'FAIL', label: 'Retries Exhausted', sub: 'or discarded', tone: 'rose' },
        {
          badge: 'STORE',
          label: 'DLQ Storage',
          sub: 'reason + stack',
          tone: 'amber',
          shape: 'cylinder',
        },
        { badge: 'VIEW', label: 'Triage & Filter', sub: 'top · CLI · SDK', tone: 'indigo' },
        { badge: 'RETRY', label: 'Replay / Purge', sub: 'back to queue', tone: 'teal' },
      ],
      edges: ['park', 'inspect', 'replay'],
      returnArc: {
        label: 'Optional auto-retry rules replay transient failures automatically',
        tone: 'teal',
      },
    },
  },
  'guide/flow': {
    eyebrow: 'Atomic DAG Dependencies',
    title: 'Run child jobs in parallel and unlock the parent only when every child succeeds',
    caption:
      '<strong>Atomic commit:</strong> <code>FlowProducer.add()</code> persists the entire dependency tree together; the parent automatically receives every child result via <code>getChildrenValues()</code>.',
    scene: {
      kind: 'dag',
      root: { label: 'FlowProducer', sub: 'atomic PUSHF tree', tone: 'pink' },
      branches: [
        { label: 'Child A (Video)', tone: 'indigo' },
        { label: 'Child B (Audio)', tone: 'teal' },
        { label: 'Child C (Thumb)', tone: 'amber' },
      ],
      sink: { label: 'Parent Job', sub: 'runs once all finish', tone: 'pink' },
      leftEdge: 'fan-out parallel',
      rightEdge: 'fan-in results',
      footer: 'Parent stays in waiting-children state until 100% of dependencies complete',
    },
  },
  'guide/simple-mode': {
    eyebrow: 'One-Object API',
    title: 'Combine Queue and Worker into a single class for compact scripts and services',
    caption:
      '<strong>Less boilerplate, same engine:</strong> <code>new Bunqueue(name, handler)</code> wraps the exact same persistence, retries, and cron features in TypeScript and Python.',
    scene: {
      kind: 'compare',
      optionA: {
        badge: 'STANDARD MODE',
        tone: 'indigo',
        left: { label: 'new Queue()', tone: 'indigo' },
        right: { label: 'new Worker()', tone: 'teal' },
        headline: 'Separate producer and consumer classes.',
        detail: 'Ideal when API servers and worker fleets deploy apart.',
        takeaway: 'Best for microservices & separate scaling',
      },
      optionB: {
        badge: 'SIMPLE MODE',
        tone: 'pink',
        left: { label: 'Bunqueue()', tone: 'pink' },
        right: { label: 'Queue+Worker', tone: 'teal' },
        headline: 'One object handles add(), process, cron & batching.',
        detail: 'Available in both TypeScript and Python SDKs.',
        takeaway: 'Best for single-service apps & quick jobs',
      },
    },
  },
} as const satisfies Record<string, DocIsoSpec>;
