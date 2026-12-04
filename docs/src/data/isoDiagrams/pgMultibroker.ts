import type { DocIsoSpec } from '../../components/diagrams/isoTypes';

export const PG_MULTIBROKER_ISO = {
  'examples/postgres-multibroker': {
    eyebrow: 'End-to-End HA Blueprint',
    title: 'Run two or more stateless brokers sharing one authoritative PostgreSQL 17-19 database',
    caption:
      '<strong>Zero broker state:</strong> every broker coordinates claims with <code>SKIP LOCKED</code>, database-clock leases, and <code>LISTEN/NOTIFY</code> wakeups.',
    scene: {
      kind: 'hub',
      left: [
        { label: 'Broker A', sub: 'BUNQUEUE_BROKER_ID=a', tone: 'teal' },
        { label: 'Broker B', sub: 'BUNQUEUE_BROKER_ID=b', tone: 'teal' },
      ],
      center: {
        label: 'PostgreSQL 17-19',
        sub: 'Schema v22 · SKIP LOCKED',
        tone: 'indigo',
        shape: 'cylinder',
      },
      right: [
        { label: 'Queues & Flows', sub: 'shared FIFO & DAGs', tone: 'pink' },
        { label: 'Failover Ready', sub: 'fenced lease recovery', tone: 'amber' },
      ],
      leftEdge: 'tx + NOTIFY',
      rightEdge: 'authoritative state',
      footer:
        'Walk through Docker setup, workers, reliability controls, flows, and live validation',
    },
  },
  'examples/postgres-multibroker/docker': {
    eyebrow: 'Docker Compose Topology',
    title: 'Spin up PostgreSQL 19.0 plus three isolated brokers locally in one Compose stack',
    caption:
      '<strong>Reproducible local HA:</strong> three active brokers (<code>broker-a</code>, <code>broker-b</code>, <code>broker-c</code>) share one private Docker network and PostgreSQL namespace with clean teardown.',
    scene: {
      kind: 'hub',
      left: [
        { label: 'broker-a / b', sub: 'unique BROKER_IDs', tone: 'teal' },
        { label: 'broker-c', sub: 'DATA_PATH="" · /ready', tone: 'teal' },
      ],
      center: { label: 'Private Network', sub: 'internal: true', tone: 'pink' },
      right: [
        { label: 'postgres:19.0', sub: 'shared namespace', tone: 'indigo', shape: 'cylinder' },
        { label: 'verify.sh', sub: 'auto-teardown trap', tone: 'amber' },
      ],
      leftEdge: '3 active brokers',
      rightEdge: 'shared SQL pool',
      footer: 'Loopback-only ports + AUTH_TOKENS + METRICS_AUTH enabled out of the box',
    },
  },
  'examples/postgres-multibroker/queues-workers': {
    eyebrow: 'Cross-Broker Dispatch',
    title: 'Enqueue on Broker A, claim on Broker B—PostgreSQL keeps ownership atomic',
    caption:
      '<strong>No sticky routing needed:</strong> a producer can push to any broker pod and any worker on another pod pulls it immediately via <code>LISTEN/NOTIFY</code>.',
    scene: {
      kind: 'pipeline',
      steps: [
        { badge: 'ADD', label: 'Producer → A', sub: 'PUSH on broker-a', tone: 'indigo' },
        { badge: 'PG', label: 'PG Commit', sub: 'tx + pg_notify', tone: 'pink', shape: 'cylinder' },
        { badge: 'PULL', label: 'Broker B Wakes', sub: 'SKIP LOCKED claim', tone: 'teal' },
        { badge: 'ACK', label: 'Worker Settles', sub: 'fenced token ACK', tone: 'amber' },
      ],
      edges: ['insert', 'notify', 'claim'],
      footer: 'Zero double-claims even when dozens of brokers pull concurrently',
    },
  },
  'examples/postgres-multibroker/reliability': {
    eyebrow: 'Cluster-Wide Controls',
    title: 'Enforce rate limits, concurrency caps, deduplication, and DLQ globally across pods',
    caption:
      '<strong>Shared truth in SQL:</strong> rate limits, group FIFO locks, dedup keys, and stall expiry live in PostgreSQL so every broker obeys the exact same limits.',
    scene: {
      kind: 'hub',
      left: [
        { label: 'Rate & Group Caps', sub: 'shared counters', tone: 'amber' },
        { label: 'Dedup & Crons', sub: 'single cluster fire', tone: 'indigo' },
      ],
      center: { label: 'PG Coordination', sub: 'DB-clock leases', tone: 'pink', shape: 'cylinder' },
      right: [
        { label: 'Stall Recovery', sub: 'surviving pod reclaims', tone: 'teal' },
        { label: 'Cluster DLQ', sub: 'inspect from any pod', tone: 'rose' },
      ],
      leftEdge: 'atomic SQL checks',
      rightEdge: 'consistent guarantees',
      footer: 'Clock skew between broker VMs never corrupts lease expiry—PostgreSQL clock wins',
    },
  },
  'examples/postgres-multibroker/flows': {
    eyebrow: 'Multi-Broker DAG Flows',
    title: 'Run child jobs across different broker pods and unlock the parent atomically',
    caption:
      '<strong>Distributed DAGs:</strong> <code>PUSHF</code> commits parent and child edges in one PostgreSQL transaction; whichever pod finishes the last child unlocks the parent.',
    scene: {
      kind: 'dag',
      root: { label: 'Flow Push (Pod A)', sub: '1 atomic PG tx', tone: 'pink' },
      branches: [
        { label: 'Child 1 (Pod A)', tone: 'indigo' },
        { label: 'Child 2 (Pod B)', tone: 'teal' },
        { label: 'Child 3 (Pod B)', tone: 'amber' },
      ],
      sink: { label: 'Parent Unlocked', sub: 'getChildrenValues()', tone: 'teal' },
      leftEdge: 'parallel across pods',
      rightEdge: 'atomic counter = 0',
      footer: 'Zero orphaned parents even if a broker restarts between child completions',
    },
  },
  'examples/postgres-multibroker/operations': {
    eyebrow: 'Day-2 Fleet Operations',
    title: 'Probe /ready per pod, run doctor --pg <url>, and coordinate schema upgrades',
    caption:
      '<strong>Predictable operations:</strong> keep each pod on its own <code>BUNQUEUE_BROKER_ID</code>, scrape <code>/prometheus</code>, and never mix binary versions across a schema bump.',
    scene: {
      kind: 'pipeline',
      steps: [
        { badge: 'DOC', label: 'doctor --pg', sub: 'verify schema & pool', tone: 'pink' },
        { badge: 'OBS', label: 'top + /ready', sub: 'per-pod health', tone: 'teal' },
        { badge: 'UPG', label: 'Recreate Roll', sub: 'safe schema bumps', tone: 'indigo' },
        {
          badge: 'BAK',
          label: 'PG PITR',
          sub: 'provider snapshots',
          tone: 'amber',
          shape: 'cylinder',
        },
      ],
      edges: ['check', 'monitor', 'protect'],
      footer: 'Scale replicas horizontally as long as replicas × poolSize fits PG max_connections',
    },
  },
  'examples/postgres-multibroker/validation': {
    eyebrow: 'Chaos & Verification Evidence',
    title: 'Every multi-broker invariant is tested against live PostgreSQL 17, 18, and 19',
    caption:
      '<strong>Proven under faults:</strong> automated test suites verify zero lost jobs, zero duplicate completions, and clean lease recovery across broker kills and DB restarts.',
    scene: {
      kind: 'pipeline',
      steps: [
        { badge: 'LOAD', label: 'Real Traffic', sub: 'multi-pod push/pull', tone: 'indigo' },
        { badge: 'KILL', label: 'Fault Injection', sub: 'SIGTERM + SIGKILL', tone: 'rose' },
        { badge: 'HEAL', label: 'Auto Recovery', sub: 'fenced lease handoff', tone: 'amber' },
        { badge: 'PASS', label: '0 Lost / 0 Dup', sub: '100% jobs settled', tone: 'teal' },
      ],
      edges: ['stress', 'recover', 'assert'],
      footer: 'Validated continuously on PostgreSQL 17, 18.6, and 19.0',
    },
  },
} as const satisfies Record<string, DocIsoSpec>;
