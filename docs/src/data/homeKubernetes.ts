export interface PodVisual {
  stroke: string;
  led: string;
  badgeBg: string;
  badgeTxt: string;
  badge: string;
  health: string;
  healthColor: string;
  ready: string;
  readyColor: string;
  rss: string;
  rssW: number;
  rssColor: string;
  leases: string;
  ingressOn: boolean;
  dbMode: 'on' | 'dim' | 'reconnect';
  opacity: string;
}

export interface ScenarioSpec {
  statusText: string;
  statusClass: '' | 'is-warn' | 'is-alert' | 'is-sync';
  pgState: string;
  pgColor: string;
  handoff: 'none' | 'drain' | 'sigkill';
  events: Array<[string, string]>;
  pods: Record<number, PodVisual>;
}

export const K8S_SCENARIO_TABS = [
  { id: 'ha', label: 'Active-Active HA' },
  { id: 'drain', label: 'Rolling Drain (SIGTERM)' },
  { id: 'sigkill', label: 'Pod Crash (SIGKILL)' },
  { id: 'pg-restart', label: 'PostgreSQL Restart' },
] as const;

export const K8S_SCORECARDS = [
  {
    val: '345,990 / 345,990',
    lbl: '3-AZ K8s chaos jobs settled · 0 lost, 0 duplicates',
    teal: true,
  },
  {
    val: 'LINEARIZABLE',
    lbl: 'Porcupine Jepsen (759 ops · 151/151 stale ACKs fenced)',
    teal: false,
  },
  { val: '193.69M states', lbl: 'TLA+/TLC + 10,000-seed DST · 0 invariant errors', teal: false },
  {
    val: '4 s · 171-183 MiB',
    lbl: 'SIGTERM drain · steady RSS under 512 MiB pod limit',
    teal: true,
  },
] as const;

export const K8S_GUARANTEES = [
  'No Redis cluster',
  'Stateless brokers',
  'PgBouncer fallback',
  'Lease fencing',
  'Multi-pod Workflows',
] as const;

export { buildK8sManifests } from './homeKubernetesManifests';

const healthyPod = (rss: string, rssW: number, leases: string): PodVisual => ({
  stroke: 'var(--hm-teal)',
  led: 'var(--hm-teal)',
  badgeBg: 'var(--hm-teal-soft)',
  badgeTxt: 'var(--hm-teal)',
  badge: 'READY',
  health: '/healthz 200',
  healthColor: 'var(--hm-teal)',
  ready: '/ready 200',
  readyColor: 'var(--hm-teal)',
  rss,
  rssW,
  rssColor: 'var(--hm-teal)',
  leases,
  ingressOn: true,
  dbMode: 'on',
  opacity: '1',
});

export const K8S_SCENARIOS: Record<string, ScenarioSpec> = {
  ha: {
    statusText: '4/4 Ready · 0 lost',
    statusClass: '',
    pgState: 'ONLINE · Schema v27',
    pgColor: 'var(--hm-teal)',
    handoff: 'none',
    events: [
      [
        'steady',
        '4 stateless pods serve TCP :6789 with FOR UPDATE SKIP LOCKED claims and 0 duplicates.',
      ],
      ['v22', 'Partial FIFO ready index cuts PostgreSQL heap fetches from 326M to 303k (-99.9%).'],
      [
        'memory',
        'Bounded snapshot cache holds broker RSS at 171-183 MiB under a 512 MiB pod limit.',
      ],
    ],
    pods: {
      1: healthyPod('174 MiB', 48, '36'),
      2: healthyPod('179 MiB', 50, '38'),
      3: healthyPod('171 MiB', 47, '34'),
      4: healthyPod('183 MiB', 51, '35'),
    },
  },
  drain: {
    statusText: '3/4 Ready · Draining c3 (4 s)',
    statusClass: 'is-warn',
    pgState: 'HANDOFF · Leases preserved',
    pgColor: 'var(--hm-amber)',
    handoff: 'drain',
    events: [
      [
        't+0.0s',
        'bunqueue-c3 receives SIGTERM -> beginDrain() flips /ready to 503; Service stops routing.',
      ],
      [
        't+1.2s',
        'releasePostgresBrokerLeases() preserves actively renewed leases for surviving pods.',
      ],
      [
        't+4.0s',
        'countOwnedActiveLeases() = 0 -> clean exit with 0 lost ACKs and fresh pod identity.',
      ],
    ],
    pods: {
      1: healthyPod('176 MiB', 49, '46'),
      2: healthyPod('181 MiB', 52, '52'),
      3: {
        stroke: 'var(--hm-amber)',
        led: 'var(--hm-amber)',
        badgeBg: 'var(--hm-amber-soft)',
        badgeTxt: 'var(--hm-amber)',
        badge: 'DRAIN',
        health: '/healthz 200',
        healthColor: 'var(--hm-teal)',
        ready: '/ready 503',
        readyColor: 'var(--hm-amber)',
        rss: '142 MiB',
        rssW: 39,
        rssColor: 'var(--hm-amber)',
        leases: '34 -> 0',
        ingressOn: false,
        dbMode: 'on',
        opacity: '0.88',
      },
      4: healthyPod('182 MiB', 51, '45'),
    },
  },
  sigkill: {
    statusText: '3/4 Ready · Lease failover',
    statusClass: 'is-alert',
    pgState: 'FENCED · Sweeper reclaiming',
    pgColor: 'var(--hm-rose)',
    handoff: 'sigkill',
    events: [
      [
        't+0.0s',
        'bunqueue-d4 terminates abruptly (SIGKILL / node loss); TCP clients auto-reconnect.',
      ],
      [
        't+0.8s',
        'Broker session fencing blocks stale writes; surviving pods reclaim expired leases.',
      ],
      [
        't+3.2s',
        'Replacement pod boots with fresh <pod>:<pid>:<uuid> identity (zero 30 s lockout).',
      ],
    ],
    pods: {
      1: healthyPod('178 MiB', 50, '48'),
      2: healthyPod('184 MiB', 53, '51'),
      3: healthyPod('175 MiB', 48, '44'),
      4: {
        stroke: 'var(--hm-rose)',
        led: 'var(--hm-rose)',
        badgeBg: 'var(--hm-rose-soft)',
        badgeTxt: 'var(--hm-rose)',
        badge: 'SIGKILL',
        health: '/healthz ERR',
        healthColor: 'var(--hm-rose)',
        ready: '/ready 503',
        readyColor: 'var(--hm-rose)',
        rss: '0 MiB',
        rssW: 4,
        rssColor: 'var(--hm-rose)',
        leases: 'reclaimed',
        ingressOn: false,
        dbMode: 'dim',
        opacity: '0.56',
      },
    },
  },
  'pg-restart': {
    statusText: '4/4 Ready in 5-6 s',
    statusClass: 'is-sync',
    pgState: 'RECONNECT -> ONLINE (5.4 s)',
    pgColor: 'var(--hm-indigo)',
    handoff: 'none',
    events: [
      [
        't+0.0s',
        'postgres-0 restarts; connectionTimeout (5 s) bounds blackholed sockets without hanging.',
      ],
      [
        't+2.1s',
        'Pods return /ready 503 while rapid maintenance retry sweeps clear transient health keys.',
      ],
      [
        't+5.4s',
        'All 4/4 pods return /ready 200 OK inside standard Kubernetes readiness probe windows.',
      ],
    ],
    pods: Object.fromEntries(
      [1, 2, 3, 4].map((id, idx) => [
        id,
        {
          stroke: 'var(--hm-indigo)',
          led: 'var(--hm-indigo)',
          badgeBg: 'var(--hm-indigo-soft)',
          badgeTxt: 'var(--hm-indigo)',
          badge: '503->OK',
          health: '/healthz 200',
          healthColor: 'var(--hm-teal)',
          ready: '/ready 200',
          readyColor: 'var(--hm-indigo)',
          rss: `${172 + idx * 3} MiB`,
          rssW: 47 + idx,
          rssColor: 'var(--hm-indigo)',
          leases: 'resumed',
          ingressOn: true,
          dbMode: 'reconnect',
          opacity: '1',
        } satisfies PodVisual,
      ])
    ),
  },
};
