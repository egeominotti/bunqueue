import { describe, expect, test } from 'bun:test';
import { readFileSync } from 'node:fs';
import { basename, join } from 'node:path';

const ROOT = join(import.meta.dir, '..');

interface CoverageEntry {
  area: 'Queue' | 'Worker' | 'Cron' | 'DLQ';
  section: string;
  guide: string;
  tcp: string[];
  embedded: string[];
}

function scripts(mode: 'tcp' | 'embedded', ...names: string[]): string[] {
  return names.map((name) => `scripts/${mode}/${name}`);
}

const COVERAGE: CoverageEntry[] = [
  {
    area: 'Queue',
    section: 'Queues & Adding Jobs',
    guide: 'queue/index.mdx',
    tcp: scripts(
      'tcp',
      'test-basic-operations.ts',
      'test-batch-operations.ts',
      'test-advanced-job-options.ts',
      'test-backoff-strategies.ts'
    ),
    embedded: scripts(
      'embedded',
      'test-basic-operations.ts',
      'test-batch-operations.ts',
      'test-advanced-job-options.ts',
      'test-bullmq-job-options.ts',
      'test-backoff-strategies.ts'
    ),
  },
  {
    area: 'Queue',
    section: 'Deduplication & Idempotency',
    guide: 'queue/deduplication.mdx',
    tcp: scripts('tcp', 'test-unique-jobs.ts', 'test-dedup-tcp.ts'),
    embedded: scripts('embedded', 'test-unique-jobs.ts'),
  },
  {
    area: 'Queue',
    section: 'Inspect & Control Queues',
    guide: 'queue/manage.mdx',
    tcp: scripts(
      'tcp',
      'test-query-operations.ts',
      'test-queue-control.ts',
      'test-bullmq-queue-methods.ts',
      'test-job-progress.ts',
      'test-job-dependencies.ts',
      'test-worker-management.ts',
      'test-monitoring.ts'
    ),
    embedded: scripts(
      'embedded',
      'test-query-operations.ts',
      'test-queue-control.ts',
      'test-bullmq-queue-methods.ts',
      'test-job-progress.ts',
      'test-job-dependencies.ts',
      'test-worker-management.ts',
      'test-monitoring.ts'
    ),
  },
  {
    area: 'Queue',
    section: 'Rate Limiting & Concurrency',
    guide: 'rate-limiting.mdx',
    tcp: scripts(
      'tcp',
      'test-rate-limiting.ts',
      'test-concurrency.ts',
      'test-rate-limit-window-parity.ts'
    ),
    embedded: scripts(
      'embedded',
      'test-rate-limiting.ts',
      'test-concurrency.ts',
      'test-rate-limit-window-parity.ts'
    ),
  },
  {
    area: 'Queue',
    section: 'Job Groups & Namespacing',
    guide: 'queue/groups.mdx',
    tcp: scripts(
      'tcp',
      'test-job-groups.ts',
      'test-queue-group.ts',
      'test-queue-group-advanced.ts',
      'test-prefix-key-parity.ts',
      'test-batch-operations.ts'
    ),
    embedded: scripts(
      'embedded',
      'test-job-groups.ts',
      'test-queue-group.ts',
      'test-prefix-key-parity.ts',
      'test-batch-operations.ts'
    ),
  },
  {
    area: 'Worker',
    section: 'Workers & Concurrency',
    guide: 'worker/index.mdx',
    tcp: scripts(
      'tcp',
      'test-basic-operations.ts',
      'test-concurrency.ts',
      'test-batch-operations.ts',
      'test-job-progress.ts',
      'test-job-management.ts',
      'test-worker-advanced.ts',
      'test-timeout.ts'
    ),
    embedded: scripts(
      'embedded',
      'test-basic-operations.ts',
      'test-concurrency.ts',
      'test-batch-operations.ts',
      'test-job-progress.ts',
      'test-job-advanced-methods.ts',
      'test-worker-advanced.ts',
      'test-timeout.ts'
    ),
  },
  {
    area: 'Worker',
    section: 'Errors, Retries & Events',
    guide: 'worker/errors.mdx',
    tcp: scripts('tcp', 'test-job-lifecycle-events.ts', 'test-retry-backoff.ts', 'test-timeout.ts'),
    embedded: scripts(
      'embedded',
      'test-queue-events.ts',
      'test-job-progress.ts',
      'test-retry-backoff.ts',
      'test-timeout.ts'
    ),
  },
  {
    area: 'Worker',
    section: 'Heartbeats, Locks & Stalls',
    guide: 'worker/reliability.mdx',
    tcp: scripts(
      'tcp',
      'test-worker-lifecycle-parity.ts',
      'test-graceful-shutdown.ts',
      'test-stall-detection.ts',
      'test-long-running-timeout.ts'
    ),
    embedded: scripts(
      'embedded',
      'test-worker-lifecycle-parity.ts',
      'test-stall-detection.ts',
      'test-timeout.ts'
    ),
  },
  {
    area: 'Worker',
    section: 'CPU-Intensive Workers',
    guide: 'cpu-intensive-workers.mdx',
    tcp: scripts(
      'tcp',
      'test-sandboxed-workers.ts',
      'test-sandboxed-worker-advanced.ts',
      'test-stall-detection.ts'
    ),
    embedded: scripts('embedded', 'test-sandboxed-workers.ts', 'test-stall-detection.ts'),
  },
  {
    area: 'Cron',
    section: 'Cron & Repeating Jobs',
    guide: 'cron/index.mdx',
    tcp: scripts(
      'tcp',
      'test-cron-jobs.ts',
      'test-cron-server.ts',
      'test-cron-advanced.ts',
      'test-bullmq-queue-methods.ts'
    ),
    embedded: scripts(
      'embedded',
      'test-cron-jobs.ts',
      'test-cron-server.ts',
      'test-cron-event-driven.ts',
      'test-bullmq-queue-methods.ts'
    ),
  },
  {
    area: 'DLQ',
    section: 'Dead Letter Queue (DLQ)',
    guide: 'dlq/index.mdx',
    tcp: scripts(
      'tcp',
      'test-dlq.ts',
      'test-advanced-dlq.ts',
      'test-dlq-patterns.ts',
      'test-timeout.ts'
    ),
    embedded: scripts('embedded', 'test-dlq.ts', 'test-advanced-dlq.ts', 'test-timeout.ts'),
  },
];

const EXPECTED_SECTIONS = {
  Queue: [
    'Queues & Adding Jobs',
    'Deduplication & Idempotency',
    'Inspect & Control Queues',
    'Rate Limiting & Concurrency',
    'Job Groups & Namespacing',
  ],
  Worker: [
    'Workers & Concurrency',
    'Errors, Retries & Events',
    'Heartbeats, Locks & Stalls',
    'CPU-Intensive Workers',
  ],
  Cron: ['Cron & Repeating Jobs'],
  DLQ: ['Dead Letter Queue (DLQ)'],
} as const;

const PARITY_CONTRACTS = [
  ['advanced-dlq-contract.ts', 'test-advanced-dlq.ts'],
  ['job-groups-contract.ts', 'test-job-groups.ts'],
  ['prefix-key-contract.ts', 'test-prefix-key-parity.ts'],
  ['queue-group-contract.ts', 'test-queue-group.ts'],
  ['rate-limit-window-contract.ts', 'test-rate-limit-window-parity.ts'],
  ['stall-detection-contract.ts', 'test-stall-detection.ts'],
  ['timeout-contract.ts', 'test-timeout.ts'],
  ['worker-lifecycle-contract.ts', 'test-worker-lifecycle-parity.ts'],
] as const;

describe('documented Queue, Worker, Cron, and DLQ feature coverage', () => {
  test('contains every canonical documentation section exactly once', () => {
    for (const [area, expected] of Object.entries(EXPECTED_SECTIONS)) {
      expect(COVERAGE.filter((entry) => entry.area === area).map((entry) => entry.section)).toEqual<
        readonly string[]
      >(expected);
    }
    expect(new Set(COVERAGE.map((entry) => `${entry.area}:${entry.section}`)).size).toBe(
      COVERAGE.length
    );
  });

  for (const entry of COVERAGE) {
    test(`${entry.area} / ${entry.section} has discoverable TCP and embedded evidence`, () => {
      const guidePath = join(ROOT, 'docs/src/content/docs/guide', entry.guide);
      expect(Bun.file(guidePath).size).toBeGreaterThan(0);
      expect(entry.tcp.length).toBeGreaterThan(0);
      expect(entry.embedded.length).toBeGreaterThan(0);

      for (const testPath of [...entry.tcp, ...entry.embedded]) {
        expect(basename(testPath).startsWith('test-')).toBe(true);
        expect(Bun.file(join(ROOT, testPath)).size).toBeGreaterThan(0);
      }

      for (const testPath of entry.tcp) {
        const source = readFileSync(join(ROOT, testPath), 'utf8');
        expect(source).not.toMatch(/embedded:\s*true|BUNQUEUE_EMBEDDED\s*=\s*['"]1['"]/);
      }
      for (const testPath of entry.embedded) {
        const source = readFileSync(join(ROOT, testPath), 'utf8');
        expect(source).toMatch(
          /embedded:\s*true|run\w+Contract\('embedded'\)|BUNQUEUE_EMBEDDED.*1/
        );
      }
    });
  }

  test('every authoritative parity contract has symmetric runner wrappers', () => {
    for (const [contract, wrapper] of PARITY_CONTRACTS) {
      expect(Bun.file(join(ROOT, 'scripts/shared', contract)).size).toBeGreaterThan(0);
      const tcp = readFileSync(join(ROOT, 'scripts/tcp', wrapper), 'utf8');
      const embedded = readFileSync(join(ROOT, 'scripts/embedded', wrapper), 'utf8');
      expect(tcp).toContain("('tcp')");
      expect(embedded).toContain("('embedded')");
    }
  });
});
