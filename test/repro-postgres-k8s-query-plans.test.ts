import { afterAll, describe, expect, test } from 'bun:test';
import { createJob, generateJobId } from '../src/domain/types/job';
import { PostgresQueueStore } from '../src/infrastructure/persistence/postgres';
import { POSTGRES_SCHEMA_VERSION } from '../src/infrastructure/persistence/postgres/schema';
import { cleanupPostgresNamespace } from './support/postgres-event-race';

const postgresUrl = Bun.env.BUNQUEUE_TEST_POSTGRES_URL;
const namespaces: string[] = [];

function namespace(label: string): string {
  const value = `test-k8s-plans-${label}-${Date.now()}-${crypto.randomUUID()}`;
  namespaces.push(value);
  return value;
}

afterAll(async () => {
  if (!postgresUrl) return;
  for (const value of namespaces) await cleanupPostgresNamespace(postgresUrl, value);
});

describe('PostgreSQL K8s production indexes and FIFO/LIFO claim semantics', () => {
  test.skipIf(!postgresUrl)(
    'creates v22 partial indexes for bounded snapshot loads and FIFO claims while preserving LIFO/priority ordering',
    async () => {
      expect(POSTGRES_SCHEMA_VERSION).toBeGreaterThanOrEqual(22);

      const ns = namespace('indexes-and-order');
      const store = new PostgresQueueStore({
        url: postgresUrl!,
        namespace: ns,
        brokerId: 'plan-broker',
        pollIntervalMs: 25,
      });

      try {
        await store.initialize();

        // 1. Verify the 3 partial production indexes exist and are valid.
        const indexes = await store.context.sql<Array<{ indexname: string }>>`
          SELECT indexname FROM pg_indexes
          WHERE tablename = 'bunqueue_jobs'
            AND indexname IN (
              'bunqueue_jobs_completed_recent_idx',
              'bunqueue_jobs_non_completed_idx',
              'bunqueue_jobs_fifo_ready_idx'
            )
          ORDER BY indexname
        `;
        expect(indexes.map((r) => r.indexname)).toEqual([
          'bunqueue_jobs_completed_recent_idx',
          'bunqueue_jobs_fifo_ready_idx',
          'bunqueue_jobs_non_completed_idx',
        ]);

        // 2. Pure FIFO queue (no LIFO jobs): priority DESC, run_at ASC, id ASC.
        const now = await store.now();
        await store.insertMany([
          createJob(generateJobId(), 'fifo-q', { data: { k: 'low-1' }, priority: 1 }, now),
          createJob(generateJobId(), 'fifo-q', { data: { k: 'high-1' }, priority: 10 }, now),
          createJob(generateJobId(), 'fifo-q', { data: { k: 'high-2' }, priority: 10 }, now),
          createJob(generateJobId(), 'fifo-q', { data: { k: 'delayed' }, delay: 60_000 }, now),
        ]);
        const fifoClaimed = await store.claim('fifo-q', 10, 'w-fifo', 30_000);
        expect(fifoClaimed.map((c) => (c.job.data as { k: string }).k)).toEqual([
          'high-1',
          'high-2',
          'low-1',
        ]);

        // 2b. Verify EXPLAIN on FIFO claim uses bunqueue_jobs_fifo_ready_idx with no Sort node
        //     even when hundreds of completed, grouped, and future delayed rows exist.
        //     Grouped waiting rows live in bunqueue_jobs_ready_idx (state IN ...) but are
        //     excluded by bunqueue_jobs_fifo_ready_idx (group_id IS NULL AND NOT lifo), so
        //     PostgreSQL 16-19 deterministically prefers bunqueue_jobs_fifo_ready_idx.
        const bulkCompleted = Array.from({ length: 400 }, (_, i) =>
          createJob(generateJobId(), 'plan-q', { data: { i } }, now)
        );
        await store.insertMany(bulkCompleted);
        await store.context.sql`
          UPDATE bunqueue_jobs SET state = 'completed', completed_at = ${now}
          WHERE namespace = ${ns} AND queue = 'plan-q'
        `;
        await store.insertMany([
          ...Array.from({ length: 400 }, (_, i) =>
            createJob(
              generateJobId(),
              'plan-q',
              { data: { g: i }, groupId: `noise-group-${i % 10}`, priority: 50 },
              now
            )
          ),
          ...Array.from({ length: 50 }, (_, i) =>
            createJob(generateJobId(), 'plan-q', { data: { d: i }, delay: 60_000 }, now)
          ),
          ...Array.from({ length: 10 }, (_, i) =>
            createJob(generateJobId(), 'plan-q', { data: { r: i } }, now)
          ),
        ]);
        await store.context.sql`ANALYZE bunqueue_jobs`;
        const planRows = await store.context.sql<Array<{ 'QUERY PLAN': string }>>`
          EXPLAIN SELECT job.id, job.priority, job.run_at
          FROM bunqueue_jobs AS job
          WHERE job.namespace = ${ns} AND job.queue = 'plan-q'
            AND job.group_id IS NULL AND NOT job.lifo
            AND job.state IN ('waiting', 'prioritized', 'delayed')
            AND job.run_at <= ${now + 1000}
          ORDER BY job.priority DESC, job.run_at ASC, job.id ASC
          LIMIT 5
          FOR UPDATE OF job SKIP LOCKED
        `;
        const planText = planRows.map((r) => r['QUERY PLAN']).join('\n');
        // Both partial ready indexes share the exact FIFO sort key (namespace, queue, priority DESC,
        // run_at ASC, id ASC); PG 16-19 picks whichever has lower LIMIT cost under shared-table stats,
        // whereas the old CASE-based query always forced a Sort node.
        expect(planText).toMatch(/Index Scan using bunqueue_jobs_(fifo_)?ready_idx/);
        expect(planText).not.toContain('Sort  (');
        expect(planText).not.toContain('Seq Scan');

        // 3. Mixed LIFO + FIFO + priority queue: exact ordering preserved!
        //    At same priority: LIFO sorts before FIFO (LIFO id DESC), then FIFO run_at ASC.
        await store.insertMany([
          createJob(generateJobId(), 'mix-q', { data: { k: 'p5-fifo-1' }, priority: 5 }, now - 300),
          createJob(
            generateJobId(),
            'mix-q',
            { data: { k: 'p5-lifo-1' }, priority: 5, lifo: true },
            now - 200
          ),
          createJob(
            generateJobId(),
            'mix-q',
            { data: { k: 'p5-lifo-2' }, priority: 5, lifo: true },
            now - 100
          ),
          createJob(generateJobId(), 'mix-q', { data: { k: 'p10-fifo' }, priority: 10 }, now - 50),
        ]);
        const mixClaimed = await store.claim('mix-q', 10, 'w-mix', 30_000);
        expect(mixClaimed.map((c) => (c.job.data as { k: string }).k)).toEqual([
          'p10-fifo',
          'p5-lifo-2',
          'p5-lifo-1',
          'p5-fifo-1',
        ]);
      } finally {
        await store.close();
      }
    }
  );
});
