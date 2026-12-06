/**
 * PostgreSQL regression test: zero-backoff retry and expired-lease recovery must
 * preserve `run_at <= waiting sibling` so grouped `ORDER BY priority, run_at,
 * group_order, id` keeps strict FIFO head order across workers and brokers.
 */
import { afterAll, describe, expect, test } from 'bun:test';
import { SQL } from 'bun';
import { createJob, jobId } from '../src/domain/types/job';
import { PostgresQueueStore } from '../src/infrastructure/persistence/postgres';

const postgresUrl = Bun.env.BUNQUEUE_TEST_POSTGRES_URL;
const namespaces: string[] = [];

function nextNamespace(label: string): string {
  const value = `repro-pg-zero-backoff-fifo-${label}-${Date.now()}-${crypto.randomUUID()}`;
  namespaces.push(value);
  return value;
}

async function cleanup(url: string, value: string): Promise<void> {
  const sql = new SQL(url, { max: 2 });
  try {
    for (const table of [
      'bunqueue_job_logs',
      'bunqueue_flow_failures',
      'bunqueue_dependencies',
      'bunqueue_completions',
      'bunqueue_jobs',
      'bunqueue_group_state',
      'bunqueue_queue_state',
      'bunqueue_event_prune_watermarks',
      'bunqueue_events',
      'bunqueue_event_commits',
      'bunqueue_brokers',
    ]) {
      await sql.unsafe(`DELETE FROM ${table} WHERE namespace = $1`, [value]);
    }
  } finally {
    await sql.close({ timeout: 5 });
  }
}

afterAll(async () => {
  if (!postgresUrl) return;
  for (const value of namespaces) await cleanup(postgresUrl, value);
});

describe('PostgreSQL zero-backoff FIFO retry & recovery ordering', () => {
  test.skipIf(!postgresUrl)(
    'expired lease recovery with backoff=0 keeps head job ahead of newer waiting sibling in group',
    async () => {
      const ns = nextNamespace('expired-lease');
      const store = new PostgresQueueStore({
        url: postgresUrl!,
        namespace: ns,
        brokerId: 'pg-fifo-rec',
      });
      try {
        await store.initialize();
        const now = await store.now();
        const t1 = now - 10_000;
        const t2 = now - 5_000;
        const j1 = createJob(jobId('seq-1'), 'fifo-rec', {
          data: { seq: 1 },
          groupId: 'tenant-1',
          backoff: 0,
          maxAttempts: 3,
          timestamp: t1,
        });
        const j2 = createJob(jobId('seq-2'), 'fifo-rec', {
          data: { seq: 2 },
          groupId: 'tenant-1',
          backoff: 0,
          maxAttempts: 3,
          timestamp: t2,
        });
        await store.insertMany([j1, j2]);

        const [firstClaim] = await store.claim('fifo-rec', 1, 'worker-1', 50, { concurrency: 1 });
        expect(firstClaim.job.id).toBe(j1.id);

        await Bun.sleep(100);
        const recovered = await store.recoverExpired();
        expect(recovered).toBeGreaterThanOrEqual(1);

        const [afterRecovery] = await store.claim('fifo-rec', 1, 'worker-2', 5_000, {
          concurrency: 1,
        });
        expect(afterRecovery.job.id).toBe(j1.id);
        expect(afterRecovery.job.runAt).toBeLessThanOrEqual(firstClaim.job.runAt);
        await store.complete(afterRecovery.job.id, afterRecovery.token);

        const [secondClaim] = await store.claim('fifo-rec', 1, 'worker-2', 5_000, {
          concurrency: 1,
        });
        expect(secondClaim.job.id).toBe(j2.id);
      } finally {
        await store.close();
      }
    },
    30_000
  );

  test.skipIf(!postgresUrl)(
    'explicit fail() retry with backoff=0 keeps head job ahead of newer waiting sibling in group',
    async () => {
      const ns = nextNamespace('fail-retry');
      const store = new PostgresQueueStore({
        url: postgresUrl!,
        namespace: ns,
        brokerId: 'pg-fifo-fail',
      });
      try {
        await store.initialize();
        const now = await store.now();
        const t1 = now - 10_000;
        const t2 = now - 5_000;
        const j1 = createJob(jobId('fail-seq-1'), 'fifo-fail', {
          data: { seq: 1 },
          groupId: 'tenant-1',
          backoff: 0,
          maxAttempts: 3,
          timestamp: t1,
        });
        const j2 = createJob(jobId('fail-seq-2'), 'fifo-fail', {
          data: { seq: 2 },
          groupId: 'tenant-1',
          backoff: 0,
          maxAttempts: 3,
          timestamp: t2,
        });
        await store.insertMany([j1, j2]);

        const [firstClaim] = await store.claim('fifo-fail', 1, 'worker-1', 5_000, {
          concurrency: 1,
        });
        expect(firstClaim.job.id).toBe(j1.id);

        const failRes = await store.fail({
          id: firstClaim.job.id,
          token: firstClaim.token,
          error: 'transient',
        });
        expect(failRes.applied).toBe(true);

        const [retryClaim] = await store.claim('fifo-fail', 1, 'worker-2', 5_000, {
          concurrency: 1,
        });
        expect(retryClaim.job.id).toBe(j1.id);
        expect(retryClaim.job.runAt).toBeLessThanOrEqual(firstClaim.job.runAt);
        await store.complete(retryClaim.job.id, retryClaim.token);

        const [secondClaim] = await store.claim('fifo-fail', 1, 'worker-2', 5_000, {
          concurrency: 1,
        });
        expect(secondClaim.job.id).toBe(j2.id);
      } finally {
        await store.close();
      }
    },
    30_000
  );

  test.skipIf(!postgresUrl)(
    'unrecovered expired active lease keeps its group concurrency slot so seq-2 cannot leapfrog seq-1',
    async () => {
      const ns = nextNamespace('expired-group-slot');
      const store = new PostgresQueueStore({
        url: postgresUrl!,
        namespace: ns,
        brokerId: 'pg-fifo-slot',
      });
      try {
        await store.initialize();
        const now = await store.now();
        const j1 = createJob(jobId('slot-seq-1'), 'fifo-slot', {
          data: { seq: 1 },
          groupId: 'tenant-1',
          backoff: 0,
          maxAttempts: 3,
          timestamp: now - 10_000,
        });
        const j2 = createJob(jobId('slot-seq-2'), 'fifo-slot', {
          data: { seq: 2 },
          groupId: 'tenant-1',
          backoff: 0,
          maxAttempts: 3,
          timestamp: now - 5_000,
        });
        await store.insertMany([j1, j2]);

        const [firstClaim] = await store.claim('fifo-slot', 1, 'worker-1', 50, { concurrency: 1 });
        expect(firstClaim.job.id).toBe(j1.id);

        // Lease expires before background recoverExpired() sweeps it.
        await Bun.sleep(100);
        expect(await store.getGroupActiveCount('fifo-slot', 'tenant-1')).toBe(1);
        expect(await store.claim('fifo-slot', 1, 'worker-2', 5_000, { concurrency: 1 })).toEqual(
          []
        );

        expect(await store.recoverExpired()).toBeGreaterThanOrEqual(1);
        const [recoveredClaim] = await store.claim('fifo-slot', 1, 'worker-2', 5_000, {
          concurrency: 1,
        });
        expect(recoveredClaim.job.id).toBe(j1.id);
        await store.complete(recoveredClaim.job.id, recoveredClaim.token);

        const [secondClaim] = await store.claim('fifo-slot', 1, 'worker-2', 5_000, {
          concurrency: 1,
        });
        expect(secondClaim.job.id).toBe(j2.id);
      } finally {
        await store.close();
      }
    },
    30_000
  );

  test.skipIf(!postgresUrl)(
    'unrecovered expired active lease keeps its queue concurrency slot until recovery sweeps it',
    async () => {
      const ns = nextNamespace('expired-queue-slot');
      const store = new PostgresQueueStore({
        url: postgresUrl!,
        namespace: ns,
        brokerId: 'pg-q-slot',
      });
      try {
        await store.initialize();
        await store.setConcurrency('q-slot', 1);
        const now = await store.now();
        const j1 = createJob(jobId('q-slot-1'), 'q-slot', {
          data: { seq: 1 },
          backoff: 0,
          maxAttempts: 3,
          timestamp: now - 10_000,
        });
        const j2 = createJob(jobId('q-slot-2'), 'q-slot', {
          data: { seq: 2 },
          backoff: 0,
          maxAttempts: 3,
          timestamp: now - 5_000,
        });
        await store.insertMany([j1, j2]);

        const [firstClaim] = await store.claim('q-slot', 1, 'worker-1', 50);
        expect(firstClaim.job.id).toBe(j1.id);

        await Bun.sleep(100);
        expect(await store.claim('q-slot', 1, 'worker-2', 5_000)).toEqual([]);
        expect((await store.getCounts('q-slot')).active).toBe(1);

        expect(await store.recoverExpired()).toBeGreaterThanOrEqual(1);
        const [recoveredClaim] = await store.claim('q-slot', 1, 'worker-2', 5_000);
        expect(recoveredClaim.job.id).toBe(j1.id);
      } finally {
        await store.close();
      }
    },
    30_000
  );
});
