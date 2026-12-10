import { afterAll, describe, expect, test } from 'bun:test';
import { SQL } from 'bun';
import { PostgresQueueManager } from '../src/application/postgresQueueManager';
import { MAX_STREAM_BYTES_PER_JOB, MAX_STREAM_CHUNK_BYTES } from '../src/domain/types/jobStream';
import {
  cleanupPostgresNamespace,
  eventually,
  postgresManagerStore,
} from './support/postgres-event-race';

const postgresUrl = Bun.env.BUNQUEUE_TEST_POSTGRES_URL;
const namespaces: string[] = [];

function createNamespace(label: string): string {
  const ns = `test-pg-prof-opt-${label}-${Date.now()}-${crypto.randomUUID()}`;
  namespaces.push(ns);
  return ns;
}

function createBroker(namespace: string, brokerId: string): PostgresQueueManager {
  return new PostgresQueueManager({
    postgres: {
      url: postgresUrl!,
      namespace,
      brokerId,
      poolSize: 4,
      pollIntervalMs: 25,
      leaseDurationMs: 60_000,
    },
  });
}

afterAll(async () => {
  if (!postgresUrl) return;
  for (const ns of namespaces) await cleanupPostgresNamespace(postgresUrl, ns);
}, 30_000);

describe('PostgreSQL profiling hot-path optimizations', () => {
  test.skipIf(!postgresUrl)(
    'multi-broker push/pushBatch/pull/ack/ackBatch converges without redundant loadJobProjections reads',
    async () => {
      const ns = createNamespace('direct-proj');
      const broker1 = createBroker(ns, 'b1');
      const broker2 = createBroker(ns, 'b2');
      try {
        await Promise.all([broker1.waitUntilReady(), broker2.waitUntilReady()]);

        let b1Loads = 0;
        let b2Loads = 0;
        const s1 = postgresManagerStore(broker1);
        const s2 = postgresManagerStore(broker2);
        const orig1 = s1.loadJobProjections.bind(s1);
        const orig2 = s2.loadJobProjections.bind(s2);
        s1.loadJobProjections = async (...args) => {
          b1Loads++;
          return await orig1(...args);
        };
        s2.loadJobProjections = async (...args) => {
          b2Loads++;
          return await orig2(...args);
        };

        const queue = 'direct-proj-q';
        const single = await broker1.push(queue, { data: { kind: 'single' } });
        const batchIds = await broker1.pushBatch(
          queue,
          Array.from({ length: 20 }, (_, i) => ({ data: { kind: 'batch', i } }))
        );
        expect(batchIds).toHaveLength(20);

        const claimed = await broker2.pullBatchWithLock(queue, 21, 'worker-2', 0, 60_000);
        expect(claimed.jobs).toHaveLength(21);

        const singleIdx = claimed.jobs.findIndex((j) => j.id === single.id);
        expect(singleIdx).toBeGreaterThanOrEqual(0);
        await broker2.ack(single.id, { answer: 'single-ok' }, claimed.tokens[singleIdx]);

        const restItems = claimed.jobs
          .map((job, idx) => ({ id: job.id, token: claimed.tokens[idx], result: { idx } }))
          .filter((_, idx) => idx !== singleIdx);
        await broker2.ackBatchWithResults(restItems);

        expect(
          await eventually(() => broker1.getQueueJobCounts(queue).completed === 21, 5_000)
        ).toBe(true);
        expect(
          await eventually(() => broker2.getQueueJobCounts(queue).completed === 21, 5_000)
        ).toBe(true);
        expect(broker1.getQueueJobCounts(queue)).toMatchObject({
          waiting: 0,
          active: 0,
          completed: 21,
        });
        expect(broker2.getQueueJobCounts(queue)).toMatchObject({
          waiting: 0,
          active: 0,
          completed: 21,
        });
        expect(await broker1.getResultAsync(single.id)).toEqual({ answer: 'single-ok' });

        // Steady-state push -> pull -> ack across brokers must not fire redundant SELECT * reloads.
        expect(b1Loads + b2Loads).toBe(0);
      } finally {
        await Promise.all([broker1.shutdownPostgres(), broker2.shutdownPostgres()]);
      }
    },
    30_000
  );

  test.skipIf(!postgresUrl)(
    'appendPostgresJobStreamChunk runs in 1 stream CTE per FOR UPDATE transaction and still trims byte budget',
    async () => {
      const ns = createNamespace('stream-fast');
      const broker = createBroker(ns, 'stream-b1');
      const inspectSql = new SQL(postgresUrl!, { max: 1 });
      try {
        await broker.waitUntilReady();
        const job = await broker.push('stream-q', { data: { prompt: 'hello' } });
        const claimed = await broker.pullWithLock('stream-q', 'gpu-w1', 0, 60_000);
        expect(claimed.job?.id).toBe(job.id);

        const store = postgresManagerStore(broker);
        const origSql = store.context.sql;
        let beginCalls = 0;
        let streamQueryCalls = 0;
        const wrappedSql = new Proxy(origSql, {
          get(target, prop, receiver) {
            if (prop === 'begin') {
              return (fn: (tx: unknown) => Promise<unknown>) => {
                beginCalls++;
                return target.begin(async (tx) => {
                  const wrappedTx = new Proxy(tx, {
                    apply(txTarget, thisArg, argArray) {
                      const first = argArray[0];
                      const sqlText = Array.isArray(first) ? first.join(' ') : String(first ?? '');
                      if (sqlText.includes('bunqueue_job_streams')) streamQueryCalls++;
                      return Reflect.apply(
                        txTarget as unknown as (...a: unknown[]) => unknown,
                        thisArg,
                        argArray
                      );
                    },
                  });
                  return await fn(wrappedTx);
                });
              };
            }
            return Reflect.get(target, prop, receiver);
          },
        });
        store.context.sql = wrappedSql;

        try {
          for (let i = 0; i < 25; i++) {
            const receipt = await broker.streamJobChunkAsync(
              job.id,
              `tok-${i}`,
              'token',
              claimed.token!
            );
            expect(receipt.seq).toBe(i + 1);
            expect(receipt.event).toBe('token');
          }
        } finally {
          store.context.sql = origSql;
        }

        // Safe FOR UPDATE transaction + single bunqueue_job_streams CTE per chunk (not 4+ queries/chunk).
        expect(beginCalls).toBe(25);
        expect(streamQueryCalls).toBe(25);

        const stream = await broker.getJobStreamAsync(job.id);
        expect(stream.chunks).toHaveLength(25);
        expect(stream.chunks[0].data).toBe('tok-0');
        expect(stream.chunks[24].data).toBe('tok-24');
        expect(stream.truncated).toBe(false);

        // Reject invalid token with exact error message
        await expect(
          broker.streamJobChunkAsync(job.id, 'bad', 'token', 'wrong-token')
        ).rejects.toThrow('Invalid or expired lock token');

        // Verify byte-budget trimming still enforces MAX_STREAM_BYTES_PER_JOB atomically
        const bigChunk = 'x'.repeat(MAX_STREAM_CHUNK_BYTES - 128);
        const chunksToOverflow = Math.ceil(MAX_STREAM_BYTES_PER_JOB / bigChunk.length) + 3;
        for (let i = 0; i < chunksToOverflow; i++) {
          await broker.streamJobChunkAsync(job.id, bigChunk, 'big', claimed.token!);
        }
        const trimmed = await broker.getJobStreamAsync(job.id);
        expect(trimmed.truncated).toBe(true);
        const [{ total_bytes }] = await inspectSql<Array<{ total_bytes: string }>>`
          SELECT COALESCE(SUM(octet_length(payload)), 0)::text AS total_bytes
          FROM bunqueue_job_streams
          WHERE namespace = ${ns} AND job_id = ${String(job.id)}
        `;
        expect(Number(total_bytes)).toBeLessThanOrEqual(MAX_STREAM_BYTES_PER_JOB);
      } finally {
        await inspectSql.close({ timeout: 5 });
        await broker.shutdownPostgres();
      }
    },
    30_000
  );

  test.skipIf(!postgresUrl)(
    'grouped claim uses LATERAL without O(N^2) non_completed index scan and preserves strict FIFO + tags',
    async () => {
      const ns = createNamespace('grouped-lateral');
      const broker = createBroker(ns, 'grp-b1');
      const inspectSql = new SQL(postgresUrl!, { max: 1 });
      try {
        await broker.waitUntilReady();
        const queue = 'grouped-lateral-q';
        // Push 32 groups x 15 jobs = 480 jobs
        const batch: Array<{ data: { g: number; seq: number }; groupId: string; tags: string[] }> =
          [];
        for (let seq = 0; seq < 15; seq++) {
          for (let g = 0; g < 32; g++) {
            batch.push({
              data: { g, seq },
              groupId: `tenant-${String(g).padStart(2, '0')}`,
              tags: g % 2 === 0 ? ['gpu:h100'] : ['gpu:a100'],
            });
          }
        }
        await broker.pushBatch(queue, batch);

        // Snapshot group_ready_idx tuple reads & non_completed_idx scans before grouped claims
        const [before] = await inspectSql<
          Array<{ non_comp_scans: string; group_tup_read: string }>
        >`
          SELECT
            COALESCE((SELECT idx_scan FROM pg_stat_user_indexes WHERE indexrelname = 'bunqueue_jobs_non_completed_idx'), 0)::text AS non_comp_scans,
            COALESCE((SELECT idx_tup_read FROM pg_stat_user_indexes WHERE indexrelname = 'bunqueue_jobs_group_ready_idx'), 0)::text AS group_tup_read
        `;

        const seenSeqByGroup = new Map<string, number>();
        let totalClaimed = 0;
        for (let round = 0; round < 30; round++) {
          const pulled = await broker.pullBatchWithLock(queue, 32, 'w-grp', 0, 60_000, undefined, {
            concurrency: 1,
          });
          if (pulled.jobs.length === 0) break;
          for (const job of pulled.jobs) {
            const payload = job.data as { g: number; seq: number };
            const prev = seenSeqByGroup.get(job.groupId!) ?? -1;
            expect(payload.seq).toBe(prev + 1);
            seenSeqByGroup.set(job.groupId!, payload.seq);
            totalClaimed++;
          }
          await broker.ackBatch(
            pulled.jobs.map((j) => j.id),
            pulled.tokens
          );
        }
        expect(totalClaimed).toBe(480);

        await inspectSql`SELECT pg_stat_clear_snapshot()`;
        const [after] = await inspectSql<Array<{ non_comp_scans: string; group_tup_read: string }>>`
          SELECT
            COALESCE((SELECT idx_scan FROM pg_stat_user_indexes WHERE indexrelname = 'bunqueue_jobs_non_completed_idx'), 0)::text AS non_comp_scans,
            COALESCE((SELECT idx_tup_read FROM pg_stat_user_indexes WHERE indexrelname = 'bunqueue_jobs_group_ready_idx'), 0)::text AS group_tup_read
        `;
        // selectGroupedCandidates must join via bunqueue_jobs_pkey (0 non_completed scans)
        // and use bounded LATERAL per group instead of O(N^2) scanning all ready jobs each pull.
        expect(Number(after.non_comp_scans) - Number(before.non_comp_scans)).toBe(0);
        // 15 rounds x 32 groups: LATERAL reads ~1 row/group (~480..1200 tuples), NOT 480+448+...+32 (~3840+)!
        expect(Number(after.group_tup_read) - Number(before.group_tup_read)).toBeLessThan(1500);
      } finally {
        await inspectSql.close({ timeout: 5 });
        await broker.shutdownPostgres();
      }
    },
    30_000
  );

  test.skipIf(!postgresUrl)(
    'rate-limited / grouped queue caches exclusive lock hint to avoid repeated FOR SHARE rollbacks',
    async () => {
      const ns = createNamespace('excl-hint');
      const broker = createBroker(ns, 'hint-b1');
      try {
        await broker.waitUntilReady();
        const queue = 'excl-hint-q';
        await broker.setRateLimitDurable(queue, 100_000, 60_000);
        await broker.pushBatch(
          queue,
          Array.from({ length: 50 }, (_, i) => ({ data: { i } }))
        );

        const store = postgresManagerStore(broker);
        const origBegin = store.context.sql.begin.bind(store.context.sql);
        let txBegins = 0;
        (store.context.sql as unknown as { begin: typeof origBegin }).begin = ((
          ...args: Parameters<typeof origBegin>
        ) => {
          txBegins++;
          return origBegin(...args);
        }) as typeof origBegin;

        try {
          for (let round = 0; round < 5; round++) {
            const pulled = await broker.pullBatchWithLock(queue, 10, 'w-hint', 0, 60_000);
            expect(pulled.jobs).toHaveLength(10);
          }
        } finally {
          (store.context.sql as unknown as { begin: typeof origBegin }).begin = origBegin;
        }

        // 5 pulls: attempt 1 discovers rateLimit via FOR SHARE -> FOR UPDATE (2 tx),
        // attempts 2..5 go straight to FOR UPDATE (1 tx each) = 6 total (not 10!).
        expect(txBegins).toBeLessThanOrEqual(6);
      } finally {
        await broker.shutdownPostgres();
      }
    },
    30_000
  );
});
