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

        const seenSeqByGroup = new Map<string, number>();
        let totalClaimed = 0;
        const drainRound = async (): Promise<number> => {
          const pulled = await broker.pullBatchWithLock(queue, 32, 'w-grp', 0, 60_000, undefined, {
            concurrency: 1,
          });
          if (pulled.jobs.length === 0) return 0;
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
          return pulled.jobs.length;
        };

        // Round 1 initializes bunqueue_group_state for all 32 groups; ANALYZE so planner stats reflect them.
        expect(await drainRound()).toBe(32);
        await inspectSql`ANALYZE bunqueue_jobs, bunqueue_group_state`;

        // Capture the exact SQL + bound parameters executed by selectGroupedCandidates on round 2.
        const store = postgresManagerStore(broker);
        const origSql = store.context.sql;
        let capturedQuery: { strings: TemplateStringsArray; values: unknown[] } | null = null;
        const wrapTx = <T extends object>(tx: T): T =>
          new Proxy(tx, {
            apply(txTarget, thisArg, argArray) {
              const first = argArray[0];
              if (Array.isArray(first) && 'raw' in first) {
                const joined = first.join(' ');
                if (joined.includes('WITH active AS') && joined.includes('CROSS JOIN LATERAL')) {
                  capturedQuery = {
                    strings: first as unknown as TemplateStringsArray,
                    values: argArray.slice(1),
                  };
                }
              }
              return Reflect.apply(
                txTarget as unknown as (...a: unknown[]) => unknown,
                thisArg,
                argArray
              );
            },
          });
        store.context.sql = new Proxy(origSql, {
          get(target, prop, receiver) {
            if (prop === 'begin') {
              const origBegin = Reflect.get(target, prop, receiver) as (
                ...a: unknown[]
              ) => Promise<unknown>;
              return (...args: unknown[]) => {
                if (typeof args[0] === 'function') {
                  const fn = args[0] as (tx: unknown) => Promise<unknown>;
                  return origBegin.call(target, (tx: unknown) => fn(wrapTx(tx as object)));
                }
                if (typeof args[1] === 'function') {
                  const fn = args[1] as (tx: unknown) => Promise<unknown>;
                  return origBegin.call(target, args[0], (tx: unknown) => fn(wrapTx(tx as object)));
                }
                return origBegin.apply(target, args);
              };
            }
            return Reflect.get(target, prop, receiver);
          },
        });
        try {
          expect(await drainRound()).toBe(32);
        } finally {
          store.context.sql = origSql;
        }
        expect(capturedQuery).not.toBeNull();

        // Run EXPLAIN (ANALYZE, FORMAT JSON) on the exact captured selectGroupedCandidates query
        // inside a rolled-back transaction while 32 groups x 13 = 416 jobs remain ready.
        type PlanNode = {
          'Node Type'?: string;
          'Relation Name'?: string;
          'Index Name'?: string;
          'Actual Rows'?: number;
          'Actual Loops'?: number;
          'Rows Removed by Filter'?: number;
          'Rows Removed by Index Recheck'?: number;
          Plans?: PlanNode[];
        };
        const rollbackSentinel = Symbol('explain-rollback');
        let rootPlan: PlanNode | null = null;
        try {
          await inspectSql.begin(async (planTx) => {
            const { strings, values } = capturedQuery!;
            const explainSql =
              'EXPLAIN (ANALYZE, FORMAT JSON) ' +
              strings
                .map((part, idx) => (idx < values.length ? `${part}$${idx + 1}` : part))
                .join('');
            const rows = (await planTx.unsafe(explainSql, values)) as Array<{
              'QUERY PLAN': Array<{ Plan: PlanNode }>;
            }>;
            rootPlan = rows[0]['QUERY PLAN'][0].Plan;
            throw rollbackSentinel;
          });
        } catch (err) {
          if (err !== rollbackSentinel) throw err;
        }
        expect(rootPlan).not.toBeNull();

        const nodes: PlanNode[] = [];
        const walk = (node: PlanNode) => {
          nodes.push(node);
          for (const child of node.Plans ?? []) walk(child);
        };
        walk(rootPlan!);

        // selectGroupedCandidates must join via bunqueue_jobs_pkey (0 non_completed scans, 0 Seq Scans)
        // and use bounded LATERAL over bunqueue_jobs_group_ready_idx (~1 row/group, NOT all 416 rows).
        expect(nodes.filter((n) => n['Index Name'] === 'bunqueue_jobs_non_completed_idx')).toEqual(
          []
        );
        expect(
          nodes.filter(
            (n) => n['Node Type'] === 'Seq Scan' && n['Relation Name'] === 'bunqueue_jobs'
          )
        ).toEqual([]);
        const groupReadyNodes = nodes.filter(
          (n) => n['Index Name'] === 'bunqueue_jobs_group_ready_idx'
        );
        expect(groupReadyNodes.length).toBeGreaterThan(0);
        const groupReadyRowsRead = groupReadyNodes.reduce(
          (sum, n) =>
            sum +
            ((n['Actual Rows'] ?? 0) +
              (n['Rows Removed by Filter'] ?? 0) +
              (n['Rows Removed by Index Recheck'] ?? 0)) *
              (n['Actual Loops'] ?? 0),
          0
        );
        expect(groupReadyRowsRead).toBeGreaterThan(0);
        expect(groupReadyRowsRead).toBeLessThanOrEqual(64);
        expect(
          nodes.some(
            (n) => n['Index Name'] === 'bunqueue_jobs_pkey' && (n['Actual Loops'] ?? 0) > 0
          )
        ).toBe(true);

        // Drain the remaining 13 rounds and confirm strict per-group FIFO across all 480 jobs.
        for (let round = 0; round < 28; round++) {
          if ((await drainRound()) === 0) break;
        }
        expect(totalClaimed).toBe(480);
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
