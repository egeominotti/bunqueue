/**
 * TLA+ Wave 3 (P4-1) & Wave 4 (P2-1..P2-5 + FOR SHARE group race) regression tests
 * against real PostgreSQL. Skips automatically when BUNQUEUE_TEST_POSTGRES_URL is unset.
 */
import { SQL } from 'bun';
import { afterAll, describe, expect, test } from 'bun:test';
import { PostgresQueueManager } from '../src/application/postgresQueueManager';
import type { JobId } from '../src/domain/types/job';
import { EventType } from '../src/domain/types/queue';
import { handleWaitJob } from '../src/infrastructure/server/handlers/advanced/jobs';
import { handleJobHeartbeat } from '../src/infrastructure/server/handlers/monitoring/health';
import type { HandlerContext } from '../src/infrastructure/server/types';
import { cleanupPostgresNamespace, pausePostgresEventStream } from './support/postgres-event-race';

const postgresUrl = Bun.env.BUNQUEUE_TEST_POSTGRES_URL;
const namespaces: string[] = [];

function makeNamespace(label: string): string {
  const ns = `test-tla-pg-${label}-${Date.now()}-${crypto.randomUUID().slice(0, 8)}`;
  namespaces.push(ns);
  return ns;
}

function makeBroker(ns: string, brokerId: string, leaseDurationMs = 30_000): PostgresQueueManager {
  return new PostgresQueueManager({
    postgres: {
      url: postgresUrl!,
      namespace: ns,
      brokerId,
      leaseDurationMs,
      pollIntervalMs: 100,
    },
    stallCheckMs: 60_000,
    cleanupIntervalMs: 60_000,
  });
}

function makeContext(manager: PostgresQueueManager): HandlerContext {
  return {
    queueManager: manager,
    authTokens: new Set<string>(),
    authenticated: true,
    clientId: 'tla-pg-test',
  };
}

afterAll(async () => {
  if (!postgresUrl) return;
  for (const ns of namespaces) await cleanupPostgresNamespace(postgresUrl, ns);
});

describe('TLA+ Wave 3/4: PostgreSQL Multi-Broker & Flows Regressions', () => {
  test.skipIf(!postgresUrl)(
    'P4-1: moveToWaitingChildren stays parked across pull(queue) and promotes only when a new child completes',
    async () => {
      const ns = makeNamespace('p41');
      const b1 = makeBroker(ns, 'b1');
      try {
        await b1.waitUntilReady();
        const job = await b1.push('q1', { data: { k: 'park-me' } });
        const pulled1 = await b1.pullWithLock('q1', 'W1', 0, 30_000);
        expect(pulled1.job?.id).toBe(job.id);

        expect(await b1.moveToWaitingChildren(job.id, pulled1.token!)).toBe(true);
        expect(await b1.getJobState(job.id)).toBe('waiting-children');

        // Next pull MUST NOT undo the manual park
        const pulled2 = await b1.pullWithLock('q1', 'W2', 0, 30_000);
        expect(pulled2.job).toBeNull();
        expect(await b1.getJobState(job.id)).toBe('waiting-children');

        // Linking a new unfinished child and completing it wakes the parent
        const child = await b1.push('children', { data: { c: 1 } });
        await b1.updateJobParent(child.id, job.id);
        const childPulled = await b1.pullWithLock('children', 'W3', 0, 30_000);
        await b1.ack(childPulled.job!.id, 'child-ok', childPulled.token!);

        const pulled3 = await b1.pullWithLock('q1', 'W4', 0, 30_000);
        expect(pulled3.job?.id).toBe(job.id);
      } finally {
        await b1.shutdownPostgres();
      }
    }
  );

  test.skipIf(!postgresUrl)(
    'P2-1: cross-broker ackBatch with unknown local queue does not rewind snapshot past refreshQueue',
    async () => {
      const ns = makeNamespace('p21');
      const b1 = makeBroker(ns, 'b1');
      const b2 = makeBroker(ns, 'b2');
      try {
        await Promise.all([b1.waitUntilReady(), b2.waitUntilReady()]);
        await pausePostgresEventStream(b1);
        const job = await b2.push('q1', { data: { v: 1 } });
        const pulled = await b2.pullWithLock('q1', 'W1', 0, 30_000);

        const b1Any = b1 as unknown as {
          projectionRefreshes: { supersede(id: JobId): void };
          postgresSnapshot: {
            remove(id: JobId): void;
            get(id: JobId): { state: string } | null;
          };
          postgresStore: { completeMany: (...args: unknown[]) => Promise<unknown> };
          refreshQueue(queue: string): Promise<void>;
        };
        b1Any.projectionRefreshes.supersede(job.id);
        b1Any.postgresSnapshot.remove(job.id);
        expect(b1Any.postgresSnapshot.get(job.id)).toBeNull();

        const origCompleteMany = b1Any.postgresStore.completeMany.bind(b1Any.postgresStore);
        b1Any.postgresStore.completeMany = async (...args: unknown[]) => {
          const res = await origCompleteMany(...args);
          await b2.retryCompletedDurable('q1', job.id);
          await b1Any.refreshQueue('q1');
          return res;
        };

        await b1.ackBatch([job.id], [pulled.token!]);
        expect(b1Any.postgresSnapshot.get(job.id)?.state).toBe('waiting');
        expect(await b2.getJobState(job.id)).toBe('waiting');
      } finally {
        await Promise.all([b2.shutdownPostgres(), b1.shutdownPostgres()]);
      }
    }
  );

  test.skipIf(!postgresUrl)(
    'P2-2: refreshQueue (replaceQueue) prunes dead tokens from activeTokens after remote ACK',
    async () => {
      const ns = makeNamespace('p22');
      const b1 = makeBroker(ns, 'b1');
      const b2 = makeBroker(ns, 'b2');
      try {
        await Promise.all([b1.waitUntilReady(), b2.waitUntilReady()]);
        const job = await b1.push('q1', { data: { v: 1 } });
        await b1.push('q1', { data: { v: 2 } });

        const pulled = await b1.pullWithLock('q1', 'W1', 0, 30_000);
        const b1Any = b1 as unknown as {
          activeTokens: Map<JobId, string>;
          projectionRefreshes: { close(): void };
          refreshQueue(queue: string): Promise<void>;
        };
        expect(b1Any.activeTokens.get(job.id)).toBe(pulled.token!);

        b1Any.projectionRefreshes.close();
        await b2.ack(job.id, 'done-by-b2', pulled.token!);
        await b1Any.refreshQueue('q1');

        expect(b1Any.activeTokens.has(job.id)).toBe(false);
        expect(b1.verifyLock(job.id, pulled.token!)).toBe(false);
      } finally {
        await Promise.all([b2.shutdownPostgres(), b1.shutdownPostgres()]);
      }
    }
  );

  test.skipIf(!postgresUrl)(
    'P2-3: JobHeartbeat with duration 0 preserves default lease TTL instead of shrinking to 1ms',
    async () => {
      const ns = makeNamespace('p23');
      const b1 = makeBroker(ns, 'b1', 30_000);
      const sql = new SQL(postgresUrl!);
      try {
        await b1.waitUntilReady();
        const job = await b1.push('q1', { data: { v: 1 } });
        const pulled = await b1.pullWithLock('q1', 'W1', 0, 30_000);

        const resp = await handleJobHeartbeat(
          { cmd: 'JobHeartbeat', id: String(job.id), token: pulled.token!, duration: 0 },
          makeContext(b1)
        );
        expect(resp.ok).toBe(true);

        const rows = await sql`
          SELECT lease_until, (EXTRACT(EPOCH FROM clock_timestamp()) * 1000)::BIGINT AS now_ms
          FROM bunqueue_jobs WHERE namespace = ${ns} AND id = ${String(job.id)}
        `;
        const remaining = Number(rows[0].lease_until) - Number(rows[0].now_ms);
        expect(remaining).toBeGreaterThan(20_000);

        await Bun.sleep(25);
        await b1.ack(job.id, 'done', pulled.token!);
        expect(await b1.getJobState(job.id)).toBe('completed');
      } finally {
        await sql.close();
        await b1.shutdownPostgres();
      }
    }
  );

  test.skipIf(!postgresUrl)(
    'P2-4: WaitJob ignores delayed Gen-1 completed event for live Gen-2 and honors AbortSignal',
    async () => {
      const ns = makeNamespace('p24');
      const b1 = makeBroker(ns, 'b1');
      try {
        await b1.waitUntilReady();
        const job = await b1.push('q1', { data: { gen: 1 }, customId: 'wait-gen-pg' });
        const p1 = await b1.pullWithLock('q1', 'W1', 0, 30_000);
        await b1.ack(p1.job!.id, { answer: 42 }, p1.token!);
        await b1.retryCompletedDurable('q1', job.id);
        expect(await b1.getJobState(job.id)).toBe('waiting');

        // Delayed Gen-1 completed event must NOT falsely resolve WaitJob while Gen-2 is waiting
        const waitPromise = handleWaitJob(
          { cmd: 'WaitJob', id: String(job.id), timeout: 250 },
          makeContext(b1)
        );
        await Bun.sleep(30);
        (
          b1 as unknown as {
            eventsManager: { broadcast(e: unknown): void };
          }
        ).eventsManager.broadcast({
          eventType: EventType.Completed,
          queue: 'q1',
          jobId: job.id,
          timestamp: Date.now() - 500,
          data: { answer: 42 },
        });

        const resp = (await waitPromise) as { ok: boolean; completed?: boolean };
        expect(resp.ok).toBe(true);
        expect(resp.completed).toBe(false);
        expect(await b1.getJobState(job.id)).toBe('waiting');

        // AbortSignal must unblock waitForJobResult promptly
        const controller = new AbortController();
        const started = Date.now();
        const abortWait = b1.waitForJobResult(job.id, 30_000, controller.signal);
        await Bun.sleep(30);
        controller.abort();
        const abortRes = await abortWait;
        expect(abortRes.completed).toBe(false);
        expect(Date.now() - started).toBeLessThan(2_000);
      } finally {
        await b1.shutdownPostgres();
      }
    }
  );

  test.skipIf(!postgresUrl)(
    'P2-5: stale worker registration cannot overwrite newer last_seen and same-broker reconnect updates clientId',
    async () => {
      const ns = makeNamespace('p25');
      const b1 = makeBroker(ns, 'b1');
      const b2 = makeBroker(ns, 'b2');
      try {
        await Promise.all([b1.waitUntilReady(), b2.waitUntilReady()]);
        const sql = new SQL(postgresUrl!);
        try {
          // 1. Same-broker reconnect with new clientId updates ownership cleanly
          const wA = await b1.registerWorkerDurable('w-rec', ['q1'], 2, {
            workerId: 'w-reconn-id',
            clientId: 'client-old',
          });
          expect(wA.clientId).toBe('client-old');
          const wB = await b1.registerWorkerDurable('w-rec-v2', ['q1'], 4, {
            workerId: 'w-reconn-id',
            clientId: 'client-new',
          });
          expect(wB.clientId).toBe('client-new');
          expect(
            await b1.heartbeatWorkerDurable(
              'w-reconn-id',
              { activeJobs: 0, processed: 0, failed: 0 },
              'client-new'
            )
          ).toBe(true);

          // 2. Newer last_seen row on B2 cannot be clobbered by an older-timestamp saveWorker on B1
          await b2.registerWorkerDurable('w-shared', ['q1'], 1, {
            workerId: 'w-shared-id',
            clientId: 'client-b2',
          });
          // Simulate B2 having a strictly newer DB last_seen than B1's stale transaction timestamp
          await sql`
            UPDATE bunqueue_workers
            SET last_seen = last_seen + 60000
            WHERE namespace = ${ns} AND id = 'w-shared-id'
          `;
          const store1 = (
            b1 as unknown as { postgresStore: { saveWorker(w: unknown): Promise<boolean> } }
          ).postgresStore;
          const saved = await store1.saveWorker({
            id: 'w-shared-id',
            name: 'w-shared',
            queues: ['q1'],
            concurrency: 1,
            registeredAt: Date.now() - 5_000,
            lastSeen: Date.now() - 5_000,
            activeJobs: 0,
            processedJobs: 0,
            failedJobs: 0,
            clientId: 'client-b1-stale',
          });
          expect(saved).toBe(false);
          expect(
            await b2.heartbeatWorkerDurable(
              'w-shared-id',
              { activeJobs: 0, processed: 0, failed: 0 },
              'client-b2'
            )
          ).toBe(true);
        } finally {
          await sql.close();
        }
      } finally {
        await Promise.all([b2.shutdownPostgres(), b1.shutdownPostgres()]);
      }
    }
  );
});
