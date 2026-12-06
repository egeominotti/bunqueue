/**
 * PostgreSQL regression test: moving an active job back to waiting
 * (`PostgresQueueManager.moveActiveToWait`, also called by `handlePull`/`handlePullBatch`
 * when a client disconnects mid-pull and by `Worker.close()` for unstarted deliveries)
 * must preserve `Math.min(job.runAt, now)` rather than advancing `run_at` to `now`
 * behind newer waiting siblings in the same FIFO group.
 */
import { afterAll, describe, expect, test } from 'bun:test';
import { SQL } from 'bun';
import { PostgresQueueManager } from '../src/application/postgresQueueManager';
import { handlePullBatch } from '../src/infrastructure/server/handlers/pull';
import { handleMoveToWait } from '../src/infrastructure/server/handlers/advanced/jobs';
import type { HandlerContext } from '../src/infrastructure/server/types';

const postgresUrl = Bun.env.BUNQUEUE_TEST_POSTGRES_URL;
const namespaces: string[] = [];

function nextNamespace(label: string): string {
  const value = `repro-pg-move-wait-fifo-${label}-${Date.now()}-${crypto.randomUUID()}`;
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

describe('PostgreSQL moveActiveToWait FIFO head preservation', () => {
  test.skipIf(!postgresUrl)(
    'moveActiveToWait keeps head job ahead of newer waiting sibling in the same group',
    async () => {
      const ns = nextNamespace('direct');
      const manager = new PostgresQueueManager({
        postgres: { url: postgresUrl!, namespace: ns, brokerId: 'pg-move-wait-1' },
      });
      try {
        await manager.waitUntilReady();
        const queue = 'fifo-move-wait';
        const first = await manager.push(queue, {
          data: { seq: 1 },
          groupId: 'tenant-1',
          backoff: 0,
          maxAttempts: 5,
        });
        await Bun.sleep(25);
        const second = await manager.push(queue, {
          data: { seq: 2 },
          groupId: 'tenant-1',
          backoff: 0,
          maxAttempts: 5,
        });
        expect(first.runAt).toBeLessThan(second.runAt);

        const firstClaim = await manager.pullWithLock(queue, 'worker-1', 0, 15_000, undefined, {
          concurrency: 1,
        });
        expect(firstClaim.job?.id).toBe(first.id);

        await Bun.sleep(25);
        expect(await manager.moveActiveToWait(first.id, firstClaim.token ?? undefined)).toBe(true);
        expect(await manager.getJobState(first.id)).toBe('waiting');
        const requeued = await manager.getJob(first.id);
        expect(requeued?.runAt).toBeLessThanOrEqual(first.runAt);

        const next1 = await manager.pullWithLock(queue, 'worker-2', 0, 15_000, undefined, {
          concurrency: 1,
        });
        expect(next1.job?.id).toBe(first.id);
        await manager.ack(next1.job!.id, { ok: true }, next1.token ?? undefined);

        const next2 = await manager.pullWithLock(queue, 'worker-2', 0, 15_000, undefined, {
          concurrency: 1,
        });
        expect(next2.job?.id).toBe(second.id);
      } finally {
        await manager.shutdownPostgres();
      }
    },
    30_000
  );

  test.skipIf(!postgresUrl)(
    'aborted mid-PULLB connection returns claimed batch ahead of queued seq-2 siblings',
    async () => {
      const ns = nextNamespace('aborted-pullb');
      const manager = new PostgresQueueManager({
        postgres: { url: postgresUrl!, namespace: ns, brokerId: 'pg-move-wait-2' },
      });
      try {
        await manager.waitUntilReady();
        const queue = 'fifo-aborted-pullb';
        const tenants = ['tenant-14', 'tenant-15', 'tenant-16'];

        const seq1Ids = await manager.pushBatch(
          queue,
          tenants.map((groupId) => ({
            data: { groupId, seq: 1 },
            groupId,
            backoff: 0,
            maxAttempts: 5,
          }))
        );
        await Bun.sleep(25);
        const seq2Ids = await manager.pushBatch(
          queue,
          tenants.map((groupId) => ({
            data: { groupId, seq: 2 },
            groupId,
            backoff: 0,
            maxAttempts: 5,
          }))
        );

        // Simulate client SIGKILL arriving after pullBatchWithLock claims seq-1 jobs
        // but before handlePullBatch sends the TCP response.
        const connAbort = new AbortController();
        const origPullBatchWithLock = manager.pullBatchWithLock.bind(manager);
        let abortedMidPull = false;
        const wrappedManager = Object.create(manager) as PostgresQueueManager;
        wrappedManager.pullBatchWithLock = async (...args) => {
          const result = await origPullBatchWithLock(...args);
          if (!abortedMidPull && result.jobs.length > 0) {
            abortedMidPull = true;
            await Bun.sleep(25);
            connAbort.abort();
          }
          return result;
        };

        const ctx: HandlerContext = {
          queueManager: wrappedManager,
          authTokens: new Set(),
          authenticated: true,
          clientId: 'killed-worker-conn',
          connectionSignal: connAbort.signal,
        };
        const res = await handlePullBatch(
          {
            cmd: 'PULLB',
            queue,
            count: 3,
            timeout: 0,
            owner: 'pg-b3-w1',
            lockTtl: 15_000,
            group: { concurrency: 1 },
          },
          ctx,
          'req-1'
        );
        expect(abortedMidPull).toBe(true);
        expect(res.ok).toBe(true);

        const nextBatch = await manager.pullBatchWithLock(
          queue,
          3,
          'pg-b3-w2',
          0,
          15_000,
          undefined,
          { concurrency: 1 }
        );
        expect(nextBatch.jobs.map((job) => job.id).sort()).toEqual([...seq1Ids].sort());
        expect(nextBatch.jobs.map((job) => (job.data as { seq: number }).seq)).toEqual([1, 1, 1]);

        for (let i = 0; i < nextBatch.jobs.length; i++) {
          await manager.ack(nextBatch.jobs[i].id, { ok: true }, nextBatch.tokens[i]);
        }

        const secondBatch = await manager.pullBatchWithLock(
          queue,
          3,
          'pg-b3-w2',
          0,
          15_000,
          undefined,
          { concurrency: 1 }
        );
        expect(secondBatch.jobs.map((job) => job.id).sort()).toEqual([...seq2Ids].sort());
      } finally {
        await manager.shutdownPostgres();
      }
    },
    30_000
  );

  test.skipIf(!postgresUrl)(
    'stale-token moveActiveToWait and MoveToWait do not mutate waiting or delayed jobs',
    async () => {
      const namespace = nextNamespace('stale-token-readonly');
      const manager = new PostgresQueueManager({
        postgres: {
          url: postgresUrl!,
          namespace,
          brokerId: 'pg-stale-wait',
          poolSize: 4,
          pollIntervalMs: 50,
          leaseDurationMs: 15_000,
        },
      });
      const inspectSql = new SQL(postgresUrl!, { max: 2 });
      try {
        await manager.waitUntilReady();
        const waitingJob = await manager.push('stale-wait-q', { data: { kind: 'w' } });
        const delayedJob = await manager.push('stale-wait-q', {
          data: { kind: 'd' },
          delay: 60_000,
        });

        const readMeta = async (id: string) => {
          const [row] = await inspectSql.unsafe<
            Array<{ state: string; version: number; run_at: string; events: string }>
          >(
            `SELECT j.state, j.version, j.run_at::text,
                    (SELECT COUNT(*)::text FROM bunqueue_events e WHERE e.namespace = j.namespace AND e.job_id = j.id) AS events
             FROM bunqueue_jobs j WHERE j.namespace = $1 AND j.id = $2`,
            [namespace, id]
          );
          return row;
        };

        const beforeW = await readMeta(String(waitingJob.id));
        const beforeD = await readMeta(String(delayedJob.id));

        expect(await manager.moveActiveToWait(waitingJob.id, 'stale-tok')).toBe(false);
        expect(await manager.moveActiveToWait(delayedJob.id, 'stale-tok')).toBe(false);

        const ctx: HandlerContext = {
          queueManager: manager,
          authTokens: new Set(),
          authenticated: true,
          clientId: 'stale-client',
        };
        const res = await handleMoveToWait(
          { cmd: 'MoveToWait', id: String(waitingJob.id), token: 'stale-tok' },
          ctx,
          'req-stale'
        );
        expect(res.ok).toBe(true);

        expect(await readMeta(String(waitingJob.id))).toEqual(beforeW);
        expect(await readMeta(String(delayedJob.id))).toEqual(beforeD);
      } finally {
        await manager.shutdownPostgres();
        await inspectSql.close({ timeout: 5 });
      }
    },
    20_000
  );
});
