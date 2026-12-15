import { afterAll, describe, expect, test } from 'bun:test';
import type { SQL } from 'bun';
import { PostgresQueueManager } from '../src/application/postgresQueueManager';
import { Queue } from '../src/client/index';
import { jobId } from '../src/domain/types/job';
import { createTcpServer } from '../src/infrastructure/server/tcp';
import { cleanupPostgresNamespace, postgresManagerStore } from './support/postgres-event-race';
import { createPgError, wrapRealPgWithFaultProxy } from './support/real-pg-fault-proxy';

const postgresUrl = Bun.env.BUNQUEUE_TEST_POSTGRES_URL;
const namespaces: string[] = [];

function nextNamespace(label: string): string {
  const ns = `repro-pg-getjob-${label}-${Date.now()}-${crypto.randomUUID().slice(0, 8)}`;
  namespaces.push(ns);
  return ns;
}

function isProjectionLoadQuery(sqlText: string): boolean {
  return (
    sqlText.includes('AS req_id') &&
    sqlText.includes('LEFT JOIN bunqueue_jobs AS job') &&
    !sqlText.includes('FOR UPDATE')
  );
}

afterAll(async () => {
  if (!postgresUrl) return;
  for (const ns of namespaces) {
    await cleanupPostgresNamespace(postgresUrl, ns);
  }
}, 30_000);

describe.if(Boolean(postgresUrl))(
  'repro: PostgreSQL TCP getJob/getJobState error propagation and authoritative completed returnvalue',
  () => {
    test('TCP Queue.getJob rejects on PostgreSQL disconnect errors instead of returning null, while returning null on genuine Job not found', async () => {
      const namespace = nextNamespace('err');
      const manager = new PostgresQueueManager({
        postgres: {
          url: postgresUrl!,
          namespace,
          brokerId: 'repro-pg-getjob-err',
          pollIntervalMs: 60_000,
        },
      });
      let tcp: ReturnType<typeof createTcpServer> | null = null;
      let queue: Queue | null = null;
      let origSql: SQL | null = null;

      try {
        await manager.waitUntilReady();
        tcp = createTcpServer(manager, {
          port: 0,
          hostname: '127.0.0.1',
          storageHealthPollMs: 0,
        });
        queue = new Queue('repro-pg-getjob-err', {
          embedded: false,
          connection: { host: '127.0.0.1', port: tcp.server.port, poolSize: 1 },
        });

        const added = await queue.add('work', { n: 1 }, { durable: true, removeOnComplete: false });
        const present = await queue.getJob(added.id);
        expect(present).not.toBeNull();
        expect(present?.id).toBe(added.id);

        // Genuine missing job must still return null.
        expect(await queue.getJob('01999999-9999-7999-8999-999999999999')).toBeNull();

        // Real PostgreSQL disconnect error during projection load must reject, never return null.
        const store = postgresManagerStore(manager);
        origSql = store.context.sql;
        let failGetJob = true;
        store.context.sql = wrapRealPgWithFaultProxy(origSql, {
          onQuery: (sqlText) => {
            if (failGetJob && isProjectionLoadQuery(sqlText)) {
              return {
                throwError: createPgError(
                  'terminating connection due to unexpected postmaster exit',
                  '57P01',
                  '57P01'
                ),
              };
            }
            return 'forward';
          },
        }).sql;

        await expect(queue.getJob(added.id)).rejects.toThrow(/Internal server error/i);
        failGetJob = false;
      } finally {
        if (origSql) postgresManagerStore(manager).context.sql = origSql;
        queue?.close();
        tcp?.stop();
        await manager.shutdownPostgres();
      }
    });

    test('TCP Queue.getJobState rejects on PostgreSQL disconnect errors instead of returning unknown, while returning unknown for missing jobs', async () => {
      const namespace = nextNamespace('state');
      const manager = new PostgresQueueManager({
        postgres: {
          url: postgresUrl!,
          namespace,
          brokerId: 'repro-pg-getstate-err',
          pollIntervalMs: 60_000,
        },
      });
      let tcp: ReturnType<typeof createTcpServer> | null = null;
      let queue: Queue | null = null;
      let origSql: SQL | null = null;

      try {
        await manager.waitUntilReady();
        tcp = createTcpServer(manager, {
          port: 0,
          hostname: '127.0.0.1',
          storageHealthPollMs: 0,
        });
        queue = new Queue('repro-pg-getstate-err', {
          embedded: false,
          connection: { host: '127.0.0.1', port: tcp.server.port, poolSize: 1 },
        });

        const added = await queue.add('work', { n: 2 }, { durable: true, removeOnComplete: false });
        expect(await queue.getJobState(added.id)).toBe('waiting');
        expect(await queue.getJobState('01999999-9999-7999-8999-999999999998')).toBe('unknown');

        const store = postgresManagerStore(manager);
        origSql = store.context.sql;
        let failGetState = true;
        store.context.sql = wrapRealPgWithFaultProxy(origSql, {
          onQuery: (sqlText) => {
            if (failGetState && isProjectionLoadQuery(sqlText)) {
              return {
                throwError: createPgError(
                  'terminating connection due to unexpected postmaster exit',
                  '57P01',
                  '57P01'
                ),
              };
            }
            return 'forward';
          },
        }).sql;

        await expect(queue.getJobState(added.id)).rejects.toThrow(/Internal server error/i);
        failGetState = false;
      } finally {
        if (origSql) postgresManagerStore(manager).context.sql = origSql;
        queue?.close();
        tcp?.stop();
        await manager.shutdownPostgres();
      }
    });

    test('TCP GetJob resolves authoritative returnvalue via getResultAsync when completed job misses sync snapshot cache', async () => {
      const namespace = nextNamespace('result');
      // maxSnapshotPayloadBytes: 8_192 sets maxCompletedPayloadBytes = 2_048, so a result > 2_048 B
      // genuinely misses PostgresQueueSnapshot's BoundedResultCache while a small falsy result (0) stays cached.
      const manager = new PostgresQueueManager({
        postgres: {
          url: postgresUrl!,
          namespace,
          brokerId: 'repro-pg-getjob-result',
          maxSnapshotPayloadBytes: 8_192,
          pollIntervalMs: 60_000,
        },
      });
      let tcp: ReturnType<typeof createTcpServer> | null = null;
      let queue: Queue | null = null;
      let origSql: SQL | null = null;

      try {
        await manager.waitUntilReady();
        tcp = createTcpServer(manager, {
          port: 0,
          hostname: '127.0.0.1',
          storageHealthPollMs: 0,
        });
        queue = new Queue('repro-pg-getjob-result', {
          embedded: false,
          connection: { host: '127.0.0.1', port: tcp.server.port, poolSize: 1 },
        });

        const doneJob = await queue.add(
          'done',
          { n: 1 },
          { durable: true, removeOnComplete: false }
        );
        const falsyJob = await queue.add(
          'falsy',
          { n: 2 },
          { durable: true, removeOnComplete: false }
        );

        const claims = await manager.pullBatchWithLock('repro-pg-getjob-result', 2, 'result-w');
        const tokenById = new Map(claims.jobs.map((j, idx) => [String(j.id), claims.tokens[idx]!]));
        const doneResult = { owner: 'rescue', seq: 42, pad: 'x'.repeat(2_500) };
        await manager.ack(jobId(doneJob.id), doneResult, tokenById.get(doneJob.id)!);
        await manager.ack(jobId(falsyJob.id), 0, tokenById.get(falsyJob.id)!);

        const waitingJob = await queue.add(
          'wait',
          { n: 0 },
          { durable: true, removeOnComplete: false }
        );

        // Confirm genuine BoundedResultCache miss on doneJob and cache hit on falsyJob (0).
        expect(manager.getResult(jobId(doneJob.id))).toBeUndefined();
        expect(manager.getResult(jobId(falsyJob.id))).toBe(0);

        const store = postgresManagerStore(manager);
        origSql = store.context.sql;
        let completionLookups = 0;
        store.context.sql = wrapRealPgWithFaultProxy(origSql, {
          onQuery: (sqlText) => {
            if (sqlText.includes('SELECT result FROM bunqueue_completions')) {
              completionLookups++;
            }
            return 'forward';
          },
        }).sql;

        const fetchedDone = await queue.getJob(doneJob.id);
        expect(fetchedDone).not.toBeNull();
        expect(fetchedDone?.returnvalue).toEqual(doneResult);
        // P0-2 GetJob returns authoritative bunqueue_jobs.result in 1 RTT without a separate completion lookup.
        expect(completionLookups).toBe(0);

        // Cached falsy result (0) must be preserved without querying bunqueue_completions.
        const fetchedFalsy = await queue.getJob(falsyJob.id);
        expect(fetchedFalsy?.returnvalue).toBe(0);
        expect(completionLookups).toBe(0);

        // Non-completed job must not query bunqueue_completions.
        const fetchedWaiting = await queue.getJob(waitingJob.id);
        expect(fetchedWaiting?.id).toBe(waitingJob.id);
        expect(completionLookups).toBe(0);
      } finally {
        if (origSql) postgresManagerStore(manager).context.sql = origSql;
        queue?.close();
        tcp?.stop();
        await manager.shutdownPostgres();
      }
    });
  }
);
