/**
 * A PostgreSQL pull cancelled while it awaits (server shutdown drain, or its client
 * disconnecting) must claim nothing. `claimUntil` awaits readiness, the deferred
 * write flush and operation admission before the claim; checking the signal only on
 * entry let a drain that began during those awaits still claim a job.
 */

import { describe, expect, test } from 'bun:test';
import { PostgresQueueManager } from '../src/application/postgresQueueManager';
import {
  cleanupPostgresNamespace,
  deferred,
  postgresManagerStore,
} from './support/postgres-event-race';
import { wrapRealPgWithFaultProxy } from './support/real-pg-fault-proxy';

const postgresUrl = Bun.env.BUNQUEUE_TEST_POSTGRES_URL;

function isClaimQuery(sqlText: string): boolean {
  return sqlText.includes('has_waiting');
}

describe('PostgreSQL claim loop under a cancelled pull', () => {
  test.skipIf(!postgresUrl)('a drain that starts during ready claims nothing', async () => {
    const namespace = `pg-drain-ready-${Date.now()}-${crypto.randomUUID()}`;
    const queue = 'drain-ready-q';
    const seedMgr = new PostgresQueueManager({
      postgres: {
        url: postgresUrl!,
        namespace,
        brokerId: `seed-${crypto.randomUUID().slice(0, 8)}`,
        poolSize: 2,
        pollIntervalMs: 60_000,
      },
    });
    let manager: PostgresQueueManager | null = null;
    let origSql: ReturnType<typeof postgresManagerStore>['context']['sql'] | null = null;
    const releaseReady = deferred<undefined>();

    try {
      await seedMgr.waitUntilReady();
      const seeded = await seedMgr.push(queue, { data: { keep: 'waiting' } });
      await seedMgr.shutdownPostgres();

      manager = new PostgresQueueManager({
        postgres: {
          url: postgresUrl!,
          namespace,
          brokerId: `ready-${crypto.randomUUID().slice(0, 8)}`,
          poolSize: 2,
          pollIntervalMs: 60_000,
        },
      });
      const store = postgresManagerStore(manager);
      origSql = store.context.sql;
      const enteredReady = deferred<undefined>();
      let held = false;
      let claimQueries = 0;
      const { sql } = wrapRealPgWithFaultProxy(origSql, {
        onQuery: (sqlText) => {
          if (isClaimQuery(sqlText)) claimQueries++;
          if (!held && sqlText.includes('ranked_completed')) {
            held = true;
            enteredReady.resolve(undefined);
            return { beforeWait: releaseReady.promise };
          }
          return 'forward';
        },
      });
      store.context.sql = sql;

      await enteredReady.promise;
      const controller = new AbortController();
      const pullPromise = manager.pull(queue, 1_000, controller.signal);
      const batchPromise = manager.pullBatchWithLock(
        queue,
        5,
        'w',
        1_000,
        30_000,
        controller.signal
      );

      // Give both pulls a turn to await postgresReady, then abort before readiness finishes.
      await Bun.sleep(20);
      controller.abort();
      releaseReady.resolve(undefined);

      expect(await pullPromise).toBeNull();
      expect(await batchPromise).toEqual({ jobs: [], tokens: [] });
      expect(claimQueries).toBe(0);
      expect(await manager.getJobState(seeded.id)).toBe('waiting');
    } finally {
      releaseReady.resolve(undefined);
      if (manager && origSql) postgresManagerStore(manager).context.sql = origSql;
      await Promise.allSettled([seedMgr.shutdownPostgres(), manager?.shutdownPostgres()]);
      await cleanupPostgresNamespace(postgresUrl!, namespace);
    }
  });

  test.skipIf(!postgresUrl)('a drain that starts during flush claims nothing', async () => {
    const namespace = `pg-drain-flush-${Date.now()}-${crypto.randomUUID()}`;
    const queue = 'drain-flush-q';
    const manager = new PostgresQueueManager({
      postgres: {
        url: postgresUrl!,
        namespace,
        brokerId: `flush-${crypto.randomUUID().slice(0, 8)}`,
        poolSize: 2,
        pollIntervalMs: 60_000,
      },
    });
    const store = postgresManagerStore(manager);
    const origSql = store.context.sql;
    const releaseFlush = deferred<undefined>();

    try {
      await manager.waitUntilReady();
      const seeded = await manager.push(queue, { data: { keep: 'waiting' } });

      const enteredFlush = deferred<undefined>();
      let heldFlush = false;
      let claimQueries = 0;
      const { sql } = wrapRealPgWithFaultProxy(origSql, {
        onQuery: (sqlText) => {
          if (isClaimQuery(sqlText)) claimQueries++;
          if (!heldFlush && sqlText.includes('INSERT INTO bunqueue_queue_state')) {
            heldFlush = true;
            enteredFlush.resolve(undefined);
            return { beforeWait: releaseFlush.promise };
          }
          return 'forward';
        },
      });
      store.context.sql = sql;

      // Enqueue a real deferred write and hold its PostgreSQL query in flight.
      manager.setConcurrency('deferred-flush-other-q', 10);
      await enteredFlush.promise;

      const controller = new AbortController();
      const pullPromise = manager.pull(queue, 1_000, controller.signal);
      const batchPromise = manager.pullBatchWithLock(
        queue,
        5,
        'w',
        1_000,
        30_000,
        controller.signal
      );

      // Wait for both pulls to reach flushPostgresWrites(), then abort before releasing flush.
      await Bun.sleep(20);
      controller.abort();
      releaseFlush.resolve(undefined);

      expect(await pullPromise).toBeNull();
      expect(await batchPromise).toEqual({ jobs: [], tokens: [] });
      expect(claimQueries).toBe(0);
      expect(await manager.getJobState(seeded.id)).toBe('waiting');
    } finally {
      releaseFlush.resolve(undefined);
      store.context.sql = origSql;
      await manager.shutdownPostgres();
      await cleanupPostgresNamespace(postgresUrl!, namespace);
    }
  });

  test.skipIf(!postgresUrl)('a drain that starts during admission claims nothing', async () => {
    const namespace = `pg-drain-admit-${Date.now()}-${crypto.randomUUID()}`;
    const queue = 'drain-admit-q';
    const manager = new PostgresQueueManager({
      postgres: {
        url: postgresUrl!,
        namespace,
        brokerId: `admit-${crypto.randomUUID().slice(0, 8)}`,
        poolSize: 2,
        pollIntervalMs: 60_000,
        maxConcurrentOperations: 1,
        maxQueuedOperations: 16,
      },
    });
    const store = postgresManagerStore(manager);
    const origSql = store.context.sql;
    const releaseBlocker = deferred<undefined>();

    try {
      await manager.waitUntilReady();
      const seeded = await manager.push(queue, { data: { keep: 'waiting' } });

      const blockerEntered = deferred<undefined>();
      let heldBlocker = false;
      let claimQueries = 0;
      const { sql } = wrapRealPgWithFaultProxy(origSql, {
        onQuery: (sqlText) => {
          if (isClaimQuery(sqlText)) claimQueries++;
          if (!heldBlocker && sqlText.includes('INSERT INTO bunqueue_queue_state')) {
            heldBlocker = true;
            blockerEntered.resolve(undefined);
            return { beforeWait: releaseBlocker.promise };
          }
          return 'forward';
        },
      });
      store.context.sql = sql;

      // Occupy the sole PostgresOperationGate slot with a real durable control operation.
      const blockerOp = manager.setConcurrencyDurable('admit-blocker-q', 10);
      await blockerEntered.promise;

      const controller = new AbortController();
      const pullPromise = manager.pull(queue, 1_000, controller.signal);
      const batchPromise = manager.pullBatchWithLock(
        queue,
        5,
        'w',
        1_000,
        30_000,
        controller.signal
      );

      // Wait for both pulls to queue behind the single operation-gate slot, then abort.
      await Bun.sleep(20);
      controller.abort();
      releaseBlocker.resolve(undefined);
      await blockerOp;

      expect(await pullPromise).toBeNull();
      expect(await batchPromise).toEqual({ jobs: [], tokens: [] });
      expect(claimQueries).toBe(0);
      expect(await manager.getJobState(seeded.id)).toBe('waiting');
    } finally {
      releaseBlocker.resolve(undefined);
      store.context.sql = origSql;
      await manager.shutdownPostgres();
      await cleanupPostgresNamespace(postgresUrl!, namespace);
    }
  });

  test.skipIf(!postgresUrl)(
    'a drain that starts while waiting for work ends the loop after one claim',
    async () => {
      const namespace = `pg-drain-wait-${Date.now()}-${crypto.randomUUID()}`;
      const queue = 'drain-wait-empty-q';
      const manager = new PostgresQueueManager({
        postgres: {
          url: postgresUrl!,
          namespace,
          brokerId: `wait-${crypto.randomUUID().slice(0, 8)}`,
          poolSize: 2,
          pollIntervalMs: 500,
        },
      });
      const store = postgresManagerStore(manager);
      const origSql = store.context.sql;

      try {
        await manager.waitUntilReady();

        let claimQueries = 0;
        const firstClaimSeen = deferred<undefined>();
        const { sql } = wrapRealPgWithFaultProxy(origSql, {
          onQuery: (sqlText) => {
            if (isClaimQuery(sqlText)) {
              claimQueries++;
              if (claimQueries === 1) firstClaimSeen.resolve(undefined);
            }
            return 'forward';
          },
        });
        store.context.sql = sql;

        const controller = new AbortController();
        const startedAt = performance.now();
        const pullPromise = manager.pull(queue, 1_000, controller.signal);
        await firstClaimSeen.promise;
        // Let the first empty claim finish and enter waitForWork(), then abort.
        await Bun.sleep(25);
        controller.abort();

        expect(await pullPromise).toBeNull();
        expect(performance.now() - startedAt).toBeLessThan(600);
        expect(claimQueries).toBe(1);
      } finally {
        store.context.sql = origSql;
        await manager.shutdownPostgres();
        await cleanupPostgresNamespace(postgresUrl!, namespace);
      }
    }
  );

  test.skipIf(!postgresUrl)('a pull that is not cancelled still claims', async () => {
    const namespace = `pg-drain-never-${Date.now()}-${crypto.randomUUID()}`;
    const queue = 'drain-never-q';
    const manager = new PostgresQueueManager({
      postgres: {
        url: postgresUrl!,
        namespace,
        brokerId: `never-${crypto.randomUUID().slice(0, 8)}`,
        poolSize: 2,
        pollIntervalMs: 60_000,
      },
    });
    const store = postgresManagerStore(manager);
    const origSql = store.context.sql;

    try {
      await manager.waitUntilReady();
      const readyQueue = `${queue}-ready`;
      const pushed = await manager.push(readyQueue, { data: { ok: true } });

      let claimQueries = 0;
      const { sql } = wrapRealPgWithFaultProxy(origSql, {
        onQuery: (sqlText) => {
          if (isClaimQuery(sqlText)) claimQueries++;
          return 'forward';
        },
      });
      store.context.sql = sql;

      const controller = new AbortController();
      expect(await manager.pull(queue, 0, controller.signal)).toBeNull();
      expect(claimQueries).toBe(1);

      const claimed = await manager.pull(readyQueue, 0, controller.signal);
      expect(claimed?.id).toBe(pushed.id);
      expect(claimQueries).toBe(2);
    } finally {
      store.context.sql = origSql;
      await manager.shutdownPostgres();
      await cleanupPostgresNamespace(postgresUrl!, namespace);
    }
  });
});
