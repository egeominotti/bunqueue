import { describe, expect, test } from 'bun:test';
import { PostgresQueueManager } from '../src/application/postgresQueueManager';
import { cleanupPostgresNamespace, postgresManagerStore } from './support/postgres-event-race';
import { createPgError, wrapRealPgWithFaultProxy } from './support/real-pg-fault-proxy';

const postgresUrl = Bun.env.BUNQUEUE_TEST_POSTGRES_URL ?? Bun.env.POSTGRES_URL;

describe('Wave 4 PostgreSQL memory-leak regressions', () => {
  test.skipIf(!postgresUrl)(
    'PostgresQueueManagerOperations does not leak clientReleaseSessions on permanent release error or shutdown',
    async () => {
      const namespace = `w4-rel-leak-${Date.now()}-${crypto.randomUUID()}`;
      const manager = new PostgresQueueManager({
        postgres: {
          url: postgresUrl!,
          namespace,
          brokerId: 'w4-rel-leak',
          pollIntervalMs: 50,
        },
      });
      try {
        await manager.waitUntilReady();
        const pushed = await manager.push('rel-q', { data: { n: 1 } });
        const { job } = await manager.pullWithLock('rel-q', 'ws-client-1', 0);
        expect(job?.id).toBe(pushed.id);
        manager.registerClientJob('ws-client-1', pushed.id);

        const store = postgresManagerStore(manager);
        const origSql = store.context.sql;
        const { sql: faultSql } = wrapRealPgWithFaultProxy(origSql, {
          onQuery: () => ({
            throwError: createPgError('pg connection permanently lost', '08006'),
          }),
        });
        (store.context as { sql: typeof origSql }).sql = faultSql;

        try {
          expect(manager.forceReleaseClientJobs('ws-client-1')).toBe(1);
          const sessions = Reflect.get(manager, 'clientReleaseSessions') as Map<string, unknown>;
          const deadline = Date.now() + 5_000;
          while (sessions.size > 0 && Date.now() < deadline) {
            await Bun.sleep(15);
          }
          expect(sessions.size).toBe(0);
        } finally {
          (store.context as { sql: typeof origSql }).sql = origSql;
        }
      } finally {
        let shutdownErr: unknown = null;
        try {
          await manager.shutdownPostgres();
        } catch (err) {
          shutdownErr = err;
        }
        expect(shutdownErr).toBeInstanceOf(Error);
        expect((shutdownErr as Error).message).toContain('pg connection permanently lost');
        await cleanupPostgresNamespace(postgresUrl!, namespace);
      }
    }
  );
});
