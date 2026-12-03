import { afterAll, describe, expect, test } from 'bun:test';
import { PostgresQueueStore } from '../src/infrastructure/persistence/postgres';
import { createPostgresConnection } from '../src/infrastructure/persistence/postgres/connection';
import { resolvePostgresRuntimeConfig } from '../src/infrastructure/persistence/postgres/runtimeConfig';
import { cleanupPostgresNamespace } from './support/postgres-event-race';

const postgresUrl = Bun.env.BUNQUEUE_TEST_POSTGRES_URL;
const namespaces: string[] = [];

function namespace(label: string): string {
  const value = `test-k8s-ready-${label}-${Date.now()}-${crypto.randomUUID()}`;
  namespaces.push(value);
  return value;
}

afterAll(async () => {
  if (!postgresUrl) return;
  for (const value of namespaces) await cleanupPostgresNamespace(postgresUrl, value);
});

describe('PostgreSQL periodic maintenance rapid readiness recovery (K8s 503 stall regression)', () => {
  test.skipIf(!postgresUrl)(
    'retries failed periodic sweeps quickly instead of leaving /ready 503 for 60 seconds',
    async () => {
      const ns = namespace('ready-recovery');
      const store = new PostgresQueueStore({
        url: postgresUrl!,
        namespace: ns,
        brokerId: 'ready-recovery-broker',
        pollIntervalMs: 50,
      });

      try {
        await store.initialize();
        expect(store.health().error).toBeNull();

        // Trigger a single transient error during runPeriodicSweeps (simulating a 3s Postgres restart).
        const internals = store as unknown as {
          runPeriodicSweeps: () => void;
          context: { sql: unknown };
        };

        // Temporarily wrap sql.begin and template calls on the runtime context to fail the first
        // periodic sweep calls, then succeed immediately after.
        const originalSql = internals.context.sql as {
          begin: (...args: unknown[]) => Promise<unknown>;
        };
        const origBegin = originalSql.begin.bind(originalSql);
        let beginFailedOnce = false;
        let queryFailedOnce = false;
        const flakySql = new Proxy(originalSql as unknown as (...args: unknown[]) => unknown, {
          apply(target, thisArg, argArray) {
            if (!queryFailedOnce) {
              queryFailedOnce = true;
              return Promise.reject(new Error('Simulated transient PostgreSQL restart'));
            }
            return Reflect.apply(target, thisArg, argArray);
          },
          get(target, prop, receiver) {
            if (prop === 'begin') {
              return (...args: unknown[]) => {
                if (!beginFailedOnce) {
                  beginFailedOnce = true;
                  return Promise.reject(new Error('Simulated transient PostgreSQL restart'));
                }
                return origBegin(...args);
              };
            }
            const value = Reflect.get(target, prop, receiver);
            return typeof value === 'function' ? value.bind(target) : value;
          },
        });
        internals.context.sql = flakySql;

        internals.runPeriodicSweeps();

        // Wait briefly for the failure to be recorded.
        const failDeadline = Date.now() + 1_000;
        while (store.health().error === null && Date.now() < failDeadline) await Bun.sleep(10);
        expect(store.health().error).not.toBeNull();

        // Restore healthy SQL and verify readiness recovers automatically within 2 seconds (NOT 60 seconds!).
        internals.context.sql = originalSql;
        const recoverDeadline = Date.now() + 2_000;
        while (store.health().error !== null && Date.now() < recoverDeadline) await Bun.sleep(25);
        expect(store.health().error).toBeNull();
      } finally {
        await store.close();
      }
    }
  );

  test.skipIf(!postgresUrl)(
    'retries failed periodic flow-failure-recovery ticks quickly instead of leaving /ready 503 for 15 seconds',
    async () => {
      const ns = namespace('flow-recovery');
      const store = new PostgresQueueStore({
        url: postgresUrl!,
        namespace: ns,
        brokerId: 'flow-recovery-broker',
        leaseDurationMs: 30_000,
        pollIntervalMs: 50,
      });

      try {
        await store.initialize();
        expect(store.health().error).toBeNull();

        const internals = store as unknown as {
          flowFailures: { recover: (startup: boolean) => Promise<void> };
          context: { sql: unknown };
        };
        const originalSql = internals.context.sql as {
          begin: (...args: unknown[]) => Promise<unknown>;
        };
        const origBegin = originalSql.begin.bind(originalSql);
        let failedOnce = false;
        internals.context.sql = new Proxy(
          originalSql as unknown as (...args: unknown[]) => unknown,
          {
            apply(target, thisArg, argArray) {
              if (!failedOnce) {
                failedOnce = true;
                return Promise.reject(
                  new Error('Simulated transient PostgreSQL flow-recovery disconnect')
                );
              }
              return Reflect.apply(target, thisArg, argArray);
            },
            get(target, prop, receiver) {
              if (prop === 'begin') {
                return (...args: unknown[]) => {
                  if (!failedOnce) {
                    failedOnce = true;
                    return Promise.reject(
                      new Error('Simulated transient PostgreSQL flow-recovery disconnect')
                    );
                  }
                  return origBegin(...args);
                };
              }
              const value = Reflect.get(target, prop, receiver);
              return typeof value === 'function' ? value.bind(target) : value;
            },
          }
        );

        await internals.flowFailures.recover(false);
        expect(store.health().error).toContain(
          'Simulated transient PostgreSQL flow-recovery disconnect'
        );

        // Restore healthy SQL and verify readiness recovers automatically within 2 seconds (NOT 15s!).
        internals.context.sql = originalSql;
        const recoverDeadline = Date.now() + 2_000;
        while (store.health().error !== null && Date.now() < recoverDeadline) await Bun.sleep(25);
        expect(store.health().error).toBeNull();
      } finally {
        await store.close();
      }
    }
  );

  test('bounds PostgreSQL connectionTimeout to <= 5s so blackholed K8s endpoints recover inside readiness probes', async () => {
    const sql = createPostgresConnection(
      resolvePostgresRuntimeConfig({ url: 'postgres://localhost:5432/bunqueue' })
    );
    try {
      const options = Reflect.get(sql, 'options') as { connectionTimeout?: number };
      expect(options.connectionTimeout).toBe(5_000);
    } finally {
      await sql.close();
    }
  });
});
