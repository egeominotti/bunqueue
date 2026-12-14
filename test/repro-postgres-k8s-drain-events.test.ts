/**
 * Regression tests for real PostgreSQL PostgresEventStream sticky-503 recovery,
 * close() waiter release on failed unlisten(), and PostgresEventCommitGc backoff
 * against a live PostgreSQL database.
 */

import { describe, expect, test } from 'bun:test';
import type { SQL } from 'bun';
import { PostgresQueueManager } from '../src/application/postgresQueueManager';
import { PostgresQueueStore } from '../src/infrastructure/persistence/postgres';
import { POSTGRES_EVENT_CHANNEL } from '../src/infrastructure/persistence/postgres/schema';
import { createHttpServer } from '../src/infrastructure/server/http';
import {
  cleanupPostgresNamespace,
  eventually,
  postgresManagerStore,
} from './support/postgres-event-race';
import { createPgError, wrapRealPgWithFaultProxy } from './support/real-pg-fault-proxy';

const postgresUrl = Bun.env.BUNQUEUE_TEST_POSTGRES_URL ?? Bun.env.POSTGRES_URL;

describe('Wave B PostgreSQL: PostgresEventStream sticky-503 recovery & close() waiter release', () => {
  test.skipIf(!postgresUrl)(
    'PostgresEventStream clears sticky event-stream 503 error on healthy idle drain even while retentionRetryTimer is armed',
    async () => {
      const namespace = `repro-pg-k8s-sticky-${Date.now()}-${crypto.randomUUID()}`;
      const manager = new PostgresQueueManager({
        postgres: {
          url: postgresUrl!,
          namespace,
          brokerId: 'repro-pg-k8s-sticky',
          pollIntervalMs: 5_000,
          maxQueueEvents: 100,
        },
      });
      const http = createHttpServer(manager, { port: 0, hostname: '127.0.0.1' });
      const readyUrl = new URL('/ready', http.server.url).toString();
      const store = postgresManagerStore(manager);
      const origSql = store.context.sql;

      try {
        await manager.waitUntilReady();
        expect(store.health().ok).toBe(true);
        expect((await fetch(readyUrl)).status).toBe(200);

        let failEventQueries = true;
        const { sql: faultSql } = wrapRealPgWithFaultProxy(origSql, {
          onQuery: (sqlText) => {
            if (
              failEventQueries &&
              (sqlText.includes('bunqueue_event') || sqlText.includes('pg_try_advisory'))
            ) {
              return { throwError: createPgError('transient failover blip', '57P03', '57P03') };
            }
            return 'forward';
          },
          onBegin: () => {
            if (failEventQueries) {
              return { throwError: createPgError('transient failover blip', '57P03', '57P03') };
            }
            return 'forward';
          },
        });
        (store.context as { sql: typeof origSql }).sql = faultSql;

        // Deliver a real PostgreSQL NOTIFY requesting event retention so the failed drain arms
        // the real retentionRetryTimer and records the sticky event-stream health error (503).
        await origSql.notify(
          POSTGRES_EVENT_CHANNEL,
          JSON.stringify({
            namespace,
            queue: 'sticky-503-q',
            retentionRequested: true,
          })
        );

        const streamInternal = store.events as unknown as {
          retentionRetryTimer: ReturnType<typeof setTimeout> | null;
          drain: () => Promise<void>;
        };

        expect(
          await eventually(
            () => !store.health().ok && streamInternal.retentionRetryTimer !== null,
            3_000
          )
        ).toBe(true);
        expect((await fetch(readyUrl)).status).toBe(503);

        // Restore connectivity while retentionRetryTimer is still armed and run an idle drain.
        failEventQueries = false;
        expect(streamInternal.retentionRetryTimer).not.toBeNull();
        await streamInternal.drain();

        expect(store.health().ok).toBe(true);
        expect((await fetch(readyUrl)).status).toBe(200);
      } finally {
        (store.context as { sql: typeof origSql }).sql = origSql;
        http.stop();
        await manager.shutdownPostgres();
        await cleanupPostgresNamespace(postgresUrl!, namespace);
      }
    }
  );

  test.skipIf(!postgresUrl)(
    'PostgresEventStream.close() resolves pending waiters even when real subscription.unlisten() rejects',
    async () => {
      const namespace = `repro-pg-k8s-unlisten-${Date.now()}-${crypto.randomUUID()}`;
      const store = new PostgresQueueStore({
        url: postgresUrl!,
        namespace,
        brokerId: 'repro-pg-k8s-unlisten',
        pollIntervalMs: 5_000,
        maxQueueEvents: 100,
      });

      try {
        await store.initialize();
        const stream = store.events;
        const streamInternal = stream as unknown as {
          subscription: SQL.ListenSubscription | null;
          waiters: Map<string, unknown>;
        };
        const realSub = streamInternal.subscription;
        expect(realSub).not.toBeNull();

        // Thin fault Proxy around the real PostgreSQL ListenSubscription: executes real unlisten()
        // so zero PG connections leak, then surfaces a failover disconnect rejection.
        streamInternal.subscription = new Proxy(realSub!, {
          get(target, prop, receiver) {
            if (prop === 'unlisten') {
              return async () => {
                await target.unlisten();
                throw createPgError('connection terminated during PG failover', '57P01', '57P01');
              };
            }
            const val = Reflect.get(target, prop, receiver);
            return typeof val === 'function' ? val.bind(target) : val;
          },
        });

        let waiterResolved = false;
        const waitPromise = stream.wait('hot-q', 30_000).then(() => {
          waiterResolved = true;
        });

        let closeError: unknown = null;
        try {
          await stream.close();
        } catch (err) {
          closeError = err;
        }

        expect(closeError).toBeInstanceOf(Error);
        expect((closeError as Error).message).toContain('connection terminated during PG failover');
        await Promise.race([
          waitPromise,
          Bun.sleep(200).then(() => {
            throw new Error('wait() leaked and never resolved after failed unlisten()');
          }),
        ]);
        expect(waiterResolved).toBe(true);
        expect(streamInternal.waiters.size).toBe(0);
      } finally {
        await store.close().catch(() => undefined);
        await cleanupPostgresNamespace(postgresUrl!, namespace);
      }
    }
  );
});
