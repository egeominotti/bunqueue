/**
 * Repro: PostgreSQL runtime timers spun once a period passed the native timer limit.
 *
 * Bun arms a `setInterval`/`setTimeout` above 2^31 - 1 ms after about 1 ms. The
 * broker heartbeat (lease / 3), expired-lease recovery (lease / 2), cron polling and
 * durable event polling (pollIntervalMs) therefore ran hundreds of times per second,
 * and a long event wait returned at once.
 */
import { describe, expect, test } from 'bun:test';
import { SQL } from 'bun';
import type { PostgresContext } from '../src/infrastructure/persistence/postgres/context';
import { PostgresEventStream } from '../src/infrastructure/persistence/postgres/events';
import { PostgresQueueStoreRuntime } from '../src/infrastructure/persistence/postgres/runtime';
import { resolvePostgresRuntimeConfig } from '../src/infrastructure/persistence/postgres/runtimeConfig';
import { initializePostgresSchema } from '../src/infrastructure/persistence/postgres/schemaInitialization';
import { cleanupPostgresNamespace } from './support/postgres-event-race';
import { wrapRealPgWithFaultProxy } from './support/real-pg-fault-proxy';

const postgresUrl = Bun.env.BUNQUEUE_TEST_POSTGRES_URL;
const BEYOND_TIMER_LIMIT_MS = 2 ** 31;
const OBSERVATION_MS = 100;

function settledFlag(promise: Promise<unknown>): () => boolean {
  let settled = false;
  void promise.then(() => {
    settled = true;
  });
  return () => settled;
}

describe('PostgreSQL runtime timers beyond the native limit', () => {
  test.skipIf(!postgresUrl)('heartbeat, lease recovery and cron polling do not spin', async () => {
    const namespace = `timer-repro-maint-${Date.now()}-${crypto.randomUUID()}`;
    const runtime = new PostgresQueueStoreRuntime({
      url: postgresUrl!,
      namespace,
      brokerId: `timer-repro-${crypto.randomUUID().slice(0, 8)}`,
      // heartbeat = lease / 3 and recovery = lease / 2 both exceed 2^31 - 1 ms.
      leaseDurationMs: 6_500_000_000,
      pollIntervalMs: BEYOND_TIMER_LIMIT_MS,
    });
    const origSql = runtime.context.sql;

    try {
      await runtime.initialize();
      // Let the initial LISTEN onConnect drain settle before observing periodic timers.
      await Bun.sleep(25);
      const { sql: observingSql, queries } = wrapRealPgWithFaultProxy(origSql);
      runtime.context.sql = observingSql;

      await Bun.sleep(OBSERVATION_MS);
      expect(queries).toEqual([]);
    } finally {
      runtime.context.sql = origSql;
      await runtime.close();
      await cleanupPostgresNamespace(postgresUrl!, namespace);
    }
  });

  test.skipIf(!postgresUrl)('durable event polling does not spin', async () => {
    const namespace = `timer-repro-events-${Date.now()}-${crypto.randomUUID()}`;
    const realSql = new SQL(postgresUrl!, { max: 2 });
    const config = resolvePostgresRuntimeConfig({
      url: postgresUrl!,
      namespace,
      brokerId: `timer-events-${crypto.randomUUID().slice(0, 8)}`,
      pollIntervalMs: BEYOND_TIMER_LIMIT_MS,
    });
    const ctx: PostgresContext = { sql: realSql, config };
    let stream: PostgresEventStream | null = null;

    try {
      await initializePostgresSchema(ctx);
      const { sql: observingSql, queries } = wrapRealPgWithFaultProxy(realSql);
      ctx.sql = observingSql;
      stream = new PostgresEventStream(ctx);
      await stream.start();
      // Let the initial LISTEN onConnect drain settle before observing periodic pollTimer ticks.
      await Bun.sleep(25);
      queries.length = 0;

      await Bun.sleep(OBSERVATION_MS);
      expect(queries).toEqual([]);
    } finally {
      await stream?.close();
      await realSql.close({ timeout: 5 });
      await cleanupPostgresNamespace(postgresUrl!, namespace);
    }
  });

  test.skipIf(!postgresUrl)(
    'a wait longer than the native limit stays pending until woken',
    async () => {
      const namespace = `timer-repro-wait-${Date.now()}-${crypto.randomUUID()}`;
      const realSql = new SQL(postgresUrl!, { max: 1 });
      const ctx: PostgresContext = {
        sql: realSql,
        config: resolvePostgresRuntimeConfig({
          url: postgresUrl!,
          namespace,
          brokerId: `timer-wait-${crypto.randomUUID().slice(0, 8)}`,
          pollIntervalMs: 250,
        }),
      };
      const stream = new PostgresEventStream(ctx);

      try {
        const settled = settledFlag(stream.wait('long-wait', BEYOND_TIMER_LIMIT_MS));

        await Bun.sleep(OBSERVATION_MS);
        expect(settled()).toBe(false);

        await stream.close();
        await Bun.sleep(0);
        expect(settled()).toBe(true);
      } finally {
        await stream.close();
        await realSql.close({ timeout: 5 });
      }
    }
  );

  test.skipIf(!postgresUrl)(
    'a NaN wait returns at once instead of arming a 1 ms timer',
    async () => {
      const namespace = `timer-repro-nan-${Date.now()}-${crypto.randomUUID()}`;
      const realSql = new SQL(postgresUrl!, { max: 1 });
      const ctx: PostgresContext = {
        sql: realSql,
        config: resolvePostgresRuntimeConfig({
          url: postgresUrl!,
          namespace,
          brokerId: `timer-nan-${crypto.randomUUID().slice(0, 8)}`,
          pollIntervalMs: 250,
        }),
      };
      const stream = new PostgresEventStream(ctx);

      try {
        const first = await Promise.race([
          stream.wait('nan-wait', Number.NaN).then(() => 'resolved'),
          Promise.resolve().then(() => 'pending'),
        ]);

        expect(first).toBe('resolved');
      } finally {
        await stream.close();
        await realSql.close({ timeout: 5 });
      }
    }
  );
});
