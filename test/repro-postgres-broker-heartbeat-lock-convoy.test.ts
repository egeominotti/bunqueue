import { expect, test } from 'bun:test';
import { SQL } from 'bun';
import {
  heartbeatPostgresBroker,
  lockPostgresBrokerSession,
  PostgresBrokerSessionFencedError,
  purgeStalePostgresBrokers,
  registerPostgresBroker,
  unregisterPostgresBroker,
} from '../src/infrastructure/persistence/postgres/brokerSessions';
import { createPostgresConnection } from '../src/infrastructure/persistence/postgres/connection';
import type { PostgresContext } from '../src/infrastructure/persistence/postgres/context';
import { resolvePostgresRuntimeConfig } from '../src/infrastructure/persistence/postgres/runtimeConfig';
import { initializePostgresSchema } from '../src/infrastructure/persistence/postgres/schemaInitialization';
import { cleanupPostgresNamespace, eventually } from './support/postgres-event-race';

const postgresUrl = Bun.env.BUNQUEUE_TEST_POSTGRES_URL;

function makeContext(
  namespace: string,
  brokerId: string,
  overrides: { lockTimeoutMs?: number; leaseDurationMs?: number; poolSize?: number } = {}
): { sql: SQL; ctx: PostgresContext } {
  const config = resolvePostgresRuntimeConfig({
    url: postgresUrl!,
    namespace,
    brokerId,
    poolSize: overrides.poolSize ?? 4,
    lockTimeoutMs: overrides.lockTimeoutMs ?? 300,
    leaseDurationMs: overrides.leaseDurationMs ?? 30_000,
  });
  const sql = createPostgresConnection(config);
  return { sql, ctx: { sql, config } };
}

test.skipIf(!postgresUrl)(
  'broker heartbeat does not block on concurrent in-flight lockPostgresBrokerSession locks',
  async () => {
    const namespace = `test-hb-convoy-${Date.now()}-${crypto.randomUUID()}`;
    const brokerId = `hb-convoy-${crypto.randomUUID().slice(0, 8)}`;
    const { sql, ctx } = makeContext(namespace, brokerId, { lockTimeoutMs: 300, poolSize: 4 });
    let releaseLock!: () => void;
    const lockReleased = new Promise<void>((resolve) => {
      releaseLock = resolve;
    });
    let lockAcquired!: () => void;
    const lockHeld = new Promise<void>((resolve) => {
      lockAcquired = resolve;
    });

    let schemaReady = false;
    try {
      await initializePostgresSchema(ctx);
      schemaReady = true;
      await registerPostgresBroker(ctx);

      const txPromise = ctx.sql.begin(async (tx) => {
        await lockPostgresBrokerSession(tx, ctx);
        lockAcquired();
        await lockReleased;
      });

      await lockHeld;

      const before = await ctx.sql<{ heartbeat_at: string | number }[]>`
        SELECT heartbeat_at FROM bunqueue_brokers
        WHERE namespace = ${namespace} AND broker_id = ${brokerId}
      `;
      await Bun.sleep(15);

      // Must succeed immediately without waiting on tx or failing with 55P03 lock_timeout.
      await heartbeatPostgresBroker(ctx);

      const after = await ctx.sql<{ heartbeat_at: string | number }[]>`
        SELECT heartbeat_at FROM bunqueue_brokers
        WHERE namespace = ${namespace} AND broker_id = ${brokerId}
      `;
      expect(Number(after[0].heartbeat_at)).toBeGreaterThanOrEqual(Number(before[0].heartbeat_at));

      releaseLock();
      await txPromise;
    } finally {
      releaseLock?.();
      if (schemaReady) await cleanupPostgresNamespace(postgresUrl!, namespace);
      await sql.close();
    }
  }
);

test.skipIf(!postgresUrl)(
  'broker session revocation (unregister, stale purge, and identity takeover) still waits for in-flight lockPostgresBrokerSession and fences the old session',
  async () => {
    const namespace = `test-hb-fence-${Date.now()}-${crypto.randomUUID()}`;
    const brokerId = `hb-fence-${crypto.randomUUID().slice(0, 8)}`;
    const { sql, ctx } = makeContext(namespace, brokerId, {
      lockTimeoutMs: 5_000,
      leaseDurationMs: 1_000,
      poolSize: 4,
    });
    const observer = new SQL(postgresUrl!, { max: 1 });
    const other = makeContext(namespace, `other-${crypto.randomUUID().slice(0, 8)}`, {
      lockTimeoutMs: 5_000,
      leaseDurationMs: 1_000,
      poolSize: 2,
    });
    const takeover = makeContext(namespace, brokerId, {
      lockTimeoutMs: 5_000,
      leaseDurationMs: 1_000,
      poolSize: 2,
    });

    let releaseTakeoverHold: (() => void) | undefined;
    let releasePurgeHold: (() => void) | undefined;
    let tx1: Promise<void> | undefined;
    let takeoverPromise: Promise<void> | undefined;
    let tx2: Promise<void> | undefined;
    let purgePromise: Promise<void> | undefined;

    let schemaReady = false;
    try {
      await initializePostgresSchema(ctx);
      schemaReady = true;
      await registerPostgresBroker(ctx);
      await registerPostgresBroker(other.ctx);

      // 1) Stale identity takeover (registerPostgresBroker with new sessionId) must block on in-flight lock.
      await ctx.sql`
        UPDATE bunqueue_brokers
        SET heartbeat_at = 0
        WHERE namespace = ${namespace} AND broker_id = ${brokerId}
      `;

      const takeoverHold = new Promise<void>((resolve) => {
        releaseTakeoverHold = resolve;
      });
      let takeoverLockReady!: () => void;
      const takeoverLockAcquired = new Promise<void>((resolve) => {
        takeoverLockReady = resolve;
      });

      tx1 = ctx.sql.begin(async (tx) => {
        await lockPostgresBrokerSession(tx, ctx);
        takeoverLockReady();
        await takeoverHold;
      });
      await takeoverLockAcquired;

      let takeoverDone = false;
      takeoverPromise = registerPostgresBroker(takeover.ctx).then(() => {
        takeoverDone = true;
      });

      const takeoverBlocked = await eventually(async () => {
        if (takeoverDone) return false;
        const [row] = await observer<{ waiting: boolean }[]>`
          SELECT EXISTS (
            SELECT 1 FROM pg_stat_activity
            WHERE application_name = ${`bunqueue:${takeover.ctx.config.brokerId}`}
              AND wait_event_type = 'Lock'
          ) AS waiting
        `;
        return row.waiting;
      });
      expect(takeoverBlocked).toBe(true);
      expect(takeoverDone).toBe(false);

      releaseTakeoverHold?.();
      await Promise.all([tx1, takeoverPromise]);
      expect(takeoverDone).toBe(true);

      // Old session must now be fenced!
      let oldFenced = false;
      try {
        await ctx.sql.begin(async (tx) => {
          await lockPostgresBrokerSession(tx, ctx);
        });
      } catch (err) {
        oldFenced = err instanceof PostgresBrokerSessionFencedError;
      }
      expect(oldFenced).toBe(true);

      // 2) Stale purge (DELETE) must also block on takeover's in-flight lock.
      await takeover.ctx.sql`
        UPDATE bunqueue_brokers
        SET heartbeat_at = 0
        WHERE namespace = ${namespace} AND broker_id = ${brokerId}
      `;
      const purgeHold = new Promise<void>((resolve) => {
        releasePurgeHold = resolve;
      });
      let purgeLockReady!: () => void;
      const purgeLockAcquired = new Promise<void>((resolve) => {
        purgeLockReady = resolve;
      });

      tx2 = takeover.ctx.sql.begin(async (tx) => {
        await lockPostgresBrokerSession(tx, takeover.ctx);
        purgeLockReady();
        await purgeHold;
      });
      await purgeLockAcquired;

      let purgeCount = -1;
      purgePromise = purgeStalePostgresBrokers(other.ctx).then((n) => {
        purgeCount = n;
      });

      const purgeBlocked = await eventually(async () => {
        if (purgeCount >= 0) return false;
        const [row] = await observer<{ waiting: boolean }[]>`
          SELECT EXISTS (
            SELECT 1 FROM pg_stat_activity
            WHERE application_name = ${`bunqueue:${other.ctx.config.brokerId}`}
              AND wait_event_type = 'Lock'
          ) AS waiting
        `;
        return row.waiting;
      });
      expect(purgeBlocked).toBe(true);
      expect(purgeCount).toBe(-1);

      releasePurgeHold?.();
      await Promise.all([tx2, purgePromise]);
      expect(purgeCount).toBe(1);

      // 3) Unregister (DELETE) cleanly fences remaining broker.
      await unregisterPostgresBroker(other.ctx);
      let otherFenced = false;
      try {
        await other.ctx.sql.begin(async (tx) => {
          await lockPostgresBrokerSession(tx, other.ctx);
        });
      } catch (err) {
        otherFenced = err instanceof PostgresBrokerSessionFencedError;
      }
      expect(otherFenced).toBe(true);
    } finally {
      releaseTakeoverHold?.();
      releasePurgeHold?.();
      await Promise.allSettled([tx1, takeoverPromise, tx2, purgePromise]);
      if (schemaReady) await cleanupPostgresNamespace(postgresUrl!, namespace);
      await Promise.all([sql.close(), observer.close(), other.sql.close(), takeover.sql.close()]);
    }
  }
);
