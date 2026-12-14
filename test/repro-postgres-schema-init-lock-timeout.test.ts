import { expect, test } from 'bun:test';
import { SQL } from 'bun';
import { createJob, jobId } from '../src/domain/types/job';
import { PostgresQueueStore } from '../src/infrastructure/persistence/postgres';
import { postgresAdvisoryLockName } from '../src/infrastructure/persistence/postgres/advisoryLocks';
import { createPostgresConnection } from '../src/infrastructure/persistence/postgres/connection';
import type { PostgresContext } from '../src/infrastructure/persistence/postgres/context';
import { resolvePostgresRuntimeConfig } from '../src/infrastructure/persistence/postgres/runtimeConfig';
import {
  initializePostgresSchema,
  schemaInitLockTimeoutMs,
} from '../src/infrastructure/persistence/postgres/schemaInitialization';
import { cleanupPostgresNamespace, eventually } from './support/postgres-event-race';

const postgresUrl = Bun.env.BUNQUEUE_TEST_POSTGRES_URL;
const SCHEMA_LOCK = postgresAdvisoryLockName('schema');

function configContext(
  sql: SQL,
  lockTimeoutMs: number | undefined,
  statementTimeoutMs: number | undefined
): PostgresContext {
  const base = resolvePostgresRuntimeConfig({
    url: postgresUrl ?? 'postgres://127.0.0.1:1/bunqueue',
  });
  return {
    sql,
    config: {
      ...base,
      lockTimeoutMs: lockTimeoutMs as number,
      statementTimeoutMs: statementTimeoutMs as number,
    },
  };
}

test('computes the schema-init lock_timeout floor without shrinking configured or statement-bounded values', async () => {
  const sql = new SQL(postgresUrl ?? 'postgres://127.0.0.1:1/bunqueue', { max: 1 });
  try {
    expect(schemaInitLockTimeoutMs(configContext(sql, 75, 30_000))).toBe(5_000);
    expect(schemaInitLockTimeoutMs(configContext(sql, 75, 300))).toBe(300);
    expect(schemaInitLockTimeoutMs(configContext(sql, 75, 250.9))).toBe(250);
    expect(schemaInitLockTimeoutMs(configContext(sql, 75, undefined))).toBe(5_000);
    expect(schemaInitLockTimeoutMs(configContext(sql, 5_000, 30_000))).toBeNull();
    expect(schemaInitLockTimeoutMs(configContext(sql, 6_000, 30_000))).toBeNull();
    expect(schemaInitLockTimeoutMs(configContext(sql, 75, 50))).toBeNull();
    expect(schemaInitLockTimeoutMs(configContext(sql, undefined, undefined))).toBeNull();
    expect(schemaInitLockTimeoutMs(configContext(sql, 0, 30_000))).toBeNull();
    expect(schemaInitLockTimeoutMs(configContext(sql, Number.NaN, 30_000))).toBeNull();
  } finally {
    await sql.close({ timeout: 0 }).catch(() => undefined);
  }
});

test.skipIf(!postgresUrl)(
  'tolerates brief global schema advisory lock contention with tight runtime lockTimeoutMs while preserving runtime lock_timeout',
  async () => {
    const namespace = `test-schema-init-lock-timeout-${Date.now()}-${crypto.randomUUID()}`;
    const brokerId = `schema-init-lock-timeout-${crypto.randomUUID().slice(0, 8)}`;
    const commitLock = postgresAdvisoryLockName('event-commit', namespace);
    const queue = 'schema-init-lock-timeout';
    const store = new PostgresQueueStore({
      url: postgresUrl!,
      namespace,
      brokerId,
      lockTimeoutMs: 75,
      poolSize: 2,
    });
    const blocker = new SQL(postgresUrl!, { max: 1 });
    const observer = new SQL(postgresUrl!, { max: 1 });
    let schemaLockHeld = false;
    let commitLockHeld = false;
    let initialized = false;
    let initPromise:
      | Promise<
          | { readonly status: 'fulfilled' }
          | { readonly status: 'rejected'; readonly error: unknown }
        >
      | undefined;

    try {
      await blocker`SELECT pg_advisory_lock(hashtextextended(${SCHEMA_LOCK}, 0))`;
      schemaLockHeld = true;

      let initSettled = false;
      initPromise = store.initialize().then(
        () => {
          initSettled = true;
          initialized = true;
          return { status: 'fulfilled' } as const;
        },
        (error: unknown) => {
          initSettled = true;
          return { status: 'rejected', error } as const;
        }
      );

      expect(
        await eventually(async () => {
          if (initSettled) return true;
          const [activity] = await observer<Array<{ waiting: boolean }>>`
            SELECT EXISTS (
              SELECT 1 FROM pg_stat_activity
              WHERE application_name = ${`bunqueue:${brokerId}`}
                AND wait_event_type = 'Lock'
                AND wait_event = 'advisory'
            ) AS waiting
          `;
          return activity.waiting;
        })
      ).toBe(true);

      // Hold the global schema lock longer than the 75 ms runtime lockTimeoutMs.
      if (!initSettled) await Bun.sleep(175);

      const [released] = await blocker<Array<{ unlocked: boolean }>>`
        SELECT pg_advisory_unlock(hashtextextended(${SCHEMA_LOCK}, 0)) AS unlocked
      `;
      schemaLockHeld = false;
      expect(released.unlocked).toBe(true);

      const initOutcome = await initPromise;
      if (initOutcome.status !== 'fulfilled') {
        throw initOutcome.error;
      }

      // Runtime operations on the same pool must still enforce the configured 75 ms lock_timeout.
      const id = jobId('schema-init-runtime-lock-timeout-job');
      await store.insert(createJob(id, queue, { data: { probe: true } }));
      const [claimed] = await store.claim(queue, 1, 'schema-init-worker', 60_000);
      expect(claimed.job.id).toBe(id);

      await blocker`SELECT pg_advisory_lock(hashtextextended(${commitLock}, 0))`;
      commitLockHeld = true;

      const startedAt = performance.now();
      const ackOutcome = await store
        .completeMany([{ id, token: claimed.token, result: { ignored: true } }])
        .then(
          (value) => ({ status: 'fulfilled', value }) as const,
          (error: unknown) => ({ status: 'rejected', error }) as const
        );
      const elapsedMs = performance.now() - startedAt;

      expect(ackOutcome.status).toBe('rejected');
      if (ackOutcome.status !== 'rejected') {
        throw new Error('runtime lock_timeout did not fire after schema initialization');
      }
      expect((ackOutcome.error as Record<string, unknown>)['errno']).toBe('55P03');
      expect(elapsedMs).toBeLessThan(1_500);
    } finally {
      if (schemaLockHeld) {
        await blocker`SELECT pg_advisory_unlock(hashtextextended(${SCHEMA_LOCK}, 0))`.catch(
          () => undefined
        );
      }
      if (commitLockHeld) {
        await blocker`SELECT pg_advisory_unlock(hashtextextended(${commitLock}, 0))`.catch(
          () => undefined
        );
      }
      await initPromise;
      await Promise.allSettled([
        store.close(),
        blocker.close({ timeout: 5 }),
        observer.close({ timeout: 5 }),
      ]);
      if (initialized) {
        await cleanupPostgresNamespace(postgresUrl!, namespace);
      }
    }
  },
  15_000
);

test.skipIf(!postgresUrl)(
  'caps schema initialization lock_timeout at statementTimeoutMs and restores session lock_timeout across rollback and commit',
  async () => {
    const config = resolvePostgresRuntimeConfig({
      url: postgresUrl!,
      namespace: `test-schema-init-cap-${Date.now()}-${crypto.randomUUID()}`,
      brokerId: `schema-init-cap-${crypto.randomUUID().slice(0, 8)}`,
      lockTimeoutMs: 75,
      statementTimeoutMs: 300,
      poolSize: 2,
    });
    const sql = createPostgresConnection(config);
    const blocker = new SQL(postgresUrl!, { max: 1 });
    let schemaLockHeld = false;

    const readSessionLockTimeouts = async (): Promise<string[]> =>
      Promise.all(
        Array.from({ length: config.poolSize }, () =>
          sql.begin(async (tx) => {
            const [row] = await tx<Array<{ lock_timeout: string }>>`
              SELECT current_setting('lock_timeout') AS lock_timeout
            `;
            await Bun.sleep(25);
            return row.lock_timeout;
          })
        )
      );

    try {
      await sql.connect();
      await blocker`SELECT pg_advisory_lock(hashtextextended(${SCHEMA_LOCK}, 0))`;
      schemaLockHeld = true;

      const startedAt = performance.now();
      const failure = await initializePostgresSchema({ sql, config }).then(
        () => ({ status: 'fulfilled' }) as const,
        (error: unknown) => ({ status: 'rejected', error }) as const
      );
      const elapsedMs = performance.now() - startedAt;

      expect(failure.status).toBe('rejected');
      if (failure.status !== 'rejected') {
        throw new Error(
          'schema initialization did not fail while lock was held past statementTimeoutMs'
        );
      }
      expect(['55P03', '57014']).toContain(
        String((failure.error as Record<string, unknown>)['errno'])
      );
      // Must wait past the 75 ms runtime lock_timeout up to the 300 ms statementTimeoutMs cap.
      expect(elapsedMs).toBeGreaterThanOrEqual(240);
      expect(elapsedMs).toBeLessThan(2_000);

      await blocker`SELECT pg_advisory_unlock(hashtextextended(${SCHEMA_LOCK}, 0))`;
      schemaLockHeld = false;

      // Rollback must leave session lock_timeout unchanged on every pooled connection.
      expect(await readSessionLockTimeouts()).toEqual(['75ms', '75ms']);

      // Successful commit must also leave session lock_timeout unchanged.
      await initializePostgresSchema({ sql, config });
      expect(await readSessionLockTimeouts()).toEqual(['75ms', '75ms']);
    } finally {
      if (schemaLockHeld) {
        await blocker`SELECT pg_advisory_unlock(hashtextextended(${SCHEMA_LOCK}, 0))`.catch(
          () => undefined
        );
      }
      await Promise.allSettled([sql.close({ timeout: 5 }), blocker.close({ timeout: 5 })]);
    }
  },
  15_000
);

test.skipIf(!postgresUrl)(
  'leaves larger configured lockTimeoutMs untouched during schema initialization',
  async () => {
    const config = resolvePostgresRuntimeConfig({
      url: postgresUrl!,
      namespace: `test-schema-init-large-${Date.now()}-${crypto.randomUUID()}`,
      brokerId: `schema-init-large-${crypto.randomUUID().slice(0, 8)}`,
      lockTimeoutMs: 6_000,
      statementTimeoutMs: 30_000,
      poolSize: 2,
    });
    const sql = createPostgresConnection(config);
    try {
      await sql.connect();
      await initializePostgresSchema({ sql, config });
      const [row] = await sql<Array<{ lock_timeout: string }>>`
        SELECT current_setting('lock_timeout') AS lock_timeout
      `;
      expect(row.lock_timeout).toBe('6s');
    } finally {
      await sql.close({ timeout: 5 });
    }
  },
  15_000
);
