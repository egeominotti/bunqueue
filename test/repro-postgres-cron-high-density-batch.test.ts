import { SQL } from 'bun';
import { afterAll, describe, expect, spyOn, test } from 'bun:test';
import { PostgresQueueManager } from '../src/application/postgresQueueManager';
import { createCronJob } from '../src/domain/types/cron';
import { createWorker } from '../src/domain/types/worker';
import { encodePostgresValue } from '../src/infrastructure/persistence/postgres/codec';
import { processPostgresCrons } from '../src/infrastructure/persistence/postgres/crons';
import { savePostgresWorker } from '../src/infrastructure/persistence/postgres/workers';
import {
  expandCronShortcut,
  getNextCronRun,
  validateCronExpression,
} from '../src/infrastructure/scheduler/cronParser';
import { cleanupPostgresNamespace, postgresRaceContext } from './support/postgres-event-race';

const postgresUrl = Bun.env.BUNQUEUE_TEST_POSTGRES_URL ?? Bun.env.BUNQUEUE_POSTGRES_TEST_URL;
const namespaces: string[] = [];

function createNamespace(prefix: string): string {
  const value = `test-pg-cron-hd-${prefix}-${Date.now()}-${crypto.randomUUID().slice(0, 8)}`;
  namespaces.push(value);
  return value;
}

afterAll(async () => {
  if (!postgresUrl) return;
  for (const value of namespaces) {
    await cleanupPostgresNamespace(postgresUrl, value);
  }
}, 30_000);

describe('cronParser bounded memoization and strict behavior parity', () => {
  test('memoizes valid 5-field, 6-field, shortcut, and timezone expressions without re-splitting', () => {
    const from = Date.parse('2026-03-15T10:00:10.250Z');

    // Warm up parsed-expression cache across 5-field, 6-field, expanded shortcut, and timezones
    const first5 = getNextCronRun('*/5 * * * *', from, 'UTC');
    const first6 = getNextCronRun('0,15,30,45 */5 * * * *', from, 'UTC');
    const firstShortcut = getNextCronRun(expandCronShortcut('@hourly'), from, 'Europe/Rome');

    expect(first5).toBe(Date.parse('2026-03-15T10:05:00.000Z'));
    expect(first6).toBe(Date.parse('2026-03-15T10:00:15.000Z'));
    expect(firstShortcut).toBe(Date.parse('2026-03-15T11:00:00.000Z'));

    const splitSpy = spyOn(String.prototype, 'split');
    try {
      for (let i = 0; i < 100; i++) {
        expect(getNextCronRun('*/5 * * * *', from + i * 1_000, 'UTC')).toBeGreaterThan(
          from + i * 1_000
        );
        expect(getNextCronRun('  */5 * * * *  ', from, 'UTC')).toBe(first5);
        expect(getNextCronRun('0,15,30,45 */5 * * * *', from, 'UTC')).toBe(first6);
        expect(getNextCronRun('0,15,30,45 */5 * * * *', from, 'America/New_York')).toBeGreaterThan(
          from
        );
        expect(validateCronExpression('0,15,30,45 */5 * * * *', 'UTC')).toBeNull();
        expect(validateCronExpression('0 * * * *', 'Europe/Rome')).toBeNull();
      }
      expect(splitSpy.mock.calls.length).toBe(0);
    } finally {
      splitSpy.mockRestore();
    }
  });

  test('preserves exact TypeError/validation failures for invalid expressions without caching bad state', () => {
    const from = Date.parse('2026-03-15T10:00:00.000Z');

    for (let attempt = 0; attempt < 3; attempt++) {
      expect(() => getNextCronRun('* * *', from)).toThrow(TypeError);
      expect(() => getNextCronRun('* * *', from)).toThrow(
        'Cron expression must have 5 fields, or 6 fields with leading seconds'
      );
      expect(() => getNextCronRun('60 * * * * *', from)).toThrow(TypeError);
      expect(() => getNextCronRun('60 * * * * *', from)).toThrow(
        'Invalid cron seconds field "60": values must be between 0 and 59'
      );
      expect(() => getNextCronRun('10-5 * * * * *', from)).toThrow(
        'Invalid cron seconds field "10-5": range start must not exceed range end'
      );
      expect(() => getNextCronRun('*/0 * * * * *', from)).toThrow(
        'Invalid cron seconds field "*/0": step must be between 1 and 60'
      );
      expect(() => getNextCronRun('60 * * * *', from)).toThrow();
      expect(validateCronExpression('0 0 30 2 *')).toBe(
        'Cron expression has no future occurrences'
      );
      expect(validateCronExpression('0 0 L * *')).not.toBeNull();
    }

    // Invalid expression must not be cached: calling it again still runs parseCronExpression split
    const splitSpy = spyOn(String.prototype, 'split');
    try {
      expect(() => getNextCronRun('60 * * * * *', from)).toThrow(TypeError);
      expect(splitSpy.mock.calls.length).toBeGreaterThan(0);
    } finally {
      splitSpy.mockRestore();
    }
  });

  test('evicts oldest entries cleanly when exceeding bounded cache capacity', () => {
    const from = Date.parse('2026-03-15T10:00:00.000Z');
    // Populate > 4096 distinct valid 6-field expressions
    for (let sec = 0; sec < 60; sec++) {
      for (let min = 0; min < 60; min++) {
        for (let hr = 0; hr < 2; hr++) {
          const expr = `${sec} ${min} ${hr} * * *`;
          expect(getNextCronRun(expr, from, 'UTC')).toBeGreaterThan(from);
        }
      }
    }
    const recentExpr = '59 59 1 * * *';
    const splitSpy = spyOn(String.prototype, 'split');
    try {
      expect(getNextCronRun(recentExpr, from, 'UTC')).toBeGreaterThan(from);
      expect(splitSpy.mock.calls.length).toBe(0);
    } finally {
      splitSpy.mockRestore();
    }
  });
});

describe('PostgreSQL high-density cron batching, poison-pill isolation, and semantic parity', () => {
  test.skipIf(!postgresUrl)(
    'drains 260 due crons in a single processPostgresCrons pass using batched transactions',
    async () => {
      const namespace = createNamespace('drain-260');
      const manager = new PostgresQueueManager({
        postgres: { url: postgresUrl!, namespace, brokerId: 'hd-drain-a', pollIntervalMs: 60_000 },
      });
      const sql = new SQL(postgresUrl!, { max: 2 });
      try {
        await manager.waitUntilReady();
        const ctx = postgresRaceContext(manager, sql);
        await manager.shutdownPostgres();

        const past = Date.now() - 5_000;
        const totalCrons = 260;
        const rows = Array.from({ length: totalCrons }, (_, i) => {
          const name = `hd-cron-${String(i).padStart(4, '0')}`;
          const queue = `hd-queue-${i % 4}`;
          const cron = createCronJob(
            i % 3 === 0
              ? { name, queue, data: { idx: i }, repeatEvery: 60_000 }
              : i % 3 === 1
                ? { name, queue, data: { idx: i }, schedule: '*/5 * * * *' }
                : { name, queue, data: { idx: i }, schedule: '0,30 * * * * *' },
            past + (i % 10)
          );
          return {
            namespace,
            name,
            payload: encodePostgresValue(cron),
            next_run: cron.nextRun,
            executions: 0,
            max_limit: null,
            updated_at: past,
          };
        });

        await sql`
          INSERT INTO bunqueue_crons ${sql(
            rows,
            'namespace',
            'name',
            'payload',
            'next_run',
            'executions',
            'max_limit',
            'updated_at'
          )}
        `;

        const beginSpy = spyOn(ctx.sql, 'begin');
        let fired = 0;
        try {
          fired = await processPostgresCrons(ctx);
          // 260 healthy due crons in chunks of <= 100 must commit in <= 5 batch TXs (not 260!)
          expect(beginSpy.mock.calls.length).toBeLessThanOrEqual(5);
        } finally {
          beginSpy.mockRestore();
        }

        expect(fired).toBe(totalCrons);

        const [jobStats] = await sql<{ count: number }[]>`
          SELECT COUNT(*)::int AS count FROM bunqueue_jobs WHERE namespace = ${namespace}
        `;
        expect(jobStats.count).toBe(totalCrons);

        const [eventStats] = await sql<{ count: number }[]>`
          SELECT COUNT(*)::int AS count FROM bunqueue_events
          WHERE namespace = ${namespace} AND event_type = 'pushed'
        `;
        expect(eventStats.count).toBe(totalCrons);

        const [cronStats] = await sql<{ advanced: number; executed: number }[]>`
          SELECT
            COUNT(*) FILTER (WHERE next_run > ${past + 100})::int AS advanced,
            COUNT(*) FILTER (WHERE executions = 1)::int AS executed
          FROM bunqueue_crons
          WHERE namespace = ${namespace}
        `;
        expect(cronStats.advanced).toBe(totalCrons);
        expect(cronStats.executed).toBe(totalCrons);
      } finally {
        await Promise.allSettled([manager.shutdownPostgres(), sql.close({ timeout: 5 })]);
      }
    }
  );

  test.skipIf(!postgresUrl)(
    'isolates poison-pill crons inside a 250-cron high-density burst without losing or starving healthy siblings',
    async () => {
      const namespace = createNamespace('poison-250');
      const manager = new PostgresQueueManager({
        postgres: { url: postgresUrl!, namespace, brokerId: 'hd-poison-a', pollIntervalMs: 60_000 },
      });
      const sql = new SQL(postgresUrl!, { max: 2 });
      try {
        await manager.waitUntilReady();
        const ctx = postgresRaceContext(manager, sql);
        await manager.shutdownPostgres();

        const past = Date.now() - 5_000;
        const healthyCount = 250;
        const healthyRows = Array.from({ length: healthyCount }, (_, i) => {
          const name = `cron-${String(i).padStart(4, '0')}`;
          const cron = createCronJob(
            { name, queue: 'poison-mix-q', data: { idx: i }, repeatEvery: 60_000 },
            past
          );
          return {
            namespace,
            name,
            payload: encodePostgresValue(cron),
            next_run: past,
            executions: 0,
            max_limit: null,
            updated_at: past,
          };
        });

        await sql`
          INSERT INTO bunqueue_crons ${sql(
            healthyRows,
            'namespace',
            'name',
            'payload',
            'next_run',
            'executions',
            'max_limit',
            'updated_at'
          )}
        `;

        // Inject 2 poison-pill crons directly into the first chunk (sort alongside cron-0010 and cron-0050)
        const unsupportedCron = {
          ...createCronJob(
            { name: 'cron-0050-poison', queue: 'poison-mix-q', data: {}, repeatEvery: 60_000 },
            past
          ),
          schedule: '0 0 L * *',
          repeatEvery: null,
        };
        await sql`
          INSERT INTO bunqueue_crons
            (namespace, name, payload, next_run, executions, max_limit, updated_at)
          VALUES
            (${namespace}, 'cron-0010-poison', ${Buffer.from([0xc1, 0xff, 0xff])}, ${past}, 0, NULL, ${past}),
            (${namespace}, 'cron-0050-poison', ${encodePostgresValue(unsupportedCron)}, ${past}, 0, NULL, ${past})
        `;

        const fired = await processPostgresCrons(ctx);
        expect(fired).toBe(healthyCount);

        const [jobStats] = await sql<{ count: number }[]>`
          SELECT COUNT(*)::int AS count FROM bunqueue_jobs
          WHERE namespace = ${namespace} AND queue = 'poison-mix-q'
        `;
        expect(jobStats.count).toBe(healthyCount);
      } finally {
        await Promise.allSettled([manager.shutdownPostgres(), sql.close({ timeout: 5 })]);
      }
    }
  );

  test.skipIf(!postgresUrl)(
    'preserves preventOverlap, skipIfNoWorker, maxLimit, and multi-broker single-fire semantics under batching',
    async () => {
      const namespace = createNamespace('semantics-parity');
      const managerA = new PostgresQueueManager({
        postgres: { url: postgresUrl!, namespace, brokerId: 'hd-sem-a', pollIntervalMs: 60_000 },
      });
      const managerB = new PostgresQueueManager({
        postgres: { url: postgresUrl!, namespace, brokerId: 'hd-sem-b', pollIntervalMs: 60_000 },
      });
      const sqlA = new SQL(postgresUrl!, { max: 3 });
      const sqlB = new SQL(postgresUrl!, { max: 3 });
      try {
        await Promise.all([managerA.waitUntilReady(), managerB.waitUntilReady()]);
        const ctxA = postgresRaceContext(managerA, sqlA);
        const ctxB = postgresRaceContext(managerB, sqlB);

        // Register an active worker ONLY on 'q-with-worker'
        await savePostgresWorker(
          ctxA,
          createWorker('worker-live-1', ['q-with-worker'], 1, {
            workerId: 'worker-live-1',
            clientId: 'client-1',
          })
        );

        // Pre-insert a live job holding unique_key 'cron:overlap-blocked' on 'q-overlap'
        await managerA.push('q-overlap', {
          data: { existing: true },
          uniqueKey: 'cron:overlap-blocked',
        });

        const past = Date.now() - 5_000;
        const overlapBlocked = createCronJob(
          {
            name: 'overlap-blocked',
            queue: 'q-overlap',
            data: { overlap: true },
            repeatEvery: 60_000,
            preventOverlap: true,
            maxLimit: 2,
          },
          past
        );
        overlapBlocked.executions = 1;

        const skipNoWorker = createCronJob(
          {
            name: 'skip-no-worker',
            queue: 'q-no-worker',
            data: { worker: false },
            repeatEvery: 60_000,
            skipIfNoWorker: true,
          },
          past
        );

        const fireWithWorker = createCronJob(
          {
            name: 'fire-with-worker',
            queue: 'q-with-worker',
            data: { worker: true },
            repeatEvery: 60_000,
            skipIfNoWorker: true,
          },
          past
        );

        const batchHealthy = Array.from({ length: 220 }, (_, i) =>
          createCronJob(
            {
              name: `multi-broker-cron-${String(i).padStart(4, '0')}`,
              queue: 'q-multi',
              data: { i },
              repeatEvery: 60_000,
            },
            past
          )
        );

        const allCrons = [overlapBlocked, skipNoWorker, fireWithWorker, ...batchHealthy];
        await sqlA`
          INSERT INTO bunqueue_crons ${sqlA(
            allCrons.map((c) => ({
              namespace,
              name: c.name,
              payload: encodePostgresValue(c),
              next_run: c.nextRun,
              executions: c.executions,
              max_limit: c.maxLimit,
              updated_at: past,
            })),
            'namespace',
            'name',
            'payload',
            'next_run',
            'executions',
            'max_limit',
            'updated_at'
          )}
        `;

        // Concurrent multi-broker drain across 223 due crons!
        const [firedA, firedB] = await Promise.all([
          processPostgresCrons(ctxA),
          processPostgresCrons(ctxB),
        ]);
        // Expected fires: fireWithWorker (1) + batchHealthy (220) = 221
        // overlapBlocked (skipped, executions stays 1) and skipNoWorker (skipped, executions stays 0) do NOT fire!
        expect(firedA + firedB).toBe(221);

        const [overlapRow] = await sqlA<
          { executions: number; next_run: number | string | bigint }[]
        >`
          SELECT executions, next_run FROM bunqueue_crons
          WHERE namespace = ${namespace} AND name = 'overlap-blocked'
        `;
        expect(overlapRow.executions).toBe(1);
        expect(Number(overlapRow.next_run)).toBeGreaterThan(past + 1_000);

        const [dupEvents] = await sqlA<{ count: number }[]>`
          SELECT COUNT(*)::int AS count FROM bunqueue_events
          WHERE namespace = ${namespace} AND queue = 'q-overlap' AND event_type = 'duplicated'
        `;
        expect(dupEvents.count).toBe(1);

        const [skipRow] = await sqlA<{ executions: number; next_run: number | string | bigint }[]>`
          SELECT executions, next_run FROM bunqueue_crons
          WHERE namespace = ${namespace} AND name = 'skip-no-worker'
        `;
        expect(skipRow.executions).toBe(0);
        expect(Number(skipRow.next_run)).toBeGreaterThan(past + 1_000);

        const [multiJobs] = await sqlA<{ count: number }[]>`
          SELECT COUNT(*)::int AS count FROM bunqueue_jobs
          WHERE namespace = ${namespace} AND queue = 'q-multi'
        `;
        expect(multiJobs.count).toBe(220);
      } finally {
        await Promise.allSettled([
          managerA.shutdownPostgres(),
          managerB.shutdownPostgres(),
          sqlA.close({ timeout: 5 }),
          sqlB.close({ timeout: 5 }),
        ]);
      }
    }
  );

  test.skipIf(!postgresUrl)(
    'handles pure batch skipIfNoWorker in 1 TX and falls back cleanly on intra-batch uniqueKey collision',
    async () => {
      const namespace = createNamespace('batch-skip-and-intra-dedup');
      const manager = new PostgresQueueManager({
        postgres: { url: postgresUrl!, namespace, brokerId: 'hd-intra-a', pollIntervalMs: 60_000 },
      });
      const sql = new SQL(postgresUrl!, { max: 2 });
      try {
        await manager.waitUntilReady();
        const ctx = postgresRaceContext(manager, sql);
        const past = Date.now() - 5_000;

        // Part 1: 4 skipIfNoWorker crons (no active workers) -> commits in 1 batch TX with 0 jobs admitted
        const skipOnly = Array.from({ length: 4 }, (_, i) =>
          createCronJob(
            {
              name: `skip-only-${i}`,
              queue: 'q-empty',
              data: { i },
              repeatEvery: 60_000,
              skipIfNoWorker: true,
            },
            past
          )
        );
        await sql`
          INSERT INTO bunqueue_crons ${sql(
            skipOnly.map((c) => ({
              namespace,
              name: c.name,
              payload: encodePostgresValue(c),
              next_run: c.nextRun,
              executions: 0,
              max_limit: null,
              updated_at: past,
            })),
            'namespace',
            'name',
            'payload',
            'next_run',
            'executions',
            'max_limit',
            'updated_at'
          )}
        `;

        const beginSpy = spyOn(ctx.sql, 'begin');
        try {
          expect(await processPostgresCrons(ctx)).toBe(0);
          expect(beginSpy.mock.calls.length).toBe(1);
        } finally {
          beginSpy.mockRestore();
        }

        // Part 2: 2 due crons sharing the same custom uniqueKey on the same queue
        const sharedA = createCronJob(
          {
            name: 'shared-key-a',
            queue: 'q-shared',
            data: { a: 1 },
            repeatEvery: 60_000,
            uniqueKey: 'shared-singleton',
            preventOverlap: true,
          },
          past
        );
        const sharedB = createCronJob(
          {
            name: 'shared-key-b',
            queue: 'q-shared',
            data: { b: 2 },
            repeatEvery: 60_000,
            uniqueKey: 'shared-singleton',
            preventOverlap: true,
          },
          past
        );
        await sql`
          INSERT INTO bunqueue_crons ${sql(
            [sharedA, sharedB].map((c) => ({
              namespace,
              name: c.name,
              payload: encodePostgresValue(c),
              next_run: c.nextRun,
              executions: 0,
              max_limit: null,
              updated_at: past,
            })),
            'namespace',
            'name',
            'payload',
            'next_run',
            'executions',
            'max_limit',
            'updated_at'
          )}
        `;

        expect(await processPostgresCrons(ctx)).toBe(1);
        const [sharedJobs] = await sql<{ count: number }[]>`
          SELECT COUNT(*)::int AS count FROM bunqueue_jobs
          WHERE namespace = ${namespace} AND queue = 'q-shared'
        `;
        expect(sharedJobs.count).toBe(1);
      } finally {
        await Promise.allSettled([manager.shutdownPostgres(), sql.close({ timeout: 5 })]);
      }
    }
  );
});
