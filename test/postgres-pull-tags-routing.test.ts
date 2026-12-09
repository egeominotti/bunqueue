import { afterAll, describe, expect, test } from 'bun:test';
import { SQL } from 'bun';
import { PostgresQueueManager } from '../src/application/postgresQueueManager';
import { POSTGRES_SCHEMA_VERSION } from '../src/infrastructure/persistence/postgres/schema';
import { encodePostgresValue } from '../src/infrastructure/persistence/postgres/codec';
import { cleanupPostgresNamespace } from './support/postgres-event-race';

const postgresUrl = Bun.env.BUNQUEUE_TEST_POSTGRES_URL;
const namespaces: string[] = [];

function namespace(label: string): string {
  const value = `test-tags-${label}-${Date.now()}-${crypto.randomUUID()}`;
  namespaces.push(value);
  return value;
}

async function withManager(
  label: string,
  run: (m: PostgresQueueManager, ns: string) => Promise<void>
): Promise<void> {
  const ns = namespace(label);
  const m = new PostgresQueueManager({
    postgres: { url: postgresUrl!, namespace: ns, brokerId: 'a', pollIntervalMs: 30 },
  });
  try {
    await m.waitUntilReady();
    await run(m, ns);
  } finally {
    await m.shutdownPostgres();
  }
}

async function withIsolatedDatabase(run: (sql: SQL, url: string) => Promise<void>): Promise<void> {
  const admin = new SQL(postgresUrl!, { max: 1 });
  const name = `bq_t26_${Date.now()}_${crypto.randomUUID().replaceAll('-', '').slice(0, 12)}`;
  const url = new URL(postgresUrl!);
  url.pathname = `/${name}`;
  let created = false;
  try {
    await admin.unsafe(`CREATE DATABASE "${name}"`).simple();
    created = true;
    const sql = new SQL(url.toString(), { max: 2 });
    try {
      await run(sql, url.toString());
    } finally {
      await sql.close({ timeout: 5 });
    }
  } finally {
    if (created) await admin.unsafe(`DROP DATABASE "${name}" WITH (FORCE)`).simple();
    await admin.close({ timeout: 5 });
  }
}

async function cleanupGroupState(url: string, value: string): Promise<void> {
  const sql = new SQL(url, { max: 1 });
  try {
    await sql`DELETE FROM bunqueue_group_state WHERE namespace = ${value}`;
  } finally {
    await sql.close();
  }
}

afterAll(async () => {
  if (!postgresUrl) return;
  for (const value of namespaces) {
    await cleanupGroupState(postgresUrl, value);
    await cleanupPostgresNamespace(postgresUrl, value);
  }
});

describe.skipIf(!postgresUrl)(
  'PostgreSQL stateless capability/tag routing on PULL/PULLB & schema v26',
  () => {
    test('schema v26 persists tags TEXT[] with partial GIN index and routes via @> containment on push and pushBatch', async () => {
      expect(POSTGRES_SCHEMA_VERSION).toBeGreaterThanOrEqual(26);
      await withManager('routing', async (m, ns) => {
        const sql = new SQL(postgresUrl!, { max: 1 });
        try {
          const [idx] = await sql<{ amname: string; valid: boolean }[]>`
            SELECT am.amname, i.indisvalid AS valid
            FROM pg_class c
            JOIN pg_index i ON i.indexrelid = c.oid
            JOIN pg_am am ON am.oid = c.relam
            WHERE c.oid = to_regclass('bunqueue_jobs_tags_gin_idx')
          `;
          expect(idx).toEqual({ amname: 'gin', valid: true });

          const h100Eu = await m.push('pg-tags', {
            data: { k: 'h100-eu' },
            tags: ['gpu:h100', 'region:eu', 'model:llama3'],
          });
          const batchIds = await m.pushBatch('pg-tags', [
            { data: { k: 'a100-us' }, tags: ['gpu:a100', 'region:us'] },
            { data: { k: 'h100-us' }, tags: ['gpu:h100', 'region:us'], lifo: true },
            { data: { k: 'plain' } },
          ]);

          const [stored] = await sql<{ tags: string[] }[]>`
            SELECT tags FROM bunqueue_jobs WHERE namespace = ${ns} AND id = ${String(h100Eu.id)}
          `;
          expect(stored.tags).toEqual(['gpu:h100', 'region:eu', 'model:llama3']);

          // Multi-tag AND containment (@>)
          const claimedH100Eu = await m.pull('pg-tags', 0, undefined, undefined, {
            tags: ['gpu:h100', 'region:eu'],
          });
          expect(claimedH100Eu?.id).toBe(h100Eu.id);
          expect(
            await m.pull('pg-tags', 0, undefined, undefined, { tags: ['gpu:h100', 'region:eu'] })
          ).toBeNull();

          // LIFO + tags routing
          const claimedH100Us = await m.pull('pg-tags', 0, undefined, undefined, {
            tags: ['gpu:h100'],
          });
          expect(claimedH100Us?.id).toBe(batchIds[1]);

          // pullBatch with tags returns only matching jobs
          const a100Batch = await m.pullBatch('pg-tags', 5, 0, undefined, undefined, {
            tags: ['gpu:a100'],
          });
          expect(a100Batch.map((j) => j.id)).toEqual([batchIds[0]]);

          // Empty tags array acts as unfiltered catch-all
          const remaining = await m.pull('pg-tags', 0, undefined, undefined, { tags: [] });
          expect(remaining?.id).toBe(batchIds[2]);
        } finally {
          await sql.close();
        }
      });
    });

    test('composes tags with minWaiting, minWaitMs, and weighted rate limits in AND', async () => {
      await withManager('compose', async (m) => {
        await m.setRateLimitDurable('pg-tags-comp', 1000, 60_000);
        const h1 = await m.push('pg-tags-comp', {
          data: { n: 1 },
          tags: ['gpu:h100'],
          weight: 600,
        });
        await m.push('pg-tags-comp', {
          data: { n: 2 },
          tags: ['gpu:a100'],
          weight: 100,
        });

        // Only 1 matching gpu:h100 job, so minWaiting=2 blocks even though total waiting=2
        expect(
          await m.pull('pg-tags-comp', 0, undefined, undefined, {
            tags: ['gpu:h100'],
            minWaiting: 2,
          })
        ).toBeNull();

        const h2 = await m.push('pg-tags-comp', {
          data: { n: 3 },
          tags: ['gpu:h100'],
          weight: 600,
        });

        // minWaitMs=150 blocks fresh matching jobs until aged
        expect(
          await m.pull('pg-tags-comp', 0, undefined, undefined, {
            tags: ['gpu:h100'],
            minWaiting: 2,
            minWaitMs: 150,
          })
        ).toBeNull();

        await Bun.sleep(190);
        // Now 2 matching jobs aged >= 150ms, rate budget 1000 admits only h1 (600) and stops before h2 (600+600 > 1000)
        const claimed = await m.pullBatch('pg-tags-comp', 5, 0, undefined, undefined, {
          tags: ['gpu:h100'],
          minWaiting: 2,
          minWaitMs: 150,
        });
        expect(claimed.map((j) => j.id)).toEqual([h1.id]);
        expect(
          await m.pull('pg-tags-comp', 0, undefined, undefined, { tags: ['gpu:h100'] })
        ).toBeNull();
        // Reset limit -> h2 claimable
        await m.setRateLimitDurable('pg-tags-comp', 2000, 60_000);
        expect(
          (await m.pull('pg-tags-comp', 0, undefined, undefined, { tags: ['gpu:h100'] }))?.id
        ).toBe(h2.id);
      });
    });

    test('enforces strict intra-group FIFO head matching on tags while other groups proceed', async () => {
      await withManager('groups', async (m) => {
        const g1Head = await m.push('pg-tags-grp', {
          data: { g: 'G1', n: 1 },
          groupId: 'G1',
          tags: ['gpu:a100'],
        });
        const g1Tail = await m.push('pg-tags-grp', {
          data: { g: 'G1', n: 2 },
          groupId: 'G1',
          tags: ['gpu:h100'],
        });
        const g2Head = await m.push('pg-tags-grp', {
          data: { g: 'G2', n: 1 },
          groupId: 'G2',
          tags: ['gpu:h100'],
        });
        const g2Second = await m.push('pg-tags-grp', {
          data: { g: 'G2', n: 2 },
          groupId: 'G2',
          tags: ['gpu:h100'],
        });
        const g2Third = await m.push('pg-tags-grp', {
          data: { g: 'G2', n: 3 },
          groupId: 'G2',
          tags: ['gpu:a100'],
        });

        // Pull gpu:h100 batch: skips G1 (head is gpu:a100), claims G2 prefix [g2Head, g2Second] and stops before g2Third
        const h100Batch = await m.pullBatch(
          'pg-tags-grp',
          5,
          0,
          undefined,
          { concurrency: 5 },
          { tags: ['gpu:h100'] }
        );
        expect(h100Batch.map((j) => j.id)).toEqual([g2Head.id, g2Second.id]);

        // G1 tail still blocked while G1 head is gpu:a100
        expect(
          await m.pull('pg-tags-grp', 0, undefined, { concurrency: 5 }, { tags: ['gpu:h100'] })
        ).toBeNull();

        // Claim G1 head with gpu:a100 -> unblocks G1 tail for gpu:h100
        const a100Batch = await m.pullBatch(
          'pg-tags-grp',
          5,
          0,
          undefined,
          { concurrency: 5 },
          { tags: ['gpu:a100'] }
        );
        expect(a100Batch.map((j) => j.id).sort()).toEqual([g1Head.id, g2Third.id].sort());

        const unblocked = await m.pull(
          'pg-tags-grp',
          0,
          undefined,
          { concurrency: 5 },
          { tags: ['gpu:h100'] }
        );
        expect(unblocked?.id).toBe(g1Tail.id);
      });
    });

    test('upgrades a live v25 database to v26 and backfills pre-existing live job tags without data loss', async () => {
      await withIsolatedDatabase(async (sql, isolatedUrl) => {
        const ns = `isolated-v25-upgrade-${Date.now()}`;
        const bootstrap = new PostgresQueueManager({
          postgres: { url: isolatedUrl, namespace: ns, brokerId: 'boot', pollIntervalMs: 30 },
        });
        await bootstrap.waitUntilReady();
        const taggedJob = await bootstrap.push('legacy-tags-q', {
          data: { from: 'v25-tagged' },
          tags: ['gpu:h100', 'region:eu'],
        });
        const untaggedJob = await bootstrap.push('legacy-tags-q', {
          data: { from: 'v25-plain' },
        });
        // Pre-v26 DLQ (failed) tagged job and completed tagged job that will be retried after upgrade
        const dlqJob = await bootstrap.push('legacy-dlq-q', {
          data: { from: 'v25-dlq' },
          maxAttempts: 1,
          tags: ['gpu:h100', 'region:eu'],
        });
        const dlqPull = await bootstrap.pullWithLock('legacy-dlq-q', 'boot-w', 0);
        expect(dlqPull.job?.id).toBe(dlqJob.id);
        await bootstrap.fail(dlqJob.id, 'boom', dlqPull.token!);

        const completedJob = await bootstrap.push('legacy-done-q', {
          data: { from: 'v25-completed' },
          tags: ['gpu:h100', 'region:eu'],
        });
        const donePull = await bootstrap.pullWithLock('legacy-done-q', 'boot-w', 0);
        expect(donePull.job?.id).toBe(completedJob.id);
        await bootstrap.ack(completedJob.id, 'ok', donePull.token!);

        // Pre-v26 row carrying a NUL byte in one tag alongside a valid tag (stored in payload BYTEA on v25)
        const nulTaggedJob = await bootstrap.push('legacy-nul-q', {
          data: { from: 'v25-nul-tag' },
          tags: ['gpu:h100'],
        });
        await bootstrap.shutdownPostgres();

        // Inject NUL tag into pre-v26 payload BYTEA + corrupt null payload row, then strip v26 column/index
        const nulJobPayload = {
          ...nulTaggedJob,
          tags: ['gpu:h100', 'bad\0tag'],
        };
        await sql`
          UPDATE bunqueue_jobs SET payload = ${encodePostgresValue(nulJobPayload)}
          WHERE namespace = ${ns} AND id = ${String(nulTaggedJob.id)}
        `;
        await sql`
          INSERT INTO bunqueue_jobs (
            namespace, id, queue, payload, state, priority, lifo, run_at, created_at,
            attempts, max_attempts, version
          ) VALUES (
            ${`${ns}-corrupt`}, 'corrupt-null-payload', 'legacy-corrupt-q', ${encodePostgresValue(null)},
            'waiting', 0, FALSE, ${Date.now()}, ${Date.now()}, 0, 3, 0
          )
        `;

        // Simulate exact v25 database state (tags exist only inside payload BYTEA, no tags column or GIN index)
        await sql`DROP INDEX IF EXISTS bunqueue_jobs_tags_gin_idx`;
        await sql`ALTER TABLE bunqueue_jobs DROP COLUMN IF EXISTS tags`;
        await sql`DELETE FROM bunqueue_schema_migrations WHERE version >= 26`;
        await sql`
          INSERT INTO bunqueue_schema_migrations (version, applied_at, min_compatible_version)
          VALUES (25, ${Date.now()}, 25)
          ON CONFLICT (version) DO NOTHING
        `;

        // Boot v26 broker -> migrates DDL + backfills tags column from payload cleanly (survives null payload & NUL tag)
        const upgraded = new PostgresQueueManager({
          postgres: { url: isolatedUrl, namespace: ns, brokerId: 'v26', pollIntervalMs: 30 },
        });
        try {
          await upgraded.waitUntilReady();
          const [row] = await sql<{ tags: string[] }[]>`
            SELECT tags FROM bunqueue_jobs WHERE namespace = ${ns} AND id = ${String(taggedJob.id)}
          `;
          expect(row.tags).toEqual(['gpu:h100', 'region:eu']);

          const [nulRow] = await sql<{ tags: string[] }[]>`
            SELECT tags FROM bunqueue_jobs WHERE namespace = ${ns} AND id = ${String(nulTaggedJob.id)}
          `;
          expect(nulRow.tags).toEqual(['gpu:h100']);

          // Tag-filtered pull finds the pre-upgrade live job immediately
          const claimed = await upgraded.pull('legacy-tags-q', 0, undefined, undefined, {
            tags: ['gpu:h100', 'region:eu'],
          });
          expect(claimed?.id).toBe(taggedJob.id);

          // Retried pre-v26 DLQ & completed jobs sync bunqueue_jobs.tags and route cleanly
          expect(await upgraded.retryDlqDurable('legacy-dlq-q', dlqJob.id)).toBe(1);
          const claimedDlq = await upgraded.pull('legacy-dlq-q', 0, undefined, undefined, {
            tags: ['gpu:h100', 'region:eu'],
          });
          expect(claimedDlq?.id).toBe(dlqJob.id);

          expect(await upgraded.retryCompletedDurable('legacy-done-q', completedJob.id)).toBe(1);
          const claimedCompleted = await upgraded.pull('legacy-done-q', 0, undefined, undefined, {
            tags: ['gpu:h100', 'region:eu'],
          });
          expect(claimedCompleted?.id).toBe(completedJob.id);

          // Pushing a job with a NUL-containing tag on v26 must not crash PG UTF-8 encoding
          const pushedNul = await upgraded.push('legacy-nul-q', {
            data: { from: 'v26-nul' },
            tags: ['gpu:a100', 'bad\0tag'],
          });
          const claimedA100 = await upgraded.pull('legacy-nul-q', 0, undefined, undefined, {
            tags: ['gpu:a100'],
          });
          expect(claimedA100?.id).toBe(pushedNul.id);

          // Drain nulTaggedJob + plain pre-upgrade job
          const claimedNul = await upgraded.pull('legacy-nul-q', 0, undefined, undefined, {
            tags: ['gpu:h100'],
          });
          expect(claimedNul?.id).toBe(nulTaggedJob.id);

          const plain = await upgraded.pull('legacy-tags-q', 0);
          expect(plain?.id).toBe(untaggedJob.id);

          // Dropping the GIN index triggers automatic catalog-fingerprint repair on next boot
          await sql`DROP INDEX bunqueue_jobs_tags_gin_idx`;
        } finally {
          await upgraded.shutdownPostgres();
        }
        const repaired = new PostgresQueueManager({
          postgres: { url: isolatedUrl, namespace: ns, brokerId: 'v26-repair', pollIntervalMs: 30 },
        });
        try {
          await repaired.waitUntilReady();
          const [idx] = await sql<{ amname: string }[]>`
            SELECT am.amname
            FROM pg_class c JOIN pg_am am ON am.oid = c.relam
            WHERE c.oid = to_regclass('bunqueue_jobs_tags_gin_idx')
          `;
          expect(idx?.amname).toBe('gin');
        } finally {
          await repaired.shutdownPostgres();
        }
      });
    });

    test('rejects invalid pullFilter.tags on PostgresQueueManager', async () => {
      await withManager('validation', async (m) => {
        await expect(
          m.pull('pg-tags-val', 0, undefined, undefined, { tags: [''] })
        ).rejects.toThrow(/tags/i);
        await expect(
          m.pullBatch('pg-tags-val', 2, 0, undefined, undefined, {
            tags: 'gpu:h100' as unknown as string[],
          })
        ).rejects.toThrow(TypeError);
      });
    });
  }
);
