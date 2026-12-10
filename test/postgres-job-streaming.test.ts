import { describe, expect, test } from 'bun:test';
import { SQL } from 'bun';
import { PostgresQueueManager } from '../src/application/postgresQueueManager';
import { Queue, Worker } from '../src/client';
import type { JobStreamEvent } from '../src/domain/types/jobStream';
import type { PostgresContext } from '../src/infrastructure/persistence/postgres/context';
import { POSTGRES_SCHEMA_VERSION } from '../src/infrastructure/persistence/postgres/schema';
import { pruneExpiredPostgresJobStreams } from '../src/infrastructure/persistence/postgres/jobStreams';
import { initializePostgresSchema } from '../src/infrastructure/persistence/postgres/schemaInitialization';
import type { ResolvedPostgresStorageConfig } from '../src/infrastructure/persistence/postgres/types';
import { createHttpServer } from '../src/infrastructure/server/http';
import { createTcpServer } from '../src/infrastructure/server/tcp';

const postgresUrl = Bun.env.BUNQUEUE_TEST_POSTGRES_URL;

async function withIsolatedDatabase(run: (sql: SQL, url: string) => Promise<void>) {
  const admin = new SQL(postgresUrl!, { max: 1 });
  const name = `bq_stream_${Date.now()}_${crypto.randomUUID().replaceAll('-', '').slice(0, 12)}`;
  const url = new URL(postgresUrl!);
  url.pathname = `/${name}`;
  let created = false;
  try {
    await admin.unsafe(`CREATE DATABASE "${name}"`).simple();
    created = true;
    const sql = new SQL(url.toString(), { max: 4 });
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

function makeCtx(sql: SQL, url: string, namespace: string): PostgresContext {
  return {
    sql,
    config: {
      url,
      namespace,
      brokerId: 'schema-stream-test',
      poolSize: 2,
      leaseDurationMs: 30_000,
      pollIntervalMs: 25,
      maxQueueEvents: 100,
      maxMetricDataPoints: 100,
      maxCompletedJobs: 100,
      maxJobResults: 100,
    } as ResolvedPostgresStorageConfig,
  };
}

async function readSse(
  res: Response
): Promise<Array<{ id?: string; event: string; data: unknown }>> {
  const text = await res.text();
  const blocks = text
    .split('\n\n')
    .map((b) => b.trim())
    .filter(Boolean);
  const out: Array<{ id?: string; event: string; data: unknown }> = [];
  for (const block of blocks) {
    if (block.startsWith(':')) continue;
    let id: string | undefined;
    let event = 'message';
    const dataLines: string[] = [];
    for (const line of block.split('\n')) {
      if (line.startsWith('id:')) id = line.slice(3).trim();
      else if (line.startsWith('event:')) event = line.slice(6).trim();
      else if (line.startsWith('data:')) dataLines.push(line.slice(5).trim());
    }
    if (dataLines.length > 0) out.push({ id, event, data: JSON.parse(dataLines.join('\n')) });
  }
  return out;
}

describe('PostgreSQL HA v27 job streaming', () => {
  test.skipIf(!postgresUrl)(
    'schema v27 creates bunqueue_job_streams and repairs dropped table/index',
    async () => {
      await withIsolatedDatabase(async (sql, url) => {
        expect(POSTGRES_SCHEMA_VERSION).toBeGreaterThanOrEqual(27);
        const ctx = makeCtx(sql, url, 'stream-schema');
        await initializePostgresSchema(ctx);

        const [tbl] = await sql<{ exists: boolean }[]>`
          SELECT to_regclass('bunqueue_job_streams') IS NOT NULL AS exists
        `;
        expect(tbl?.exists).toBe(true);

        await sql.unsafe('DROP TABLE bunqueue_job_streams').simple();
        await initializePostgresSchema(ctx);
        const [repaired] = await sql<{ exists: boolean; pkey: boolean }[]>`
          SELECT
            to_regclass('bunqueue_job_streams') IS NOT NULL AS exists,
            to_regclass('bunqueue_job_streams_pkey') IS NOT NULL AS pkey
        `;
        expect(repaired).toEqual({ exists: true, pkey: true });

        // Simulate v26 -> current upgrade: remove newer migration rows and bunqueue_job_streams, insert v26 row
        await sql.unsafe('DROP TABLE bunqueue_job_streams').simple();
        await sql`DELETE FROM bunqueue_schema_migrations WHERE version > 26`;
        await sql`
          INSERT INTO bunqueue_schema_migrations (version, applied_at, min_compatible_version)
          VALUES (26, ${Date.now()}, 26)
          ON CONFLICT (version) DO NOTHING
        `;
        await initializePostgresSchema(ctx);
        const [upgraded] = await sql<{ version: number; exists: boolean }[]>`
          SELECT
            (SELECT MAX(version) FROM bunqueue_schema_migrations) AS version,
            to_regclass('bunqueue_job_streams') IS NOT NULL AS exists
        `;
        expect(Number(upgraded?.version)).toBe(POSTGRES_SCHEMA_VERSION);
        expect(upgraded?.exists).toBe(true);
      });
    }
  );

  test.skipIf(!postgresUrl)(
    'pruneExpiredPostgresJobStreams sweeps expired non-active streams while preserving active job streams',
    async () => {
      await withIsolatedDatabase(async (sql, url) => {
        const ns = `pg-stream-prune-${Date.now()}`;
        const qm = new PostgresQueueManager({
          postgres: { url, namespace: ns, brokerId: 'prune-b1', poolSize: 2, pollIntervalMs: 25 },
        });
        await qm.waitUntilReady();
        try {
          const activeJob = await qm.push('prune-q', { data: { kind: 'active' }, durable: true });
          const doneJob = await qm.push('prune-q', { data: { kind: 'done' }, durable: true });
          const claimed1 = await qm.pullWithLock('prune-q', 'w1', 5000);
          const claimed2 = await qm.pullWithLock('prune-q', 'w2', 5000);
          const activeTok = claimed1.job?.id === activeJob.id ? claimed1.token! : claimed2.token!;
          const doneTok = claimed1.job?.id === doneJob.id ? claimed1.token! : claimed2.token!;

          await qm.streamJobChunkAsync(activeJob.id, 'still-running', 'token', activeTok);
          await qm.streamJobChunkAsync(doneJob.id, 'finished-token', 'token', doneTok);
          await qm.ack(doneJob.id, 'ok', doneTok);

          const ctx = makeCtx(sql, url, ns);
          const pruned = await pruneExpiredPostgresJobStreams(ctx, 0);
          expect(pruned).toBe(1);

          const activeSnap = await qm.getJobStreamAsync(activeJob.id, 0);
          expect(activeSnap.chunks.map((c) => c.data)).toEqual(['still-running']);
          const doneSnap = await qm.getJobStreamAsync(doneJob.id, 0);
          expect(doneSnap.chunks).toEqual([]);

          // REPRO Skeptic #2: retrying delayed/waiting job MUST NOT be pruned (seq must stay monotonic!)
          const retryJob = await qm.push('prune-q', {
            data: { kind: 'retry' },
            maxAttempts: 2,
            backoff: 60_000,
            durable: true,
          });
          const claimedRetry = await qm.pullWithLock('prune-q', 'w3', 5000);
          expect(claimedRetry.job?.id).toBe(retryJob.id);
          await qm.streamJobChunkAsync(retryJob.id, 'attempt1-tok', 'token', claimedRetry.token!);
          await qm.fail(retryJob.id, 'transient retry', claimedRetry.token!);

          const prunedRetry = await pruneExpiredPostgresJobStreams(ctx, 0);
          expect(prunedRetry).toBe(0);
          const retrySnap = await qm.getJobStreamAsync(retryJob.id, 0);
          expect(retrySnap.chunks.map((c) => [c.seq, c.data])).toEqual([[1, 'attempt1-tok']]);

          // Post-terminal TTL uses completion timestamp, not old chunk created_at
          const longJob = await qm.push('prune-q', { data: { kind: 'long' }, durable: true });
          const claimedLong = await qm.pullWithLock('prune-q', 'w4', 5000);
          expect(claimedLong.job?.id).toBe(longJob.id);
          await qm.streamJobChunkAsync(longJob.id, 'early-tok', 'token', claimedLong.token!);
          await sql`
            UPDATE bunqueue_job_streams
            SET created_at = created_at - 600000
            WHERE namespace = ${ns} AND job_id = ${String(longJob.id)}
          `;
          await qm.ack(longJob.id, 'long-ok', claimedLong.token!);
          const prunedFresh = await pruneExpiredPostgresJobStreams(ctx, 60_000);
          expect(prunedFresh).toBe(0);
          const longSnap = await qm.getJobStreamAsync(longJob.id, 0);
          expect(longSnap.chunks.map((c) => c.data)).toEqual(['early-tok']);
        } finally {
          await qm.shutdownPostgres();
        }
      });
    }
  );

  test.skipIf(!postgresUrl)(
    '2-broker cross-broker live streaming (Broker A worker -> Broker B TCP & HTTP SSE) with removeOnComplete: true, zombie fencing, retry continuity, and obliterate cleanup',
    async () => {
      await withIsolatedDatabase(async (sql, url) => {
        const ns = `pg-stream-${Date.now()}`;
        const brokerA = new PostgresQueueManager({
          postgres: { url, namespace: ns, brokerId: 'broker-a', poolSize: 4, pollIntervalMs: 25 },
        });
        const brokerB = new PostgresQueueManager({
          postgres: { url, namespace: ns, brokerId: 'broker-b', poolSize: 4, pollIntervalMs: 25 },
        });
        await Promise.all([brokerA.waitUntilReady(), brokerB.waitUntilReady()]);

        const tcpA = createTcpServer(brokerA, { port: 0, hostname: '127.0.0.1' });
        const tcpB = createTcpServer(brokerB, { port: 0, hostname: '127.0.0.1' });
        const httpB = createHttpServer(brokerB, { port: 0, hostname: '127.0.0.1' });

        const connA = { host: '127.0.0.1', port: tcpA.server.port };
        const connB = { host: '127.0.0.1', port: tcpB.server.port };
        const baseUrlB = `http://127.0.0.1:${httpB.server.port}`;

        const queueA = new Queue<{ prompt: string }>('ai-pg', {
          embedded: false,
          connection: connA,
        });
        const queueB = new Queue<{ prompt: string }>('ai-pg', {
          embedded: false,
          connection: connB,
        });

        let attempt = 0;
        let staleToken: string | undefined;
        let releaseAttempt2!: () => void;
        const gate2 = new Promise<void>((r) => {
          releaseAttempt2 = r;
        });

        const workerA = new Worker<{ prompt: string }, string>(
          'ai-pg',
          async (job) => {
            attempt++;
            if (attempt === 1) {
              staleToken = job.token;
              await job.stream('tok-1', { event: 'token' });
              throw new Error('transient gpu hiccup');
            }
            await gate2;
            await job.stream('tok-2', { event: 'token' });
            await job.stream('tok-3', { event: 'token' });
            return 'tok-1+2+3';
          },
          { embedded: false, connection: connA }
        );

        try {
          const added = await queueA.add(
            'chat',
            { prompt: 'hello' },
            { attempts: 2, backoff: 30, removeOnComplete: true }
          );

          const tcpEvents: JobStreamEvent[] = [];
          const tcpTask = (async () => {
            for await (const ev of queueB.streamJob(added.id)) {
              tcpEvents.push(ev);
            }
          })();
          const sseTask = fetch(`${baseUrlB}/jobs/${added.id}/stream`);

          const deadline = Date.now() + 10_000;
          while (attempt < 2 && Date.now() < deadline) await Bun.sleep(20);
          expect(attempt).toBe(2);
          expect(staleToken).toBeDefined();

          await expect(
            brokerA.streamJobChunkAsync(added.id as never, 'zombie', 'token', staleToken)
          ).rejects.toThrow(/lock token/i);

          releaseAttempt2();
          const [, sseRes] = await Promise.all([tcpTask, sseTask]);

          expect(tcpEvents.map((e) => e.type)).toEqual(['chunk', 'chunk', 'chunk', 'done']);
          expect(
            tcpEvents.slice(0, 3).map((e) => (e.type === 'chunk' ? [e.seq, e.data] : null))
          ).toEqual([
            [1, 'tok-1'],
            [2, 'tok-2'],
            [3, 'tok-3'],
          ]);
          expect(tcpEvents[3]).toMatchObject({
            type: 'done',
            jobId: added.id,
            state: 'completed',
            result: 'tok-1+2+3',
          });

          const sseEvents = await readSse(sseRes);
          expect(sseEvents.map((e) => e.event)).toEqual(['token', 'token', 'token', 'done']);
          expect(sseEvents[2]?.id).toBe('3');

          const lateReplay = await queueB.getJobStream(added.id, { afterSeq: 1 });
          expect(lateReplay.closed).toBe(true);
          expect(lateReplay.state).toBe('completed');
          expect(lateReplay.chunks.map((c) => [c.seq, c.data])).toEqual([
            [2, 'tok-2'],
            [3, 'tok-3'],
          ]);

          await brokerA.obliterateDurable('ai-pg');
          const [remaining] = await sql<{ count: string | number }[]>`
            SELECT count(*) AS count FROM bunqueue_job_streams WHERE namespace = ${ns}
          `;
          expect(Number(remaining?.count ?? 0)).toBe(0);
        } finally {
          await workerA.close();
          queueA.close();
          queueB.close();
          httpB.stop();
          tcpA.stop();
          tcpB.stop();
          await Promise.all([brokerA.shutdownPostgres(), brokerB.shutdownPostgres()]);
        }
      });
    },
    30_000
  );
});
