import { afterEach, describe, expect, test } from 'bun:test';
import { QueueManager } from '../src/application/queueManager';
import { Queue, SandboxedWorker, Worker } from '../src/client';
import { createEmbeddedOps, createTcpOps } from '../src/client/sandboxed/queueOps';
import { TcpConnectionPool } from '../src/client/tcpPool';
import { createHttpServer } from '../src/infrastructure/server/http';
import { createTcpServer } from '../src/infrastructure/server/tcp';

const cleanups: Array<() => Promise<void> | void> = [];

afterEach(async () => {
  while (cleanups.length > 0) await cleanups.pop()!();
});

async function createServers(qm: QueueManager) {
  const tcp = createTcpServer(qm, { hostname: '127.0.0.1', port: 0 });
  const http = createHttpServer(qm, { hostname: '127.0.0.1', port: 0 });
  const tcpPort = tcp.server.port;
  const httpPort = Number(new URL(http.server.url).port);
  const pool = new TcpConnectionPool({ host: '127.0.0.1', port: tcpPort, poolSize: 2 });
  await pool.connect();
  cleanups.push(async () => {
    pool.close();
    http.stop();
    await tcp.stop();
  });
  return { tcpPort, httpPort, pool };
}

describe('minWaitMs and minWaiting over TCP, HTTP, Worker, and SandboxedWorker', () => {
  test('validation rejects invalid values across Worker, SandboxedWorker, TCP, and HTTP', async () => {
    const qm = new QueueManager();
    cleanups.push(() => qm.shutdown());
    const { httpPort, pool } = await createServers(qm);
    const badValues = [-1, Number.NaN, Number.POSITIVE_INFINITY, 1.5, '5' as unknown as number];

    for (const bad of badValues) {
      expect(
        () =>
          new Worker('val-q', async () => 'ok', { autorun: false, embedded: true, minWaitMs: bad })
      ).toThrow(/minWaitMs/);
      expect(
        () =>
          new Worker('val-q', async () => 'ok', { autorun: false, embedded: true, minWaiting: bad })
      ).toThrow(/minWaiting/);
      expect(() => new SandboxedWorker('val-q', { processor: './x.ts', minWaitMs: bad })).toThrow(
        /minWaitMs/
      );
      expect(() => new SandboxedWorker('val-q', { processor: './x.ts', minWaiting: bad })).toThrow(
        /minWaiting/
      );
      await expect(qm.pull('val-q', 0, undefined, undefined, { minWaitMs: bad })).rejects.toThrow(
        /minWaitMs/
      );
      await expect(
        qm.pullBatch('val-q', 2, 0, undefined, undefined, { minWaiting: bad })
      ).rejects.toThrow(/minWaiting/);
    }

    const badPull = await pool.send({ cmd: 'PULL', queue: 'val-q', minWaitMs: -5 });
    expect(badPull).toMatchObject({ ok: false });
    expect(String(badPull.error)).toContain('minWaitMs');

    const badPullB = await pool.send({ cmd: 'PULLB', queue: 'val-q', count: 2, minWaiting: 1.2 });
    expect(badPullB).toMatchObject({ ok: false });
    expect(String(badPullB.error)).toContain('minWaiting');

    const httpBad = (await (
      await fetch(`http://127.0.0.1:${httpPort}/queues/val-q/jobs?minWaitMs=-1`)
    ).json()) as { ok: boolean; error?: string };
    expect(httpBad.ok).toBe(false);
    expect(String(httpBad.error)).toContain('minWaitMs');

    const httpBatchBad = (await (
      await fetch(`http://127.0.0.1:${httpPort}/queues/val-q/jobs/pull-batch`, {
        method: 'POST',
        headers: { 'content-type': 'application/json' },
        body: JSON.stringify({ count: 2, minWaiting: -3 }),
      })
    ).json()) as { ok: boolean; error?: string };
    expect(httpBatchBad.ok).toBe(false);
    expect(String(httpBatchBad.error)).toContain('minWaiting');
  });

  test('TCP Worker fast/slow tier, getNextJob, SandboxedWorker queueOps, and HTTP endpoints work end-to-end', async () => {
    const qm = new QueueManager();
    cleanups.push(() => qm.shutdown());
    const { tcpPort, httpPort, pool } = await createServers(qm);
    const connection = { host: '127.0.0.1', port: tcpPort };
    const queue = new Queue('tier-q', { embedded: false, connection });
    cleanups.push(() => queue.close());

    const handledBy: string[] = [];
    const slowWorker = new Worker(
      'tier-q',
      async (job) => {
        handledBy.push(`slow:${(job.data as { id: number }).id}`);
        return 'slow';
      },
      {
        embedded: false,
        connection,
        concurrency: 1,
        batchSize: 1,
        pollTimeout: 1000,
        minWaitMs: 350,
      }
    );
    const fastWorker = new Worker(
      'tier-q',
      async (job) => {
        handledBy.push(`fast:${(job.data as { id: number }).id}`);
        return 'fast';
      },
      { embedded: false, connection, concurrency: 2, batchSize: 1, pollTimeout: 1000 }
    );
    cleanups.push(async () => {
      await fastWorker.close();
      await slowWorker.close();
    });
    await Promise.all([fastWorker.waitUntilReady(), slowWorker.waitUntilReady()]);
    await Bun.sleep(40);

    for (let i = 1; i <= 3; i++) {
      const j = await queue.add('job', { id: i });
      await queue.waitJobUntilFinished(j.id, null, 3000);
    }
    expect(handledBy).toEqual(['fast:1', 'fast:2', 'fast:3']);

    await fastWorker.close();
    const t0 = performance.now();
    const fallbackJob = await queue.add('job', { id: 4 });
    expect(await queue.waitJobUntilFinished(fallbackJob.id, null, 4000)).toBe('slow');
    expect(performance.now() - t0).toBeGreaterThanOrEqual(280);
    expect(handledBy.at(-1)).toBe('slow:4');

    const manualWorker = new Worker('manual-q', async () => 'ok', {
      embedded: false,
      connection,
      autorun: false,
      pollTimeout: 1000,
      minWaitMs: 150,
    });
    cleanups.push(() => manualWorker.close());
    await manualWorker.waitUntilReady();
    await qm.push('manual-q', { data: { m: 1 } });
    expect(await manualWorker.getNextJob()).toBeUndefined();
    const blocked = await manualWorker.getNextJob(undefined, { block: true });
    expect((blocked?.data as { m: number }).m).toBe(1);

    // SandboxedWorker embedded + TCP queueOps honor pullFilter
    const embOps = createEmbeddedOps(qm, { minWaiting: 2 });
    const tcpOps = createTcpOps(pool, { minWaitMs: 150 });
    await qm.push('sb-q', { data: { s: 1 } });
    expect((await embOps.pull('sb-q', 'sb-1', 0)).job).toBeNull();
    expect((await tcpOps.pull('sb-q', 'sb-2', 0)).job).toBeNull();
    await qm.push('sb-q', { data: { s: 2 } });
    expect((await embOps.pull('sb-q', 'sb-1', 0)).job).not.toBeNull();
    expect((await tcpOps.pull('sb-q', 'sb-2', 1000)).job).not.toBeNull();

    // HTTP GET + POST pull-batch honor minWaiting
    await qm.push('http-q', { data: { h: 1 } });
    await qm.push('http-q', { data: { h: 2 } });
    const httpEmpty = (await (
      await fetch(`http://127.0.0.1:${httpPort}/queues/http-q/jobs?minWaiting=3`)
    ).json()) as { ok: boolean; job: unknown };
    expect(httpEmpty).toMatchObject({ ok: true, job: null });

    await qm.push('http-q', { data: { h: 3 } });
    const httpBatch = (await (
      await fetch(`http://127.0.0.1:${httpPort}/queues/http-q/jobs/pull-batch`, {
        method: 'POST',
        headers: { 'content-type': 'application/json' },
        body: JSON.stringify({ count: 2, minWaiting: 3 }),
      })
    ).json()) as { ok: boolean; jobs: unknown[] };
    expect(httpBatch.ok).toBe(true);
    expect(httpBatch.jobs.length).toBe(2);
  });
});
