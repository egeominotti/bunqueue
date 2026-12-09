import { afterEach, describe, expect, test } from 'bun:test';
import { QueueManager } from '../src/application/queueManager';
import { FlowProducer, Queue, Worker } from '../src/client';
import { WorkerRateLimiter } from '../src/client/worker/workerRateLimiter';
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

describe('weighted rate limiting over TCP, HTTP, Queue, Worker, and FlowProducer', () => {
  test('TCP PUSH/PUSHB and HTTP POST /jobs & /bulk validate and enforce weight', async () => {
    const qm = new QueueManager();
    cleanups.push(() => qm.shutdown());
    const { httpPort, pool } = await createServers(qm);

    for (const bad of [0, -1, 1.5, '5']) {
      const badPush = await pool.send({ cmd: 'PUSH', queue: 'w-tcp', data: {}, weight: bad });
      expect(badPush).toMatchObject({ ok: false });
      expect(String(badPush.error)).toContain('weight');

      const badBulk = await pool.send({
        cmd: 'PUSHB',
        queue: 'w-tcp',
        jobs: [{ data: {}, weight: bad }],
      });
      expect(badBulk).toMatchObject({ ok: false });
      expect(String(badBulk.error)).toContain('weight');
    }

    const httpBad = await fetch(`http://127.0.0.1:${httpPort}/queues/w-http/jobs`, {
      method: 'POST',
      headers: { 'content-type': 'application/json' },
      body: JSON.stringify({ name: 'llm', data: {}, weight: 0 }),
    });
    expect(httpBad.status).toBe(400);
    expect(String(((await httpBad.json()) as { error?: string }).error)).toContain('weight');

    qm.setRateLimit('w-http', 1000, 60_000);
    const httpOk1 = await fetch(`http://127.0.0.1:${httpPort}/queues/w-http/jobs`, {
      method: 'POST',
      headers: { 'content-type': 'application/json' },
      body: JSON.stringify({ name: 'llm', data: { n: 1 }, weight: 700 }),
    });
    expect(httpOk1.status).toBe(200);
    const httpOk2 = await fetch(`http://127.0.0.1:${httpPort}/queues/w-http/jobs/bulk`, {
      method: 'POST',
      headers: { 'content-type': 'application/json' },
      body: JSON.stringify({ jobs: [{ name: 'llm', data: { n: 2 }, weight: 700 }] }),
    });
    expect(httpOk2.status).toBe(200);

    const pulled = await pool.send({ cmd: 'PULLB', queue: 'w-http', count: 5, timeout: 0 });
    expect(pulled.ok).toBe(true);
    const jobs = pulled.jobs as Array<{ weight?: number }>;
    expect(jobs.length).toBe(1);
    expect(jobs[0].weight).toBe(700);
  });

  test('WorkerRateLimiter supports O(1) large weights and oversize admission on empty window', async () => {
    const limiter = new WorkerRateLimiter({ max: 100_000, duration: 120 });

    const t0 = performance.now();
    expect(limiter.tryAcquire(60_000)).toBe(true);
    expect(performance.now() - t0).toBeLessThan(20);
    expect(limiter.getAvailableSlots()).toBe(40_000);
    expect(limiter.tryAcquire(50_000)).toBe(false);
    expect(limiter.getTimeUntilNextSlot(50_000)).toBeGreaterThan(0);

    // Oversize job waits while window is non-empty, then admits once window clears
    expect(limiter.tryAcquire(10_000_000)).toBe(false);
    await Bun.sleep(140);
    const t1 = performance.now();
    expect(limiter.tryAcquire(10_000_000)).toBe(true);
    expect(performance.now() - t1).toBeLessThan(20);
    expect(limiter.tryAcquire(1)).toBe(false);
  });

  test('TCP Queue, Worker client limiter, batch capping, and FlowProducer honor job weight', async () => {
    const qm = new QueueManager();
    cleanups.push(() => qm.shutdown());
    const { tcpPort } = await createServers(qm);
    const connection = { host: '127.0.0.1', port: tcpPort };

    const queue = new Queue('client-w', { embedded: false, connection });
    cleanups.push(() => queue.close());

    await expect(queue.add('bad', {}, { weight: 0 })).rejects.toThrow(/weight/);
    await expect(queue.addBulk([{ name: 'bad', data: {}, opts: { weight: -2 } }])).rejects.toThrow(
      /weight/
    );

    const seen: Array<{ n: number; weight: number | undefined; at: number }> = [];
    const worker = new Worker(
      'client-w',
      async (job) => {
        seen.push({
          n: (job.data as { n: number }).n,
          weight: job.opts.weight,
          at: performance.now(),
        });
        return 'ok';
      },
      {
        embedded: false,
        connection,
        concurrency: 2,
        batchSize: 2,
        limiter: { max: 100_000, duration: 180 },
      }
    );
    cleanups.push(() => worker.close());
    await worker.waitUntilReady();

    const j1 = await queue.add('p1', { n: 1 }, { weight: 60_000 });
    const j2 = await queue.add('p2', { n: 2 }, { weight: 60_000 });
    const j3 = await queue.add('p3', { n: 3 }, { weight: 150_000 });
    await Promise.all([
      queue.waitJobUntilFinished(j1.id, null, 3000),
      queue.waitJobUntilFinished(j2.id, null, 3000),
      queue.waitJobUntilFinished(j3.id, null, 3000),
    ]);

    expect(seen.map((s) => s.weight)).toEqual([60_000, 60_000, 150_000]);
    expect(seen[1].at - seen[0].at).toBeGreaterThanOrEqual(130);
    expect(seen[2].at - seen[1].at).toBeGreaterThanOrEqual(130);

    // Native batch mode splits weighted jobs so cumulative batch weight never exceeds limiter.max
    const batchQueue = new Queue('batch-w', { embedded: false, connection });
    cleanups.push(() => batchQueue.close());
    const batchSizes: number[] = [];
    const batchWorker = new Worker(
      'batch-w',
      async (job) => {
        const members = job.getBatch?.() ?? [job];
        batchSizes.push(members.length);
        return 'batched';
      },
      {
        embedded: false,
        connection,
        concurrency: 1,
        batch: { size: 4, minSize: 1, timeout: 40 },
        limiter: { max: 100_000, duration: 150 },
      }
    );
    cleanups.push(() => batchWorker.close());
    await batchWorker.waitUntilReady();

    const [b1, b2] = await batchQueue.addBulk([
      { name: 'b1', data: { n: 1 }, opts: { weight: 60_000 } },
      { name: 'b2', data: { n: 2 }, opts: { weight: 60_000 } },
    ]);
    await Promise.all([
      batchQueue.waitJobUntilFinished(b1.id, null, 3000),
      batchQueue.waitJobUntilFinished(b2.id, null, 3000),
    ]);
    expect(batchSizes).toEqual([1, 1]);

    // FlowProducer forwards weight
    const flow = new FlowProducer({ embedded: false, connection });
    cleanups.push(() => flow.close());
    const tree = await flow.add({
      name: 'root',
      queueName: 'flow-w',
      data: { k: 'root' },
      opts: { weight: 2048 },
      children: [{ name: 'leaf', queueName: 'flow-w', data: { k: 'leaf' }, opts: { weight: 512 } }],
    });
    const storedRoot = await qm.getJob(tree.job.id as never);
    const storedLeaf = await qm.getJob(tree.children![0].job.id as never);
    expect(storedRoot?.weight).toBe(2048);
    expect(storedLeaf?.weight).toBe(512);
  });
});
