/**
 * Real-broker E2E tests for per-job `weight` (TPM / cost budgets) covering:
 * legacy Queue/Worker/Bunqueue (`src/`) and compiled canonical (`dist/index.js`).
 */

import { afterAll, beforeAll, describe, expect, test } from 'bun:test';
import { type ChildProcess, spawn } from 'node:child_process';
import { mkdtempSync, rmSync } from 'node:fs';
import { connect, createServer } from 'node:net';
import { tmpdir } from 'node:os';
import { join, resolve } from 'node:path';
import { Queue as CanonicalQueue, Worker as CanonicalWorker } from '../dist/index.js';
import { Bunqueue } from '../src/bunqueue/bunqueue.js';
import { Queue } from '../src/queue.js';
import { Worker } from '../src/worker.js';

const sleep = (ms: number) => new Promise<void>((r) => setTimeout(r, ms));
async function waitFor(check: () => boolean | Promise<boolean>, timeoutMs = 10_000): Promise<void> {
  const deadline = Date.now() + timeoutMs;
  while (!(await check())) {
    if (Date.now() >= deadline) throw new Error('waitFor timed out');
    await sleep(20);
  }
}

const freePort = () =>
  new Promise<number>((res, rej) => {
    const srv = createServer();
    srv.listen(0, '127.0.0.1', () => {
      const addr = srv.address();
      srv.close((e) => (e ? rej(e) : res(typeof addr === 'object' && addr ? addr.port : 0)));
    });
    srv.on('error', rej);
  });

const isListening = (port: number) =>
  new Promise<boolean>((res) => {
    const sock = connect({ host: '127.0.0.1', port });
    const done = (ok: boolean) => {
      sock.destroy();
      res(ok);
    };
    sock.once('connect', () => done(true));
    sock.once('error', () => done(false));
    sock.setTimeout(250, () => done(false));
  });

describe('weighted rate limiting real-broker E2E', () => {
  const repoRoot = resolve(import.meta.dir, '../../..');
  let dir: string;
  let port: number;
  let proc: ChildProcess;

  beforeAll(async () => {
    dir = mkdtempSync(join(tmpdir(), 'bq-ts-weight-'));
    port = await freePort();
    proc = spawn('bun', ['src/main.ts'], {
      cwd: repoRoot,
      env: {
        PATH: process.env.PATH,
        HOST: '127.0.0.1',
        TCP_PORT: String(port),
        HTTP_PORT: '0',
        BUNQUEUE_EMBEDDED: '0',
        BUNQUEUE_DATA_PATH: join(dir, 'broker.db'),
        LOG_LEVEL: 'error',
      },
      stdio: 'ignore',
    });
    const deadline = Date.now() + 15_000;
    while (!(await isListening(port))) {
      if (proc.exitCode !== null || Date.now() >= deadline) throw new Error('broker failed');
      await sleep(25);
    }
  }, 20_000);

  afterAll(async () => {
    proc?.kill('SIGTERM');
    await sleep(150);
    try {
      proc?.kill('SIGKILL');
    } catch {
      /* already exited */
    }
    rmSync(dir, { recursive: true, force: true });
  });

  test('legacy Queue + Worker: broker weighted rate limit and Job reflection', async () => {
    const q = new Queue<{ n: number }>('legacy-weight-q', { host: '127.0.0.1', port });
    const seen: Array<{ n: number; weight?: number; optsWeight?: number }> = [];
    let worker: Worker<{ n: number }, string> | undefined;
    try {
      await q.setGlobalRateLimit(1000, 60_000);
      const j1 = await q.add('p1', { n: 1 }, { priority: 10, weight: 600 });
      const j2 = await q.add('p2', { n: 2 }, { priority: 9, weight: 600 });
      const [j3, j4] = await q.addBulk([
        { name: 'p3', data: { n: 3 }, opts: { priority: 8, weight: 1 } },
        { name: 'p4', data: { n: 4 }, opts: { priority: 7, weight: 400 } },
      ]);

      await sleep(40);
      const [f1, f3, f4] = await Promise.all([q.getJob(j1.id), q.getJob(j3.id), q.getJob(j4.id)]);
      expect([
        f1?.weight,
        f1?.opts.weight,
        f3?.weight,
        'weight' in (f3?.opts ?? {}),
        f4?.weight,
      ]).toEqual([600, 600, undefined, false, 400]);

      worker = new Worker<{ n: number }, string>(
        q.name,
        async (job) => {
          seen.push({ n: job.data.n, weight: job.weight, optsWeight: job.opts.weight });
          return 'ok';
        },
        { host: '127.0.0.1', port, concurrency: 2, pollTimeoutMs: 200, heartbeatIntervalS: 0 }
      );
      await worker.waitUntilReady();
      await waitFor(() => seen.length === 1);
      await sleep(180);
      expect(seen).toEqual([{ n: 1, weight: 600, optsWeight: 600 }]);

      await q.setGlobalRateLimit(2000, 60_000);
      await waitFor(() => seen.length === 4);
      expect(seen.map((s) => [s.n, s.weight])).toEqual([
        [1, 600],
        [2, 600],
        [3, undefined],
        [4, 400],
      ]);
      expect(j2.weight).toBe(600);
    } finally {
      if (worker) await worker.close(true);
      q.close();
    }
  }, 15_000);

  test('legacy Bunqueue: weighted RateGate paces TPM including oversize jobs', async () => {
    const seen: Array<{ n: number; weight?: number; at: number }> = [];
    const app = new Bunqueue<{ n: number }, string>('legacy-simple-weight', {
      connection: { host: '127.0.0.1', port },
      concurrency: 3,
      pollTimeout: 200,
      heartbeatInterval: 0,
      rateLimit: { max: 100_000, duration: 150 },
      processor: async (job) => {
        seen.push({ n: job.data.n, weight: job.opts.weight, at: performance.now() });
        return 'ok';
      },
    });
    try {
      await app.worker.waitUntilReady();
      await app.addBulk([
        { name: 'a', data: { n: 1 }, opts: { weight: 60_000 } },
        { name: 'b', data: { n: 2 }, opts: { weight: 60_000 } },
        { name: 'c', data: { n: 3 }, opts: { weight: 150_000 } },
      ]);
      await waitFor(() => seen.length === 3);
      expect(seen.map((s) => s.weight).sort((a, b) => (a ?? 0) - (b ?? 0))).toEqual([
        60_000, 60_000, 150_000,
      ]);
      expect(seen[1].at - seen[0].at).toBeGreaterThanOrEqual(105);
      expect(seen[2].at - seen[1].at).toBeGreaterThanOrEqual(105);
    } finally {
      await app.close(true);
    }
  }, 15_000);

  test('compiled canonical bunqueue-client: validation, Job.opts.weight, and Worker limiter', async () => {
    const connection = { host: '127.0.0.1', port, poolSize: 1 };
    const q = new CanonicalQueue<{ n: number }>('canon-weight-q', { embedded: false, connection });
    const seen: Array<{ n: number; weight?: number; at: number }> = [];
    let worker: CanonicalWorker<{ n: number }, string> | undefined;
    try {
      const invalid = [
        0,
        -1,
        1.5,
        Number.NaN,
        Number.POSITIVE_INFINITY,
        Number.MAX_SAFE_INTEGER + 1,
        '5',
      ];
      for (const bad of invalid) {
        await expect(q.add('bad', { n: 0 }, { weight: bad as number })).rejects.toThrow(/weight/i);
        await expect(
          q.addBulk([{ name: 'bad', data: { n: 0 }, opts: { weight: bad as number } }])
        ).rejects.toThrow(/weight/i);
      }

      const unitJob = await q.add('u', { n: 0 }, { weight: 1 });
      await sleep(40);
      expect('weight' in ((await q.getJob(unitJob.id))?.opts ?? {})).toBe(false);

      worker = new CanonicalWorker<{ n: number }, string>(
        'canon-weight-q',
        async (job) => {
          seen.push({ n: job.data.n, weight: job.opts.weight, at: performance.now() });
          return 'ok';
        },
        {
          embedded: false,
          connection,
          concurrency: 2,
          batchSize: 2,
          pollTimeout: 200,
          heartbeatInterval: 0,
          limiter: { max: 100_000, duration: 150 },
        }
      );
      await worker.waitUntilReady();
      await waitFor(() => seen.length === 1);
      seen.length = 0;

      const [j1, j2, j3] = await q.addBulk([
        { name: 'w1', data: { n: 1 }, opts: { weight: 60_000 } },
        { name: 'w2', data: { n: 2 }, opts: { weight: 60_000 } },
        { name: 'w3', data: { n: 3 }, opts: { weight: 150_000 } },
      ]);
      await Promise.all([j1, j2, j3].map((j) => q.waitJobUntilFinished(j.id, null, 5000)));
      expect(seen.map((s) => s.weight)).toEqual([60_000, 60_000, 150_000]);
      expect(seen[1].at - seen[0].at).toBeGreaterThanOrEqual(105);
      expect(seen[2].at - seen[1].at).toBeGreaterThanOrEqual(105);
    } finally {
      if (worker) await worker.close(true);
      await q.disconnect();
    }
  }, 15_000);
});
