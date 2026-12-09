/**
 * Real-broker E2E tests for pull predicates (`minWaitMs`, `minWaiting`, #219)
 * covering both legacy (`src/`) and compiled canonical (`dist/index.js`).
 */

import { afterAll, beforeAll, describe, expect, test } from 'bun:test';
import { type ChildProcess, spawn } from 'node:child_process';
import { mkdtempSync, rmSync } from 'node:fs';
import { connect, createServer } from 'node:net';
import { tmpdir } from 'node:os';
import { join, resolve } from 'node:path';
import { Queue as CanonicalQueue, Worker as CanonicalWorker } from '../dist/index.js';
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

function freePort(): Promise<number> {
  return new Promise((res, rej) => {
    const srv = createServer();
    srv.listen(0, '127.0.0.1', () => {
      const addr = srv.address();
      const port = typeof addr === 'object' && addr ? addr.port : 0;
      srv.close((err) => (err ? rej(err) : res(port)));
    });
    srv.on('error', rej);
  });
}

function isListening(port: number): Promise<boolean> {
  return new Promise((res) => {
    const sock = connect({ host: '127.0.0.1', port });
    const done = (ok: boolean) => {
      sock.destroy();
      res(ok);
    };
    sock.once('connect', () => done(true));
    sock.once('error', () => done(false));
    sock.setTimeout(250, () => done(false));
  });
}

describe('pull predicates real-broker E2E (legacy & compiled canonical)', () => {
  const repoRoot = resolve(import.meta.dir, '../../..');
  let dir: string;
  let port: number;
  let proc: ChildProcess;

  beforeAll(async () => {
    dir = mkdtempSync(join(tmpdir(), 'bq-ts-pull-pred-'));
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

  test('legacy Worker: minWaitMs delays claiming while fast worker claims immediately', async () => {
    const q = new Queue<{ label: string }>('legacy-minwait', { host: '127.0.0.1', port });
    const slowSeen: Array<{ label: string; at: number }> = [];
    const fastSeen: string[] = [];
    const slow = new Worker<{ label: string }, string>(
      q.name,
      async (job) => {
        slowSeen.push({ label: job.data.label, at: Date.now() });
        return 'slow';
      },
      { host: '127.0.0.1', port, minWaitMs: 350, pollTimeoutMs: 500, heartbeatIntervalS: 0 }
    );
    let fast: Worker<{ label: string }, string> | undefined;
    try {
      await slow.waitUntilReady();
      await q.add('job-a', { label: 'a' });
      await sleep(80);
      expect(slowSeen).toHaveLength(0);

      fast = new Worker<{ label: string }, string>(
        q.name,
        async (job) => {
          fastSeen.push(job.data.label);
          return 'fast';
        },
        { host: '127.0.0.1', port, pollTimeoutMs: 500, heartbeatIntervalS: 0 }
      );
      await waitFor(() => fastSeen.includes('a'));
      expect(slowSeen).toHaveLength(0);
      await fast.close();
      fast = undefined;

      const pushedAt = Date.now();
      await q.add('job-b', { label: 'b' });
      await waitFor(() => slowSeen.some((x) => x.label === 'b'));
      expect(slowSeen[0].at - pushedAt).toBeGreaterThanOrEqual(300);
    } finally {
      if (fast) await fast.close(true);
      await slow.close(true);
      q.close();
    }
  }, 15_000);

  test('legacy Worker: minWaiting gates claiming until backlog reaches threshold', async () => {
    const q = new Queue<{ n: number }>('legacy-minwaiting', { host: '127.0.0.1', port });
    const claimed: number[] = [];
    const worker = new Worker<{ n: number }, number>(
      q.name,
      async (job) => {
        claimed.push(job.data.n);
        return job.data.n;
      },
      {
        host: '127.0.0.1',
        port,
        minWaiting: 3,
        batchSize: 1,
        concurrency: 1,
        pollTimeoutMs: 300,
        heartbeatIntervalS: 0,
      }
    );
    try {
      await worker.waitUntilReady();
      await q.add('j1', { n: 1 });
      await q.add('j2', { n: 2 });
      await sleep(250);
      expect(claimed).toHaveLength(0);

      await q.add('j3', { n: 3 });
      await waitFor(() => claimed.length === 1);
      await sleep(150);
      expect(claimed).toHaveLength(1);
    } finally {
      await worker.close(true);
      q.close();
    }
  }, 15_000);

  test('canonical bunqueue-client (dist/index.js): minWaitMs and minWaiting E2E', async () => {
    const connection = { host: '127.0.0.1', port, poolSize: 1 };
    const q1 = new CanonicalQueue<{ k: string }>('canon-minwait', { embedded: false, connection });
    const slowSeen: Array<{ k: string; at: number }> = [];
    const fastSeen: string[] = [];
    const slow = new CanonicalWorker<{ k: string }, string>(
      'canon-minwait',
      async (job) => {
        slowSeen.push({ k: job.data.k, at: Date.now() });
        return 'slow';
      },
      { embedded: false, connection, minWaitMs: 350, pollTimeout: 500, heartbeatInterval: 0 }
    );
    let fast: CanonicalWorker<{ k: string }, string> | undefined;
    try {
      await slow.waitUntilReady();
      await q1.add('a', { k: 'a' });
      await sleep(80);
      expect(slowSeen).toHaveLength(0);
      fast = new CanonicalWorker<{ k: string }, string>(
        'canon-minwait',
        async (job) => {
          fastSeen.push(job.data.k);
          return 'fast';
        },
        { embedded: false, connection, pollTimeout: 500, heartbeatInterval: 0 }
      );
      await waitFor(() => fastSeen.includes('a'));
      expect(slowSeen).toHaveLength(0);
      await fast.close();
      fast = undefined;
      const pushedAt = Date.now();
      await q1.add('b', { k: 'b' });
      await waitFor(() => slowSeen.some((x) => x.k === 'b'));
      expect(slowSeen[0].at - pushedAt).toBeGreaterThanOrEqual(300);
    } finally {
      if (fast) await fast.close(true);
      await slow.close(true);
      await q1.disconnect();
    }

    const q2 = new CanonicalQueue<{ n: number }>('canon-minwaiting', {
      embedded: false,
      connection,
    });
    const claimed: number[] = [];
    const gated = new CanonicalWorker<{ n: number }, number>(
      'canon-minwaiting',
      async (job) => {
        claimed.push(job.data.n);
        return job.data.n;
      },
      {
        embedded: false,
        connection,
        minWaiting: 3,
        batchSize: 1,
        concurrency: 1,
        pollTimeout: 300,
        heartbeatInterval: 0,
      }
    );
    try {
      await gated.waitUntilReady();
      await q2.addBulk([
        { name: 'j1', data: { n: 1 } },
        { name: 'j2', data: { n: 2 } },
      ]);
      await sleep(250);
      expect(claimed).toHaveLength(0);
      await q2.add('j3', { n: 3 });
      await waitFor(() => claimed.length === 1);
      await sleep(150);
      expect(claimed).toHaveLength(1);
    } finally {
      await gated.close(true);
      await q2.disconnect();
    }
  }, 20_000);
});
