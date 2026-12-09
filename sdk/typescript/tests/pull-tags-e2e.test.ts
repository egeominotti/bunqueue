/**
 * Real-broker E2E tests for capability/tag routing (`tags`) covering both
 * legacy (`src/`) and compiled canonical (`dist/index.js`).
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

describe('pull tags routing real-broker E2E (legacy & compiled canonical)', () => {
  const repoRoot = resolve(import.meta.dir, '../../..');
  let dir: string;
  let port: number;
  let proc: ChildProcess;

  beforeAll(async () => {
    dir = mkdtempSync(join(tmpdir(), 'bq-ts-pull-tags-'));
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

  test('legacy Worker: ALL (@>) tag containment and empty tags catch-all routing', async () => {
    const q = new Queue<{ label: string }>('legacy-tags-route', { host: '127.0.0.1', port });
    const h100Seen: string[] = [];
    const a100Seen: string[] = [];
    const anySeen: string[] = [];

    const h100 = new Worker<{ label: string }, string>(
      q.name,
      async (job) => {
        h100Seen.push(job.data.label);
        return 'h100';
      },
      {
        host: '127.0.0.1',
        port,
        tags: ['gpu:h100', 'region:eu', 'gpu:h100'],
        pollTimeoutMs: 300,
        heartbeatIntervalS: 0,
      }
    );
    const a100 = new Worker<{ label: string }, string>(
      q.name,
      async (job) => {
        a100Seen.push(job.data.label);
        return 'a100';
      },
      { host: '127.0.0.1', port, tags: ['gpu:a100'], pollTimeoutMs: 300, heartbeatIntervalS: 0 }
    );
    let catchAll: Worker<{ label: string }, string> | undefined;
    try {
      await Promise.all([h100.waitUntilReady(), a100.waitUntilReady()]);
      await q.add('j-h100-eu', { label: 'h100-eu' }, { tags: ['gpu:h100', 'region:eu', 'llama3'] });
      await q.add('j-h100-us', { label: 'h100-us' }, { tags: ['gpu:h100', 'region:us'] });
      await q.add('j-a100-eu', { label: 'a100-eu' }, { tags: ['gpu:a100', 'region:eu'] });
      await q.add('j-plain', { label: 'plain' });

      await waitFor(() => h100Seen.includes('h100-eu') && a100Seen.includes('a100-eu'));
      await sleep(150);
      expect(h100Seen).toEqual(['h100-eu']);
      expect(a100Seen).toEqual(['a100-eu']);

      await Promise.all([h100.close(), a100.close()]);

      catchAll = new Worker<{ label: string }, string>(
        q.name,
        async (job) => {
          anySeen.push(job.data.label);
          return 'any';
        },
        { host: '127.0.0.1', port, tags: [], pollTimeoutMs: 300, heartbeatIntervalS: 0 }
      );
      await waitFor(() => anySeen.length === 2);
      expect(anySeen.sort()).toEqual(['h100-us', 'plain']);
    } finally {
      if (catchAll) await catchAll.close(true);
      await Promise.all([h100.close(true), a100.close(true)]);
      q.close();
    }
  }, 15_000);

  test('legacy Bunqueue: forwards tags to internal worker', async () => {
    const seen: string[] = [];
    const app = new Bunqueue<{ label: string }, string>('legacy-simple-tags', {
      connection: { host: '127.0.0.1', port },
      pollTimeout: 300,
      heartbeatInterval: 0,
      tags: ['tier:gpu'],
      processor: async (job) => {
        seen.push(job.data.label);
        return 'ok';
      },
    });
    try {
      await app.worker.waitUntilReady();
      await app.add('cpu-job', { label: 'cpu' }, { tags: ['tier:cpu'] });
      await app.add('gpu-job', { label: 'gpu' }, { tags: ['tier:gpu', 'region:eu'] });
      await waitFor(() => seen.includes('gpu'));
      await sleep(150);
      expect(seen).toEqual(['gpu']);
    } finally {
      await app.close(true);
    }
  }, 15_000);

  test('canonical bunqueue-client (dist/index.js): tags routing + minWaiting composition', async () => {
    const connection = { host: '127.0.0.1', port, poolSize: 1 };
    const q = new CanonicalQueue<{ label: string }>('canon-tags-e2e', {
      embedded: false,
      connection,
    });
    const euSeen: string[] = [];
    const euWorker = new CanonicalWorker<{ label: string }, string>(
      'canon-tags-e2e',
      async (job) => {
        euSeen.push(job.data.label);
        return 'eu';
      },
      {
        embedded: false,
        connection,
        tags: ['region:eu', 'gpu:h100'],
        minWaiting: 2,
        batchSize: 1,
        concurrency: 1,
        pollTimeout: 300,
        heartbeatInterval: 0,
      }
    );
    try {
      await euWorker.waitUntilReady();
      await q.add('us-1', { label: 'us-1' }, { tags: ['region:us', 'gpu:h100'] });
      await q.add('us-2', { label: 'us-2' }, { tags: ['region:us', 'gpu:h100'] });
      await q.add('eu-1', { label: 'eu-1' }, { tags: ['region:eu', 'gpu:h100'] });
      await sleep(250);
      expect(euSeen).toEqual([]);

      await q.add('eu-2', { label: 'eu-2' }, { tags: ['region:eu', 'gpu:h100', 'llama3'] });
      await waitFor(() => euSeen.length === 1);
      await sleep(150);
      expect(euSeen).toEqual(['eu-1']);
    } finally {
      await euWorker.close(true);
      await q.disconnect();
    }
  }, 15_000);
});
