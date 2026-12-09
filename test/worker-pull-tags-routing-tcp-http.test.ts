import { afterEach, describe, expect, test } from 'bun:test';
import { mkdtempSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { Bunqueue, Queue, SandboxedWorker, Worker } from '../src/client';
import { QueueManager } from '../src/application/queueManager';
import { createTcpServer } from '../src/infrastructure/server/tcp';
import { createHttpServer } from '../src/infrastructure/server/http';

const cleanups: Array<() => Promise<void> | void> = [];

afterEach(async () => {
  while (cleanups.length > 0) {
    const fn = cleanups.pop();
    if (fn) await fn();
  }
});

describe('stateless capability/tag routing over TCP, HTTP, Worker, and Bunqueue', () => {
  test('HTTP GET /jobs?tags=... and POST /pull-batch validate and filter by tags', async () => {
    const qm = new QueueManager();
    const http = createHttpServer(qm, { port: 0 });
    cleanups.push(() => {
      http.stop();
      qm.shutdown();
    });
    const base = `http://127.0.0.1:${http.server.port}`;

    await fetch(`${base}/queues/http-tags/jobs`, {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({
        name: 'h100-eu',
        data: { gpu: 'h100' },
        tags: ['gpu:h100', 'region:eu'],
      }),
    });
    await fetch(`${base}/queues/http-tags/jobs`, {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({
        name: 'a100-us',
        data: { gpu: 'a100' },
        tags: ['gpu:a100', 'region:us'],
      }),
    });

    // Invalid tags rejected on HTTP pull-batch and GET
    const badBatch = await fetch(`${base}/queues/http-tags/jobs/pull-batch`, {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({ count: 2, tags: [''] }),
    }).then((r) => r.json() as Promise<{ ok: boolean; error?: string }>);
    expect(badBatch.ok).toBe(false);
    expect(badBatch.error).toMatch(/tags/i);

    const badGet = await fetch(`${base}/queues/http-tags/jobs?tags=gpu:h100,`).then(
      (r) => r.json() as Promise<{ ok: boolean; error?: string }>
    );
    expect(badGet.ok).toBe(false);
    expect(badGet.error).toMatch(/tags/i);

    const emptyGet = await fetch(`${base}/queues/http-tags/jobs?tags=`).then(
      (r) => r.json() as Promise<{ ok: boolean; error?: string }>
    );
    expect(emptyGet.ok).toBe(false);
    expect(emptyGet.error).toMatch(/tags/i);

    // GET /queues/http-tags/jobs?tags=gpu:h100&tags=region:eu (repeated param) pulls only h100-eu
    const pulled = await fetch(`${base}/queues/http-tags/jobs?tags=gpu:h100&tags=region:eu`).then(
      (r) => r.json() as Promise<{ ok: boolean; job?: { name?: string } | null }>
    );
    expect(pulled.ok).toBe(true);
    expect(pulled.job?.name).toBe('h100-eu');

    // POST /pull-batch with tags: ['gpu:a100'] pulls only a100-us
    const batch = await fetch(`${base}/queues/http-tags/jobs/pull-batch`, {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({ count: 5, tags: ['gpu:a100'] }),
    }).then((r) => r.json() as Promise<{ ok: boolean; jobs?: Array<{ name?: string }> }>);
    expect(batch.ok).toBe(true);
    expect(batch.jobs?.map((j) => j.name)).toEqual(['a100-us']);
  });

  test('TCP Worker, getNextJob, and Bunqueue route heterogeneous GPU workers cleanly and validate tags', async () => {
    const qm = new QueueManager();
    const tcp = createTcpServer(qm, { port: 0 });
    cleanups.push(() => {
      tcp.stop();
      qm.shutdown();
    });
    const connection = { host: '127.0.0.1', port: tcp.server.port };

    // Validation before connecting
    expect(
      () => new Worker('bad-w', async () => 'ok', { connection, embedded: false, tags: [''] })
    ).toThrow(/tags/i);
    expect(
      () =>
        new Worker('bad-w2', async () => 'ok', {
          connection,
          embedded: false,
          tags: 'gpu:h100' as unknown as string[],
        })
    ).toThrow(TypeError);
    expect(
      () => new SandboxedWorker('bad-sw', { processor: './noop.ts', connection, tags: [''] })
    ).toThrow(RangeError);

    const queue = new Queue('tcp-tags-q', {
      connection,
      embedded: false,
      autoBatch: { enabled: false },
    });
    cleanups.push(() => queue.close());
    await queue.add('h100-1', { v: 1 }, { tags: ['gpu:h100', 'region:eu'] });
    await queue.add('a100-1', { v: 2 }, { tags: ['gpu:a100', 'region:eu'] });
    await queue.add('plain-1', { v: 3 });

    const h100Done: string[] = [];
    const a100Done: string[] = [];

    const wH100 = new Worker(
      'tcp-tags-q',
      async (job) => {
        h100Done.push(job.name);
        return 'h100-ok';
      },
      { connection, embedded: false, tags: ['gpu:h100', 'region:eu'] }
    );
    cleanups.push(() => wH100.close(true));

    const bqA100 = new Bunqueue('tcp-tags-q', {
      connection,
      embedded: false,
      tags: ['gpu:a100'],
      processor: async (job) => {
        a100Done.push(job.name);
        return 'a100-ok';
      },
    });
    cleanups.push(() => bqA100.close(true));

    const deadline = Date.now() + 3_000;
    while ((h100Done.length < 1 || a100Done.length < 1) && Date.now() < deadline) {
      await Bun.sleep(25);
    }
    expect(h100Done).toEqual(['h100-1']);
    expect(a100Done).toEqual(['a100-1']);

    // Manual getNextJob with tags filter claims only matching job, then unfiltered claims plain
    await queue.add('tpu-1', { v: 4 }, { tags: ['gpu:tpu'] });
    const manualTpu = new Worker('tcp-tags-q', async () => 'ok', {
      connection,
      embedded: false,
      autorun: false,
      tags: ['gpu:tpu'],
    });
    cleanups.push(() => manualTpu.close(true));
    const tpuJob = await manualTpu.getNextJob('tok-tpu');
    expect(tpuJob?.name).toBe('tpu-1');
    expect(await manualTpu.getNextJob('tok-tpu-2')).toBeUndefined();

    const manual = new Worker('tcp-tags-q', async () => 'ok', {
      connection,
      embedded: false,
      autorun: false,
    });
    cleanups.push(() => manual.close(true));
    const remaining = await manual.getNextJob('tok-plain');
    expect(remaining?.name).toBe('plain-1');
  });

  test('SandboxedWorker forwards tags over TCP to claim only matching jobs', async () => {
    const qm = new QueueManager();
    const tcp = createTcpServer(qm, { port: 0 });
    const dir = mkdtempSync(join(tmpdir(), 'bq-sw-tags-'));
    const processor = join(dir, 'proc.ts');
    writeFileSync(processor, 'export default async (job: { name: string }) => job.name;\n');
    cleanups.push(() => {
      tcp.stop();
      qm.shutdown();
      rmSync(dir, { recursive: true, force: true });
    });
    const connection = { host: '127.0.0.1', port: tcp.server.port };
    const queue = new Queue('sw-tags-q', {
      connection,
      embedded: false,
      autoBatch: { enabled: false },
    });
    cleanups.push(() => queue.close());

    await queue.add('sw-a100', { gpu: 'a100' }, { tags: ['gpu:a100'] });
    await queue.add('sw-h100', { gpu: 'h100' }, { tags: ['gpu:h100', 'region:eu'] });

    const completed: string[] = [];
    const sw = new SandboxedWorker('sw-tags-q', {
      processor,
      connection,
      concurrency: 1,
      tags: ['gpu:h100', 'region:eu'],
    });
    sw.on('completed', (job) => completed.push(job.name));
    cleanups.push(() => sw.stop(true));
    await sw.start();

    const deadline = Date.now() + 5_000;
    while (completed.length < 1 && Date.now() < deadline) {
      await Bun.sleep(25);
    }
    expect(completed).toEqual(['sw-h100']);
    await Bun.sleep(150);
    expect(completed).toEqual(['sw-h100']);
    // Non-matching sw-a100 remains waiting for an A100 worker
    const left = await qm.pull('sw-tags-q', 0, undefined, undefined, { tags: ['gpu:a100'] });
    expect(left?.name).toBe('sw-a100');
  });
});
