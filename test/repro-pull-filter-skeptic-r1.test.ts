import { afterEach, describe, expect, test } from 'bun:test';
import { mkdtempSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { QueueManager } from '../src/application/queueManager';
import { SandboxedWorker } from '../src/client/sandboxed';
import { WaiterManager } from '../src/domain/queue/waiterManager';
import { createHttpServer } from '../src/infrastructure/server/http';
import { createTcpServer } from '../src/infrastructure/server/tcp';
import { waitUntil } from './docs-guide-support';
import { RealTcpFaultProxy } from './support/real-tcp-fault-proxy';

const cleanups: Array<() => Promise<void> | void> = [];

afterEach(async () => {
  while (cleanups.length > 0) await cleanups.pop()!();
});

function createManager(): QueueManager {
  const qm = new QueueManager();
  cleanups.push(() => qm.shutdown());
  return qm;
}

describe('pullFilter Skeptic R1 regression tests', () => {
  test('minWaitMs pull wakes immediately on queue concurrency ACK despite queued young high-priority job', async () => {
    const qm = createManager();
    qm.setConcurrency('conc-wake-q', 1);

    const old1 = await qm.push('conc-wake-q', { data: { n: 1 }, priority: 1, delay: -2000 });
    const old2 = await qm.push('conc-wake-q', { data: { n: 2 }, priority: 1, delay: -2000 });
    const claimed1 = await qm.pull('conc-wake-q', 0);
    expect(claimed1?.id).toBe(old1.id);

    // Higher-priority young job sits ahead of old2 in the heap and sets scan.nextRunAt
    await qm.push('conc-wake-q', { data: { n: 3 }, priority: 100 });

    const pullPromise = qm.pull('conc-wake-q', 1800, undefined, undefined, { minWaitMs: 1200 });
    await Bun.sleep(30);
    const ackAt = performance.now();
    await qm.ack(old1.id, 'done');

    const claimed2 = await pullPromise;
    const wakeLatencyMs = performance.now() - ackAt;
    expect(claimed2?.id).toBe(old2.id);
    expect(wakeLatencyMs).toBeLessThan(300);
  });

  test('minWaitMs pull wakes immediately on group concurrency ACK despite another group young job', async () => {
    const qm = createManager();
    const g1a = await qm.push('grp-wake-q', { data: { g: 1, n: 1 }, groupId: 'G1', delay: -2000 });
    const g1b = await qm.push('grp-wake-q', { data: { g: 1, n: 2 }, groupId: 'G1', delay: -2000 });
    const claimed1 = await qm.pull('grp-wake-q', 0, undefined, { concurrency: 1 });
    expect(claimed1?.id).toBe(g1a.id);

    await qm.push('grp-wake-q', { data: { g: 2, n: 1 }, groupId: 'G2' });

    const pullPromise = qm.pull(
      'grp-wake-q',
      1800,
      undefined,
      { concurrency: 1 },
      { minWaitMs: 1200 }
    );
    await Bun.sleep(30);
    const ackAt = performance.now();
    await qm.ack(g1a.id, 'done');

    const claimed2 = await pullPromise;
    const wakeLatencyMs = performance.now() - ackAt;
    expect(claimed2?.id).toBe(g1b.id);
    expect(wakeLatencyMs).toBeLessThan(300);
  });

  test('minWaitMs pull wakes immediately on moveActiveToWait while a young job is queued', async () => {
    const qm = createManager();
    const mature = await qm.push('move-wake-q', { data: { kind: 'mature' }, delay: -2000 });
    const active = await qm.pull('move-wake-q', 0);
    expect(active?.id).toBe(mature.id);

    await qm.push('move-wake-q', { data: { kind: 'young' } });

    const pullPromise = qm.pull('move-wake-q', 1800, undefined, undefined, { minWaitMs: 1200 });
    await Bun.sleep(30);
    const moveAt = performance.now();
    await qm.moveActiveToWait(mature.id);

    const reclaimed = await pullPromise;
    const wakeLatencyMs = performance.now() - moveAt;
    expect(reclaimed?.id).toBe(mature.id);
    expect(wakeLatencyMs).toBeLessThan(300);
  });

  test('minWaitMs pull wakes immediately on negative-delay push while a young job is queued', async () => {
    const qm = createManager();
    await qm.push('neg-wake-q', { data: { kind: 'young' } });

    const pullPromise = qm.pull('neg-wake-q', 1800, undefined, undefined, { minWaitMs: 1200 });
    await Bun.sleep(30);
    const pushAt = performance.now();
    const backdated = await qm.push('neg-wake-q', { data: { kind: 'old' }, delay: -5000 });

    const claimed = await pullPromise;
    const wakeLatencyMs = performance.now() - pushAt;
    expect(claimed?.id).toBe(backdated.id);
    expect(wakeLatencyMs).toBeLessThan(300);
  });

  test('HTTP GET /queues/:queue/jobs rejects empty, whitespace, and non-decimal pullFilter query params', async () => {
    const qm = createManager();
    const http = createHttpServer(qm, { hostname: '127.0.0.1', port: 0 });
    const port = Number(new URL(http.server.url).port);
    cleanups.push(() => http.stop());

    const job = await qm.push('http-strict-q', { data: { keep: true } });
    const invalidQueries = [
      'minWaitMs=',
      'minWaitMs=%20',
      'minWaitMs=0x10',
      'minWaitMs=1e2',
      'minWaitMs=%2B5',
      'minWaiting=',
      'minWaiting=%20',
      'minWaiting=0x2',
      'minWaiting=1e1',
    ];

    for (const query of invalidQueries) {
      const res = (await (
        await fetch(`http://127.0.0.1:${port}/queues/http-strict-q/jobs?${query}`)
      ).json()) as { ok: boolean; error?: string };
      expect(res.ok).toBe(false);
      expect(String(res.error)).toMatch(/minWaitMs|minWaiting/);
    }

    // Invalid requests must never have claimed the queued job
    const stillQueued = await qm.pull('http-strict-q', 0);
    expect(stillQueued?.id).toBe(job.id);
  });

  test('WaiterManager cleans up queue map entries for direct callers and deferred-only wakeups', async () => {
    const wm = new WaiterManager();
    const queuesMap = (wm as unknown as { queues: Map<string, unknown> }).queues;

    for (let i = 0; i < 10; i++) {
      const q = `direct-imm-${i}`;
      wm.notify(q);
      await wm.waitForJob(q, 100);
    }
    expect(queuesMap.size).toBe(0);

    for (let i = 0; i < 10; i++) {
      const q = `direct-def-${i}`;
      wm.notify(q);
      await wm.waitForJob(q, 100, undefined, true);
    }
    expect(queuesMap.size).toBe(0);

    const epoch = wm.getNotifyEpoch();
    const deferredOnly = wm.waitForJob('ephemeral-deferred-only', 500, undefined, true, epoch);
    wm.notify('ephemeral-deferred-only');
    await deferredOnly;
    expect(queuesMap.size).toBe(0);
  });

  test('SandboxedWorker autoStart idle watch waits until count reaches minWaiting', async () => {
    const dir = mkdtempSync(join(tmpdir(), 'bunqueue-sandboxed-minwaiting-'));
    const processor = join(dir, 'processor.ts');
    writeFileSync(processor, 'export default async () => "ok";\n');
    cleanups.push(() => rmSync(dir, { recursive: true, force: true }));

    const qm = createManager();
    const server = createTcpServer(qm, { hostname: '127.0.0.1', port: 0 });
    cleanups.push(() => server.stop());

    let countCalls = 0;
    let fastEmptyPull = true;
    const proxy = new RealTcpFaultProxy({
      upstreamPort: server.server.port,
      onRequest: (cmd) => {
        if (cmd === 'GetJobCounts') {
          countCalls++;
          return 'forward';
        }
        if ((cmd === 'PULL' || cmd === 'PULLB') && fastEmptyPull) {
          return { reply: { ok: true, job: null } };
        }
        return 'forward';
      },
    });
    cleanups.push(() => proxy.stop());

    const worker = new SandboxedWorker('sandboxed-minwaiting', {
      processor,
      connection: { host: '127.0.0.1', port: proxy.port, poolSize: 1, pingInterval: 0 },
      idleTimeout: 30,
      autoStart: true,
      autoStartPollMs: 15,
      minWaiting: 5,
      heartbeatInterval: 0,
      skipStalledCheck: true,
    });
    cleanups.push(() => worker.stop(true));

    let completed = 0;
    worker.on('completed', () => completed++);

    await worker.start();
    await waitUntil(() => !worker.isRunning(), 'initial idle stop into watch', 3_000);
    fastEmptyPull = false;

    for (let i = 0; i < 4; i++) {
      await qm.push('sandboxed-minwaiting', { data: { i } });
    }
    const countsAfterFour = countCalls;
    await waitUntil(
      () => countCalls >= countsAfterFour + 3,
      'watch counts below minWaiting',
      3_000
    );
    expect(worker.isRunning()).toBe(false);
    expect(completed).toBe(0);

    await qm.push('sandboxed-minwaiting', { data: { i: 4 } });
    await waitUntil(() => worker.isRunning(), 'restart once count reaches minWaiting', 5_000);
    await waitUntil(
      () => completed === 1,
      'first eligible job to complete once minWaiting reached',
      5_000
    );
    expect(worker.isRunning()).toBe(true);
    expect(qm.getQueueJobCounts('sandboxed-minwaiting').waiting).toBe(4);
  });

  test('QueueManager pull avoids float64 rounding overflow in minWaitMs boundary check', async () => {
    const qm = createManager();
    const realDateNow = Date.now;
    try {
      Date.now = () => 2;
      const job = await qm.push('prec-q', { data: {} });

      // now = 2^53, minWaitMs = 2^53 - 1, runAt = 2 => exact age = 2^53 - 2 < minWaitMs.
      // `runAt + minWaitMs > now` fails because 2 + (2^53 - 1) rounds down to 2^53 in IEEE-754.
      Date.now = () => 2 ** 53;
      const blocked = await qm.pull('prec-q', 0, undefined, undefined, {
        minWaitMs: Number.MAX_SAFE_INTEGER,
      });
      expect(blocked).toBeNull();

      // At minWaitMs = 2^53 - 2, exact age equals minWaitMs so the job is eligible.
      const eligible = await qm.pull('prec-q', 0, undefined, undefined, {
        minWaitMs: Number.MAX_SAFE_INTEGER - 1,
      });
      expect(eligible?.id).toBe(job.id);
    } finally {
      Date.now = realDateNow;
    }
  });
});
