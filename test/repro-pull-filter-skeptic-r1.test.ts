import { afterEach, describe, expect, test } from 'bun:test';
import { mkdtempSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { QueueManager } from '../src/application/queueManager';
import {
  createDequeueScan,
  tryDequeueNextJob,
  type PullContext,
} from '../src/application/operations/pullStateTransition';
import { Shard } from '../src/domain/queue/shard';
import { WaiterManager } from '../src/domain/queue/waiterManager';
import { createJob, jobId } from '../src/domain/types/job';
import { createHttpServer } from '../src/infrastructure/server/http';
import { fakeBroker, SandboxedProbe, until } from './sandboxed-timers-support';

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
    writeFileSync(processor, 'export default async () => null;\n');
    cleanups.push(() => rmSync(dir, { recursive: true, force: true }));

    const { manager } = fakeBroker();
    const probe = new SandboxedProbe({
      manager,
      processor,
      autoStart: true,
      autoStartPollMs: 10,
      minWaiting: 5,
    });
    cleanups.push(() => probe.stop(true));

    const gate = probe.gateCounts();
    await probe.stopAndWatchQueue();

    await until(() => gate.calls === 1, 'first watch count');
    gate.answer(4);
    await until(() => gate.calls === 2, 'second watch count after below-threshold reply');
    expect(probe.startCalls).toBe(0);
    expect(probe.isRunning()).toBe(false);

    gate.answer(5);
    await until(() => probe.startCalls === 1, 'restart once count reaches minWaiting');
    expect(probe.isRunning()).toBe(true);
  });

  test('tryDequeueNextJob avoids float64 rounding overflow in minWaitMs boundary check', () => {
    const shard = new Shard();
    const job = createJob(jobId('precision-1'), 'prec-q', { data: {}, timestamp: 2 });
    job.runAt = 2;
    shard.getQueue('prec-q').push(job);
    shard.incrementQueued(job.id, false, job.createdAt, 'prec-q', job.runAt);

    const ctx = {
      storage: null,
      shards: [shard],
      shardLocks: [],
      processingShards: Array.from({ length: 64 }, () => new Map()),
      processingLocks: [],
      jobIndex: new Map([[job.id, { type: 'queue', shardIdx: 0, queueName: 'prec-q' }]]),
      totalPulled: { value: 0n },
      broadcast: () => {},
    } as unknown as PullContext;

    // now = 2^53, minWaitMs = 2^53 - 1, runAt = 2 => exact age = 2^53 - 2 < minWaitMs.
    // `runAt + minWaitMs > now` fails because 2 + (2^53 - 1) rounds down to 2^53 in IEEE-754.
    const scan = createDequeueScan(undefined, { minWaitMs: Number.MAX_SAFE_INTEGER });
    const result = tryDequeueNextJob(shard, 'prec-q', 2 ** 53, ctx, scan);
    expect(result.status).toBe('stop');
  });
});
