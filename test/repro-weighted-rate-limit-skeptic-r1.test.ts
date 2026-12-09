import { afterEach, describe, expect, test } from 'bun:test';
import { Queue, Worker } from '../src/client';
import { assembleWorkerBatch } from '../src/client/worker/runtime/batchAssembly';
import type { WorkerDelivery } from '../src/client/worker/runtime/state';
import { buildBulkWireJob, buildPushPayload } from '../src/client/queue/operations/add/payload';
import { WorkerRateLimiter } from '../src/client/worker/workerRateLimiter';
import { RateLimiter } from '../src/domain/types/queue';
import { LimiterManager } from '../src/domain/queue/limiterManager';
import { createTcpServer } from '../src/infrastructure/server/tcp';
import { QueueManager } from '../src/application/queueManager';
import { RateGate } from '../sdk/typescript/src/bunqueue/rate-gate';

const cleanups: Array<() => Promise<void> | void> = [];

afterEach(async () => {
  while (cleanups.length > 0) {
    const fn = cleanups.pop();
    if (fn) await fn();
  }
});

describe('Weighted rate limiting Pre-Commit Skeptic R1 regressions', () => {
  test('SEVERE #2: native batch minSize > 1 with timeout 0 and 5000 does not deadlock or stall on weight-capped / oversize jobs', async () => {
    const qm = new QueueManager();
    const server = createTcpServer(qm, { port: 0 });
    cleanups.push(async () => {
      server.stop();
      qm.shutdown();
    });
    const connection = { host: '127.0.0.1', port: server.server.port };
    const queueName = `skeptic-batch-deadlock-${Date.now()}`;
    const queue = new Queue(queueName, { connection, autoBatch: { enabled: false } });
    cleanups.push(() => queue.close());

    // Two weight-60k jobs cannot pair inside max=100k; one oversize 150k job cannot pair at all.
    await queue.add('heavy-a', { idx: 1 }, { weight: 60_000 });
    await queue.add('heavy-b', { idx: 2 }, { weight: 60_000 });
    await queue.add('oversize', { idx: 3 }, { weight: 150_000 });

    const seenBatches: number[][] = [];
    const worker = new Worker<{ idx: number }>(
      queueName,
      async (job) => {
        seenBatches.push([job.data.idx]);
        return { ok: true };
      },
      {
        connection,
        concurrency: 2,
        limiter: { max: 100_000, duration: 150 },
        batch: { size: 4, minSize: 2, timeout: 0 },
      }
    );
    cleanups.push(() => worker.close(true));

    const deadline = Date.now() + 3_000;
    while (seenBatches.length < 3 && Date.now() < deadline) {
      await Bun.sleep(25);
    }
    expect(seenBatches.length).toBe(3);

    // Also verify timeout: 5000 does NOT wait 5s when batch is already weight-capped
    const q2Name = `skeptic-batch-timeout-${Date.now()}`;
    const q2 = new Queue(q2Name, { connection, autoBatch: { enabled: false } });
    cleanups.push(() => q2.close());
    await q2.add('oversize-fast', { idx: 99 }, { weight: 150_000 });

    let completedAt = 0;
    const startMs = performance.now();
    const w2 = new Worker<{ idx: number }>(
      q2Name,
      async () => {
        completedAt = performance.now() - startMs;
        return 'ok';
      },
      {
        connection,
        concurrency: 1,
        limiter: { max: 100_000, duration: 200 },
        batch: { size: 4, minSize: 2, timeout: 5_000 },
      }
    );
    cleanups.push(() => w2.close(true));

    const d2 = Date.now() + 2_000;
    while (completedAt === 0 && Date.now() < d2) {
      await Bun.sleep(20);
    }
    expect(completedAt).toBeGreaterThan(0);
    expect(completedAt).toBeLessThan(1_500);
  });

  test('MEDIUM #4: RateLimiter and LimiterManager accept deterministic now so acquire and retryAfter never drift', () => {
    const rl = new RateLimiter(10, 10);
    const t0 = Date.now();
    expect(rl.tryAcquire(10, t0)).toBe(true);
    // At the same instant t0, acquiring 5 must fail and getTtl(..., t0) must be strictly > 0
    expect(rl.tryAcquire(5, t0)).toBe(false);
    expect(rl.getTtl(undefined, 5, t0)).toBeGreaterThan(0);

    const lm = new LimiterManager();
    lm.setRateLimit('q-now', 10, 1000);
    expect(lm.tryAcquireRateLimit('q-now', 10, t0)).toBe(true);
    expect(lm.tryAcquireRateLimit('q-now', 5, t0)).toBe(false);
    expect(lm.getRateLimitRetryAfter('q-now', 5, t0)).toBeGreaterThan(0);
  });

  test('MEDIUM #5: buildPushPayload and buildBulkWireJob omit weight when weight is null', () => {
    const pushPayload = buildPushPayload(
      'q-null',
      'n',
      {},
      {
        weight: null as unknown as number,
      }
    );
    const bulkPayload = buildBulkWireJob(
      'n',
      {},
      {
        weight: null as unknown as number,
      }
    );
    expect('weight' in pushPayload).toBe(false);
    expect('weight' in bulkPayload).toBe(false);
  });

  test('MEDIUM #6: legacy TS RateGate refuses admission when max <= 0 instead of oversize bypass', async () => {
    const gate = new RateGate({ max: 0, duration: 500 });
    const ac = new AbortController();
    setTimeout(() => ac.abort(), 80);
    await expect(gate.acquire('g', ac.signal, 1)).rejects.toThrow(/cancelled/i);
    gate.destroy();
  });

  test('MEDIUM #7: WorkerRateLimiter normalizes Infinity, NaN, and fractional costs without NaN corruption', () => {
    const limiter = new WorkerRateLimiter({ max: 10, duration: 50 });
    expect(limiter.tryAcquire(Number.POSITIVE_INFINITY)).toBe(true);
    expect(limiter.getAvailableSlots()).toBe(9);
    limiter.recordJobForLimiter(Number.NaN);
    expect(limiter.getAvailableSlots()).toBe(8);
    expect(limiter.tryAcquire(2.7)).toBe(true);
    expect(limiter.getAvailableSlots()).toBe(6);
    expect(Number.isFinite(limiter.getTimeUntilNextSlot(10))).toBe(true);
  });

  test('R2 SEVERE #1: exact-budget multi-job batch (batchCost === rateMax) below minSize completes promptly at timeout 0 and 5000', async () => {
    const qm = new QueueManager();
    const server = createTcpServer(qm, { port: 0 });
    cleanups.push(async () => {
      server.stop();
      qm.shutdown();
    });
    const connection = { host: '127.0.0.1', port: server.server.port };

    for (const timeout of [0, 5_000]) {
      const queueName = `skeptic-r2-exact-${timeout}-${Date.now()}`;
      const queue = new Queue(queueName, { connection, autoBatch: { enabled: false } });
      cleanups.push(() => queue.close());
      await queue.add('a', { idx: 1 }, { weight: 60 });
      await queue.add('b', { idx: 2 }, { weight: 40 });

      const seen: number[] = [];
      const startMs = performance.now();
      const worker = new Worker<{ idx: number }>(
        queueName,
        async (job) => {
          for (const member of job.getBatch?.() ?? [job]) {
            seen.push(member.data.idx);
          }
          return 'ok';
        },
        {
          connection,
          concurrency: 1,
          limiter: { max: 100, duration: 150 },
          batch: { size: 4, minSize: 3, timeout },
        }
      );
      cleanups.push(() => worker.close(true));

      const deadline = Date.now() + 1_200;
      while (seen.length < 2 && Date.now() < deadline) {
        await Bun.sleep(20);
      }
      expect(seen).toHaveLength(2);
      expect(performance.now() - startMs).toBeLessThan(1_200);
    }
  });

  test('R2 MEDIUM #2: assembleWorkerBatch skips incompatible groupAffinity candidates before checking rate budget', () => {
    const mk = (id: string, groupId: string, weight: number): WorkerDelivery =>
      ({
        job: { id, groupId, weight } as unknown as WorkerDelivery['job'],
        token: null,
        generation: 1,
      }) as WorkerDelivery;
    const buffer: WorkerDelivery[] = [mk('b1', 'B', 80), mk('a2', 'A', 30)];
    const requeued: string[] = [];
    const result = assembleWorkerBatch({
      first: mk('a1', 'A', 60),
      maxBatchSize: 4,
      rateMax: 100,
      groupAffinity: true,
      groupLimiter: null,
      getBufferedJob: () => buffer.shift() ?? null,
      requeueItem: (item) => requeued.push(String(item.job.id)),
    });
    expect(result.deliveries.map((d) => String(d.job.id))).toEqual(['a1', 'a2']);
    expect(result.batchCost).toBe(90);
    expect(result.weightCapped).toBe(false);
    expect(requeued).toEqual(['b1']);
  });
});
