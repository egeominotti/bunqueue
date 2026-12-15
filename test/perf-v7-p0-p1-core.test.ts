/**
 * Regression tests for Track A1 profiling fixes:
 * - P0-1: ConcurrencyPool multi-worker scalar pull water-filling fair share
 * - P1-1: CompactJob groupFifoOrder stored in WeakMap (zero Butterfly spillover)
 * - P1-3: Deno --allow-sys guards on hostname() and process.getuid()
 */
import { afterEach, describe, expect, test } from 'bun:test';
import * as jsc from 'bun:jsc';
import { existsSync, readFileSync } from 'node:fs';
import { resolve } from 'node:path';
import {
  buildRegisterCommand,
  resolveHostname as sdkResolveHostname,
  safeHostname as sdkSafeHostname,
} from '../sdk/typescript/src/worker-types';
import { createWorkerId } from '../sdk/typescript/src/worker-retry';
import { ConcurrencyPool, Queue, Worker, closeAllSharedPools } from '../src/client';
import { resolveProcessUid } from '../src/client/sandboxed/wrapper';
import { computeFairShareTarget } from '../src/client/worker/poolFairShare';
import { WorkerPoolLease, releasePoolLeases } from '../src/client/worker/poolLease';
import { cloneJob } from '../src/domain/job/compactJob';
import { createCompactJob } from '../src/domain/job/create';
import {
  copyGroupFifoOrder,
  getGroupFifoOrder,
  restoreGroupFifoOrder,
  setGroupFifoOrder,
} from '../src/domain/job/groupFifoOrder';
import { jobId } from '../src/domain/types/job';
import { resolveHostname, safeHostname } from '../src/shared/hostname';
import { type CoreE2eHarness, closeHarness, startHarness, waitUntil } from './docs-guide-support';
import { RealTcpFaultProxy } from './support/real-tcp-fault-proxy';

const NULL_BUTTERFLY = /with butterfly (?:0x0|\(nil\))/;
const jscDescribe = (jsc as unknown as { describe: (value: unknown) => string }).describe;

let harness: CoreE2eHarness | null = null;
let proxy: RealTcpFaultProxy | null = null;
const extraWorkers: Array<Worker<unknown, unknown>> = [];
const extraQueues: Array<Queue<unknown, unknown>> = [];

afterEach(async () => {
  for (const w of extraWorkers.splice(0)) {
    await w.close(true).catch(() => undefined);
  }
  for (const q of extraQueues.splice(0)) {
    await q.disconnect().catch(() => undefined);
  }
  if (proxy) {
    proxy.stop();
    proxy = null;
  }
  closeAllSharedPools();
  await closeHarness(harness);
  harness = null;
});

function summarizeWireBatches(
  commands: ReadonlyArray<{ cmd: string; payload: Record<string, unknown> }>,
  queueFilter?: string
) {
  const pullHist = new Map<number, number>();
  const ackHist = new Map<number, number>();
  let totalPulledSlots = 0;
  let batchedPulledSlots = 0;
  let totalAckJobs = 0;
  let batchedAckJobs = 0;
  let maxPullCount = 0;
  let maxAckBatch = 0;

  for (const { cmd, payload } of commands) {
    if (cmd === 'PULL' || cmd === 'PULLB') {
      if (queueFilter && payload.queue !== queueFilter) continue;
      const count = cmd === 'PULL' ? 1 : Number(payload.count ?? 1);
      pullHist.set(count, (pullHist.get(count) ?? 0) + 1);
      totalPulledSlots += count;
      if (count >= 2) batchedPulledSlots += count;
      if (count > maxPullCount) maxPullCount = count;
    } else if (cmd === 'ACK' || cmd === 'ACKB') {
      const size = cmd === 'ACK' ? 1 : Array.isArray(payload.ids) ? payload.ids.length : 1;
      ackHist.set(size, (ackHist.get(size) ?? 0) + 1);
      totalAckJobs += size;
      if (size >= 2) batchedAckJobs += size;
      if (size > maxAckBatch) maxAckBatch = size;
    }
  }

  return {
    pullHist: Object.fromEntries([...pullHist.entries()].sort((a, b) => a[0] - b[0])),
    ackHist: Object.fromEntries([...ackHist.entries()].sort((a, b) => a[0] - b[0])),
    totalAckJobs,
    batchedAckJobs,
    batchedAckRatio: totalAckJobs > 0 ? batchedAckJobs / totalAckJobs : 0,
    batchedPullRatio: totalPulledSlots > 0 ? batchedPulledSlots / totalPulledSlots : 0,
    maxPullCount,
    maxAckBatch,
  };
}

describe('P0-1: ConcurrencyPool multi-worker scalar pull fair-share', () => {
  test('4 workers (conc=8, batchSize=10) sharing ConcurrencyPool({ max: 8 }) avoid count=1 collapse across 2000 jobs', async () => {
    harness = await startHarness('perf-p0-1-four-workers', 'tcp');
    const upstream = harness.connection();
    proxy = new RealTcpFaultProxy({ upstreamPort: upstream.port });
    const proxiedConn = { host: '127.0.0.1', port: proxy.port, poolSize: 1 };

    const pool = new ConcurrencyPool({ max: 8 });
    expect(jscDescribe(pool)).toMatch(NULL_BUTTERFLY);

    const queueNames = [0, 1, 2, 3].map((i) => harness!.unique(`p0-1-q${i}`));
    const queues = queueNames.map((name) => {
      const q = new Queue<{ i: number }>(name, {
        embedded: false,
        connection: upstream,
        autoBatch: { enabled: false },
      });
      extraQueues.push(q as Queue<unknown, unknown>);
      return q;
    });

    const JOBS_PER_QUEUE = 500;
    const TOTAL_JOBS = JOBS_PER_QUEUE * queues.length;
    await Promise.all(
      queues.map((q, qIdx) =>
        q.addBulk(
          Array.from({ length: JOBS_PER_QUEUE }, (_, i) => ({
            name: 'work',
            data: { i: qIdx * JOBS_PER_QUEUE + i },
          }))
        )
      )
    );

    let completed = 0;
    let inFlight = 0;
    let peakActive = 0;
    const errors: Error[] = [];
    const startedAt = performance.now();

    const workers = queueNames.map((name) => {
      const w = new Worker<{ i: number }, number>(
        name,
        async (job) => {
          inFlight++;
          if (inFlight > peakActive) peakActive = inFlight;
          expect(pool.active).toBeLessThanOrEqual(8);
          inFlight--;
          completed++;
          return job.data.i;
        },
        {
          embedded: false,
          connection: proxiedConn,
          concurrency: 8,
          batchSize: 10,
          drainDelay: 20,
          skipStalledCheck: true,
          concurrencyPool: pool,
        }
      );
      w.on('error', (err) => errors.push(err));
      extraWorkers.push(w as Worker<unknown, unknown>);
      return w;
    });

    await waitUntil(() => completed === TOTAL_JOBS, 'all 2000 jobs completed', 25_000);
    const elapsedMs = performance.now() - startedAt;
    await waitUntil(() => pool.active === 0 && pool.waiting === 0, 'pool idle', 5_000);

    const stats = summarizeWireBatches(proxy.commands);
    const throughput = Math.round((TOTAL_JOBS / elapsedMs) * 1000);
    console.log(
      `[P0-1 4-worker] ${TOTAL_JOBS} jobs in ${elapsedMs.toFixed(1)}ms (${throughput}/s) | ` +
        `batchedPull=${(stats.batchedPullRatio * 100).toFixed(1)}% | ` +
        `batchedAck=${(stats.batchedAckRatio * 100).toFixed(1)}% | ` +
        `pullHist=${JSON.stringify(stats.pullHist)} | ackHist=${JSON.stringify(stats.ackHist)}`
    );

    await Promise.all(workers.map((w) => w.close()));
    expect(errors).toEqual([]);
    expect(peakActive).toBeLessThanOrEqual(8);
    expect(pool.active).toBe(0);
    expect(pool.waiting).toBe(0);
    expect(completed).toBe(TOTAL_JOBS);
    expect(stats.totalAckJobs).toBe(TOTAL_JOBS);
    expect(stats.batchedPullRatio).toBeGreaterThanOrEqual(0.8);
    expect(stats.batchedAckRatio).toBeGreaterThanOrEqual(0.8);
  }, 30_000);

  test('single busy worker + 3 empty workers on pool.max=8 scales up to count=8 pulls', async () => {
    harness = await startHarness('perf-p0-1-single-busy', 'tcp');
    const upstream = harness.connection();
    proxy = new RealTcpFaultProxy({ upstreamPort: upstream.port });
    const proxiedConn = { host: '127.0.0.1', port: proxy.port, poolSize: 1 };

    const pool = new ConcurrencyPool({ max: 8 });
    const queueNames = [0, 1, 2, 3].map((i) => harness!.unique(`p0-1-busy-${i}`));
    const busyQueue = new Queue<{ i: number }>(queueNames[0], {
      embedded: false,
      connection: upstream,
      autoBatch: { enabled: false },
    });
    extraQueues.push(busyQueue as Queue<unknown, unknown>);

    const TOTAL_JOBS = 160;
    await busyQueue.addBulk(
      Array.from({ length: TOTAL_JOBS }, (_, i) => ({ name: 'work', data: { i } }))
    );

    let completed = 0;
    let peakActive = 0;
    let inFlight = 0;
    const errors: Error[] = [];

    const workers = queueNames.map((name) => {
      const w = new Worker<{ i: number }, number>(
        name,
        async (job) => {
          inFlight++;
          if (inFlight > peakActive) peakActive = inFlight;
          await Bun.sleep(2);
          inFlight--;
          completed++;
          return job.data.i;
        },
        {
          embedded: false,
          connection: proxiedConn,
          concurrency: 8,
          batchSize: 10,
          drainDelay: 120,
          skipStalledCheck: true,
          concurrencyPool: pool,
        }
      );
      w.on('error', (err) => errors.push(err));
      extraWorkers.push(w as Worker<unknown, unknown>);
      return w;
    });

    await waitUntil(() => completed === TOTAL_JOBS, 'all 160 busy-queue jobs completed', 15_000);
    await waitUntil(() => pool.active === 0 && pool.waiting === 0, 'pool idle', 5_000);
    await Promise.all(workers.map((w) => w.close()));

    const stats = summarizeWireBatches(proxy.commands, queueNames[0]);
    expect(errors).toEqual([]);
    expect(peakActive).toBe(8);
    expect(stats.maxPullCount).toBe(8);
    expect(pool.active).toBe(0);
    expect(pool.waiting).toBe(0);
  }, 20_000);

  test('unequal concurrency (W0 conc=1, W1 conc=8) on pool.max=8 utilizes all 8 slots (W0=1, W1=7)', async () => {
    harness = await startHarness('perf-p0-1-unequal', 'tcp');
    const upstream = harness.connection();
    proxy = new RealTcpFaultProxy({ upstreamPort: upstream.port });
    const proxiedConn = { host: '127.0.0.1', port: proxy.port, poolSize: 1 };

    const pool = new ConcurrencyPool({ max: 8 });
    const q0Name = harness.unique('p0-1-uneq-0');
    const q1Name = harness.unique('p0-1-uneq-1');
    const q0 = new Queue<{ i: number }>(q0Name, {
      embedded: false,
      connection: upstream,
      autoBatch: { enabled: false },
    });
    const q1 = new Queue<{ i: number }>(q1Name, {
      embedded: false,
      connection: upstream,
      autoBatch: { enabled: false },
    });
    extraQueues.push(q0 as Queue<unknown, unknown>, q1 as Queue<unknown, unknown>);

    await q0.addBulk(Array.from({ length: 16 }, (_, i) => ({ name: 'slow', data: { i } })));
    await q1.addBulk(Array.from({ length: 140 }, (_, i) => ({ name: 'fast', data: { i } })));

    let done0 = 0;
    let done1 = 0;
    let active0 = 0;
    let active1 = 0;
    let peak0 = 0;
    let peak1 = 0;
    let peakTotal = 0;
    const errors: Error[] = [];

    const w0 = new Worker<{ i: number }, number>(
      q0Name,
      async (job) => {
        active0++;
        peak0 = Math.max(peak0, active0);
        peakTotal = Math.max(peakTotal, active0 + active1);
        await Bun.sleep(20);
        active0--;
        done0++;
        return job.data.i;
      },
      {
        embedded: false,
        connection: proxiedConn,
        concurrency: 1,
        batchSize: 10,
        drainDelay: 25,
        skipStalledCheck: true,
        concurrencyPool: pool,
      }
    );
    const w1 = new Worker<{ i: number }, number>(
      q1Name,
      async (job) => {
        active1++;
        peak1 = Math.max(peak1, active1);
        peakTotal = Math.max(peakTotal, active0 + active1);
        await Bun.sleep(20);
        active1--;
        done1++;
        return job.data.i;
      },
      {
        embedded: false,
        connection: proxiedConn,
        concurrency: 8,
        batchSize: 10,
        drainDelay: 25,
        skipStalledCheck: true,
        concurrencyPool: pool,
      }
    );
    w0.on('error', (err) => errors.push(err));
    w1.on('error', (err) => errors.push(err));
    extraWorkers.push(w0 as Worker<unknown, unknown>, w1 as Worker<unknown, unknown>);

    await waitUntil(() => done0 === 16 && done1 === 140, 'unequal concurrency drained', 15_000);
    await waitUntil(() => pool.active === 0 && pool.waiting === 0, 'pool idle', 5_000);
    await Promise.all([w0.close(), w1.close()]);

    const q1Stats = summarizeWireBatches(proxy.commands, q1Name);
    expect(errors).toEqual([]);
    expect(peak0).toBe(1);
    expect(peak1).toBeGreaterThanOrEqual(7);
    expect(peakTotal).toBe(8);
    expect(q1Stats.maxPullCount).toBeGreaterThanOrEqual(7);
    expect(pool.active).toBe(0);
    expect(pool.waiting).toBe(0);
  }, 20_000);

  test('water-filling fair share math, deferred sentinel, peer-idle wake, and scale-down wake', () => {
    const pool = new ConcurrencyPool({ max: 8 });
    let wakesA = 0;
    let wakesB = 0;
    const leaseA = new WorkerPoolLease(pool, 8, () => {
      wakesA++;
    });
    const leaseB = new WorkerPoolLease(pool, 8, () => {
      wakesB++;
    });
    const leaseC = new WorkerPoolLease(pool, 8);

    // 3 equal workers sharing max=8 -> deterministic [3, 3, 2]
    leaseA.markContending();
    leaseB.markContending();
    leaseC.markContending();
    expect(computeFairShareTarget(pool, leaseA, 8, 8)).toBe(3);
    expect(computeFairShareTarget(pool, leaseB, 8, 8)).toBe(3);
    expect(computeFairShareTarget(pool, leaseC, 8, 8)).toBe(2);

    // Unequal + Infinity caps: C caps at 1, B caps at Infinity -> A=3 or 4? Wait: A=8, B=Inf, C=1
    leaseC.setWorkerCap(1);
    leaseB.setWorkerCap(Number.POSITIVE_INFINITY);
    expect(computeFairShareTarget(pool, leaseC, 8, 1)).toBe(1);
    expect(
      computeFairShareTarget(pool, leaseA, 8, 8) +
        computeFairShareTarget(pool, leaseB, 8, Number.POSITIVE_INFINITY)
    ).toBe(7);

    // LeaseA acquires its share (4) -> next pull while active returns { kind: 'deferred' } without queuing a waiter
    leaseC.markIdle();
    leaseB.setWorkerCap(8);
    const leasesA = leaseA.acquireScalarForPull(8, 8);
    expect(Array.isArray(leasesA)).toBe(true);
    expect((leasesA as Array<() => void>).length).toBe(4);
    expect(pool.active).toBe(4);
    expect(pool.waiting).toBe(0);
    expect(leaseA.acquireScalarForPull(4, 8)).toEqual({ kind: 'deferred' });
    expect(pool.waiting).toBe(0);

    // Peer B scaling down wakes deferred peer A immediately
    leaseB.setWorkerCap(2);
    expect(wakesA).toBe(1);
    const extraA = leaseA.acquireScalarForPull(4, 8);
    expect(Array.isArray(extraA)).toBe(true);
    expect((extraA as Array<() => void>).length).toBe(2);
    expect(leaseA.acquireScalarForPull(2, 8)).toEqual({ kind: 'deferred' });

    // Peer B going idle wakes deferred peer A immediately again
    leaseB.markIdle();
    expect(wakesA).toBe(2);
    expect(wakesB).toBe(0);

    // Clean up all held leases
    releasePoolLeases(leasesA as Array<() => void>);
    releasePoolLeases(extraA as Array<() => void>);
    leaseA.releaseAllLive();
    leaseB.releaseAllLive();
    leaseC.releaseAllLive();
    expect(pool.active).toBe(0);
    expect(pool.waiting).toBe(0);
  });

  test('worker.rateLimit(ms) yields fair-share contention so sibling worker uses 100% of pool.max', async () => {
    harness = await startHarness('perf-p0-1-rate-limit-manual', 'embedded');
    const pool = new ConcurrencyPool({ max: 4 });
    const qAName = harness.unique('p0-1-rl-a');
    const qBName = harness.unique('p0-1-rl-b');
    const qA = new Queue<{ kind: string }>(qAName, { embedded: true });
    const qB = new Queue<{ i: number }>(qBName, { embedded: true });
    extraQueues.push(qA as Queue<unknown, unknown>, qB as Queue<unknown, unknown>);

    let aDone = 0;
    let bDone = 0;
    let bActive = 0;
    let bPeakActive = 0;
    const errors: Error[] = [];

    const workerA = new Worker<{ kind: string }, string>(
      qAName,
      async (job) => {
        if (job.data.kind === 'trigger-rl') {
          workerA.rateLimit(1500);
        }
        aDone++;
        return job.data.kind;
      },
      {
        embedded: true,
        concurrency: 4,
        batchSize: 4,
        drainDelay: 20,
        skipStalledCheck: true,
        concurrencyPool: pool,
      }
    );
    const workerB = new Worker<{ i: number }, number>(
      qBName,
      async (job) => {
        bActive++;
        if (bActive > bPeakActive) bPeakActive = bActive;
        await Bun.sleep(120);
        bActive--;
        bDone++;
        return job.data.i;
      },
      {
        embedded: true,
        concurrency: 4,
        batchSize: 4,
        drainDelay: 20,
        skipStalledCheck: true,
        concurrencyPool: pool,
      }
    );
    workerA.on('error', (err) => errors.push(err));
    workerB.on('error', (err) => errors.push(err));
    extraWorkers.push(workerA as Worker<unknown, unknown>, workerB as Worker<unknown, unknown>);

    // Enqueue 1 job that calls workerA.rateLimit(1500) before Worker A can issue an empty follow-up pull;
    // then add a waiting job on queue-a so queue-a stays non-empty while Worker A is rate-limited.
    await qA.add('trigger-rl', { kind: 'trigger-rl' });
    await waitUntil(
      () => aDone === 1 && pool.active === 0,
      'workerA rate-limit trigger settled',
      5_000
    );
    await qA.add('queued', { kind: 'queued' });
    await Bun.sleep(25);

    // Enqueue 4 slow jobs on queue-b while Worker A is rate-limited.
    await qB.addBulk(Array.from({ length: 4 }, (_, i) => ({ name: 'work', data: { i } })));
    await waitUntil(() => bDone === 4, 'all 4 workerB jobs completed', 5_000);

    await Promise.all([workerA.close(), workerB.close()]);
    expect(errors).toEqual([]);
    expect(bPeakActive).toBe(4);
    expect(pool.active).toBe(0);
    expect(pool.waiting).toBe(0);
  }, 15_000);

  test('worker limiter { max, duration } yields fair-share contention while rate-limited', async () => {
    harness = await startHarness('perf-p0-1-rate-limit-window', 'embedded');
    const pool = new ConcurrencyPool({ max: 4 });
    const qAName = harness.unique('p0-1-lim-a');
    const qBName = harness.unique('p0-1-lim-b');
    const qA = new Queue<{ i: number }>(qAName, { embedded: true });
    const qB = new Queue<{ i: number }>(qBName, { embedded: true });
    extraQueues.push(qA as Queue<unknown, unknown>, qB as Queue<unknown, unknown>);

    let aDone = 0;
    let bDone = 0;
    let bActive = 0;
    let bPeakActive = 0;
    const errors: Error[] = [];

    const workerA = new Worker<{ i: number }, number>(
      qAName,
      async (job) => {
        aDone++;
        return job.data.i;
      },
      {
        embedded: true,
        concurrency: 4,
        batchSize: 4,
        drainDelay: 20,
        skipStalledCheck: true,
        concurrencyPool: pool,
        limiter: { max: 1, duration: 1500 },
      }
    );
    const workerB = new Worker<{ i: number }, number>(
      qBName,
      async (job) => {
        bActive++;
        if (bActive > bPeakActive) bPeakActive = bActive;
        await Bun.sleep(120);
        bActive--;
        bDone++;
        return job.data.i;
      },
      {
        embedded: true,
        concurrency: 4,
        batchSize: 4,
        drainDelay: 20,
        skipStalledCheck: true,
        concurrencyPool: pool,
      }
    );
    workerA.on('error', (err) => errors.push(err));
    workerB.on('error', (err) => errors.push(err));
    extraWorkers.push(workerA as Worker<unknown, unknown>, workerB as Worker<unknown, unknown>);

    // 2 jobs on queue-a: first exhausts limiter { max: 1, duration: 1500 }, second remains queued
    // while Worker A parks on scheduleRateLimitPoll().
    await qA.addBulk([
      { name: 'a0', data: { i: 0 } },
      { name: 'a1', data: { i: 1 } },
    ]);
    await waitUntil(
      () => aDone === 1 && pool.active === 0,
      'workerA first limited job settled',
      5_000
    );
    await Bun.sleep(25);

    await qB.addBulk(Array.from({ length: 4 }, (_, i) => ({ name: 'work', data: { i } })));
    await waitUntil(() => bDone === 4, 'all 4 workerB jobs completed under limiter', 5_000);

    await Promise.all([workerA.close(), workerB.close()]);
    expect(errors).toEqual([]);
    expect(bPeakActive).toBe(4);
    expect(pool.active).toBe(0);
    expect(pool.waiting).toBe(0);
  }, 15_000);

  test('worker.rateLimit(ms) while in pool-wait cancels waiter immediately and resumes after expiry', async () => {
    harness = await startHarness('perf-p0-1-rate-limit-waiter', 'embedded');
    const pool = new ConcurrencyPool({ max: 1 });
    const qAName = harness.unique('p0-1-rlw-a');
    const qBName = harness.unique('p0-1-rlw-b');
    const qA = new Queue<{ i: number }>(qAName, { embedded: true });
    const qB = new Queue<{ i: number }>(qBName, { embedded: true });
    extraQueues.push(qA as Queue<unknown, unknown>, qB as Queue<unknown, unknown>);

    let bStarted = false;
    let releaseB!: () => void;
    const bGate = new Promise<void>((resolve) => {
      releaseB = resolve;
    });
    let aDone = 0;
    let bDone = 0;
    const errors: Error[] = [];

    const workerB = new Worker<{ i: number }, number>(
      qBName,
      async (job) => {
        bStarted = true;
        await bGate;
        bDone++;
        return job.data.i;
      },
      {
        embedded: true,
        concurrency: 1,
        drainDelay: 15,
        skipStalledCheck: true,
        concurrencyPool: pool,
      }
    );
    await qB.add('hold', { i: 0 });
    await waitUntil(() => bStarted && pool.active === 1, 'workerB holds sole pool slot', 5_000);

    const workerA = new Worker<{ i: number }, number>(
      qAName,
      async (job) => {
        aDone++;
        return job.data.i;
      },
      {
        embedded: true,
        concurrency: 1,
        drainDelay: 15,
        skipStalledCheck: true,
        concurrencyPool: pool,
      }
    );
    workerA.on('error', (err) => errors.push(err));
    workerB.on('error', (err) => errors.push(err));
    extraWorkers.push(workerA as Worker<unknown, unknown>, workerB as Worker<unknown, unknown>);

    await qA.add('after-rl', { i: 1 });
    await waitUntil(() => pool.waiting === 1, 'workerA queued as pool waiter', 5_000);

    // Rate-limiting Worker A while parked in pool-wait must immediately cancel its waiter
    // AND arm the rate-limit poll timer so it resumes once the 80ms window expires.
    workerA.rateLimit(80);
    expect(pool.waiting).toBe(0);

    releaseB();
    await waitUntil(() => bDone === 1, 'workerB finished', 5_000);
    await waitUntil(() => aDone === 1, 'workerA resumed after rateLimit expiry', 5_000);

    await Promise.all([workerA.close(), workerB.close()]);
    expect(errors).toEqual([]);
    expect(pool.active).toBe(0);
    expect(pool.waiting).toBe(0);
  }, 15_000);
});

describe('P1-1: CompactJob groupFifoOrder WeakMap shape invariant', () => {
  test('grouped+tagged+weighted CompactJob keeps butterfly (nil) after setGroupFifoOrder and cloneJob preserves order', () => {
    const job = createCompactJob(jobId('01900000-0000-7000-8000-000000000042'), 'q-group-shape', {
      name: 'grouped',
      data: { payload: 1 },
      tags: ['urgent', 'eu'],
      groupId: 'tenant-1',
      weight: 3,
    });

    const descBefore = jscDescribe(job);
    expect(descBefore).toMatch(NULL_BUTTERFLY);

    setGroupFifoOrder(job, 42n);
    expect(getGroupFifoOrder(job)).toBe(42n);

    const descAfter = jscDescribe(job);
    expect(descAfter).toMatch(NULL_BUTTERFLY);

    const cloned = cloneJob(job, { attempts: 1 });
    expect(getGroupFifoOrder(cloned)).toBe(42n);
    expect(jscDescribe(cloned)).toMatch(NULL_BUTTERFLY);

    const target = createCompactJob(
      jobId('01900000-0000-7000-8000-000000000043'),
      'q-group-shape',
      {
        name: 'copy-target',
        data: { payload: 2 },
      }
    );
    copyGroupFifoOrder(job, target);
    expect(getGroupFifoOrder(target)).toBe(42n);

    const restored = createCompactJob(
      jobId('01900000-0000-7000-8000-000000000044'),
      'q-group-shape',
      { name: 'restored', data: null }
    );
    restoreGroupFifoOrder(restored, null);
    restoreGroupFifoOrder(restored, '0');
    restoreGroupFifoOrder(restored, '-5');
    restoreGroupFifoOrder(restored, 'abc');
    expect(getGroupFifoOrder(restored)).toBeNull();
    restoreGroupFifoOrder(restored, '9007199254740993123');
    expect(getGroupFifoOrder(restored)).toBe(9007199254740993123n);
  });
});

describe('P1-3: Deno --allow-sys guards on hostname() and process.getuid()', () => {
  const ROOT = resolve(import.meta.dir, '..');

  test('worker, sandboxed registration, wrapper, and TS SDK use guarded hostname and getuid helpers', () => {
    expect(existsSync(resolve(ROOT, 'src/shared/hostname.ts'))).toBe(true);

    for (const rel of [
      'src/client/worker/runtime/registration.ts',
      'src/client/worker/runtime/control.ts',
      'src/client/sandboxed/runtime/registration.ts',
      'sdk/typescript/src/worker-retry.ts',
    ]) {
      const content = readFileSync(resolve(ROOT, rel), 'utf8');
      expect(content).not.toMatch(/import\s*\{[^}]*\bhostname\b[^}]*\}\s*from\s*['"]node:os['"]/);
      expect(content).toContain('safeHostname()');
    }
    expect(
      readFileSync(resolve(ROOT, 'src/client/worker/runtime/execution.ts'), 'utf8')
    ).not.toMatch(/import\s*\{[^}]*\bhostname\b[^}]*\}\s*from\s*['"]node:os['"]/);

    const sdkWorkerTypes = readFileSync(
      resolve(ROOT, 'sdk/typescript/src/worker-types.ts'),
      'utf8'
    );
    expect(sdkWorkerTypes).toContain('export function safeHostname');
    expect(sdkWorkerTypes).toContain('hostname: safeHostname()');

    const wrapperSrc = readFileSync(resolve(ROOT, 'src/client/sandboxed/wrapper.ts'), 'utf8');
    expect(wrapperSrc).toContain('resolveProcessUid');
    expect(wrapperSrc).toMatch(/try\s*\{[\s\S]*process\.getuid[\s\S]*\}\s*catch/);
  });

  test('safeHostname, resolveHostname, resolveProcessUid, and TS SDK helpers fall back safely when denied', () => {
    const host = safeHostname();
    expect(typeof host).toBe('string');
    expect(host.length).toBeGreaterThan(0);
    expect(safeHostname()).toBe(host);

    expect(resolveHostname(() => 'worker-node-1')).toBe('worker-node-1');
    expect(resolveHostname(() => '')).toBe('unknown');
    expect(
      resolveHostname(() => {
        throw new Error('Requires sys access to "hostname", run again with --allow-sys');
      })
    ).toBe('unknown');

    const sdkHost = sdkSafeHostname();
    expect(sdkHost).toBe(host);
    expect(sdkResolveHostname(() => 'sdk-node-2')).toBe('sdk-node-2');
    expect(sdkResolveHostname(() => '')).toBe('unknown');
    expect(
      sdkResolveHostname(() => {
        throw new Error('Requires sys access to "hostname"');
      })
    ).toBe('unknown');

    const reg = buildRegisterCommand({
      name: 'w-deno',
      queue: 'emails',
      concurrency: 4,
      workerId: 'w-1',
    });
    expect(reg.hostname).toBe(sdkHost);
    expect(createWorkerId()).toContain(`ts-${sdkHost}-`);

    const currentUid = resolveProcessUid();
    expect(currentUid === null || typeof currentUid === 'number').toBe(true);
    expect(resolveProcessUid(() => 1000)).toBe(1000);
    expect(
      resolveProcessUid(() => {
        throw new Error('Requires sys access to "uid", run again with --allow-sys');
      })
    ).toBeNull();
  });

  test('TCP Worker registers with safeHostname() on the wire', async () => {
    harness = await startHarness('perf-p1-3-register-host', 'tcp');
    const upstream = harness.connection();
    proxy = new RealTcpFaultProxy({ upstreamPort: upstream.port });
    const qName = harness.unique('p1-3-host');

    const w = new Worker(qName, async () => 'ok', {
      embedded: false,
      connection: { host: '127.0.0.1', port: proxy.port, poolSize: 1 },
      skipStalledCheck: true,
    });
    extraWorkers.push(w as Worker<unknown, unknown>);

    await waitUntil(
      () => proxy!.commands.some((c) => c.cmd === 'RegisterWorker'),
      'RegisterWorker command sent',
      5_000
    );
    const regCmd = proxy.commands.find((c) => c.cmd === 'RegisterWorker');
    expect(regCmd?.payload.hostname).toBe(safeHostname());
    await w.close();
  });
});
