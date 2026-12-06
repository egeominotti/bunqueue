/**
 * Focused RED -> GREEN regressions for TypeScript SDK audit bugs #1, #2, #3, #5:
 * - #1: Graceful Worker.close(false) keeps heartbeats alive during drain; close(true) stops immediately.
 * - #2: Cross-entry UNRECOVERABLE_ERROR_BRAND matches Symbol.for('bunqueue.unrecoverable') + legacy fallback.
 * - #3: Simple Mode executeWithRetry does not retry UnrecoverableError.
 * - #5: Legacy Bunqueue.close(false) defers rateGate.destroy() until worker drains.
 */

import { describe, expect, test } from 'bun:test';
import { Bunqueue } from '../src/bunqueue/bunqueue.js';
import { executeWithRetry } from '../src/bunqueue/retry.js';
import {
  isUnrecoverableError,
  UNRECOVERABLE_ERROR_BRAND,
  UnrecoverableError,
} from '../src/errors.js';
import type { Job } from '../src/job.js';
import { serializeCommand } from '../src/serialization.js';
import { Worker } from '../src/worker.js';

const sleep = (ms: number) => new Promise<void>((r) => setTimeout(r, ms));
type Cmd = Record<string, unknown>;
type CallFn = (cmd: Cmd, t?: number) => Promise<Cmd>;

function stubWorker(w: Worker, fn: CallFn): Cmd[] {
  const sent: Cmd[] = [];
  (w.connection as unknown as { call: CallFn }).call = async (c, t) => {
    serializeCommand(c as { cmd: string }, '1');
    sent.push(c);
    return fn(c, t);
  };
  return sent;
}

describe('Audit #1: Worker graceful vs force close heartbeat lifecycle', () => {
  test('graceful close(false) keeps renewing active leases until delivery finishes', async () => {
    let pulled = false;
    let releaseJob!: () => void;
    let startedJob!: () => void;
    const jobStarted = new Promise<void>((r) => (startedJob = r));
    const hbsDuringClose: Cmd[] = [];
    let closing = false;

    const w = new Worker(
      'hb-drain',
      async () => {
        startedJob();
        await new Promise<void>((r) => (releaseJob = r));
        return 'ok';
      },
      { autorun: false, heartbeatIntervalS: 0.02, pollTimeoutMs: 0 }
    );
    stubWorker(w, async (c) => {
      if (closing && (c.cmd === 'Heartbeat' || c.cmd === 'JobHeartbeatB')) {
        hbsDuringClose.push(c);
      }
      if (c.cmd === 'PULLB' && !pulled) {
        pulled = true;
        return { ok: true, jobs: [{ id: 'j-drain', queue: 'hb-drain', data: {} }], tokens: ['t1'] };
      }
      if (c.cmd === 'PULLB') return { ok: true, jobs: [], tokens: [] };
      return { ok: true };
    });

    w.run();
    await w.waitUntilReady();
    await jobStarted;

    closing = true;
    const closePromise = w.close(false);
    await sleep(90);
    releaseJob();
    await closePromise;

    expect(hbsDuringClose.some((c) => c.cmd === 'Heartbeat')).toBe(true);
    expect(
      hbsDuringClose.some((c) => c.cmd === 'JobHeartbeatB' && JSON.stringify(c.tokens) === '["t1"]')
    ).toBe(true);

    const countAfterClose = hbsDuringClose.length;
    await sleep(60);
    expect(hbsDuringClose.length).toBe(countAfterClose);
  });

  test('force close(true) stops heartbeats immediately', async () => {
    let pulled = false;
    let startedJob!: () => void;
    const jobStarted = new Promise<void>((r) => (startedJob = r));
    let hbsAfterForce = 0;
    let forced = false;

    const w = new Worker(
      'hb-force',
      async () => {
        startedJob();
        await sleep(500);
        return 'ok';
      },
      { autorun: false, heartbeatIntervalS: 0.02, pollTimeoutMs: 0 }
    );
    stubWorker(w, async (c) => {
      if (forced && (c.cmd === 'Heartbeat' || c.cmd === 'JobHeartbeatB')) hbsAfterForce += 1;
      if (c.cmd === 'PULLB' && !pulled) {
        pulled = true;
        return { ok: true, jobs: [{ id: 'j-f', queue: 'hb-force', data: {} }], tokens: ['tf'] };
      }
      if (c.cmd === 'PULLB') return { ok: true, jobs: [], tokens: [] };
      return { ok: true };
    });

    w.run();
    await w.waitUntilReady();
    await jobStarted;
    forced = true;
    await w.close(true);
    await sleep(70);
    expect(hbsAfterForce).toBe(0);
  });
});

describe('Audit #2 & #3: UnrecoverableError brand & Simple Mode executeWithRetry', () => {
  test('#2: UNRECOVERABLE_ERROR_BRAND aligns with canonical Symbol.for("bunqueue.unrecoverable")', () => {
    expect(UNRECOVERABLE_ERROR_BRAND).toBe(Symbol.for('bunqueue.unrecoverable'));
    const sdkErr = new UnrecoverableError('fatal');
    expect(sdkErr[Symbol.for('bunqueue.unrecoverable') as keyof typeof sdkErr]).toBe(true);

    const canonicalBranded = Object.assign(new Error('from-canonical'), {
      [Symbol.for('bunqueue.unrecoverable')]: true,
    });
    expect(isUnrecoverableError(canonicalBranded)).toBe(true);

    const legacyBranded = Object.assign(new Error('from-legacy'), {
      [Symbol.for('bunqueue.UnrecoverableError')]: true,
    });
    expect(isUnrecoverableError(legacyBranded)).toBe(true);

    const suppressed = Object.assign(new Error('not-unrec'), {
      name: 'UnrecoverableError',
      [Symbol.for('bunqueue.unrecoverable')]: false,
    });
    expect(isUnrecoverableError(suppressed)).toBe(false);
  });

  test('#3: executeWithRetry does not retry UnrecoverableError even with retryIf: () => true', async () => {
    let attempts = 0;
    const fatal = new UnrecoverableError('permanent failure');
    await expect(
      executeWithRetry(
        async () => {
          attempts += 1;
          throw fatal;
        },
        { maxAttempts: 5, delay: 1, strategy: 'fixed', retryIf: () => true }
      )
    ).rejects.toBe(fatal);
    expect(attempts).toBe(1);
  });
});

describe('Audit #5: Bunqueue graceful close defers rateGate.destroy()', () => {
  test('in-flight job awaiting rateGate drains cleanly on close(false)', async () => {
    const app = new Bunqueue('rg-drain', {
      processor: async (j: Job<{ n: number }>) => j.data.n,
      rateLimit: { max: 1, duration: 40 },
      autorun: false,
    });
    const runJob = (job: Job<{ n: number }>) =>
      (app as unknown as { processJob: (j: Job<{ n: number }>) => Promise<number> }).processJob(
        job
      );
    const j1 = { id: '1', name: 'op', data: { n: 1 }, timestamp: Date.now() } as Job<{ n: number }>;
    const j2 = { id: '2', name: 'op', data: { n: 2 }, timestamp: Date.now() } as Job<{ n: number }>;
    expect(await runJob(j1)).toBe(1);

    const p2 = runJob(j2);
    let j2Result: number | undefined;
    (app.worker as unknown as { close: (force?: boolean) => Promise<void> }).close = async () => {
      j2Result = await p2;
    };
    await app.close(false);
    expect(j2Result).toBe(2);
    await expect(app.rateGate!.acquire('')).rejects.toThrow(/destroyed/i);
  });

  test('force close(true) immediately aborts in-flight rateGate wait', async () => {
    const app = new Bunqueue('rg-force', {
      processor: async (j: Job<{ n: number }>) => j.data.n,
      rateLimit: { max: 1, duration: 60_000 },
      autorun: false,
    });
    const runJob = (job: Job<{ n: number }>) =>
      (app as unknown as { processJob: (j: Job<{ n: number }>) => Promise<number> }).processJob(
        job
      );
    const j1 = { id: '1', name: 'op', data: { n: 1 }, timestamp: Date.now() } as Job<{ n: number }>;
    const j2 = { id: '2', name: 'op', data: { n: 2 }, timestamp: Date.now() } as Job<{ n: number }>;
    expect(await runJob(j1)).toBe(1);

    const p2 = runJob(j2);
    const t0 = performance.now();
    await app.close(true);
    await expect(p2).rejects.toThrow(/RateGate destroyed|Job cancelled/i);
    expect(performance.now() - t0).toBeLessThan(300);
  });
});
