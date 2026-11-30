/**
 * TLA+ Wave 1 regression tests: Core Lease Fencing, Lock Tokens & Stall Recovery.
 * Covers P1-1, P1-2a, P1-2b, P1-2c, P1-3, P1-4, and P1-5 without altering
 * documented internal/MCP business logic contracts.
 */
import { afterEach, describe, expect, test } from 'bun:test';
import { cleanup } from '../src/application/cleanupTasks';
import { checkExpiredLocks } from '../src/application/lockManager';
import { QueueManager } from '../src/application/queueManager';
import { handleJobHeartbeat } from '../src/infrastructure/server/handlers/monitoring/health';
import {
  handleExtendLock,
  handleExtendLocks,
} from '../src/infrastructure/server/handlers/monitoring/operations';
import type { HandlerContext } from '../src/infrastructure/server/types';
import { processingShardIndex } from '../src/shared/hash';
import { type RWLock, withWriteLock } from '../src/shared/lock';

const managers: QueueManager[] = [];

function createManager(opts: ConstructorParameters<typeof QueueManager>[0] = {}): QueueManager {
  const qm = new QueueManager({
    stallCheckMs: 60_000,
    cleanupIntervalMs: 60_000,
    ...opts,
  });
  managers.push(qm);
  return qm;
}

async function waitUntil(predicate: () => Promise<boolean> | boolean, timeoutMs = 2_000) {
  const deadline = Date.now() + timeoutMs;
  while (Date.now() < deadline) {
    if (await predicate()) return;
    await Bun.sleep(10);
  }
  throw new Error(`waitUntil timed out after ${timeoutMs}ms`);
}

function makeHandlerContext(qm: QueueManager): HandlerContext {
  return {
    queueManager: qm,
    authTokens: new Set<string>(),
    authenticated: true,
    clientId: 'tla-lease-test',
  };
}

interface InternalManager {
  processingLocks: RWLock[];
  contextFactory: {
    getLockContext(): Parameters<typeof checkExpiredLocks>[0];
    getBackgroundContext(): Parameters<typeof cleanup>[0];
  };
}

afterEach(() => {
  while (managers.length > 0) managers.pop()!.shutdown();
});

describe('TLA+ Wave 1: Core Lease Fencing & Stall Recovery', () => {
  test('P1-1: stale W1 ack paused before processingLocks cannot steal W2 active job', async () => {
    const qm = createManager();
    const internal = qm as unknown as InternalManager;
    const job = await qm.push('p1-1-ack', { data: { v: 1 }, maxAttempts: 3, backoff: 0 });
    const p1 = await qm.pullWithLock('p1-1-ack', 'W1', 0, 20);
    await Bun.sleep(35);

    const w2Pull = qm.pullWithLock('p1-1-ack', 'W2', 1_000, 30_000);
    const procIdx = processingShardIndex(job.id);
    const lock = internal.processingLocks[procIdx];

    let releaseBlocker1!: () => void;
    let blocker1Entered!: () => void;
    const blocker1EnteredP = new Promise<void>((r) => (blocker1Entered = r));
    const blocker1 = withWriteLock(lock, async () => {
      blocker1Entered();
      await new Promise<void>((r) => (releaseBlocker1 = r));
    });
    await blocker1EnteredP;

    const sweepPromise = checkExpiredLocks(internal.contextFactory.getLockContext());
    await Bun.sleep(5);

    let releaseBlocker2!: () => void;
    let blocker2Entered!: () => void;
    const blocker2EnteredP = new Promise<void>((r) => (blocker2Entered = r));
    const blocker2 = withWriteLock(lock, async () => {
      blocker2Entered();
      await new Promise<void>((r) => (releaseBlocker2 = r));
    });
    await Bun.sleep(5);

    // W1 ack passes pre-lock assertLeaseToken while T1 is still present, then waits on processingLocks
    const w1Ack = qm.ack(job.id, 'STALE-W1-RESULT', p1.token!);
    await Bun.sleep(5);

    releaseBlocker1();
    await blocker1;
    await sweepPromise;
    await blocker2EnteredP;

    // While blocker2 holds processingLocks, W2 pulls the requeued job with fresh lock T2
    const p2 = await w2Pull;
    expect(p2.job?.id).toBe(job.id);
    expect(p2.token).not.toBeNull();
    expect(p2.token).not.toBe(p1.token);

    releaseBlocker2();
    await blocker2;

    await expect(w1Ack).rejects.toThrow(/Invalid or expired lock token/);
    expect(await qm.getJobState(job.id)).toBe('active');
    expect(qm.getResult(job.id)).toBeUndefined();
    expect(String(qm.getLockInfo(job.id)?.token)).toBe(p2.token!);

    // W2 can still finish its job normally
    await qm.ack(job.id, 'W2-RESULT', p2.token!);
    expect(await qm.getJobState(job.id)).toBe('completed');
    expect(qm.getResult(job.id)).toBe('W2-RESULT');
  });

  test('P1-1: stale W1 fail paused before processingLocks cannot steal W2 active job', async () => {
    const qm = createManager();
    const internal = qm as unknown as InternalManager;
    const job = await qm.push('p1-1-fail', { data: { v: 1 }, maxAttempts: 3, backoff: 0 });
    const p1 = await qm.pullWithLock('p1-1-fail', 'W1', 0, 20);
    await Bun.sleep(35);

    const w2Pull = qm.pullWithLock('p1-1-fail', 'W2', 1_000, 30_000);
    const procIdx = processingShardIndex(job.id);
    const lock = internal.processingLocks[procIdx];

    let releaseBlocker1!: () => void;
    let blocker1Entered!: () => void;
    const blocker1EnteredP = new Promise<void>((r) => (blocker1Entered = r));
    const blocker1 = withWriteLock(lock, async () => {
      blocker1Entered();
      await new Promise<void>((r) => (releaseBlocker1 = r));
    });
    await blocker1EnteredP;

    const sweepPromise = checkExpiredLocks(internal.contextFactory.getLockContext());
    await Bun.sleep(5);

    let releaseBlocker2!: () => void;
    let blocker2Entered!: () => void;
    const blocker2EnteredP = new Promise<void>((r) => (blocker2Entered = r));
    const blocker2 = withWriteLock(lock, async () => {
      blocker2Entered();
      await new Promise<void>((r) => (releaseBlocker2 = r));
    });
    await Bun.sleep(5);

    const w1Fail = qm.fail(job.id, 'stale-w1-error', p1.token!);
    await Bun.sleep(5);

    releaseBlocker1();
    await blocker1;
    await sweepPromise;
    await blocker2EnteredP;

    const p2 = await w2Pull;
    expect(p2.job?.id).toBe(job.id);
    expect(p2.token).not.toBe(p1.token);

    releaseBlocker2();
    await blocker2;

    await expect(w1Fail).rejects.toThrow(/Invalid or expired lock token/);
    expect(await qm.getJobState(job.id)).toBe('active');
    expect(String(qm.getLockInfo(job.id)?.token)).toBe(p2.token!);
  });

  test('P1-2a: bogus lock token cannot phantom-complete an explicitly failed job in backoff', async () => {
    const qm = createManager();
    const job = await qm.push('p1-2a', { data: { order: 1 }, maxAttempts: 3, backoff: 60_000 });
    const { token } = await qm.pullWithLock('p1-2a', 'W1', 0, 30_000);
    await qm.fail(job.id, 'card declined', token!);
    expect(await qm.getJobState(job.id)).toBe('delayed');

    await expect(qm.ack(job.id, { charged: true }, 'completely-wrong-token')).rejects.toThrow(
      /Invalid or expired lock token/
    );
    expect(await qm.getJobState(job.id)).toBe('delayed');
    expect(qm.getResult(job.id)).toBeUndefined();
  });

  test('P1-2b: cleanOrphanedJobLocks keeps unexpired stall-retry guard locks and blocks wrong tokens', async () => {
    const qm = createManager({ stallCheckMs: 25, cleanupIntervalMs: 60_000 });
    const internal = qm as unknown as InternalManager;
    qm.setStallConfig('p1-2b', { enabled: true, stallInterval: 20, gracePeriod: 10, maxStalls: 3 });

    const job = await qm.push('p1-2b', { data: { x: 1 }, maxAttempts: 3, backoff: 60_000 });
    const { token: t1 } = await qm.pullWithLock('p1-2b', 'W1', 0, 60_000);

    await waitUntil(async () => (await qm.getJobState(job.id)) === 'delayed');
    expect(String(qm.getLockInfo(job.id)?.token)).toBe(t1!);

    // Run cleanup while the stall guard lock is still unexpired
    await cleanup(internal.contextFactory.getBackgroundContext());
    expect(String(qm.getLockInfo(job.id)?.token)).toBe(t1!);

    await expect(qm.ack(job.id, 'WRONG-TOKEN-WIN', 'totally-wrong-token')).rejects.toThrow(
      /Invalid or expired lock token/
    );
    expect(await qm.getJobState(job.id)).toBe('delayed');

    // Legitimate late ACK with original T1 still succeeds (Issue #33 contract)
    await qm.ack(job.id, 'LEGIT-LATE-ACK', t1!);
    expect(await qm.getJobState(job.id)).toBe('completed');
    expect(qm.getResult(job.id)).toBe('LEGIT-LATE-ACK');
  });

  test('P1-3: lockless re-pull after stall clears stale guard lock and blocks stale token', async () => {
    const qm = createManager({ stallCheckMs: 25, cleanupIntervalMs: 60_000 });
    qm.setStallConfig('p1-3', { enabled: true, stallInterval: 20, gracePeriod: 10, maxStalls: 3 });

    const job = await qm.push('p1-3', { data: { x: 1 }, maxAttempts: 3, backoff: 0 });
    const { token: t1 } = await qm.pullWithLock('p1-3', 'W1', 0, 60_000);

    await waitUntil(async () => (await qm.getJobState(job.id)) === 'waiting');
    expect(String(qm.getLockInfo(job.id)?.token)).toBe(t1!);

    const pulled2 = await qm.pull('p1-3', 0);
    expect(pulled2?.id).toBe(job.id);
    expect(qm.getLockInfo(job.id)).toBeNull();

    // Stale W1 token must be rejected on the lockless W2 active delivery
    await expect(qm.ack(job.id, 'stale-w1', t1!)).rejects.toThrow(/Invalid or expired lock token/);
    expect(await qm.getJobState(job.id)).toBe('active');

    // Active lockless W2 can ack its own job
    await qm.ack(pulled2!.id, 'w2-ok');
    expect(await qm.getJobState(job.id)).toBe('completed');
    expect(qm.getResult(job.id)).toBe('w2-ok');
  });

  test('P1-4: failed renewJobLock on expired lock still allows checkExpiredLocks reclaim and keeps fencing', async () => {
    const qm = createManager();
    const internal = qm as unknown as InternalManager;
    qm.setStallConfig('p1-4', {
      enabled: false,
      stallInterval: 30_000,
      gracePeriod: 5_000,
      maxStalls: 3,
    });

    const job = await qm.push('p1-4', { data: { x: 1 }, maxAttempts: 3, backoff: 0 });
    const { token: t1 } = await qm.pullWithLock('p1-4', 'W1', 0, 20);
    await Bun.sleep(35);

    expect(qm.renewJobLock(job.id, t1!)).toBe(false);
    // Preserves existing getLockInfo contract (lockManager.test.ts)
    expect(qm.getLockInfo(job.id)).toBeNull();

    // Tokenless ACK must still be fenced while expired active job awaits reclaim
    await expect(qm.ack(job.id, 'unauth')).rejects.toThrow(
      /Lock token required|Invalid or expired/
    );
    expect(await qm.getJobState(job.id)).toBe('active');

    // checkExpiredLocks must still see and reclaim the active job
    await checkExpiredLocks(internal.contextFactory.getLockContext());
    expect(await qm.getJobState(job.id)).toBe('waiting');
  });

  test('P1-5: remote ExtendLock/ExtendLocks and duration JobHeartbeat require a valid token; renewJobLock rejects queued guard locks', async () => {
    const qm = createManager({ stallCheckMs: 25, cleanupIntervalMs: 60_000 });
    const ctx = makeHandlerContext(qm);

    const job = await qm.push('p1-5', { data: { x: 1 } });
    const { token } = await qm.pullWithLock('p1-5', 'W1', 0, 1_000);
    const before = { ...qm.getLockInfo(job.id)! };

    const extResp = await handleExtendLock(
      { cmd: 'ExtendLock', id: String(job.id), token: '', duration: 60_000 },
      ctx
    );
    expect(extResp.ok).toBe(false);
    expect(qm.getLockInfo(job.id)!.renewalCount).toBe(before.renewalCount);

    const extBatchResp = await handleExtendLocks(
      { cmd: 'ExtendLocks', ids: [String(job.id)], tokens: [''], durations: [60_000] },
      ctx
    );
    expect(extBatchResp.ok).toBe(true);
    expect((extBatchResp as { count?: number }).count).toBe(0);
    expect(qm.getLockInfo(job.id)!.renewalCount).toBe(before.renewalCount);

    const hbResp = await handleJobHeartbeat(
      { cmd: 'JobHeartbeat', id: String(job.id), duration: 60_000 },
      ctx
    );
    expect(hbResp.ok).toBe(false);
    expect(qm.getLockInfo(job.id)!.renewalCount).toBe(before.renewalCount);

    // Valid token still extends normally
    const validExt = await handleExtendLock(
      { cmd: 'ExtendLock', id: String(job.id), token: token!, duration: 60_000 },
      ctx
    );
    expect(validExt.ok).toBe(true);
    expect(qm.getLockInfo(job.id)!.renewalCount).toBe(1);

    // Stalled queued job guard lock cannot be renewed via renewJobLock
    qm.setStallConfig('p1-5-stall', {
      enabled: true,
      stallInterval: 20,
      gracePeriod: 10,
      maxStalls: 3,
    });
    const stalled = await qm.push('p1-5-stall', {
      data: { x: 2 },
      maxAttempts: 3,
      backoff: 60_000,
    });
    const { token: stallTok } = await qm.pullWithLock('p1-5-stall', 'W1', 0, 60_000);
    await waitUntil(async () => (await qm.getJobState(stalled.id)) === 'delayed');
    expect(qm.renewJobLock(stalled.id, stallTok!)).toBe(false);
    expect(qm.verifyLock(stalled.id, stallTok!)).toBe(false);
  });

  test('P1-2c: lock-expired queued jobs allow tokenless admin changeDelay/discard and never leak stall tokens across cancel + customId reuse', async () => {
    const qm = createManager();
    const internal = qm as unknown as InternalManager;

    // 1. Lock-expired queued job allows tokenless admin changeDelay and discard, while rejecting wrong tokens
    const job1 = await qm.push('p1-admin', { data: { v: 1 }, maxAttempts: 3, backoff: 60_000 });
    const p1 = await qm.pullWithLock('p1-admin', 'W1', 0, 15);
    expect(p1.token).not.toBeNull();
    await Bun.sleep(30);
    await checkExpiredLocks(internal.contextFactory.getLockContext());
    expect(await qm.getJobState(job1.id)).toBe('waiting');

    await expect(qm.changeDelay(job1.id, 10_000, 'wrong-token')).rejects.toThrow(
      /Invalid or expired lock token/
    );
    expect(await qm.changeDelay(job1.id, 5_000)).toBe(true);
    expect(await qm.discard(job1.id)).toBe(true);
    expect(await qm.getJobState(job1.id)).toBe('failed');

    // 2. Lock-expired queued job cancelled and reused via customId does not inherit Gen-1 stall token
    const gen1 = await qm.push('p1-reuse', {
      data: { gen: 1 },
      customId: 'reuse-after-lock-expiry',
      maxAttempts: 3,
      backoff: 60_000,
    });
    const pGen1 = await qm.pullWithLock('p1-reuse', 'W1', 0, 15);
    expect(pGen1.token).not.toBeNull();
    await Bun.sleep(30);
    await checkExpiredLocks(internal.contextFactory.getLockContext());
    expect(await qm.getJobState(gen1.id)).toBe('waiting');
    expect(await qm.cancel(gen1.id)).toBe(true);

    const gen2 = await qm.push('p1-reuse', {
      data: { gen: 2 },
      customId: 'reuse-after-lock-expiry',
      maxAttempts: 3,
      backoff: 60_000,
    });
    expect(gen2.id).toBe(gen1.id);
    expect(await qm.changeDelay(gen2.id, 5_000)).toBe(true);
    expect(await qm.discard(gen2.id)).toBe(true);
    expect(await qm.getJobState(gen2.id)).toBe('failed');
  });
});
