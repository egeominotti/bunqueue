/**
 * Regression: TCP close handler must not leak clientJobs entries and must
 * trigger fast recovery of orphaned active jobs when releaseClientJobs fails
 * persistently.
 *
 * Bug history: src/infrastructure/server/tcp.ts called
 * releaseClientJobsWithRetry(qm, clientId, 3). If all 3 retries threw, the
 * handler only logged. Two consequences:
 *   1. ctx.clientJobs[clientId] was never cleared → Map leak across flapping
 *      TCP connections.
 *   2. Orphaned jobs in 'active' state stayed there until the stall detector
 *      finally noticed via stallTimeout — could be tens of seconds.
 *
 * Fix:
 *   - src/application/clientTracking.ts wraps the locked release block in
 *     try/finally so the clientJobs map entry is always deleted, even if the
 *     lock acquisition fails.
 *   - A new forceReleaseClientJobs() helper performs a best-effort
 *     lock-free cleanup: deletes the map entry and resets each orphaned
 *     job's lastHeartbeat to 0, so the next stall-detector tick recovers it.
 *   - src/infrastructure/server/tcp.ts calls forceReleaseClientJobs() in the
 *     catch branch of releaseClientJobsWithRetry.
 */

import { describe, test, expect, beforeEach, afterEach } from 'bun:test';
import { QueueManager } from '../src/application/queueManager';
import { TcpClient } from '../src/client/tcp/client';
import { createTcpServer } from '../src/infrastructure/server/tcp';
import { releaseClientJobsWithRetry } from '../src/infrastructure/server/tcp/clientRelease';
import { shardIndex } from '../src/shared/hash';
import type { RWLock } from '../src/shared/lock';
import { configureLockTimeoutMs, lockTimeoutMs } from '../src/shared/lockTimeout';

interface LockCtxView {
  shardLocks: RWLock[];
  clientJobs: Map<string, Set<unknown>>;
  jobLocks: Map<unknown, unknown>;
  jobIndex: Map<
    unknown,
    { type: string; shardIdx: number; queueName: string } | { type: string; queueName: string }
  >;
  processingShards: Map<unknown, { lastHeartbeat: number | null; startedAt: number | null }>[];
}

function getLockCtx(qm: QueueManager): LockCtxView {
  return (
    qm as unknown as {
      contextFactory: { getLockContext: () => LockCtxView };
    }
  ).contextFactory.getLockContext();
}

describe('TCP orphan recovery', () => {
  let qm: QueueManager;
  let savedLockTimeout: number;

  beforeEach(() => {
    savedLockTimeout = lockTimeoutMs();
    qm = new QueueManager();
  });

  afterEach(() => {
    configureLockTimeoutMs(savedLockTimeout);
    qm.shutdown();
  });

  test('releaseClientJobs clears the clientJobs map even when lock-acquisition times out', async () => {
    const CLIENT = 'flapping-client';
    await qm.push('q', { data: { v: 1 } });
    const job = await qm.pull('q');
    expect(job).not.toBeNull();
    qm.registerClientJob(CLIENT, job!.id);

    const ctx = getLockCtx(qm);
    configureLockTimeoutMs(30);
    // Legitimately hold the real shard write lock so releaseClientJobs hits a genuine LockTimeoutError.
    const guard = await ctx.shardLocks[shardIndex('q')].acquireWrite();
    try {
      await expect(qm.releaseClientJobs(CLIENT)).rejects.toThrow(
        'Write lock acquisition timed out'
      );

      // BUG FIX: clientJobs entry MUST be cleared even though the locked phase
      // threw. Without try/finally, this Map grew unbounded on flapping clients.
      expect(ctx.clientJobs.has(CLIENT)).toBe(false);
    } finally {
      guard.release();
    }
  });

  test('forceReleaseClientJobs clears tracking, jobLocks, and expires heartbeat+startedAt for stall recovery', async () => {
    const CLIENT = 'dead-client';
    await qm.push('q', { data: { v: 1 } });
    await qm.push('q', { data: { v: 2 } });
    const p1 = await qm.pullWithLock('q', 'owner-1', 0, 60_000);
    const p2 = await qm.pullWithLock('q', 'owner-2', 0, 60_000);
    expect(p1.job).not.toBeNull();
    expect(p2.job).not.toBeNull();
    const j1 = p1.job!;
    const j2 = p2.job!;
    qm.registerClientJob(CLIENT, j1.id);
    qm.registerClientJob(CLIENT, j2.id);

    const ctx = getLockCtx(qm);

    expect(ctx.clientJobs.get(CLIENT)?.size).toBe(2);
    expect(ctx.jobLocks.has(j1.id)).toBe(true);
    expect(ctx.jobLocks.has(j2.id)).toBe(true);

    const touched = qm.forceReleaseClientJobs(CLIENT);

    expect(touched).toBe(2);
    expect(ctx.clientJobs.has(CLIENT)).toBe(false);

    // Lock tokens must be dropped — otherwise verifyLock could return true
    // for an orphaned job until the lock TTL expires.
    expect(ctx.jobLocks.has(j1.id)).toBe(false);
    expect(ctx.jobLocks.has(j2.id)).toBe(false);

    // Both jobs should have lastHeartbeat=0 AND startedAt=0 so the stall
    // detector's gracePeriod check passes on the next eligible tick.
    for (const j of [j1, j2]) {
      const loc = ctx.jobIndex.get(j.id);
      expect(loc).toBeDefined();
      if (loc && 'shardIdx' in loc && loc.type === 'processing') {
        const live = ctx.processingShards[loc.shardIdx].get(j.id);
        expect(live?.lastHeartbeat).toBe(0);
        expect(live?.startedAt).toBe(0);
      }
    }
  });

  test('end-to-end: release retry failure and lock-free forceRelease recover under real shard contention', async () => {
    const CLIENT = 'flaky-tcp-client';
    const FALLBACK_CLIENT = 'contended-fallback-client';
    await qm.push('q', { data: { v: 1 } });
    await qm.push('q', { data: { v: 2 } });
    const p1 = await qm.pullWithLock('q', 'owner-a', 0, 60_000);
    const p2 = await qm.pullWithLock('q', 'owner-b', 0, 60_000);
    const job1 = p1.job!;
    const job2 = p2.job!;
    qm.registerClientJob(CLIENT, job1.id);
    qm.registerClientJob(FALLBACK_CLIENT, job2.id);
    expect(qm.getStats().active).toBe(2);

    const ctx = getLockCtx(qm);
    configureLockTimeoutMs(30);
    const guard = await ctx.shardLocks[shardIndex('q')].acquireWrite();
    try {
      // Production retry helper hits genuine Write lock timeout on the contended shard lock.
      let retriedFailed = false;
      await releaseClientJobsWithRetry(qm, CLIENT, 1).catch(() => {
        retriedFailed = true;
        qm.forceReleaseClientJobs(CLIENT);
      });
      expect(retriedFailed).toBe(true);
      expect(ctx.clientJobs.has(CLIENT)).toBe(false);

      // Even while the shard write lock is still held, lock-free forceReleaseClientJobs
      // runs immediately without blocking, drops tracking + lock tokens, and expires heartbeat.
      const touched = qm.forceReleaseClientJobs(FALLBACK_CLIENT);
      expect(touched).toBe(1);
      expect(ctx.clientJobs.has(FALLBACK_CLIENT)).toBe(false);
      expect(ctx.jobLocks.has(job2.id)).toBe(false);
      const loc = ctx.jobIndex.get(job2.id);
      expect(loc?.type).toBe('processing');
      if (loc && 'shardIdx' in loc && loc.type === 'processing') {
        const live = ctx.processingShards[loc.shardIdx].get(job2.id);
        expect(live?.lastHeartbeat).toBe(0);
        expect(live?.startedAt).toBe(0);
      }
    } finally {
      guard.release();
    }

    // Real TCP server close handler under genuine shard lock contention never leaks clientJobs.
    const tcpQueue = 'q-tcp-close';
    await qm.push(tcpQueue, { data: { v: 3 } });
    const server = createTcpServer(qm, { hostname: '127.0.0.1', port: 0 });
    const client = new TcpClient({
      host: '127.0.0.1',
      port: server.server.port,
      autoReconnect: false,
      pingInterval: 0,
    });
    try {
      await client.connect();
      const pulled = await client.send({ cmd: 'PULL', queue: tcpQueue, owner: 'tcp-owner' });
      expect(pulled.ok).toBe(true);
      expect(ctx.clientJobs.size).toBe(1);

      // Hold the real shard write lock before abrupt client close.
      const closeGuard = await ctx.shardLocks[shardIndex(tcpQueue)].acquireWrite();
      try {
        client.close();
        const deadline = Date.now() + 2_000;
        while (ctx.clientJobs.size > 0 && Date.now() < deadline) await Bun.sleep(10);
        expect(ctx.clientJobs.size).toBe(0);
      } finally {
        closeGuard.release();
      }
    } finally {
      client.close();
      server.stop();
    }
  });
});
