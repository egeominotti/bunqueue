/**
 * Regression: tcp-client-release-retry-drops-client-on-lock-timeout
 *
 * When releaseClientJobs() hits LockTimeoutError on attempt 0, dropping
 * ctx.clientJobs in finally caused attempt 1 of releaseClientJobsWithRetry()
 * to observe an empty set and silently return 0, preventing retries from
 * releasing the job and preventing the forceReleaseClientJobs() fallback from
 * ever running on persistent lock contention.
 */

import { afterEach, beforeEach, describe, expect, test } from 'bun:test';
import { QueueManager } from '../src/application/queueManager';
import { TcpClient } from '../src/client/tcp/client';
import { jobId as toJobId, type JobId } from '../src/domain/types/job';
import { createTcpServer } from '../src/infrastructure/server/tcp';
import { releaseClientJobsWithRetry } from '../src/infrastructure/server/tcp/clientRelease';
import { shardIndex } from '../src/shared/hash';
import type { RWLock } from '../src/shared/lock';
import { configureLockTimeoutMs, lockTimeoutMs } from '../src/shared/lockTimeout';

interface LockCtxView {
  shardLocks: RWLock[];
  clientJobs: Map<string, Set<JobId>>;
  clientJobOwners: Map<JobId, { clientId: string; delivery: unknown }>;
  jobLocks: Map<JobId, { token: string; renewalCount: number }>;
  jobIndex: Map<JobId, { type: string; shardIdx: number; queueName: string }>;
  processingShards: Map<JobId, { lastHeartbeat: number | null; startedAt: number | null }>[];
}

function getLockCtx(qm: QueueManager): LockCtxView {
  return (
    qm as unknown as {
      contextFactory: { getLockContext: () => LockCtxView };
    }
  ).contextFactory.getLockContext();
}

describe('TCP client release retry preserves tracking across LockTimeoutError', () => {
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

  test('transient LockTimeoutError on attempt 0 still retries and releases the job on attempt 1', async () => {
    const queue = 'q-transient-retry';
    const clientId = 'transient-retry-client';
    await qm.push(queue, { data: { v: 1 } });
    const pulled = await qm.pullWithLock(queue, 'owner-1', 0, 60_000);
    expect(pulled.job).not.toBeNull();
    const id = pulled.job!.id;
    qm.registerClientJob(clientId, id);

    const ctx = getLockCtx(qm);
    configureLockTimeoutMs(30);
    const guard = await ctx.shardLocks[shardIndex(queue)].acquireWrite();
    let releasedGuard = false;
    const releaseGuard = () => {
      if (!releasedGuard) {
        releasedGuard = true;
        guard.release();
      }
    };

    try {
      const retryPromise = releaseClientJobsWithRetry(qm, clientId, 3);
      // Let attempt 0 hit the 30 ms lock timeout and enter the 100 ms backoff, then unlock.
      await Bun.sleep(55);
      releaseGuard();

      const released = await retryPromise;
      expect(released).toBe(1);
      expect(await qm.getJobState(id)).toBe('waiting');
      expect(qm.getStats().active).toBe(0);
      expect(qm.getStats().waiting).toBe(1);
      expect(ctx.jobLocks.has(id)).toBe(false);
      expect(ctx.clientJobs.has(clientId)).toBe(false);
      expect(ctx.clientJobOwners.has(id)).toBe(false);
    } finally {
      releaseGuard();
    }
  });

  test('persistent LockTimeoutError across all retries rejects and lets forceReleaseClientJobs expire the job', async () => {
    const queue = 'q-persistent-retry';
    const clientId = 'persistent-retry-client';
    await qm.push(queue, { data: { v: 2 } });
    const pulled = await qm.pullWithLock(queue, 'owner-2', 0, 60_000);
    expect(pulled.job).not.toBeNull();
    const id = pulled.job!.id;
    qm.registerClientJob(clientId, id);

    const ctx = getLockCtx(qm);
    configureLockTimeoutMs(25);
    const guard = await ctx.shardLocks[shardIndex(queue)].acquireWrite();
    try {
      let failedError: unknown = null;
      let forced = -1;
      await releaseClientJobsWithRetry(qm, clientId, 3).catch((err: unknown) => {
        failedError = err;
        forced = qm.forceReleaseClientJobs(clientId);
      });

      expect(failedError).toBeInstanceOf(Error);
      expect((failedError as Error).message).toContain('Write lock acquisition timed out');
      expect(forced).toBe(1);
      expect(ctx.clientJobs.has(clientId)).toBe(false);
      expect(ctx.clientJobOwners.has(id)).toBe(false);
      expect(ctx.jobLocks.has(id)).toBe(false);

      const loc = ctx.jobIndex.get(id);
      expect(loc?.type).toBe('processing');
      if (loc?.type === 'processing') {
        const live = ctx.processingShards[loc.shardIdx].get(id);
        expect(live?.lastHeartbeat).toBe(0);
        expect(live?.startedAt).toBe(0);
      }
    } finally {
      guard.release();
    }
  });

  test('real TCP disconnect under persistent shard lock contention falls back to forceReleaseClientJobs', async () => {
    const queue = 'q-tcp-persistent-fallback';
    await qm.push(queue, { data: { v: 3 } });

    const server = createTcpServer(qm, { hostname: '127.0.0.1', port: 0 });
    const client = new TcpClient({
      host: '127.0.0.1',
      port: server.server.port,
      autoReconnect: false,
      pingInterval: 0,
    });
    const ctx = getLockCtx(qm);
    configureLockTimeoutMs(25);

    try {
      await client.connect();
      const pulled = await client.send({
        cmd: 'PULL',
        queue,
        owner: 'tcp-persistent-owner',
        lockTtl: 60_000,
      });
      expect(pulled.ok).toBe(true);
      const rawJob = pulled.job as { id: string } | undefined;
      expect(rawJob?.id).toBeTruthy();
      const id = toJobId(rawJob!.id);
      expect(ctx.clientJobs.size).toBe(1);
      expect(ctx.jobLocks.has(id)).toBe(true);

      const guard = await ctx.shardLocks[shardIndex(queue)].acquireWrite();
      try {
        client.close();

        // Wait until all 3 retries exhaust and forceReleaseClientJobs runs while the lock is STILL held.
        const deadline = Date.now() + 3_000;
        while ((ctx.clientJobs.size > 0 || ctx.jobLocks.has(id)) && Date.now() < deadline) {
          await Bun.sleep(15);
        }

        expect(ctx.clientJobs.size).toBe(0);
        expect(ctx.clientJobOwners.has(id)).toBe(false);
        expect(ctx.jobLocks.has(id)).toBe(false);

        const loc = ctx.jobIndex.get(id);
        expect(loc?.type).toBe('processing');
        if (loc?.type === 'processing') {
          const live = ctx.processingShards[loc.shardIdx].get(id);
          expect(live?.lastHeartbeat).toBe(0);
          expect(live?.startedAt).toBe(0);
        }
      } finally {
        guard.release();
      }
    } finally {
      client.close();
      server.stop();
    }
  });

  test('forceReleaseClientJobs preserves actively renewed sibling jobs when another shard timed out', async () => {
    const queue = 'q-renewed-sibling';
    const clientId = 'mixed-sibling-client';
    await qm.push(queue, { data: { kind: 'renewed' } });
    await qm.push(queue, { data: { kind: 'unrenewed' } });
    const p1 = await qm.pullWithLock(queue, 'owner-renewed', 0, 60_000);
    const p2 = await qm.pullWithLock(queue, 'owner-unrenewed', 0, 60_000);
    const renewedId = p1.job!.id;
    const renewedToken = p1.token!;
    const unrenewedId = p2.job!.id;
    qm.registerClientJob(clientId, renewedId);
    qm.registerClientJob(clientId, unrenewedId);

    // Renew job 1 once so renewalCount > 0 (actively heartbeated on another pooled connection).
    expect(qm.jobHeartbeat(renewedId, renewedToken)).toBe(true);

    const ctx = getLockCtx(qm);
    configureLockTimeoutMs(25);
    const guard = await ctx.shardLocks[shardIndex(queue)].acquireWrite();
    try {
      let forced = -1;
      await releaseClientJobsWithRetry(qm, clientId, 2).catch(() => {
        forced = qm.forceReleaseClientJobs(clientId);
      });

      expect(forced).toBe(1);
      expect(ctx.clientJobs.has(clientId)).toBe(false);
      // Unrenewed job was force-released
      expect(ctx.jobLocks.has(unrenewedId)).toBe(false);
      const unrenewedLoc = ctx.jobIndex.get(unrenewedId);
      expect(unrenewedLoc?.type).toBe('processing');
      if (unrenewedLoc?.type === 'processing') {
        const live = ctx.processingShards[unrenewedLoc.shardIdx].get(unrenewedId);
        expect(live?.lastHeartbeat).toBe(0);
        expect(live?.startedAt).toBe(0);
      }

      // Actively renewed sibling job kept its lease and heartbeat intact
      expect(qm.verifyLock(renewedId, renewedToken)).toBe(true);
      const renewedLoc = ctx.jobIndex.get(renewedId);
      expect(renewedLoc?.type).toBe('processing');
      if (renewedLoc?.type === 'processing') {
        const live = ctx.processingShards[renewedLoc.shardIdx].get(renewedId);
        expect(live?.lastHeartbeat).toBeGreaterThan(0);
        expect(live?.startedAt).toBeGreaterThan(0);
      }
    } finally {
      guard.release();
    }
  });
});
