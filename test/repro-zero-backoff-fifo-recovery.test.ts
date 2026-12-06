/**
 * Regression test for zero-backoff retry and recovery preserving FIFO head order.
 *
 * When a job uses `backoff: 0`, retrying or recovering it must keep
 * `Math.min(job.runAt, now)` rather than advancing `runAt` to `now` (which is
 * newer than waiting siblings). Delayed backoff (`backoff > 0`) keeps its
 * existing `now + calculateBackoff(job)` behavior unchanged.
 */
import { afterEach, describe, expect, test } from 'bun:test';
import { Database } from 'bun:sqlite';
import { mkdtempSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { QueueManager } from '../src/application/queueManager';
import { checkStalledJobs } from '../src/application/stallDetection';
import type { BackgroundContext } from '../src/application/types';
import { computeRetryRunAt, createJob, jobId } from '../src/domain/types/job';

describe('zero-backoff retry and recovery FIFO head preservation', () => {
  const dirs: string[] = [];
  const managers: QueueManager[] = [];

  afterEach(() => {
    for (const qm of managers.splice(0)) qm.shutdown();
    for (const dir of dirs.splice(0)) rmSync(dir, { recursive: true, force: true });
  });

  function createTempDb(prefix: string): string {
    const dir = mkdtempSync(join(tmpdir(), prefix));
    dirs.push(dir);
    return join(dir, 'queue.db');
  }

  test('SQLite startup crash recovery preserves runAt <= waiting sibling for backoff=0', async () => {
    const dataPath = createTempDb('bq-zero-backoff-recovery-');
    const queue = 'fifo-zero-backoff-crash';
    const t1 = Date.now() - 10_000;
    const t2 = Date.now() - 5_000;

    const before = new QueueManager({ dataPath });
    managers.push(before);
    const first = await before.push(queue, {
      data: { seq: 1 },
      backoff: 0,
      maxAttempts: 3,
      timestamp: t1,
      durable: true,
    });
    const second = await before.push(queue, {
      data: { seq: 2 },
      backoff: 0,
      maxAttempts: 3,
      timestamp: t2,
      durable: true,
    });

    const claimed = await before.pull(queue, 0);
    expect(claimed?.id).toBe(first.id);
    // Simulate unclean broker crash while `first` is persisted in `active`.
    before.shutdown();
    managers.pop();

    const after = new QueueManager({ dataPath });
    managers.push(after);

    const recovered = await after.getJob(first.id);
    expect(recovered).not.toBeNull();
    expect(recovered!.runAt).toBeLessThanOrEqual(t1);
    expect(await after.getJobState(first.id)).toBe('waiting');

    const next1 = await after.pull(queue, 0);
    const next2 = await after.pull(queue, 0);
    expect(next1?.id).toBe(first.id);
    expect(next2?.id).toBe(second.id);
  });

  test('explicit fail() with backoff=0 keeps head job ahead of newer waiting sibling', async () => {
    const qm = new QueueManager();
    managers.push(qm);
    const queue = 'fifo-zero-backoff-fail';
    const t1 = Date.now() - 10_000;
    const t2 = Date.now() - 5_000;

    const first = await qm.push(queue, {
      data: { seq: 1 },
      backoff: 0,
      maxAttempts: 3,
      timestamp: t1,
    });
    const second = await qm.push(queue, {
      data: { seq: 2 },
      backoff: 0,
      maxAttempts: 3,
      timestamp: t2,
    });

    const pulled = await qm.pull(queue, 0);
    expect(pulled?.id).toBe(first.id);
    await qm.fail(first.id, 'transient failure');

    const retried = await qm.getJob(first.id);
    expect(retried!.runAt).toBeLessThanOrEqual(t1);

    const next1 = await qm.pull(queue, 0);
    const next2 = await qm.pull(queue, 0);
    expect(next1?.id).toBe(first.id);
    expect(next2?.id).toBe(second.id);
  });

  test('stall detection requeue with backoff=0 preserves FIFO head order', async () => {
    const qm = new QueueManager();
    managers.push(qm);
    const queue = 'fifo-zero-backoff-stall';
    const t1 = Date.now() - 10_000;
    const t2 = Date.now() - 5_000;

    qm.setStallConfig(queue, { enabled: true, stallInterval: 10, gracePeriod: 0, maxStalls: 3 });
    const first = await qm.push(queue, {
      data: { seq: 1 },
      backoff: 0,
      maxAttempts: 3,
      timestamp: t1,
    });
    const second = await qm.push(queue, {
      data: { seq: 2 },
      backoff: 0,
      maxAttempts: 3,
      timestamp: t2,
    });

    const pulled = await qm.pull(queue, 0);
    expect(pulled?.id).toBe(first.id);
    pulled!.startedAt = Date.now() - 500;
    pulled!.lastHeartbeat = Date.now() - 500;

    const bgCtx = (
      qm as unknown as { contextFactory: { getBackgroundContext(): BackgroundContext } }
    ).contextFactory.getBackgroundContext();
    // Two-phase stall detection: cycle 1 marks candidate, cycle 2 confirms and requeues.
    checkStalledJobs(bgCtx);
    checkStalledJobs(bgCtx);
    await Bun.sleep(50);

    const requeued = await qm.getJob(first.id);
    expect(requeued!.runAt).toBeLessThanOrEqual(t1);
    const next1 = await qm.pull(queue, 0);
    const next2 = await qm.pull(queue, 0);
    expect(next1?.id).toBe(first.id);
    expect(next2?.id).toBe(second.id);
  });

  test('positive backoff still schedules delayed recovery in the future', async () => {
    const qm = new QueueManager();
    managers.push(qm);
    const queue = 'fifo-positive-backoff-fail';
    const t1 = Date.now() - 10_000;

    const job = await qm.push(queue, {
      data: { seq: 1 },
      backoff: 5_000,
      maxAttempts: 3,
      timestamp: t1,
    });
    const pulled = await qm.pull(queue, 0);
    expect(pulled?.id).toBe(job.id);
    const beforeFail = Date.now();
    await qm.fail(job.id, 'transient failure');

    const retried = await qm.getJob(job.id);
    expect(retried!.runAt).toBeGreaterThan(beforeFail);
    expect(await qm.getJobState(job.id)).toBe('delayed');
  });

  test('SQLite moveActiveToWait preserves FIFO head order ahead of newer waiting sibling', async () => {
    const dataPath = createTempDb('bq-move-active-wait-fifo-');
    const queue = 'fifo-move-active-to-wait';
    const t1 = Date.now() - 10_000;
    const t2 = Date.now() - 5_000;

    const qm = new QueueManager({ dataPath });
    managers.push(qm);
    const first = await qm.push(queue, {
      data: { seq: 1 },
      groupId: 'tenant-1',
      backoff: 0,
      maxAttempts: 5,
      timestamp: t1,
      durable: true,
    });
    const second = await qm.push(queue, {
      data: { seq: 2 },
      groupId: 'tenant-1',
      backoff: 0,
      maxAttempts: 5,
      timestamp: t2,
      durable: true,
    });

    const firstLease = await qm.pullWithLock(queue, 'worker-1', 0, 15_000, undefined, {
      concurrency: 1,
    });
    expect(firstLease.job?.id).toBe(first.id);

    expect(await qm.moveActiveToWait(first.id, firstLease.token ?? undefined)).toBe(true);
    expect(await qm.getJobState(first.id)).toBe('waiting');
    const requeued = await qm.getJob(first.id);
    expect(requeued!.runAt).toBeLessThanOrEqual(t1);

    const db = new Database(dataPath, { readonly: true });
    const row = db
      .query<{ state: string; run_at: number; started_at: number | null }, [string]>(
        'SELECT state, run_at, started_at FROM jobs WHERE id = ?'
      )
      .get(String(first.id));
    db.close();
    expect(row?.state).toBe('waiting');
    expect(row?.started_at).toBeNull();
    expect(row?.run_at).toBeLessThanOrEqual(t1);

    const next1 = await qm.pullWithLock(queue, 'worker-2', 0, 15_000, undefined, {
      concurrency: 1,
    });
    expect(next1.job?.id).toBe(first.id);
    await qm.ack(next1.job!.id, { ok: true }, next1.token ?? undefined);

    const next2 = await qm.pullWithLock(queue, 'worker-2', 0, 15_000, undefined, {
      concurrency: 1,
    });
    expect(next2.job?.id).toBe(second.id);
  });

  test('computeRetryRunAt handles NaN and backward-clock runAt safely when backoff=0', () => {
    const now = 10_000;
    const earlier = createJob(jobId('earlier'), 'q', { data: {}, backoff: 0 }, 5_000);
    expect(computeRetryRunAt(earlier, now)).toBe(5_000);

    const futureClockSkew = createJob(jobId('skew'), 'q', { data: {}, backoff: 0 }, 20_000);
    expect(computeRetryRunAt(futureClockSkew, now)).toBe(now);

    const nanRunAt = createJob(jobId('nan'), 'q', { data: {}, backoff: 0 }, 5_000);
    nanRunAt.runAt = Number.NaN;
    expect(computeRetryRunAt(nanRunAt, now)).toBe(now);
  });
});
