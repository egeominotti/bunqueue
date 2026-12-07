import { describe, expect, test } from 'bun:test';
import { PostgresQueueSnapshot } from '../src/application/postgres-queue-manager/snapshot';
import { estimateStoredJobBytes } from '../src/application/postgres-queue-manager/snapshotBytes';
import { createJob, jobId } from '../src/domain/types/job';
import type { PostgresStoredJob } from '../src/infrastructure/persistence/postgres';

function makeRow(
  id: string,
  state: PostgresStoredJob['state'],
  data: unknown,
  result: unknown,
  completedAt?: number
): PostgresStoredJob {
  return {
    job: {
      ...createJob(jobId(id), 'q', { data }, 100),
      ...(completedAt !== undefined ? { completedAt } : {}),
    },
    state,
    result,
    error: null,
    dlqEntry: null,
    dlqRetryState: null,
    token: null,
    leaseOwner: null,
    leaseBrokerId: null,
    leaseUntil: null,
    leaseRenewals: 0,
    version: 1,
  };
}

describe('PostgresQueueSnapshot single result ownership (no duplicate retention or double-walking)', () => {
  test('strips result from this.jobs so BoundedResultCache eviction releases payloads without mutating input rows', () => {
    const snap = new PostgresQueueSnapshot(10, 1, 100_000);
    const originalResult = { marker: 'first', payload: 'a'.repeat(512) };
    const firstRow = makeRow('job-1', 'completed', 'tiny-1', originalResult, 200);
    snap.put(firstRow);

    // Caller input must stay untouched, results cache owns the result, jobs cache does NOT retain result.
    expect(firstRow.result).toBe(originalResult);
    expect(snap.hasResult(firstRow.job.id)).toBe(true);
    expect(snap.getResult(firstRow.job.id)).toBe(originalResult);
    expect(snap.get(firstRow.job.id)?.result).toBeUndefined();

    // Inserting a second completion evicts job-1 from BoundedResultCache (maxJobResults = 1) while
    // job-1 remains in this.jobs (maxCompletedJobs = 10); job-1 must NOT pin its evicted result.
    const secondResult = { marker: 'second', payload: 'b'.repeat(512) };
    const secondRow = makeRow('job-2', 'completed', 'tiny-2', secondResult, 300);
    snap.put(secondRow);

    expect(snap.hasResult(firstRow.job.id)).toBe(false);
    expect(snap.getResult(firstRow.job.id)).toBeUndefined();
    expect(snap.get(firstRow.job.id)).not.toBeNull();
    expect(snap.get(firstRow.job.id)?.result).toBeUndefined();
    expect(snap.getResult(secondRow.job.id)).toBe(secondResult);
    expect(snap.get(secondRow.job.id)?.result).toBeUndefined();

    // maxJobResults = 0 must neither cache in results nor pin inside jobs.
    const disabledResults = new PostgresQueueSnapshot(10, 0, 100_000);
    const thirdRow = makeRow('job-3', 'completed', 'tiny-3', { payload: 'c'.repeat(512) }, 400);
    disabledResults.put(thirdRow);
    expect(disabledResults.hasResult(thirdRow.job.id)).toBe(false);
    expect(disabledResults.get(thirdRow.job.id)).not.toBeNull();
    expect(disabledResults.get(thirdRow.job.id)?.result).toBeUndefined();
  });

  test('does not double-budget oversized completion results against completedBytes in this.jobs', () => {
    const snap = new PostgresQueueSnapshot(10, 10, 1_000);
    const bigResultRow = makeRow('big-result', 'completed', 'ok', 'R'.repeat(2_000), 200);
    const smallResultRow = makeRow('small-result', 'completed', 'ok', 'ok', 200);

    // estimateStoredJobBytes accounts only for job row overhead + job.data (not result).
    expect(estimateStoredJobBytes(bigResultRow)).toBe(estimateStoredJobBytes(smallResultRow));

    // Oversized result is rejected by BoundedResultCache, while the tiny job metadata row stays cached.
    snap.put(bigResultRow);
    expect(snap.hasResult(bigResultRow.job.id)).toBe(false);
    expect(snap.get(bigResultRow.job.id)).not.toBeNull();
    expect(snap.get(bigResultRow.job.id)?.result).toBeUndefined();
    expect(snap.counts('q').completed).toBe(1);

    // Oversized job.data with small result still evicts the job row while retaining the small result.
    const bigDataRow = makeRow('big-data', 'completed', 'D'.repeat(2_000), { ok: true }, 300);
    snap.put(bigDataRow);
    expect(snap.get(bigDataRow.job.id)).toBeNull();
    expect(snap.hasResult(bigDataRow.job.id)).toBe(true);
    expect(snap.getResult(bigDataRow.job.id)).toEqual({ ok: true });
    expect(snap.counts('q').completed).toBe(2);
  });

  test('apply() walks completed result once, preserves cached result on resultless updates, and strips non-completed results', () => {
    const snap = new PostgresQueueSnapshot(10, 10, 100_000);
    let resultWalks = 0;
    const trackedResult = {};
    Object.defineProperty(trackedResult, 'payload', {
      enumerable: true,
      get() {
        resultWalks++;
        return 'ok';
      },
    });

    const id = jobId('ev-1');
    const job = { ...createJob(id, 'q', { data: 'd' }, 100), completedAt: 200 };
    snap.apply({
      id: 1,
      queue: 'q',
      type: 'completed',
      jobId: id,
      occurredAt: 200,
      job,
      state: 'completed',
      result: trackedResult,
    });

    // Previously walked 3x (apply -> results.set, put -> results.set, estimateStoredJobBytes).
    expect(resultWalks).toBe(1);
    expect(snap.hasResult(id)).toBe(true);
    expect(snap.getResult(id)).toBe(trackedResult);
    expect(snap.get(id)?.result).toBeUndefined();

    // A follow-up completed event without an own `result` field must keep the existing cached result.
    snap.apply({
      id: 2,
      queue: 'q',
      type: 'completed',
      jobId: id,
      occurredAt: 210,
      job,
      state: 'completed',
    });
    expect(resultWalks).toBe(1);
    expect(snap.hasResult(id)).toBe(true);
    expect(snap.getResult(id)).toBe(trackedResult);
    expect(snap.get(id)?.result).toBeUndefined();

    // Explicit `result: undefined` must still record presence in BoundedResultCache.
    const undefId = jobId('ev-undef');
    const undefJob = { ...createJob(undefId, 'q', { data: 'u' }, 100), completedAt: 220 };
    snap.apply({
      id: 3,
      queue: 'q',
      type: 'completed',
      jobId: undefId,
      occurredAt: 220,
      job: undefJob,
      state: 'completed',
      result: undefined,
    });
    expect(snap.hasResult(undefId)).toBe(true);
    expect(snap.getResult(undefId)).toBeUndefined();
    expect(snap.get(undefId)?.result).toBeUndefined();

    // Non-completed put() and claim() must never retain stray result payloads in this.jobs.
    const strayRow = makeRow('stray-active', 'waiting', 'w', { leaked: 'x'.repeat(256) });
    snap.put(strayRow);
    expect(snap.get(strayRow.job.id)?.result).toBeUndefined();
    expect(snap.hasResult(strayRow.job.id)).toBe(false);

    snap.claim({
      job: strayRow.job,
      token: 'tok-1',
      owner: 'worker-1',
      brokerId: 'b1',
      leaseUntil: 999_999,
    });
    expect(snap.get(strayRow.job.id)?.state).toBe('active');
    expect(snap.get(strayRow.job.id)?.result).toBeUndefined();
    expect(snap.hasResult(strayRow.job.id)).toBe(false);
  });
});
