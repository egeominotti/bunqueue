import { afterEach, describe, expect, test } from 'bun:test';
import * as jsc from 'bun:jsc';
import { mkdtempSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { EventsManager } from '../src/application/eventsManager';
import { QueueManager } from '../src/application/queueManager';
import { WebhookManager } from '../src/application/webhookManager';
import { cloneJob } from '../src/domain/job/compactJob';
import { createCompactJob, createJob } from '../src/domain/job/create';
import { MAX_JOB_DURATION_MS } from '../src/domain/job/optionBounds';
import { createCronJob } from '../src/domain/types/cron';
import { generateJobId, jobId, type JobId, type JobInput } from '../src/domain/types/job';
import { EventType, type JobEvent } from '../src/domain/types/queue';
import { SqliteStorage } from '../src/infrastructure/persistence/sqlite';
import { CronScheduler } from '../src/infrastructure/scheduler/cronScheduler';
import { FrameParser } from '../src/infrastructure/server/protocol';
import { validateFieldsToUpdate } from '../src/infrastructure/server/protocol/validation';
import { createTcpServer } from '../src/infrastructure/server/tcp';
import {
  decodeMessagePack,
  encodeFramedMessagePack,
  encodeMessagePack,
} from '../src/shared/msgpack';

const NULL_BUTTERFLY = /with butterfly (?:0x0|\(nil\))/;
const jscDescribe = (jsc as unknown as { describe: (value: unknown) => string }).describe;

const tempDirs: string[] = [];
const managers: QueueManager[] = [];

function makeTempDb(): string {
  const dir = mkdtempSync(join(tmpdir(), 'bq-v6-core-'));
  tempDirs.push(dir);
  return join(dir, 'queue.db');
}

function makeManager(dataPath?: string): QueueManager {
  const qm = new QueueManager(dataPath ? { dataPath } : {});
  managers.push(qm);
  return qm;
}

function tickCron(qm: QueueManager): Promise<void> {
  return (
    (qm as unknown as { cronScheduler: CronScheduler }).cronScheduler as unknown as {
      tick(): Promise<void>;
    }
  ).tick();
}

afterEach(() => {
  for (const qm of managers.splice(0)) {
    try {
      qm.shutdown();
    } catch {}
  }
  for (const dir of tempDirs.splice(0)) {
    rmSync(dir, { recursive: true, force: true });
  }
});

describe('v6 Core Engine: CompactJob shape, MessagePack parity & Job.attemptsStarted', () => {
  test('CompactJob keeps zero-Butterfly shape and byte-identical MessagePack with v6 fields', () => {
    const now = 1_760_000_000_000;
    const base = createCompactJob(jobId('01900000-0000-7000-8000-000000000101'), 'q-shape', {
      name: 'grouped',
      data: { payload: 1 },
      tags: ['urgent'],
      groupId: 'tenant-1',
      weight: 3,
    });
    expect(jscDescribe(base)).toMatch(NULL_BUTTERFLY);

    const input: JobInput = {
      name: 'v6-job',
      data: { k: 'v' },
      uniqueKey: 'u-1',
      dedup: { reschedule: true },
      deferredFailure: 'pre-failed-reason',
    };
    const compact = createCompactJob(
      jobId('01900000-0000-7000-8000-000000000102'),
      'q-v6',
      input,
      now
    );
    compact.attemptsStarted = 2;
    const plain = createJob(jobId('01900000-0000-7000-8000-000000000102'), 'q-v6', input, now);
    plain.attemptsStarted = 2;

    expect(compact.deferredFailure).toBe('pre-failed-reason');
    expect(compact.deduplicationReschedule).toBe(true);
    expect(compact.attemptsStarted).toBe(2);
    expect(Array.from(encodeMessagePack(compact))).toEqual(
      Array.from(
        encodeMessagePack((compact as unknown as { toJSON(): Record<string, unknown> }).toJSON())
      )
    );
    expect(decodeMessagePack<Record<string, unknown>>(encodeMessagePack(compact))).toEqual(
      plain as unknown as Record<string, unknown>
    );

    const cloned = cloneJob(compact, { attempts: 1 });
    expect(cloned.deferredFailure).toBe('pre-failed-reason');
    expect(cloned.deduplicationReschedule).toBe(true);
    expect(cloned.attemptsStarted).toBe(2);
  });

  test('attemptsStarted increments on pull & pullBatch and survives SQLite WAL restart', async () => {
    const dbPath = makeTempDb();
    let qm = makeManager(dbPath);

    const j1 = await qm.push('q-attempts', {
      name: 'work',
      data: { idx: 1 },
      maxAttempts: 4,
      backoff: 0,
      durable: true,
    });
    expect(j1.attemptsStarted).toBeUndefined();

    // First pull -> attemptsStarted = 1, attempts = 0
    const p1 = await qm.pullWithLock('q-attempts', 'w-1', 0, 30_000);
    expect(p1.job?.id).toBe(j1.id);
    expect(p1.job?.attemptsStarted).toBe(1);
    expect(p1.job?.attempts).toBe(0);

    // Retryable failure -> attempts = 1, attemptsStarted stays 1
    await qm.fail(j1.id, 'transient-1', p1.token!, false, undefined, undefined, 0);
    const afterFail = await qm.getJob(j1.id);
    expect(afterFail?.attempts).toBe(1);
    expect(afterFail?.attemptsStarted).toBe(1);

    // Second pull -> attemptsStarted = 2, attempts = 1
    const p2 = await qm.pullWithLock('q-attempts', 'w-1', 0, 30_000);
    expect(p2.job?.id).toBe(j1.id);
    expect(p2.job?.attemptsStarted).toBe(2);
    expect(p2.job?.attempts).toBe(1);

    // Also verify pullBatch increments attemptsStarted
    const j2 = await qm.push('q-attempts-batch', { data: { idx: 2 }, durable: true });
    const j3 = await qm.push('q-attempts-batch', { data: { idx: 3 }, durable: true });
    const batch = await qm.pullBatch('q-attempts-batch', 2, 0);
    expect(batch.map((j) => j.id).sort()).toEqual([j2.id, j3.id].sort());
    expect(batch.every((j) => j.attemptsStarted === 1)).toBe(true);

    // Restart SQLite WAL and verify attemptsStarted persisted for both active and queued jobs
    await qm.moveToDelayed(j1.id, 60_000, p2.token!);
    qm.shutdown();
    managers.pop();

    qm = makeManager(dbPath);
    const recovered1 = await qm.getJob(j1.id);
    expect(recovered1?.attemptsStarted).toBe(2);
    expect(recovered1?.attempts).toBe(1);
    const recovered2 = await qm.getJob(j2.id);
    expect(recovered2?.attemptsStarted).toBe(1);
  });
});

describe('v6 Core Engine: Job.deferredFailure auto-fail on claim', () => {
  test('pull auto-fails deferredFailure job as unrecoverable, skips to next healthy job, and terminates on all-deferred queue', async () => {
    const dbPath = makeTempDb();
    let qm = makeManager(dbPath);

    const failedEvents: Array<{ jobId: string; error?: string; terminal?: boolean }> = [];
    qm.subscribe((ev) => {
      if (ev.eventType === EventType.Failed) {
        failedEvents.push({ jobId: ev.jobId, error: ev.error, terminal: ev.terminal });
      }
    });

    const bad1 = await qm.push('q-df', {
      data: { kind: 'bad1' },
      maxAttempts: 5,
      deferredFailure: 'quota exceeded',
      durable: true,
    });
    const badRemove = await qm.push('q-df', {
      data: { kind: 'bad-remove' },
      maxAttempts: 5,
      removeOnFail: true,
      deferredFailure: 'drop me',
      durable: true,
    });
    const good = await qm.push('q-df', {
      data: { kind: 'good' },
      durable: true,
    });

    // Restart before pulling to also prove deferredFailure survives SQLite WAL recovery
    qm.shutdown();
    managers.pop();
    qm = makeManager(dbPath);
    qm.subscribe((ev) => {
      if (ev.eventType === EventType.Failed) {
        failedEvents.push({ jobId: ev.jobId, error: ev.error, terminal: ev.terminal });
      }
    });

    const claimed = await qm.pull('q-df', 0);
    expect(claimed?.id).toBe(good.id);
    expect(claimed?.data).toEqual({ kind: 'good' });

    // bad1 must be in DLQ (unrecoverable despite maxAttempts: 5) with exact reason
    const dlqEntries = qm.getDlqEntries('q-df');
    expect(dlqEntries.length).toBe(1);
    expect(dlqEntries[0].job.id).toBe(bad1.id);
    expect(dlqEntries[0].error).toBe('quota exceeded');
    expect(dlqEntries[0].job.deferredFailure).toBeUndefined();

    // badRemove honored removeOnFail: true (not in DLQ, gone)
    expect(await qm.getJob(badRemove.id)).toBeNull();
    expect(
      failedEvents.some((e) => e.jobId === bad1.id && e.error === 'quota exceeded' && e.terminal)
    ).toBe(true);
    expect(
      failedEvents.some((e) => e.jobId === badRemove.id && e.error === 'drop me' && e.terminal)
    ).toBe(true);

    // Queue full of ONLY deferredFailure jobs terminates cleanly returning null
    for (let i = 0; i < 4; i++) {
      await qm.push('q-df-only', { data: { i }, deferredFailure: `boom-${i}` });
    }
    expect(await qm.pull('q-df-only', 0)).toBeNull();
    expect(qm.getDlqEntries('q-df-only').length).toBe(4);

    // Retrying bad1 from DLQ runs cleanly without re-failing
    expect(qm.retryDlq('q-df', bad1.id)).toBe(1);
    const retried = await qm.pull('q-df', 0);
    expect(retried?.id).toBe(bad1.id);
  });

  test('pullBatch skips deferredFailure jobs and fills batch with healthy jobs', async () => {
    const qm = makeManager();
    const d1 = await qm.push('q-df-batch', { data: { n: 1 }, deferredFailure: 'err-1' });
    const g1 = await qm.push('q-df-batch', { data: { n: 2 } });
    const d2 = await qm.push('q-df-batch', { data: { n: 3 }, deferredFailure: 'err-2' });
    const g2 = await qm.push('q-df-batch', { data: { n: 4 } });

    const pulled = await qm.pullBatch('q-df-batch', 2, 0);
    expect(pulled.map((j) => j.id)).toEqual([g1.id, g2.id]);
    const dlqIds = qm
      .getDlqEntries('q-df-batch')
      .map((e) => e.job.id)
      .sort();
    expect(dlqIds).toEqual([d1.id, d2.id].sort());

    // All-deferred batch returns []
    await qm.push('q-df-batch-empty', { data: { n: 1 }, deferredFailure: 'only-err' });
    expect(await qm.pullBatch('q-df-batch-empty', 5, 0)).toEqual([]);
  });

  test('deferredFailure honors failParentOnFailure flow propagation', async () => {
    const qm = makeManager();
    const parentId = generateJobId();
    const childId = generateJobId();
    const flow = await qm.pushFlow({
      jobs: [
        {
          id: childId,
          queue: 'q-fp-child',
          input: {
            data: { role: 'c', __parentId: parentId, __parentQueue: 'q-fp-parent' },
            parentId,
            deferredFailure: 'flow child deferred',
            failParentOnFailure: true,
          },
        },
        {
          id: parentId,
          queue: 'q-fp-parent',
          input: {
            data: { role: 'p', __childrenIds: [childId] },
            dependsOn: [childId],
            childrenIds: [childId],
          },
        },
      ],
    });
    expect(flow.jobs.length).toBe(2);
    expect(await qm.pull('q-fp-child', 0)).toBeNull();
    expect(await qm.getJobState(parentId)).toBe('failed');
  });
});

describe('v6 Core Engine: DeduplicationOptions.reschedule', () => {
  test('reschedules delayed->waiting and waiting->delayed, emits duplicated, extends TTL, and persists across SQLite restart', async () => {
    const dbPath = makeTempDb();
    let qm = makeManager(dbPath);
    const dupEvents: Array<{ jobId: string; deduplicationId?: string }> = [];
    qm.subscribe((ev) => {
      if (ev.eventType === EventType.Duplicated) {
        dupEvents.push({ jobId: ev.jobId, deduplicationId: ev.deduplicationId });
      }
    });

    // 1. Push delayed job (60s), then reschedule to immediate (delay: 0)
    const orig = await qm.push('q-resched', {
      data: { v: 1 },
      delay: 60_000,
      uniqueKey: 'key-1',
      dedup: { ttl: 5_000 },
      durable: true,
    });
    expect(await qm.getJobState(orig.id)).toBe('delayed');
    expect(await qm.pull('q-resched', 0)).toBeNull();

    const dupImmediate = await qm.push('q-resched', {
      data: { v: 2 },
      delay: 0,
      uniqueKey: 'key-1',
      dedup: { reschedule: true, extend: true, ttl: 20_000 },
      durable: true,
    });
    expect(dupImmediate.id).toBe(orig.id);
    expect(await qm.getJobState(orig.id)).toBe('waiting');
    expect(dupEvents.length).toBe(1);
    expect(dupEvents[0]).toEqual({ jobId: orig.id, deduplicationId: 'key-1' });

    // 2. Reschedule waiting job back to delayed (+60s) and verify persistence across SQLite WAL restart
    const beforePush = Date.now();
    const dupDelayed = await qm.push('q-resched', {
      data: { v: 3 },
      delay: 60_000,
      uniqueKey: 'key-1',
      dedup: { reschedule: true },
      durable: true,
    });
    expect(dupDelayed.id).toBe(orig.id);
    expect(dupDelayed.runAt).toBeGreaterThanOrEqual(beforePush + 59_000);
    expect(await qm.getJobState(orig.id)).toBe('delayed');
    expect(await qm.pull('q-resched', 0)).toBeNull();

    qm.shutdown();
    managers.pop();
    qm = makeManager(dbPath);
    const recovered = await qm.getJob(orig.id);
    expect(recovered?.runAt).toBeGreaterThanOrEqual(beforePush + 59_000);
    expect(await qm.getJobState(orig.id)).toBe('delayed');
    expect(await qm.pull('q-resched', 0)).toBeNull();
  });

  test('does NOT mutate active owner runAt and honors keepLastIfActive when active', async () => {
    const qm = makeManager();
    const j1 = await qm.push('q-resched-active', {
      data: { step: 1 },
      uniqueKey: 'active-k',
      dedup: { reschedule: true },
    });
    const pulled = await qm.pullWithLock('q-resched-active', 'w-1', 0, 30_000);
    expect(pulled.job?.id).toBe(j1.id);
    const originalRunAt = pulled.job!.runAt;

    // Reschedule while active (without keepLastIfActive) -> must NOT mutate active job's runAt
    const dup = await qm.push('q-resched-active', {
      data: { step: 2 },
      delay: 60_000,
      uniqueKey: 'active-k',
      dedup: { reschedule: true },
    });
    expect(dup.id).toBe(j1.id);
    expect((await qm.getJob(j1.id))?.runAt).toBe(originalRunAt);

    // Reschedule + keepLastIfActive while active -> stores next job to enqueue after ack
    const dupKeep = await qm.push('q-resched-active', {
      data: { step: 3 },
      uniqueKey: 'active-k',
      dedup: { reschedule: true, keepLastIfActive: true },
    });
    expect(dupKeep.id).toBe(j1.id);
    expect((await qm.getJob(j1.id))?.runAt).toBe(originalRunAt);

    await qm.ack(j1.id, { ok: true }, pulled.token!);
    const next = await qm.pull('q-resched-active', 0);
    expect(next).not.toBeNull();
    expect(next?.id).not.toBe(j1.id);
    expect(next?.data).toEqual({ step: 3 });
  });
});

describe('v6 Core Engine: MoveToDelayedOpts & RetryJobOpts', () => {
  test('moveToDelayed honors skipAttempt (true vs false vs omitted) and atomic fieldsToUpdate with SQLite persistence', async () => {
    const dbPath = makeTempDb();
    let qm = makeManager(dbPath);

    // 1. Omitted opts preserves existing behavior (attempts unchanged)
    const jDefault = await qm.push('q-mtd', { data: { v: 1 }, durable: true });
    const pDef = await qm.pullWithLock('q-mtd', 'w-1', 0, 30_000);
    expect(await qm.moveToDelayed(jDefault.id, 60_000, pDef.token!)).toBe(true);
    expect((await qm.getJob(jDefault.id))?.attempts).toBe(0);

    // 2. skipAttempt: true + fieldsToUpdate
    const jSkip = await qm.push('q-mtd-2', { data: { v: 1 }, priority: 1, durable: true });
    const pSkip = await qm.pullWithLock('q-mtd-2', 'w-1', 0, 30_000);
    expect(
      await qm.moveToDelayed(jSkip.id, 60_000, pSkip.token!, {
        skipAttempt: true,
        fieldsToUpdate: {
          data: { v: 2, patched: true },
          progress: 55,
          progressMessage: 'paused',
          deferredFailure: 'fail-when-resumed',
          opts: { priority: 9, attempts: 7, backoff: { type: 'fixed', delay: 250 } },
        },
      })
    ).toBe(true);

    const afterSkip = await qm.getJob(jSkip.id);
    expect(afterSkip?.attempts).toBe(0);
    expect(afterSkip?.data).toEqual({ v: 2, patched: true });
    expect(afterSkip?.progress).toBe(55);
    expect(afterSkip?.progressMessage).toBe('paused');
    expect(afterSkip?.deferredFailure).toBe('fail-when-resumed');
    expect(afterSkip?.priority).toBe(9);
    expect(afterSkip?.maxAttempts).toBe(7);
    expect(afterSkip?.backoffConfig).toEqual({ type: 'fixed', delay: 250 });

    // 3. skipAttempt: false increments attempts by 1
    const jCount = await qm.push('q-mtd-3', { data: { v: 1 }, durable: true });
    const pCount = await qm.pullWithLock('q-mtd-3', 'w-1', 0, 30_000);
    expect(await qm.moveToDelayed(jCount.id, 60_000, pCount.token!, { skipAttempt: false })).toBe(
      true
    );
    expect((await qm.getJob(jCount.id))?.attempts).toBe(1);

    // Restart SQLite WAL and verify all mutations survived
    qm.shutdown();
    managers.pop();
    qm = makeManager(dbPath);
    const recSkip = await qm.getJob(jSkip.id);
    expect(recSkip?.attempts).toBe(0);
    expect(recSkip?.data).toEqual({ v: 2, patched: true });
    expect(recSkip?.progress).toBe(55);
    expect(recSkip?.progressMessage).toBe('paused');
    expect(recSkip?.deferredFailure).toBe('fail-when-resumed');
    expect(recSkip?.priority).toBe(9);
    expect((await qm.getJob(jCount.id))?.attempts).toBe(1);

    // Promote jSkip and pull -> deferredFailure triggers auto-fail!
    await qm.promote(jSkip.id);
    expect(await qm.pull('q-mtd-2', 0)).toBeNull();
    expect(qm.getDlqEntries('q-mtd-2')[0]?.error).toBe('fail-when-resumed');
  });

  test('retryDlq & retryCompleted honor resetAttemptsMade, resetAttemptsStarted, and fieldsToUpdate', async () => {
    const dbPath = makeTempDb();
    let qm = makeManager(dbPath);

    // Failed job with attempts=2, attemptsStarted=2
    const jf = await qm.push('q-retry-dlq', {
      data: { v: 1 },
      maxAttempts: 2,
      backoff: 0,
      durable: true,
    });
    const pf1 = await qm.pullWithLock('q-retry-dlq', 'w', 0, 30_000);
    await qm.fail(jf.id, 'err-1', pf1.token!, false, undefined, undefined, 0);
    const pf2 = await qm.pullWithLock('q-retry-dlq', 'w', 0, 30_000);
    await qm.fail(jf.id, 'err-2', pf2.token!, false, undefined, undefined, 0);
    expect(await qm.getJobState(jf.id)).toBe('failed');

    // Retry preserving both attemptsMade and attemptsStarted + updating data
    expect(
      qm.retryDlq('q-retry-dlq', jf.id, undefined, {
        resetAttemptsMade: false,
        resetAttemptsStarted: false,
        fieldsToUpdate: { data: { v: 2, fixed: true } },
      })
    ).toBe(1);
    const afterPreserve = await qm.getJob(jf.id);
    expect(afterPreserve?.attempts).toBe(2);
    expect(afterPreserve?.attemptsStarted).toBe(2);
    expect(afterPreserve?.data).toEqual({ v: 2, fixed: true });

    // Pull & fail again (attemptsStarted=3, attempts=3) then retry resetting both
    const pf3 = await qm.pullWithLock('q-retry-dlq', 'w', 0, 30_000);
    await qm.fail(jf.id, 'err-3', pf3.token!, true);
    expect(
      qm.retryDlq('q-retry-dlq', jf.id, undefined, {
        resetAttemptsMade: true,
        resetAttemptsStarted: true,
      })
    ).toBe(1);
    const afterReset = await qm.getJob(jf.id);
    expect(afterReset?.attempts).toBe(0);
    expect(afterReset?.attemptsStarted).toBe(0);

    // Completed job retry with resetAttemptsMade: false, resetAttemptsStarted: true, fieldsToUpdate
    const jc = await qm.push('q-retry-comp', {
      data: { run: 1 },
      maxAttempts: 3,
      backoff: 0,
      durable: true,
    });
    const pc1 = await qm.pullWithLock('q-retry-comp', 'w', 0, 30_000);
    await qm.fail(jc.id, 'first-fail', pc1.token!, false, undefined, undefined, 0);
    const pc2 = await qm.pullWithLock('q-retry-comp', 'w', 0, 30_000);
    await qm.ack(jc.id, { ok: true }, pc2.token!);
    expect(await qm.getJobState(jc.id)).toBe('completed');

    expect(
      qm.retryCompleted('q-retry-comp', jc.id, {
        resetAttemptsMade: false,
        resetAttemptsStarted: true,
        fieldsToUpdate: { data: { run: 2 }, deferredFailure: 'stop-rerun' },
      })
    ).toBe(1);

    // Verify SQLite WAL restart preserves completed-retry options & data
    qm.shutdown();
    managers.pop();
    qm = makeManager(dbPath);
    const recComp = await qm.getJob(jc.id);
    expect(recComp?.attempts).toBe(1);
    expect(recComp?.attemptsStarted).toBe(0);
    expect(recComp?.data).toEqual({ run: 2 });
    expect(recComp?.deferredFailure).toBe('stop-rerun');
  });
});

describe('v6 Core Engine: CronJob startDate, endDate, schedulerKey', () => {
  test('honors future startDate, exhausts on endDate, and cleanly persists via SQLite without leaking __bqCronMeta', async () => {
    const dbPath = makeTempDb();
    const now = Date.now();
    const futureStart = now + 120_000;
    const futureEnd = futureStart + 60_000;

    let qm = makeManager(dbPath);
    const futureCron = qm.addCron({
      name: 'future-window',
      queue: 'q-cron',
      data: { tag: 'window' },
      repeatEvery: 10_000,
      startDate: futureStart,
      endDate: futureEnd,
      schedulerKey: 'sched:future-window',
    });
    expect(futureCron.nextRun).toBeGreaterThanOrEqual(futureStart);
    expect(futureCron.startDate).toBe(futureStart);
    expect(futureCron.endDate).toBe(futureEnd);
    expect(futureCron.schedulerKey).toBe('sched:future-window');

    // Cron with jobOptions + meta
    qm.addCron({
      name: 'with-opts',
      queue: 'q-cron',
      data: { tag: 'opts' },
      repeatEvery: 10_000,
      startDate: futureStart,
      endDate: futureEnd,
      schedulerKey: 'sched:with-opts',
      jobOptions: { maxAttempts: 5, removeOnComplete: true },
    });

    // Cron whose endDate is already in the past -> immediately exhausted (nextRun = 0)
    const pastCron = qm.addCron({
      name: 'past-end',
      queue: 'q-cron-past',
      data: { tag: 'past' },
      repeatEvery: 1_000,
      immediately: true,
      endDate: now - 1_000,
    });
    expect(pastCron.nextRun).toBe(0);

    // Cron allowing exactly 1 immediate run then nextRun > endDate -> exhausts after 1 fire
    const singleRun = qm.addCron({
      name: 'single-window',
      queue: 'q-cron-single',
      data: { tag: 'single' },
      repeatEvery: 60_000,
      immediately: true,
      endDate: now + 5_000,
    });
    expect(singleRun.nextRun).toBeGreaterThan(0);
    await tickCron(qm);
    expect(qm.getJobs('q-cron-single', { state: ['waiting', 'prioritized'] }).length).toBe(1);
    expect(qm.getCron('single-window')?.nextRun).toBe(0);
    expect(qm.getJobs('q-cron-past', { state: ['waiting', 'prioritized'] }).length).toBe(0);
    expect(qm.getJobs('q-cron', { state: ['waiting', 'prioritized'] }).length).toBe(0);

    // Restart SQLite and verify clean round-trip with ZERO __bqCronMeta leak in jobOptions
    qm.shutdown();
    managers.pop();

    const rawStorage = new SqliteStorage({ path: dbPath });
    const loaded = rawStorage.loadCronJobs();
    rawStorage.close();

    const loadedNoOpts = loaded.find((c) => c.name === 'future-window')!;
    expect(loadedNoOpts.startDate).toBe(futureStart);
    expect(loadedNoOpts.endDate).toBe(futureEnd);
    expect(loadedNoOpts.schedulerKey).toBe('sched:future-window');
    expect(loadedNoOpts.jobOptions).toBeNull();

    const loadedWithOpts = loaded.find((c) => c.name === 'with-opts')!;
    expect(loadedWithOpts.startDate).toBe(futureStart);
    expect(loadedWithOpts.endDate).toBe(futureEnd);
    expect(loadedWithOpts.schedulerKey).toBe('sched:with-opts');
    expect(loadedWithOpts.jobOptions).toEqual({ maxAttempts: 5, removeOnComplete: true });
    expect('__bqCronMeta' in (loadedWithOpts.jobOptions as Record<string, unknown>)).toBe(false);

    // Also verify createCronJob clamps nextRun > endDate to 0
    const clamped = createCronJob(
      { name: 'clamp', queue: 'q', data: {}, repeatEvery: 1000, endDate: 500 },
      1000
    );
    expect(clamped.nextRun).toBe(0);
  });
});

describe('v6 Core Engine: EventsManager monotonic ring buffer for lastEventId replay', () => {
  test('assigns strictly monotonic IDs, replays from 0/0-0/lastEventId, bounds history, and cleans up on clear/obliterate', async () => {
    const wm = new WebhookManager({ validateUrls: false });
    const em = new EventsManager(wm);

    // Even with zero subscribers, events are captured in history while needsBroadcast() stays false
    expect(em.needsBroadcast()).toBe(false);
    const fixedTs = 1_760_000_000_000;
    const emittedIds: string[] = [];
    for (let i = 1; i <= 5; i++) {
      em.broadcast({
        eventType: EventType.Pushed,
        queue: 'q-a',
        jobId: `j-${i}` as JobId,
        timestamp: fixedTs,
      });
    }
    em.broadcast({
      eventType: EventType.Pushed,
      queue: 'q-b',
      jobId: 'jb-1' as JobId,
      timestamp: fixedTs,
    });

    const allA = em.getEventsSince('q-a', '0');
    expect(allA.length).toBe(5);
    expect(em.getEventsSince('q-a', '0-0').map((e) => e.id)).toEqual(allA.map((e) => e.id));
    expect(em.getEventsSince('q-b', '0').length).toBe(1);
    expect(em.getEventsSince('q-a', '$')).toEqual([]);

    for (const entry of allA) {
      expect(entry.id).toMatch(/^\d+-\d+$/);
      emittedIds.push(entry.id);
    }
    // Strictly increasing sequence within same timestamp
    for (let i = 1; i < emittedIds.length; i++) {
      const [tsPrev, seqPrev] = emittedIds[i - 1].split('-').map(Number);
      const [tsCur, seqCur] = emittedIds[i].split('-').map(Number);
      expect(tsCur > tsPrev || (tsCur === tsPrev && seqCur > seqPrev)).toBe(true);
    }

    // Replay strictly after index 2 -> returns indices 3 and 4
    const sinceMid = em.getEventsSince('q-a', allA[2].id);
    expect(sinceMid.map((e) => e.event.jobId)).toEqual(['j-4', 'j-5']);

    // Bounded ring buffer via setMaxHistoryPerQueue(3)
    em.setMaxHistoryPerQueue(3);
    expect(em.getEventsSince('q-a', '0').map((e) => e.event.jobId)).toEqual(['j-3', 'j-4', 'j-5']);
    em.broadcast({
      eventType: EventType.Completed,
      queue: 'q-a',
      jobId: 'j-6' as JobId,
      timestamp: fixedTs + 1,
    });
    expect(em.getEventsSince('q-a', '0').map((e) => e.event.jobId)).toEqual(['j-4', 'j-5', 'j-6']);

    // clear() releases all history
    em.clear();
    expect(em.getEventsSince('q-a', '0')).toEqual([]);
    expect(em.getEventsSince('q-b', '0')).toEqual([]);

    // QueueManager integration + obliterate clears per-queue history
    const qm = makeManager();
    const job = await qm.push('q-ev', { data: { ok: 1 } });
    const historyBefore = qm.getEventsSince('q-ev', '0');
    expect(historyBefore.length).toBeGreaterThanOrEqual(1);
    expect(historyBefore.some((e) => e.event.jobId === job.id)).toBe(true);

    qm.obliterate('q-ev');
    expect(qm.getEventsSince('q-ev', '0')).toEqual([]);
  });
});

describe('v6 Core Engine: R1-B regressions (#5, #6, #7, #18, #20, #21, #22, #32)', () => {
  test('#5: CronExecution.load removes endDate-exhausted crons from cronHeap and never fires from 1970', async () => {
    const scheduler = new CronScheduler();
    let pushed = 0;
    const persisted: Array<{ name: string; executions: number; nextRun: number }> = [];
    scheduler.setPushCallback(async () => {
      pushed++;
    });
    scheduler.setPersistCallback((name, executions, nextRun) => {
      persisted.push({ name, executions, nextRun });
    });

    const now = Date.now();
    // nextRun is past due, endDate is in the future, skipMissedOnRestart advances nextRun > endDate
    const cron = createCronJob(
      {
        name: 'exhausted-on-load',
        queue: 'q-cron-r5',
        data: { k: 1 },
        repeatEvery: 60_000,
        skipMissedOnRestart: true,
        endDate: now + 5_000,
      },
      now - 5_000
    );

    // Only 1 cron in heap -> heap.size <= 31 so maybeCompactHeap() would skip!
    scheduler.load([cron]);
    expect(cron.nextRun).toBe(0);
    expect(scheduler.getStats().nextRun).toBeNull();

    const tick = (scheduler as unknown as { tick(): Promise<void> }).tick.bind(scheduler);
    await tick();
    await tick();
    await tick();

    expect(pushed).toBe(0);
    expect(cron.nextRun).toBe(0);
    expect(persisted.every((p) => p.nextRun === 0 || p.nextRun > now)).toBe(true);
    scheduler.stop();
  });

  test('#6: fieldsToUpdate maxAttempts/attempts and numeric backoff survive SQLite WAL restart', async () => {
    const dbPath = makeTempDb();
    let qm = makeManager(dbPath);

    // 1. Active moveToDelayed
    const jActive = await qm.push('q-r6-active', {
      data: { k: 'active' },
      maxAttempts: 2,
      backoff: 100,
      durable: true,
    });
    const pulled = await qm.pullWithLock('q-r6-active', 'w-1', 0, 30_000);
    expect(
      await qm.moveToDelayed(jActive.id, 60_000, pulled.token!, {
        fieldsToUpdate: { opts: { attempts: 9, backoff: 750 } },
      })
    ).toBe(true);

    // 2. Queued changeDelay
    const jWaiting = await qm.push('q-r6-wait', {
      data: { k: 'wait' },
      maxAttempts: 2,
      backoff: 100,
      delay: 30_000,
      durable: true,
    });
    expect(
      await qm.changeDelay(jWaiting.id, 60_000, undefined, {
        fieldsToUpdate: { opts: { maxAttempts: 8, backoff: 333 } },
      })
    ).toBe(true);

    // 3. Completed retry
    const jComp = await qm.push('q-r6-comp', {
      data: { k: 'comp' },
      maxAttempts: 2,
      backoff: 100,
      durable: true,
    });
    const pComp = await qm.pullWithLock('q-r6-comp', 'w-1', 0, 30_000);
    await qm.ack(jComp.id, { ok: 1 }, pComp.token!);
    expect(
      qm.retryCompleted('q-r6-comp', jComp.id, {
        fieldsToUpdate: { opts: { maxAttempts: 11, backoff: 420 } },
      })
    ).toBe(1);

    // Full SQLite WAL restart
    qm.shutdown();
    managers.pop();
    qm = makeManager(dbPath);

    const recActive = await qm.getJob(jActive.id);
    expect(recActive?.maxAttempts).toBe(9);
    expect(recActive?.backoff).toBe(750);
    expect(recActive?.backoffConfig).toBeNull();

    const recWaiting = await qm.getJob(jWaiting.id);
    expect(recWaiting?.maxAttempts).toBe(8);
    expect(recWaiting?.backoff).toBe(333);
    expect(recWaiting?.backoffConfig).toBeNull();

    const recComp = await qm.getJob(jComp.id);
    expect(recComp?.maxAttempts).toBe(11);
    expect(recComp?.backoff).toBe(420);
    expect(recComp?.backoffConfig).toBeNull();
  });

  test('#7: moveJobToDelayed rejects invalid fieldsToUpdate.data on active flow job without orphaning it', async () => {
    const qm = makeManager();
    const parentId = generateJobId();
    const childId = generateJobId();
    await qm.pushFlow({
      jobs: [
        {
          id: childId,
          queue: 'q-r7-child',
          input: {
            data: { step: 1, __parentId: parentId, __parentQueue: 'q-r7-parent' },
            parentId,
          },
        },
        {
          id: parentId,
          queue: 'q-r7-parent',
          input: {
            data: { role: 'parent', __childrenIds: [childId] },
            dependsOn: [childId],
            childrenIds: [childId],
          },
        },
      ],
    });

    const pulled = await qm.pullWithLock('q-r7-child', 'w-r7', 0, 30_000);
    expect(pulled.job?.id).toBe(childId);

    await expect(
      qm.moveToDelayed(childId, 60_000, pulled.token!, {
        fieldsToUpdate: { data: 'not-an-object' },
      })
    ).rejects.toThrow(/flow job data must be an object/);

    await expect(
      qm.moveToDelayed(childId, 60_000, pulled.token!, {
        fieldsToUpdate: { data: { __parentId: 'forged' } },
      })
    ).rejects.toThrow(/reserved/);

    // Job must STILL be active with valid ownership and ack cleanly!
    expect(await qm.getJobState(childId)).toBe('active');
    await qm.ack(childId, { done: true }, pulled.token!);
    expect(await qm.getJobState(childId)).toBe('completed');

    // Queued flow job changeDelay rejects invalid data without mutating priority
    const qChildId = generateJobId();
    const qParentId = generateJobId();
    await qm.pushFlow({
      jobs: [
        {
          id: qChildId,
          queue: 'q-r7-queued',
          input: {
            data: { step: 1, __parentId: qParentId, __parentQueue: 'q-r7-qp' },
            parentId: qParentId,
            priority: 3,
            delay: 60_000,
          },
        },
        {
          id: qParentId,
          queue: 'q-r7-qp',
          input: {
            data: { role: 'p', __childrenIds: [qChildId] },
            dependsOn: [qChildId],
            childrenIds: [qChildId],
          },
        },
      ],
    });
    await expect(
      qm.changeDelay(qChildId, 30_000, undefined, {
        fieldsToUpdate: { priority: 9, data: 'scalar' },
      })
    ).rejects.toThrow(/flow job data must be an object/);
    expect((await qm.getJob(qChildId))?.priority).toBe(3);
  });

  test('#18: changeWaitingDelayWithOpts preserves PriorityQueueCounters.byPriority when priority changes', async () => {
    const qm = makeManager();
    const job = await qm.push('q-r18', { data: { v: 1 }, priority: 2, delay: 60_000 });
    expect(qm.getCountsPerPriority('q-r18')).toEqual({ 2: 1 });

    expect(
      await qm.changeDelay(job.id, 30_000, undefined, {
        fieldsToUpdate: { priority: 7 },
      })
    ).toBe(true);
    expect(qm.getCountsPerPriority('q-r18')).toEqual({ 7: 1 });

    expect(await qm.cancel(job.id)).toBe(true);
    expect(qm.getCountsPerPriority('q-r18')).toEqual({});
  });

  test('#20a & #20c: TCP SubscribeEvents preserves same-ms distinct events and never resurrects superseded pipelined subscriptions', async () => {
    const qm = makeManager();
    const server = createTcpServer(qm, { hostname: '127.0.0.1', port: 0 });
    const sockets: Array<{ end(): void }> = [];

    const openRawClient = async () => {
      const parser = new FrameParser();
      const frames: Array<Record<string, unknown>> = [];
      const socket = await Bun.connect({
        hostname: '127.0.0.1',
        port: server.server.port,
        socket: {
          data(_sock, chunk) {
            for (const raw of parser.addData(new Uint8Array(chunk))) {
              frames.push(decodeMessagePack<Record<string, unknown>>(raw));
            }
          },
          open() {},
          close() {},
          error() {},
        },
      });
      sockets.push(socket);
      return { socket, frames };
    };

    try {
      // 20a: Two distinct same-ms duplicated events straddling replay + live buffer must BOTH arrive
      let matchedSameMs = false;
      for (let attempt = 0; attempt < 15 && !matchedSameMs; attempt++) {
        const qSame = `q-r20a-${attempt}`;
        const raw = await openRawClient();
        await qm.push(qSame, { data: { v: 0 }, uniqueKey: 'dup-k' });
        // Emit dup #1 into replay history, then pipeline SubscribeEvents('0-0') + dup #2 PUSH
        // (routeCoreCommand runs on microtask 1, BEFORE SubscribeEvents's replay resolves!)
        await qm.push(qSame, { data: { v: 1 }, uniqueKey: 'dup-k' });
        const fSub = encodeFramedMessagePack({
          cmd: 'SubscribeEvents',
          queue: qSame,
          eventTypes: ['duplicated'],
          lastEventId: '0-0',
          reqId: 'sub1',
        });
        const fDup2 = encodeFramedMessagePack({
          cmd: 'PUSH',
          queue: qSame,
          data: { v: 2 },
          uniqueKey: 'dup-k',
          reqId: 'dup2',
        });
        const combined = new Uint8Array(fDup2.length + fSub.length);
        combined.set(fDup2, 0);
        combined.set(fSub, fDup2.length);
        raw.socket.write(combined);

        const deadline2 = Date.now() + 2_000;
        while (
          (!raw.frames.some((f) => f.reqId === 'sub1') ||
            !raw.frames.some((f) => f.reqId === 'dup2')) &&
          Date.now() < deadline2
        ) {
          await Bun.sleep(5);
        }
        await Bun.sleep(40);
        const dupHistory = qm
          .getEventsSince(qSame, '0')
          .filter((h) => h.event.eventType === EventType.Duplicated);
        expect(dupHistory.length).toBe(2);
        const receivedDup = raw.frames
          .filter((f) => f.type === 'event')
          .map((f) => f.event as JobEvent)
          .filter((e) => e.eventType === EventType.Duplicated);
        if (dupHistory[0].event.timestamp === dupHistory[1].event.timestamp) {
          matchedSameMs = true;
          expect(receivedDup.length).toBe(2);
          expect(receivedDup.map((e) => e.eventId)).toEqual(dupHistory.map((h) => h.id));
        }
      }
      expect(matchedSameMs).toBe(true);

      // 20c (1): Pipelined SubscribeEvents(q1, '0-0') + UnsubscribeEvents must NEVER resurrect q1
      await qm.push('q-r20c-1', { data: { n: 1 } });
      const c1 = await openRawClient();
      const subQ1 = encodeFramedMessagePack({
        cmd: 'SubscribeEvents',
        queue: 'q-r20c-1',
        lastEventId: '0-0',
        reqId: 's1',
      });
      const unsub = encodeFramedMessagePack({
        cmd: 'UnsubscribeEvents',
        reqId: 'u1',
      });
      const pkt1 = new Uint8Array(subQ1.length + unsub.length);
      pkt1.set(subQ1, 0);
      pkt1.set(unsub, subQ1.length);
      c1.socket.write(pkt1);

      const d1 = Date.now() + 2_000;
      while (
        (!c1.frames.some((f) => f.reqId === 's1') || !c1.frames.some((f) => f.reqId === 'u1')) &&
        Date.now() < d1
      ) {
        await Bun.sleep(5);
      }
      await qm.push('q-r20c-1', { data: { n: 2 } });
      await Bun.sleep(50);
      expect(c1.frames.filter((f) => f.type === 'event')).toEqual([]);

      // 20c (2): Pipelined SubscribeEvents(q1, '0-0') + SubscribeEvents(q2) must keep q2 only
      const c2 = await openRawClient();
      const subA = encodeFramedMessagePack({
        cmd: 'SubscribeEvents',
        queue: 'q-r20c-1',
        lastEventId: '0-0',
        reqId: 'sa',
      });
      const subB = encodeFramedMessagePack({
        cmd: 'SubscribeEvents',
        queue: 'q-r20c-2',
        reqId: 'sb',
      });
      const pkt2 = new Uint8Array(subA.length + subB.length);
      pkt2.set(subA, 0);
      pkt2.set(subB, subA.length);
      c2.socket.write(pkt2);

      const d2 = Date.now() + 2_000;
      while (
        (!c2.frames.some((f) => f.reqId === 'sa') || !c2.frames.some((f) => f.reqId === 'sb')) &&
        Date.now() < d2
      ) {
        await Bun.sleep(5);
      }
      await qm.push('q-r20c-1', { data: { n: 3 } });
      const j2 = await qm.push('q-r20c-2', { data: { ok: true } });
      const d3 = Date.now() + 2_000;
      while (
        !c2.frames.some(
          (f) => f.type === 'event' && (f.event as JobEvent).jobId === String(j2.id)
        ) &&
        Date.now() < d3
      ) {
        await Bun.sleep(5);
      }
      const evs = c2.frames.filter((f) => f.type === 'event').map((f) => f.event as JobEvent);
      expect(evs.every((e) => e.queue === 'q-r20c-2')).toBe(true);
      expect(evs.some((e) => e.jobId === String(j2.id))).toBe(true);
    } finally {
      for (const s of sockets) s.end();
      server.stop();
    }
  });

  test('#21: pullBatch returns healthy jobs when deferredFailure auto-fail races with concurrent discard', async () => {
    const qm = makeManager();
    const bad1 = await qm.push('q-r21', { data: { n: 1 }, deferredFailure: 'boom-1' });
    const bad2 = await qm.push('q-r21', { data: { n: 2 }, deferredFailure: 'boom-2' });
    const good1 = await qm.push('q-r21', { data: { n: 3 } });
    const good2 = await qm.push('q-r21', { data: { n: 4 } });

    let discardedBad2 = false;
    const unsub = qm.subscribe((ev) => {
      if (ev.eventType === EventType.Failed && ev.jobId === bad1.id && !discardedBad2) {
        discardedBad2 = true;
        // Synchronously claims bad2's processing lock and removes it before failDeferredJob(bad2)
        void qm.discard(bad2.id);
      }
    });

    try {
      const pulled = await qm.pullBatch('q-r21', 4, 0);
      expect(discardedBad2).toBe(true);
      expect(pulled.map((j) => j.id)).toEqual([good1.id, good2.id]);
      // Neither good1 nor good2 was orphaned; both ack cleanly
      await qm.ack(good1.id, { ok: 1 });
      await qm.ack(good2.id, { ok: 2 });
      expect(await qm.getJobState(good1.id)).toBe('completed');
      expect(await qm.getJobState(good2.id)).toBe('completed');
    } finally {
      unsub();
    }
  });

  test('#22: fieldsToUpdate clamps delay and validates/clamps progress to [0, 100]', async () => {
    expect(validateFieldsToUpdate({ progress: Number.NaN })).not.toBeNull();
    expect(validateFieldsToUpdate({ progress: Number.POSITIVE_INFINITY })).not.toBeNull();
    expect(validateFieldsToUpdate({ progress: Number.NEGATIVE_INFINITY })).not.toBeNull();
    expect(validateFieldsToUpdate({ progress: 50 })).toBeNull();

    const qm = makeManager();
    const j1 = await qm.push('q-r22', { data: { v: 1 } });
    const p1 = await qm.pullWithLock('q-r22', 'w', 0, 30_000);
    await expect(
      qm.moveToDelayed(j1.id, 10_000, p1.token!, { fieldsToUpdate: { progress: Number.NaN } })
    ).rejects.toThrow(/progress/i);
    await expect(
      qm.moveToDelayed(j1.id, 10_000, p1.token!, {
        fieldsToUpdate: { progress: Number.POSITIVE_INFINITY },
      })
    ).rejects.toThrow(/progress/i);

    expect(
      await qm.moveToDelayed(j1.id, 60_000, p1.token!, {
        fieldsToUpdate: { progress: 150 },
      })
    ).toBe(true);
    expect((await qm.getJob(j1.id))?.progress).toBe(100);

    expect(
      await qm.changeDelay(j1.id, 60_000, undefined, {
        fieldsToUpdate: { progress: -25 },
      })
    ).toBe(true);
    expect((await qm.getJob(j1.id))?.progress).toBe(0);

    // Retry with huge delay: 1e20 -> clamped to MAX_JOB_DURATION_MS
    const j2 = await qm.push('q-r22-delay', { data: { v: 1 }, maxAttempts: 1 });
    const p2 = await qm.pullWithLock('q-r22-delay', 'w', 0, 30_000);
    await qm.fail(j2.id, 'err', p2.token!, true);
    const beforeRetry = Date.now();
    expect(
      qm.retryDlq('q-r22-delay', j2.id, undefined, {
        fieldsToUpdate: { delay: 1e20, progress: 250 },
      })
    ).toBe(1);
    const retried = await qm.getJob(j2.id);
    expect(retried?.progress).toBe(100);
    expect(retried!.runAt).toBeLessThanOrEqual(beforeRetry + MAX_JOB_DURATION_MS + 5_000);
    expect(retried!.runAt).toBeGreaterThanOrEqual(beforeRetry + MAX_JOB_DURATION_MS - 5_000);
  });

  test('#32: EventsManager malformed cursors return [] and bare numeric cursor aligns with PG seq', () => {
    const wm = new WebhookManager({ validateUrls: false });
    const em = new EventsManager(wm);
    const ts = 1_760_000_000_000;
    for (let i = 1; i <= 5; i++) {
      em.broadcast({
        eventType: EventType.Pushed,
        queue: 'q-r32',
        jobId: `j-${i}` as JobId,
        timestamp: ts,
      });
    }
    const all = em.getEventsSince('q-r32', '0');
    expect(all.length).toBe(5);

    // Malformed cursors MUST return [] (never lexicographic replay-all!)
    expect(em.getEventsSince('q-r32', '!')).toEqual([]);
    expect(em.getEventsSince('q-r32', '-1')).toEqual([]);
    expect(em.getEventsSince('q-r32', 'not-a-cursor')).toEqual([]);
    expect(em.getEventsSince('q-r32', '99999999999999999999999-1')).toEqual([]);

    // Bare positive numeric cursor matches seq (same as PG event.id)
    const seq2 = all[1].id.split('-')[1];
    expect(em.getEventsSince('q-r32', seq2).map((e) => e.event.jobId)).toEqual([
      'j-3',
      'j-4',
      'j-5',
    ]);
  });

  test('pullBatch healthy fast-path avoids extra microtask hop and pull survives concurrent discard on deferredFailure', async () => {
    const qm = makeManager();
    const healthy1 = await qm.push('q-fast-single', { data: { n: 1 } });
    const healthy2 = await qm.push('q-fast-batch', { data: { n: 2 } });

    const countMicrotasks = async <T>(p: Promise<T>): Promise<{ value: T; ticks: number }> => {
      let settled = false;
      let ticks = 0;
      const valuePromise = p.then((value) => {
        settled = true;
        return value;
      });
      const pump = (): void => {
        if (settled) return;
        ticks++;
        queueMicrotask(pump);
      };
      queueMicrotask(pump);
      const value = await valuePromise;
      return { value, ticks };
    };

    const single = await countMicrotasks(qm.pull('q-fast-single', 0));
    const batch = await countMicrotasks(qm.pullBatch('q-fast-batch', 2, 0));
    expect(single.value?.id).toBe(healthy1.id);
    expect(batch.value.map((j) => j.id)).toEqual([healthy2.id]);
    // Healthy pullBatch must not incur an extra async await hop over single pull
    expect(batch.ticks).toBeLessThanOrEqual(single.ticks);

    // Single pullJob survives concurrent discard during deferredFailure auto-fail
    const bad = await qm.push('q-pull-discard', { data: { n: 1 }, deferredFailure: 'boom' });
    const good = await qm.push('q-pull-discard', { data: { n: 2 } });
    let discarded = false;
    const unsub = qm.subscribe((ev) => {
      if (ev.eventType === EventType.Pulled && ev.jobId === bad.id && !discarded) {
        discarded = true;
        void qm.discard(bad.id);
      }
    });
    try {
      const next = await qm.pull('q-pull-discard', 0);
      expect(discarded).toBe(true);
      expect(next?.id).toBe(good.id);
      await qm.ack(good.id, { ok: true });
      expect(await qm.getJobState(good.id)).toBe('completed');
    } finally {
      unsub();
    }
  });
});
