/**
 * Tests for batch acknowledgement helpers (ackHelpers.ts / ack/extract.ts / ack/batch.ts)
 * Exercises extractJobsChecked, releaseResources, and finalizeBatchAck through real
 * QueueManager instances (in-memory and SQLite-backed) with zero mocks.
 */

import { afterEach, describe, expect, test } from 'bun:test';
import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { QueueManager } from '../src/application/queueManager';
import { jobId, type Job } from '../src/domain/types/job';
import { EventType, type JobEvent } from '../src/domain/types/queue';

const managers: QueueManager[] = [];
const tempDirs: string[] = [];

function createManager(config?: ConstructorParameters<typeof QueueManager>[0]): QueueManager {
  const qm = new QueueManager(config);
  managers.push(qm);
  return qm;
}

async function createSqliteManager(): Promise<{ qm: QueueManager; dataPath: string }> {
  const dir = await mkdtemp(join(tmpdir(), 'bq-ack-helpers-'));
  tempDirs.push(dir);
  const dataPath = join(dir, 'queue.db');
  return { qm: createManager({ dataPath }), dataPath };
}

async function pushAndPullBatch(
  qm: QueueManager,
  queue: string,
  count: number,
  optionsFn?: (index: number) => Partial<Parameters<QueueManager['push']>[1]>
): Promise<Job[]> {
  for (let i = 0; i < count; i++) {
    await qm.push(queue, { data: { index: i }, ...optionsFn?.(i) });
  }
  const pulled = await qm.pullBatch(queue, count);
  expect(pulled).toHaveLength(count);
  return pulled;
}

async function waitUntil(
  predicate: () => Promise<boolean> | boolean,
  timeoutMs = 2000
): Promise<void> {
  const deadline = Date.now() + timeoutMs;
  while (Date.now() < deadline) {
    if (await predicate()) return;
    await Bun.sleep(10);
  }
  throw new Error(`Timed out after ${timeoutMs}ms`);
}

afterEach(async () => {
  for (const qm of managers.splice(0)) qm.shutdown();
  for (const dir of tempDirs.splice(0)) {
    await rm(dir, { recursive: true, force: true });
  }
});

// ============================================================================
// Batch extraction (ackBatch >= 5 jobs exercises extractJobsChecked directly)
// ============================================================================

describe('batch ack extraction', () => {
  test('extracts and completes active jobs across multiple queues and processing shards', async () => {
    const qm = createManager();
    const pulled: Job[] = [];
    for (let q = 0; q < 3; q++) {
      pulled.push(...(await pushAndPullBatch(qm, `extract-q-${q}`, 7)));
    }
    expect(pulled).toHaveLength(21);
    expect(qm.getStats().active).toBe(21);

    await qm.ackBatch(pulled.map((j) => j.id));

    expect(qm.getStats().active).toBe(0);
    expect(qm.getStats().completed).toBe(21);
    expect(qm.getStats().totalCompleted).toBe(21n);
    for (const job of pulled) {
      expect(await qm.getJobState(job.id)).toBe('completed');
    }
  });

  test('leaves unrelated active jobs untouched during batch ack', async () => {
    const qm = createManager();
    const acked = await pushAndPullBatch(qm, 'batch-acked', 6);
    const untouched = await pushAndPullBatch(qm, 'batch-untouched', 2);

    await qm.ackBatch(acked.map((j) => j.id));

    expect(qm.getStats().active).toBe(2);
    for (const job of acked) {
      expect(await qm.getJobState(job.id)).toBe('completed');
    }
    for (const job of untouched) {
      expect(await qm.getJobState(job.id)).toBe('active');
    }
  });

  test('completes active jobs in the batch and rejects missing IDs', async () => {
    const qm = createManager();
    const pulled = await pushAndPullBatch(qm, 'missing-id-batch', 5);
    const missingId = jobId('missing-job-id');

    await expect(qm.ackBatch([...pulled.map((j) => j.id), missingId])).rejects.toThrow(
      /not found or not in processing state/
    );

    expect(qm.getStats().active).toBe(0);
    expect(qm.getStats().totalCompleted).toBe(5n);
    for (const job of pulled) {
      expect(await qm.getJobState(job.id)).toBe('completed');
    }
  });

  test('empty batch ack is a no-op', async () => {
    const qm = createManager();
    const events: JobEvent[] = [];
    const unsubscribe = qm.subscribe((event) => events.push(event));
    try {
      await qm.ackBatch([]);
      await qm.ackBatchWithResults([]);

      expect(qm.getStats().totalCompleted).toBe(0n);
      expect(events).toHaveLength(0);
    } finally {
      unsubscribe();
    }
  });
});

// ============================================================================
// Batch ack with results (exercises extractJobsChecked + finalizeBatchAck)
// ============================================================================

describe('batch ack with results', () => {
  test('preserves per-job results and omits undefined results', async () => {
    const qm = createManager();
    const pulled = await pushAndPullBatch(qm, 'results-q', 6);

    await qm.ackBatchWithResults(
      pulled.map((job, idx) => ({
        id: job.id,
        result: idx === 5 ? undefined : { status: 'ok', count: idx * 10 },
      }))
    );

    expect(qm.getStats().active).toBe(0);
    expect(qm.getStats().totalCompleted).toBe(6n);
    for (let idx = 0; idx < 5; idx++) {
      expect(qm.getResult(pulled[idx].id)).toEqual({ status: 'ok', count: idx * 10 });
      expect(await qm.getResultAsync(pulled[idx].id)).toEqual({ status: 'ok', count: idx * 10 });
    }
    expect(qm.getResult(pulled[5].id)).toBeUndefined();
    expect(await qm.getJobState(pulled[5].id)).toBe('completed');
  });

  test('ackBatch without results stores no results', async () => {
    const qm = createManager();
    const pulled = await pushAndPullBatch(qm, 'no-results-q', 5);

    await qm.ackBatch(pulled.map((j) => j.id));

    for (const job of pulled) {
      expect(await qm.getJobState(job.id)).toBe('completed');
      expect(qm.getResult(job.id)).toBeUndefined();
    }
  });
});

// ============================================================================
// Resource release across shards (concurrency, uniqueKey, FIFO groups)
// ============================================================================

describe('batch ack resource release', () => {
  test('releases concurrency slots, uniqueKeys, and FIFO group slots across multiple queues', async () => {
    const qm = createManager();
    qm.setConcurrency('emails', 3);
    qm.setConcurrency('payments', 3);

    const emailJobs: Job[] = [];
    for (let i = 0; i < 3; i++) {
      await qm.push('emails', {
        data: { i },
        uniqueKey: `email-uk-${i}`,
        groupId: `email-group-${i}`,
      });
    }
    const paymentJobs: Job[] = [];
    for (let i = 0; i < 3; i++) {
      await qm.push('payments', {
        data: { i },
        uniqueKey: `pay-uk-${i}`,
        groupId: `pay-group-${i}`,
      });
    }

    // Queue extra jobs blocked behind concurrency limits.
    await qm.push('emails', { data: { i: 99 } });
    await qm.push('payments', { data: { i: 99 } });

    emailJobs.push(...(await qm.pullBatch('emails', 3, 0, undefined, { concurrency: 1 })));
    paymentJobs.push(...(await qm.pullBatch('payments', 3, 0, undefined, { concurrency: 1 })));
    expect(emailJobs).toHaveLength(3);
    expect(paymentJobs).toHaveLength(3);

    // Concurrency limits are saturated before batch ack.
    expect(await qm.pull('emails', 0)).toBeNull();
    expect(await qm.pull('payments', 0)).toBeNull();

    // Duplicate uniqueKey returns existing active job ID before release.
    const emailJob0 = emailJobs.find((j) => j.uniqueKey === 'email-uk-0')!;
    expect(emailJob0).toBeDefined();
    const dupEmail = await qm.push('emails', { data: { dup: true }, uniqueKey: 'email-uk-0' });
    expect(dupEmail.id).toBe(emailJob0.id);

    // Ack all 6 jobs across both queues in one batch (exercises releaseResources across shards).
    await qm.ackBatch([...emailJobs, ...paymentJobs].map((j) => j.id));

    // Concurrency slots are freed: waiting jobs can now be pulled.
    const nextEmail = await qm.pull('emails', 0);
    const nextPayment = await qm.pull('payments', 0);
    expect(nextEmail).not.toBeNull();
    expect(nextPayment).not.toBeNull();

    // Unique keys and group slots are freed: same uniqueKey/groupId creates a brand-new pullable job.
    const reusedEmail = await qm.push('emails', {
      data: { reused: true },
      uniqueKey: 'email-uk-0',
      groupId: 'email-group-0',
    });
    expect(reusedEmail.id).not.toBe(emailJob0.id);
    const pulledReused = await qm.pull('emails', 0, undefined, { concurrency: 1 });
    expect(pulledReused?.id).toBe(reusedEmail.id);
    expect(qm.getGroupActiveCount('emails', 'email-group-0')).toBe(1);
  });
});

// ============================================================================
// Finalization: counters, broadcasts, dependencies, removeOnComplete, customId, SQLite
// ============================================================================

describe('batch ack finalization', () => {
  test('accumulates totalCompleted across multiple batch acks', async () => {
    const qm = createManager();
    const first = await pushAndPullBatch(qm, 'acc-q', 5);
    const second = await pushAndPullBatch(qm, 'acc-q', 6);

    await qm.ackBatch(first.map((j) => j.id));
    expect(qm.getStats().totalCompleted).toBe(5n);

    await qm.ackBatch(second.map((j) => j.id));
    expect(qm.getStats().totalCompleted).toBe(11n);
  });

  test('broadcasts completed events with result data only when ackBatchWithResults is used', async () => {
    const qm = createManager();
    const completedEvents: JobEvent[] = [];
    const unsubscribe = qm.subscribe((event) => {
      if (event.eventType === EventType.Completed) completedEvents.push(event);
    });

    try {
      const batchNoRes = await pushAndPullBatch(qm, 'bc-nores', 5);
      await qm.ackBatch(batchNoRes.map((j) => j.id));

      expect(completedEvents).toHaveLength(5);
      for (const ev of completedEvents) {
        expect(ev.queue).toBe('bc-nores');
        expect(ev.data).toBeUndefined();
      }

      completedEvents.length = 0;

      const batchWithRes = await pushAndPullBatch(qm, 'bc-res', 5);
      await qm.ackBatchWithResults(
        batchWithRes.map((j, idx) => ({
          id: j.id,
          result: idx === 0 ? 'first-result' : undefined,
        }))
      );

      expect(completedEvents).toHaveLength(5);
      const firstEv = completedEvents.find((ev) => ev.jobId === batchWithRes[0].id);
      const secondEv = completedEvents.find((ev) => ev.jobId === batchWithRes[1].id);
      expect(firstEv?.data).toBe('first-result');
      expect(secondEv?.data).toBeUndefined();
    } finally {
      unsubscribe();
    }
  });

  test('handles mixed removeOnComplete=true and false in one batch and still unblocks dependents', async () => {
    const qm = createManager();
    const pulled = await pushAndPullBatch(qm, 'mixed-roc', 6, (i) => ({
      removeOnComplete: i % 2 === 1,
    }));

    // Create a dependent job waiting on prerequisites 0..3; jobs 4 and 5 have no dependent
    // consumer so we can verify both retained-dependency behavior and unreferenced result drop.
    const dependent = await qm.push('mixed-roc-dep', {
      data: { role: 'dependent' },
      dependsOn: pulled.slice(0, 4).map((j) => j.id),
    });
    expect(await qm.getJobState(dependent.id)).toBe('waiting-children');

    await qm.ackBatchWithResults(pulled.map((j, i) => ({ id: j.id, result: i + 100 })));

    expect(qm.getStats().totalCompleted).toBe(6n);
    for (let i = 0; i < pulled.length; i++) {
      if (pulled[i].removeOnComplete === false) {
        expect(await qm.getJobState(pulled[i].id)).toBe('completed');
        expect(qm.getResult(pulled[i].id)).toBe(i + 100);
        expect(await qm.getResultAsync(pulled[i].id)).toBe(i + 100);
      } else {
        expect(await qm.getJobState(pulled[i].id)).toBe('unknown');
        expect(await qm.getJob(pulled[i].id)).toBeNull();
        expect(await qm.getResultAsync(pulled[i].id)).toBeUndefined();
        if (i >= 4) expect(qm.getResult(pulled[i].id)).toBeUndefined();
      }
    }

    // Dependent must promote to waiting even though half its prerequisites had removeOnComplete=true.
    await waitUntil(async () => (await qm.getJobState(dependent.id)) === 'waiting');
    const pulledDep = await qm.pull('mixed-roc-dep', 0);
    expect(pulledDep?.id).toBe(dependent.id);
  });

  test('cleans up customId entries on batch completion so customIds can be reused', async () => {
    const qm = createManager();
    const pulled = await pushAndPullBatch(qm, 'custom-id-q', 5, (i) => ({
      customId: i < 3 ? `custom-${i}` : undefined,
    }));

    const custom0 = pulled.find((j) => j.customId === 'custom-0')!;
    expect(custom0).toBeDefined();
    expect(qm.getJobByCustomId('custom-0')?.id).toBe(custom0.id);

    await qm.ackBatch(pulled.map((j) => j.id));

    expect(qm.getJobByCustomId('custom-0')).toBeNull();
    expect(qm.getJobByCustomId('custom-1')).toBeNull();
    expect(qm.getJobByCustomId('custom-2')).toBeNull();

    // Reusing a released customId admits a fresh waiting job.
    const next = await qm.push('custom-id-q', { data: { fresh: true }, customId: 'custom-0' });
    expect(await qm.getJobState(next.id)).toBe('waiting');
    expect(qm.getJobByCustomId('custom-0')?.data).toEqual({ fresh: true });
  });

  test('persists batch acks and results to SQLite across restart', async () => {
    const { qm, dataPath } = await createSqliteManager();
    const pulled = await pushAndPullBatch(qm, 'sqlite-batch', 6, () => ({ durable: true }));

    await qm.ackBatchWithResults(pulled.map((j, i) => ({ id: j.id, result: { n: i } })));
    managers.splice(managers.indexOf(qm), 1);
    qm.shutdown();

    const reopened = createManager({ dataPath });
    for (let i = 0; i < pulled.length; i++) {
      expect(await reopened.getJobState(pulled[i].id)).toBe('completed');
      expect(await reopened.getResultAsync(pulled[i].id)).toEqual({ n: i });
    }
  });
});
