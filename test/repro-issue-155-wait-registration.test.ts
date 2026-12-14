/** Issue #155: a completion must not fall between WaitJob's read and its hold. */
import type { Database } from 'bun:sqlite';
import { afterEach, expect, test } from 'bun:test';
import { mkdtempSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { EventsManager } from '../src/application/eventsManager';
import { QueueManager, type QueueManagerConfig } from '../src/application/queueManager';
import { jobId } from '../src/domain/types/job';
import { handleCommand } from '../src/infrastructure/server/handler';
import type { HandlerContext } from '../src/infrastructure/server/types';

let manager: QueueManager | undefined;
const tempDirs: string[] = [];
const subscriberBaselines = new WeakMap<QueueManager, number>();

afterEach(() => {
  try {
    manager?.shutdown();
  } finally {
    manager = undefined;
    for (const dir of tempDirs.splice(0)) rmSync(dir, { recursive: true, force: true });
  }
});

function context(queueManager: QueueManager, connectionSignal?: AbortSignal): HandlerContext {
  return {
    queueManager,
    authTokens: new Set<string>(),
    authenticated: false,
    ...(connectionSignal && { connectionSignal }),
  };
}

function eventsOf(queueManager: QueueManager): EventsManager {
  return (queueManager as unknown as { eventsManager: EventsManager }).eventsManager;
}

function createManager(config?: QueueManagerConfig): QueueManager {
  manager = new QueueManager(config);
  subscriberBaselines.set(manager, eventsOf(manager).subscriberCount);
  return manager;
}

function createSqliteManager(
  prefix: string,
  config?: Omit<QueueManagerConfig, 'dataPath'>
): { qm: QueueManager; db: Database } {
  const dir = mkdtempSync(join(tmpdir(), prefix));
  tempDirs.push(dir);
  const qm = createManager({ ...config, dataPath: join(dir, 'queue.db') });
  const db = (qm as unknown as { storage: { db: Database } }).storage.db;
  return { qm, db };
}

function expectClean(queueManager: QueueManager): void {
  expect(eventsOf(queueManager).subscriberCount).toBe(subscriberBaselines.get(queueManager)!);
  expect(eventsOf(queueManager).completionWaiterCount).toBe(0);
}

for (const result of [{ answer: 42 }, undefined, null, false, 0, '']) {
  test(`captures a completion during the initial job read without retained results: ${JSON.stringify(result)}`, async () => {
    const qm = createManager({ removedResultRetentionMs: 0 });
    const job = await qm.push('i155-read-gap', { data: {}, removeOnComplete: true });
    await qm.pull(job.queue);
    const getJob = qm.getJob.bind(qm);
    let intercepted = false;
    qm.getJob = async (id) => {
      const captured = await getJob(id);
      if (!intercepted && id === job.id) {
        intercepted = true;
        await qm.ack(id, result);
      }
      return captured;
    };

    const reply = await handleCommand({ cmd: 'WaitJob', id: job.id, timeout: 0 }, context(qm));

    expect(reply).toMatchObject({ ok: true, completed: true, result });
    expect(await getJob(job.id)).toBeNull();
    expect(await qm.getCompletionAsync(job.id)).toEqual({ found: false, result: undefined });
    expect(qm.getStats().totalCompleted).toBe(1n);
    expectClean(qm);
  });
}

test('captures a completion while a missing-job completion lookup is pending', async () => {
  const qm = createManager({ removedResultRetentionMs: 0 });
  const customId = 'i155-completion-read-gap';
  const targetId = jobId(customId);
  const getCompletionAsync = qm.getCompletionAsync.bind(qm);
  let intercepted = false;
  qm.getCompletionAsync = async (id) => {
    const completion = await getCompletionAsync(id);
    if (!intercepted && id === targetId) {
      intercepted = true;
      const job = await qm.push('i155-completion-read-gap', {
        data: {},
        customId,
        removeOnComplete: true,
      });
      await qm.pull(job.queue);
      await qm.ack(job.id, { answer: 5 });
    }
    return completion;
  };

  const reply = await handleCommand({ cmd: 'WaitJob', id: targetId, timeout: 0 }, context(qm));

  expect(reply).toMatchObject({ ok: true, completed: true, result: { answer: 5 } });
  expect(qm.getStats().totalCompleted).toBe(1n);
  expectClean(qm);
});

test('the capture hands off to the completion waiter without retaining subscribers', async () => {
  const qm = createManager({ removedResultRetentionMs: 0 });
  const job = await qm.push('i155-handoff', { data: {}, removeOnComplete: true });
  await qm.pull(job.queue);
  const waiting = handleCommand({ cmd: 'WaitJob', id: job.id, timeout: 5_000 }, context(qm));
  for (let attempt = 0; eventsOf(qm).completionWaiterCount === 0; attempt++) {
    if (attempt > 500) throw new Error('WaitJob hold was not registered');
    await Bun.sleep(1);
  }
  expect(eventsOf(qm).subscriberCount).toBe(subscriberBaselines.get(qm)!);

  await qm.ack(job.id, { answer: 6 });

  expect(await waiting).toMatchObject({ ok: true, completed: true, result: { answer: 6 } });
  expectClean(qm);
});

test('a failed initial job read releases its temporary subscriber', async () => {
  const { qm, db } = createSqliteManager('bq-i155-init-read-');
  db.run('DROP TABLE jobs');

  expect(
    await handleCommand({ cmd: 'WaitJob', id: 'missing', timeout: 5_000 }, context(qm))
  ).toMatchObject({ ok: false, error: 'Internal server error' });
  expectClean(qm);
});

test('a failed completion read releases its temporary subscriber', async () => {
  const { qm, db } = createSqliteManager('bq-i155-completion-read-', { maxJobResults: 1 });
  const target = await qm.push('i155-cold-result', { data: { n: 1 }, durable: true });
  await qm.pull(target.queue);
  await qm.ack(target.id, { answer: 7 });

  // Evict target's result from in-memory LRU so getCompletionAsync must read SQLite job_results.
  for (let i = 0; i < 2; i++) {
    const filler = await qm.push('i155-cold-result', { data: { i }, durable: true });
    await qm.pull(filler.queue);
    await qm.ack(filler.id, { filler: i });
  }

  db.run('DROP TABLE job_results');

  expect(
    await handleCommand({ cmd: 'WaitJob', id: target.id, timeout: 5_000 }, context(qm))
  ).toMatchObject({ ok: false, error: 'Internal server error' });
  expectClean(qm);
});

test('aborted connection and invalid direct waiter registration release subscribers and waiters', async () => {
  const qm = createManager();
  const job = await qm.push('i155-registration-error', { data: {} });

  // Aborted signal exits before handoff, exercising finally-block subscriber cleanup.
  expect(
    await handleCommand(
      { cmd: 'WaitJob', id: job.id, timeout: 5_000 },
      context(qm, AbortSignal.abort())
    )
  ).toMatchObject({ ok: true, completed: false });
  expectClean(qm);

  // Live abort during an active WaitJob hold cleans up both capture and completion waiter.
  const controller = new AbortController();
  const waiting = handleCommand(
    { cmd: 'WaitJob', id: job.id, timeout: 5_000 },
    context(qm, controller.signal)
  );
  for (let attempt = 0; eventsOf(qm).completionWaiterCount === 0; attempt++) {
    if (attempt > 500) throw new Error('WaitJob hold was not registered');
    await Bun.sleep(1);
  }
  controller.abort();
  expect(await waiting).toMatchObject({ ok: true, completed: false });
  expectClean(qm);

  // Direct invalid timeout throws synchronously before registering a waiter.
  expect(() => qm.waitForJobResult(job.id, -1)).toThrow();
  expectClean(qm);
});

test('another job completing during the read cannot satisfy the requested job', async () => {
  const qm = createManager({ removedResultRetentionMs: 0 });
  const first = await qm.push('i155-other-event', { data: {}, removeOnComplete: true });
  const second = await qm.push(first.queue, { data: {} });
  await qm.pull(first.queue);
  const getJob = qm.getJob.bind(qm);
  let intercepted = false;
  qm.getJob = async (id) => {
    const captured = await getJob(id);
    if (!intercepted && id === second.id) {
      intercepted = true;
      await qm.ack(first.id, 'other result');
    }
    return captured;
  };

  const reply = await handleCommand({ cmd: 'WaitJob', id: second.id, timeout: 0 }, context(qm));

  expect(reply).toMatchObject({ ok: true, completed: false });
  expect(await qm.getJobState(second.id)).toBe('waiting');
  expectClean(qm);
});

test('a stale completed snapshot cannot complete a new waiting custom-ID generation', async () => {
  const qm = createManager();
  const job = await qm.push('i155-reused-completed', {
    data: { generation: 1 },
    customId: 'i155-reused-request',
  });
  await qm.pull(job.queue);
  await qm.ack(job.id, { answer: 'old generation' });
  const getJob = qm.getJob.bind(qm);
  let intercepted = false;
  qm.getJob = async (id) => {
    const captured = await getJob(id);
    if (!intercepted && id === job.id) {
      intercepted = true;
      await qm.push(job.queue, {
        data: { generation: 2 },
        customId: 'i155-reused-request',
      });
    }
    return captured;
  };

  const reply = await handleCommand({ cmd: 'WaitJob', id: job.id, timeout: 0 }, context(qm));

  expect(reply).toMatchObject({ ok: true, completed: false });
  expect(await qm.getJobState(job.id)).toBe('waiting');
  expect((await getJob(job.id))?.data).toEqual({ generation: 2 });
  expect(qm.getStats().totalCompleted).toBe(1n);
  expectClean(qm);
});

test('invalid timeouts and missing jobs leave no capture or completion waiter', async () => {
  const qm = createManager();

  expect(
    await handleCommand({ cmd: 'WaitJob', id: 'missing', timeout: -1 }, context(qm))
  ).toMatchObject({ ok: false });
  expectClean(qm);
  expect(
    await handleCommand({ cmd: 'WaitJob', id: 'missing', timeout: 0 }, context(qm))
  ).toMatchObject({ ok: false, error: 'Job not found' });
  expectClean(qm);
});
