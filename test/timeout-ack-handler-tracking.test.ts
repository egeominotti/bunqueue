import { afterEach, describe, expect, test } from 'bun:test';
import { QueueManager } from '../src/application/queueManager';
import { FailureReason } from '../src/domain/types/dlq';
import type { JobId } from '../src/domain/types/job';
import { handleAck, handleAckBatch, handleFail } from '../src/infrastructure/server/handlers/core';
import type { HandlerContext } from '../src/infrastructure/server/types';

const CLIENT_ID = 'tracked-client';
const managers: QueueManager[] = [];

afterEach(() => {
  for (const manager of managers.splice(0)) manager.shutdown();
});

function createManager(): QueueManager {
  const manager = new QueueManager();
  managers.push(manager);
  return manager;
}

function context(queueManager: QueueManager): HandlerContext {
  return {
    queueManager,
    authTokens: new Set(),
    authenticated: true,
    clientId: CLIENT_ID,
  };
}

/**
 * Push a retryable job, pull generation 1 under a lease, retire generation 1 via a
 * real timeout failure, then pull generation 2 and register ownership on CLIENT_ID.
 */
async function createRetiredAndReclaimedJob(
  manager: QueueManager,
  queue: string
): Promise<{ id: JobId; retiredToken: string; currentToken: string }> {
  const pushed = await manager.push(queue, {
    data: { kind: 'retired' },
    maxAttempts: 2,
    backoff: 0,
  });
  const first = await manager.pullWithLock(queue, 'worker-1', 0, 30_000);
  expect(first.job?.id).toBe(pushed.id);
  expect(first.token).toBeTruthy();

  await manager.failWithReason(pushed.id, 'Job timeout exceeded', FailureReason.Timeout);

  const second = await manager.pullWithLock(queue, 'worker-2', 0, 30_000);
  expect(second.job?.id).toBe(pushed.id);
  expect(second.token).toBeTruthy();
  manager.registerClientJob(CLIENT_ID, pushed.id);

  return {
    id: pushed.id,
    retiredToken: first.token!,
    currentToken: second.token!,
  };
}

/** Push and pull an active job owned by CLIENT_ID. */
async function createActiveOwnedJob(
  manager: QueueManager,
  queue: string
): Promise<{ id: JobId; token: string }> {
  const pushed = await manager.push(queue, { data: { kind: 'applied' }, maxAttempts: 1 });
  const pulled = await manager.pullWithLock(queue, 'worker-active', 0, 30_000);
  expect(pulled.job?.id).toBe(pushed.id);
  expect(pulled.token).toBeTruthy();
  manager.registerClientJob(CLIENT_ID, pushed.id);
  return { id: pushed.id, token: pulled.token! };
}

describe('retired ACK client tracking', () => {
  test('a single ignored generation remains registered while an applied ACK unregisters', async () => {
    const manager = createManager();
    const ctx = context(manager);

    const retired = await createRetiredAndReclaimedJob(manager, 'retired-single');
    expect(manager.getMemoryStats().clientJobsTotal).toBe(1);

    const ignoredResponse = await handleAck(
      { cmd: 'ACK', id: String(retired.id), token: retired.retiredToken },
      ctx
    );
    expect(ignoredResponse).toEqual({
      ok: true,
      data: { applied: false, reason: 'already-finalized' },
    });
    expect(await manager.getJobState(retired.id)).toBe('active');
    expect(manager.getMemoryStats().clientJobsTotal).toBe(1);

    const applied = await createActiveOwnedJob(manager, 'applied-single');
    expect(manager.getMemoryStats().clientJobsTotal).toBe(2);

    expect(
      await handleAck({ cmd: 'ACK', id: String(applied.id), token: applied.token }, ctx)
    ).toEqual({ ok: true });
    expect(await manager.getJobState(applied.id)).toBe('completed');
    expect(manager.getMemoryStats().clientJobsTotal).toBe(1);

    // Only the retired generation's live delivery remained registered to CLIENT_ID.
    expect(await manager.releaseClientJobs(CLIENT_ID)).toBe(1);
    expect(await manager.getJobState(retired.id)).toBe('waiting');
  });

  test('a mixed batch unregisters only IDs with no ignored generation', async () => {
    const manager = createManager();
    const ctx = context(manager);

    const retired = await createRetiredAndReclaimedJob(manager, 'mixed-retired');
    const applied = await createActiveOwnedJob(manager, 'mixed-applied');
    expect(manager.getMemoryStats().clientJobsTotal).toBe(2);

    const response = await handleAckBatch(
      {
        cmd: 'ACKB',
        ids: [String(retired.id), String(applied.id)],
        tokens: [retired.retiredToken, applied.token],
        results: ['late', 'accepted'],
      },
      ctx
    );

    expect(response).toEqual({
      ok: true,
      data: { ignoredIds: [String(retired.id)], ignoredIndices: [0] },
    });
    expect(await manager.getJobState(applied.id)).toBe('completed');
    expect(await manager.getJobState(retired.id)).toBe('active');
    expect(manager.getMemoryStats().clientJobsTotal).toBe(1);
    expect(await manager.releaseClientJobs(CLIENT_ID)).toBe(1);
    expect(await manager.getJobState(retired.id)).toBe('waiting');
  });

  test('a duplicate ID with one ignored position is not unregistered by its applied sibling', async () => {
    const manager = createManager();
    const ctx = context(manager);

    const same = await createRetiredAndReclaimedJob(manager, 'dup-id');
    expect(manager.getMemoryStats().clientJobsTotal).toBe(1);

    const response = await handleAckBatch(
      {
        cmd: 'ACKB',
        ids: [String(same.id), String(same.id)],
        tokens: [same.retiredToken, same.currentToken],
        results: ['retired', 'applied'],
      },
      ctx
    );

    expect(response).toEqual({
      ok: true,
      data: { ignoredIds: [String(same.id)], ignoredIndices: [0] },
    });
    expect(await manager.getJobState(same.id)).toBe('completed');
    // The handler did not unregister `same.id` because position 0 was ignored.
    expect(manager.getMemoryStats().clientJobsTotal).toBe(1);
  });

  test('an ignored FAIL returns evidence without unregistering the retired generation', async () => {
    const manager = createManager();
    const ctx = context(manager);

    const retired = await createRetiredAndReclaimedJob(manager, 'fail-retired');
    expect(manager.getMemoryStats().clientJobsTotal).toBe(1);

    const response = await handleFail(
      {
        cmd: 'FAIL',
        id: String(retired.id),
        token: retired.retiredToken,
        error: 'late processor failure',
      },
      ctx
    );
    expect(response).toEqual({
      ok: true,
      data: { applied: false, reason: 'already-finalized' },
    });
    expect(await manager.getJobState(retired.id)).toBe('active');
    expect(manager.getMemoryStats().clientJobsTotal).toBe(1);
    expect(await manager.releaseClientJobs(CLIENT_ID)).toBe(1);
    expect(await manager.getJobState(retired.id)).toBe('waiting');
  });
});
