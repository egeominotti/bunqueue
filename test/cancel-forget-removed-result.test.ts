/**
 * A Cancel that reports the job missing drops the job's removed-result record on every
 * transport (companion of test/repro-cancel-ack-race-removed-result.test.ts).
 *
 * `cancelWithOutcome` calls the port's optional `forgetRemovedResult` only when the final
 * state is `unknown`, after the state read: an ACK (`removeOnComplete`) that lands
 * between the refused Cancel and that read re-records the result, and the TCP handler,
 * HTTP `DELETE /jobs/:id` and the embedded `removeAsync()` all report such a job missing.
 * A refusal that names a state (active, failed) keeps the result of a later completion,
 * which is a real one.
 */
import { afterEach, describe, expect, test } from 'bun:test';
import { QueueManager } from '../src/application/queueManager';
import { getSharedManager, shutdownManager } from '../src/client/manager';
import { removeJob } from '../src/client/jobRemoval';
import {
  CANCEL_JOB_NOT_FOUND_ERROR,
  cancelWithOutcome,
  type CancelPort,
} from '../src/domain/job/cancellation';
import { jobId, type JobId } from '../src/domain/types/job';
import { handleCancel } from '../src/infrastructure/server/handlers/management';
import { routeJobRoutes } from '../src/infrastructure/server/httpRouteJobs';
import type { HandlerContext } from '../src/infrastructure/server/types';

let manager: QueueManager | null = null;

afterEach(() => {
  manager?.shutdown();
  manager = null;
  shutdownManager();
});

/** Push and pull one job removed on completion; returns its ID (active). */
async function activeRemovedOnComplete(m: QueueManager, queue: string): Promise<JobId> {
  await m.push(queue, { data: {}, removeOnComplete: true });
  const pulled = await m.pull(queue);
  expect(pulled).not.toBeNull();
  return pulled!.id;
}

function context(qm: QueueManager): HandlerContext {
  return { queueManager: qm, authTokens: new Set(), authenticated: false, clientId: 'cfr' };
}

const gone = { found: false, result: undefined };

/**
 * Inspect whether `id` is still active in `jobIndex` and has no removed-result entry yet
 * (read-only view used to prove the cancel/ack race actually landed between refusal and state read).
 */
function activeBeforeAckRecord(m: QueueManager, id: JobId): boolean {
  const internal = m as unknown as {
    jobIndex: Map<JobId, { type: string }>;
    removedResults: { lookup(target: JobId): unknown };
  };
  return (
    internal.jobIndex.get(id)?.type === 'processing' &&
    internal.removedResults.lookup(id) === undefined
  );
}

describe('cancelWithOutcome and forgetRemovedResult', () => {
  test('a missing job drops the retained removed-result record', async () => {
    manager = new QueueManager();
    const id = await activeRemovedOnComplete(manager, 'cfr-missing');
    await manager.ack(id, { answer: 1 });
    expect(await manager.getCompletionAsync(id)).toEqual({ found: true, result: { answer: 1 } });

    expect(await cancelWithOutcome(manager, id)).toEqual({ removed: false, state: 'unknown' });
    expect(await manager.getCompletionAsync(id)).toEqual(gone);
  });

  test('an active job completing between cancel refusal and state read drops the newly recorded result', async () => {
    manager = new QueueManager();
    let hitRaceWindow = 0;
    for (let ticks = 0; ticks <= 8; ticks++) {
      const id = await activeRemovedOnComplete(manager, `cfr-race-${ticks}`);
      const ackPromise = manager.ack(id, { tick: ticks });
      for (let t = 0; t < ticks; t++) await Promise.resolve();
      const startedWhileActive = activeBeforeAckRecord(manager, id);
      const cancelPromise = cancelWithOutcome(manager, id);
      const [, outcome] = await Promise.all([ackPromise, cancelPromise]);
      const completion = await manager.getCompletionAsync(id);
      if (outcome.removed === false && outcome.state === 'unknown') {
        expect(completion).toEqual(gone);
        if (startedWhileActive) hitRaceWindow++;
      } else {
        expect(outcome).toEqual({ removed: false, state: 'active' });
        expect(completion).toEqual({ found: true, result: { tick: ticks } });
      }
    }
    expect(hitRaceWindow).toBeGreaterThanOrEqual(1);
  });

  test('a removal or a named refusal returns the exact real state and preserves real completions', async () => {
    manager = new QueueManager();

    const waiting = await manager.push('cfr-states', { data: { s: 'waiting' } });
    expect(await cancelWithOutcome(manager, waiting.id)).toEqual({ removed: true });

    const delayed = await manager.push('cfr-states', { data: { s: 'delayed' }, delay: 60_000 });
    expect(await cancelWithOutcome(manager, delayed.id)).toEqual({ removed: true });

    const retained = await manager.push('cfr-states', { data: { s: 'completed' } });
    await manager.pull('cfr-states');
    await manager.ack(retained.id, { ok: true });
    expect(await cancelWithOutcome(manager, retained.id)).toEqual({ removed: true });

    const failed = await manager.push('cfr-states', { data: { s: 'failed' }, maxAttempts: 1 });
    await manager.pull('cfr-states');
    await manager.fail(failed.id, 'boom');
    expect(await cancelWithOutcome(manager, failed.id)).toEqual({
      removed: false,
      state: 'failed',
    });

    const activeId = await activeRemovedOnComplete(manager, 'cfr-states-active');
    expect(await cancelWithOutcome(manager, activeId)).toEqual({
      removed: false,
      state: 'active',
    });
    await manager.ack(activeId, { preserved: true });
    expect(await manager.getCompletionAsync(activeId)).toEqual({
      found: true,
      result: { preserved: true },
    });
  });

  test('a port delegating to real QueueManager without forgetRemovedResult still reports unknown', async () => {
    manager = new QueueManager();
    const real = manager;
    const portWithoutForget: CancelPort = {
      cancel: (id) => real.cancel(id),
      getJobState: (id) => real.getJobState(id),
    };
    expect(await cancelWithOutcome(portWithoutForget, jobId('nonexistent-job'))).toEqual({
      removed: false,
      state: 'unknown',
    });
  });
});

describe('every Cancel transport drops the record of a job it reports missing', () => {
  test('TCP Cancel answers the legacy not-found reply and leaves no result', async () => {
    manager = new QueueManager();
    let hitRaceWindow = 0;
    for (let ticks = 0; ticks <= 8; ticks++) {
      const id = await activeRemovedOnComplete(manager, `cfr-tcp-${ticks}`);
      const ackPromise = manager.ack(id, { n: ticks });
      for (let t = 0; t < ticks; t++) await Promise.resolve();
      const startedWhileActive = activeBeforeAckRecord(manager, id);
      const cancelPromise = handleCancel({ cmd: 'Cancel', id }, context(manager));
      const [, response] = await Promise.all([ackPromise, cancelPromise]);
      const completion = await manager.getCompletionAsync(id);
      if (!response.ok && response.error === CANCEL_JOB_NOT_FOUND_ERROR) {
        expect(completion).toEqual(gone);
        if (startedWhileActive) hitRaceWindow++;
      } else {
        expect(completion).toEqual({ found: true, result: { n: ticks } });
      }
    }
    expect(hitRaceWindow).toBeGreaterThanOrEqual(1);
  });

  test('HTTP DELETE /jobs/:id answers the same and leaves no result', async () => {
    manager = new QueueManager();
    let hitRaceWindow = 0;
    for (let ticks = 0; ticks <= 8; ticks++) {
      const id = await activeRemovedOnComplete(manager, `cfr-http-${ticks}`);
      const path = `/jobs/${id}`;
      const request = new Request(`http://localhost${path}`, { method: 'DELETE' });
      const ackPromise = manager.ack(id, { n: ticks });
      for (let t = 0; t < ticks; t++) await Promise.resolve();
      const startedWhileActive = activeBeforeAckRecord(manager, id);
      const deletePromise = routeJobRoutes(request, path, 'DELETE', context(manager), new Set());
      const [, response] = await Promise.all([ackPromise, deletePromise]);
      expect(response!.status).toBe(200);
      const body = (await response!.json()) as { ok: boolean; error?: string };
      const completion = await manager.getCompletionAsync(id);
      if (!body.ok && body.error === CANCEL_JOB_NOT_FOUND_ERROR) {
        expect(completion).toEqual(gone);
        if (startedWhileActive) hitRaceWindow++;
      } else {
        expect(completion).toEqual({ found: true, result: { n: ticks } });
      }
    }
    expect(hitRaceWindow).toBeGreaterThanOrEqual(1);
  });

  test('embedded removeAsync() resolves and leaves no result', async () => {
    const shared = getSharedManager();
    let hitRaceWindow = 0;
    for (let ticks = 0; ticks <= 8; ticks++) {
      const id = await activeRemovedOnComplete(shared, `cfr-embedded-${crypto.randomUUID()}`);
      const ackPromise = shared.ack(id, { n: ticks });
      for (let t = 0; t < ticks; t++) await Promise.resolve();
      const startedWhileActive = activeBeforeAckRecord(shared, id);
      const outcomePromise = removeJob(true, null, String(id)).then(
        () => 'resolved' as const,
        () => 'rejected' as const
      );
      const [, outcome] = await Promise.all([ackPromise, outcomePromise]);
      const completion = await shared.getCompletionAsync(id);
      if (outcome === 'resolved') {
        expect(completion).toEqual(gone);
        if (startedWhileActive) hitRaceWindow++;
      } else {
        expect(completion).toEqual({ found: true, result: { n: ticks } });
      }
    }
    expect(hitRaceWindow).toBeGreaterThanOrEqual(1);
  });

  test('a refusal naming active keeps the result of the later completion', async () => {
    manager = new QueueManager();
    const id = await activeRemovedOnComplete(manager, 'cfr-active');

    expect(await cancelWithOutcome(manager, id)).toEqual({ removed: false, state: 'active' });
    await manager.ack(id, { n: 4 });
    expect(await manager.getCompletionAsync(id)).toEqual({ found: true, result: { n: 4 } });
  });
});
