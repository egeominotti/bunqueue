import { afterAll, describe, expect, test } from 'bun:test';
import { PostgresQueueManager } from '../src/application/postgresQueueManager';
import { PostgresQueueManagerControl } from '../src/application/postgres-queue-manager/control';
import { PostgresOperationGate } from '../src/application/postgres-queue-manager/operationGate';
import { PostgresQueueManagerOperations } from '../src/application/postgres-queue-manager/operations';
import { PostgresQueueManagerServices } from '../src/application/postgres-queue-manager/services';
import { PostgresQueueSnapshot } from '../src/application/postgres-queue-manager/snapshot';
import { WorkerManager } from '../src/application/workerManager';
import { createDlqEntry, FailureReason } from '../src/domain/types/dlq';
import { createJob, jobId, type JobId } from '../src/domain/types/job';
import {
  decodePostgresEvent,
  decodePostgresJob,
  encodePostgresValue,
  eventPayload,
} from '../src/infrastructure/persistence/postgres/codec';
import { PostgresEventStream } from '../src/infrastructure/persistence/postgres/events';
import { PostgresEventCatchupCursors } from '../src/infrastructure/persistence/postgres/eventCatchupCursors';
import type {
  PostgresJobRow,
  PostgresQueueState,
  PostgresStoredJob,
} from '../src/infrastructure/persistence/postgres/types';
import { cleanupPostgresNamespace } from './support/postgres-event-race';

const postgresUrl = Bun.env.BUNQUEUE_TEST_POSTGRES_URL;
const namespaces: string[] = [];

function namespace(label: string): string {
  const value = `test-pg-mem-leaks-${label}-${Date.now()}-${crypto.randomUUID()}`;
  namespaces.push(value);
  return value;
}

afterAll(async () => {
  if (!postgresUrl) return;
  for (const value of namespaces) await cleanupPostgresNamespace(postgresUrl, value);
});

function makeCompletedRow(id: string, result: unknown, completedAt: number): PostgresStoredJob {
  return {
    job: { ...createJob(jobId(id), 'q', { data: 'tiny' }, 100), completedAt },
    state: 'completed',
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

function makeTrackedValue(label: string, onRead: () => void): Record<string, unknown> {
  const obj: Record<string, unknown> = {};
  Object.defineProperty(obj, 'payload', {
    enumerable: true,
    get() {
      onRead();
      return label;
    },
  });
  return obj;
}

function makeQueueState(queue: string): PostgresQueueState {
  return {
    queue,
    paused: false,
    rateLimit: null,
    rateDurationMs: null,
    rateExpiresAt: null,
    rateWindowStartedAt: null,
    rateCount: 0,
    concurrencyLimit: null,
    stallConfig: { enabled: true, stallInterval: 30_000, maxStalls: 3, gracePeriod: 5_000 },
    dlqConfig: {
      autoRetry: false,
      autoRetryInterval: 3_600_000,
      maxAutoRetries: 3,
      maxAge: 604_800_000,
      maxEntries: 10_000,
    },
  };
}

describe('PostgreSQL broker zero-business-logic memory leak hardening (Onda 2)', () => {
  test('decodePostgresJob and decodePostgresEvent share normalized job inside dlqEntry (no 2x job.data copy)', () => {
    const id = jobId('dlq-dup-1');
    const job = createJob(id, 'q-dlq', { data: { nested: 'x'.repeat(256) } }, 100);
    const dlqEntry = createDlqEntry(job, FailureReason.MaxAttemptsExceeded, 'boom');
    const row: PostgresJobRow = {
      namespace: 'default',
      id: String(id),
      queue: 'q-dlq',
      state: 'failed',
      priority: 0,
      lifo: false,
      created_at: 100,
      run_at: 100,
      started_at: 110,
      completed_at: null,
      attempts: 3,
      max_attempts: 3,
      ttl: null,
      timeout: null,
      custom_id: null,
      unique_key: null,
      unique_expires_at: null,
      group_id: null,
      group_order: null,
      parent_id: null,
      payload: encodePostgresValue(job),
      result: null,
      error: 'boom',
      failure_reason: FailureReason.MaxAttemptsExceeded,
      dlq_entry: encodePostgresValue(dlqEntry),
      dlq_retry_state: null,
      lease_token: null,
      lease_owner: null,
      lease_broker_id: null,
      lease_broker_session_id: null,
      lease_until: null,
      lease_renewals: 0,
      version: 2,
    };

    const decoded = decodePostgresJob(row);
    expect(decoded.dlqEntry).not.toBeNull();
    expect(decoded.dlqEntry?.job).toBe(decoded.job);
    expect(decoded.dlqEntry?.job.data).toBe(decoded.job.data);

    const decodedEvent = decodePostgresEvent({
      id: 1,
      queue: 'q-dlq',
      event_type: 'failed',
      job_id: String(id),
      occurred_at: 200,
      payload: eventPayload({ job, state: 'failed', error: 'boom', dlqEntry }),
    });
    expect(decodedEvent.job).not.toBeNull();
    expect(decodedEvent.dlqEntry).not.toBeNull();
    expect(decodedEvent.dlqEntry?.job).toBe(decodedEvent.job!);
    expect(decodedEvent.dlqEntry?.job.data).toBe(decodedEvent.job?.data);
  });

  test('hydrate() with results and replaceQueue() walk completion results once without stale-row cache churn', () => {
    const snap = new PostgresQueueSnapshot(10, 2, 100_000);
    let oldRowWalks = 0;
    let recentRowWalks = 0;
    let completionWalks = 0;
    const oldRow = makeCompletedRow(
      'old-1',
      makeTrackedValue('old', () => oldRowWalks++),
      100
    );
    const recentRow = makeCompletedRow(
      'recent-1',
      makeTrackedValue('recent-row', () => recentRowWalks++),
      200
    );
    const authoritativeResult = makeTrackedValue('recent-comp', () => completionWalks++);

    // replaceQueue() with explicit completions must NOT walk/inject row.result from excluded older rows.
    snap.replaceQueue(
      'q',
      [oldRow, recentRow],
      makeQueueState('q'),
      [{ jobId: recentRow.job.id, queue: 'q', result: authoritativeResult, pinned: false }],
      () => false,
      2
    );
    expect(oldRowWalks).toBe(0);
    expect(recentRowWalks).toBe(0);
    expect(completionWalks).toBe(1);
    expect(snap.hasResult(oldRow.job.id)).toBe(false);
    expect(snap.getResult(recentRow.job.id)).toBe(authoritativeResult);
    expect(snap.get(recentRow.job.id)?.result).toBeUndefined();

    // hydrate(rows, counts, results) must skip row.result and walk authoritative results once.
    const hydrated = new PostgresQueueSnapshot(10, 2, 100_000);
    let hRowWalks = 0;
    let hCompWalks = 0;
    const hRow = makeCompletedRow(
      'h-1',
      makeTrackedValue('h-row', () => hRowWalks++),
      300
    );
    const hResult = makeTrackedValue('h-comp', () => hCompWalks++);
    (
      hydrated as unknown as {
        hydrate: (
          rows: readonly PostgresStoredJob[],
          counts: ReadonlyMap<string, number>,
          results: readonly { jobId: JobId; queue: string; result: unknown; pinned: boolean }[]
        ) => void;
      }
    ).hydrate([hRow], new Map([['q', 1]]), [
      { jobId: hRow.job.id, queue: 'q', result: hResult, pinned: false },
    ]);
    expect(hRowWalks).toBe(0);
    expect(hCompWalks).toBe(1);
    expect(hydrated.getResult(hRow.job.id)).toBe(hResult);
    expect(hydrated.get(hRow.job.id)?.result).toBeUndefined();
  });

  test('PostgresQueueManagerServices cleans workerRegistrationSeq on client disconnect and stale sweep', () => {
    const workerManager = new WorkerManager();
    try {
      const stub = Object.create(PostgresQueueManagerServices.prototype) as Record<string, unknown>;
      stub.workerManager = workerManager;
      stub.workerRegistrationSeq = new Map<string, number>();
      stub.nextWorkerRegSeq = 0;
      stub.operations = new PostgresOperationGate(8, 32);
      stub.postgresStore = {
        saveWorker: async () => true,
        removeWorker: async () => true,
        removeClientWorkers: async () => 0,
      };
      stub.enqueueWrite = () => undefined;

      const services = stub as unknown as PostgresQueueManagerServices;
      const w1 = services.registerWorker('w1', ['q'], 1, { clientId: 'c1' });
      const w2 = services.registerWorker('w2', ['q'], 1, { clientId: 'c1' });
      const w3 = services.registerWorker('w3', ['q'], 1, { clientId: 'c2' });
      const seqMap = stub.workerRegistrationSeq as Map<string, number>;
      expect(seqMap.size).toBe(3);

      expect(services.unregisterWorkersByClientId('c1')).toBe(2);
      expect(seqMap.has(w1.id)).toBe(false);
      expect(seqMap.has(w2.id)).toBe(false);
      expect(seqMap.has(w3.id)).toBe(true);
      expect(seqMap.size).toBe(1);

      // Simulate stale expiration in WorkerManager.cleanupStale().
      const liveW3 = workerManager.get(w3.id);
      expect(liveW3).toBeDefined();
      liveW3!.lastSeen = 0;
      (workerManager as unknown as { cleanupStale: () => void }).cleanupStale();
      expect(workerManager.get(w3.id)).toBeUndefined();
      expect(seqMap.has(w3.id)).toBe(false);
      expect(seqMap.size).toBe(0);
    } finally {
      workerManager.stop();
    }
  });

  test('PostgresQueueManagerOperations.forceReleaseClientJobs does not leak 0-lease sessions', () => {
    const stub = Object.create(PostgresQueueManagerOperations.prototype) as Record<string, unknown>;
    stub.operations = new PostgresOperationGate(8, 32);
    stub.clientReleaseSessions = new Map();
    stub.clientJobs = new Map();
    stub.activeTokens = new Map();
    stub.postgresSnapshot = new PostgresQueueSnapshot(10, 10, 100_000);
    stub.enqueueWrite = () => undefined;
    stub.unregisterClientJob = () => undefined;

    const ops = stub as unknown as PostgresQueueManagerOperations;
    for (let i = 0; i < 50; i++) {
      expect(ops.forceReleaseClientJobs(`idle-client-${i}`)).toBe(0);
    }
    const sessions = stub.clientReleaseSessions as Map<string, unknown>;
    expect(sessions.size).toBe(0);
  });

  test('PostgresQueueManagerControl.obliterate forgets active lease tokens before removing snapshot rows', () => {
    const snapshot = new PostgresQueueSnapshot(10, 10, 100_000);
    const activeTokens = new Map<JobId, string>();
    const detached: JobId[] = [];
    const stub = Object.create(PostgresQueueManagerControl.prototype) as Record<string, unknown>;
    stub.operations = new PostgresOperationGate(8, 32);
    stub.postgresSnapshot = snapshot;
    stub.activeTokens = activeTokens;
    stub.postgresStore = { obliterate: async () => undefined };
    stub.enqueueWrite = () => undefined;
    stub.detachClient = (id: JobId) => detached.push(id);
    stub.forgetToken = (id: JobId) => {
      activeTokens.delete(id);
      detached.push(id);
    };

    const victimJob = createJob(jobId('victim-active'), 'ephemeral', { data: 1 }, 100);
    const survivorJob = createJob(jobId('survivor-active'), 'keep-me', { data: 2 }, 100);
    snapshot.claim({
      job: victimJob,
      token: 'tok-victim',
      owner: 'w1',
      brokerId: 'b1',
      leaseUntil: 999_999,
    });
    snapshot.claim({
      job: survivorJob,
      token: 'tok-survivor',
      owner: 'w1',
      brokerId: 'b1',
      leaseUntil: 999_999,
    });
    activeTokens.set(victimJob.id, 'tok-victim');
    activeTokens.set(survivorJob.id, 'tok-survivor');

    const ctrl = stub as unknown as PostgresQueueManagerControl;
    ctrl.obliterate('ephemeral');

    expect(activeTokens.has(victimJob.id)).toBe(false);
    expect(activeTokens.has(survivorJob.id)).toBe(true);
    expect(activeTokens.size).toBe(1);
    expect(detached).toContain(victimJob.id);
    expect(snapshot.get(victimJob.id)).toBeNull();
  });

  test('PostgresEventCatchupCursors and PostgresEventStream reclaim queue state on queue-obliterated safely', () => {
    const cursors = new PostgresEventCatchupCursors();
    cursors.reset(10);

    const streamStub = Object.create(PostgresEventStream.prototype) as Record<string, unknown>;
    streamStub.journalCursor = { commitSeq: 10, eventId: 0 };
    streamStub.cursor = 0;
    streamStub.queueCursors = cursors;
    streamStub.listeners = new Set();
    streamStub.invalidationListeners = new Set();

    const applyEvent = (
      streamStub as unknown as {
        applyEvent: (entry: {
          commitSeq: number;
          event: { id: number; queue: string; type: string; jobId: JobId; occurredAt: number };
        }) => void;
      }
    ).applyEvent.bind(streamStub);

    for (let i = 0; i < 25; i++) {
      const q = `ephemeral-${i}`;
      applyEvent({
        commitSeq: 20 + i * 2,
        event: { id: 100 + i * 2, queue: q, type: 'pushed', jobId: jobId(`j-${i}`), occurredAt: 1 },
      });
      cursors.remember({
        queue: q,
        commitSeq: 20 + i * 2,
        prunedCommitSeq: 19 + i * 2,
        prunedThrough: 99 + i * 2,
        sourceEventId: 100 + i * 2,
        selfPrunedCommitSeq: 0,
      });
      applyEvent({
        commitSeq: 21 + i * 2,
        event: {
          id: 101 + i * 2,
          queue: q,
          type: 'queue-obliterated',
          jobId: jobId(`ob-${i}`),
          occurredAt: 2,
        },
      });
    }

    const appliedMap = Reflect.get(cursors, 'appliedCommitSeqs') as Map<string, number>;
    const watermarkMap = Reflect.get(cursors, 'handledPruneWatermarks') as Map<string, unknown>;
    expect(appliedMap.size).toBe(0);
    expect(watermarkMap.size).toBe(0);

    // Recreating a previously obliterated queue and observing a newer prune watermark MUST still trigger refresh.
    expect(
      cursors.requiresRefresh({
        queue: 'ephemeral-0',
        commitSeq: 200,
        prunedCommitSeq: 199,
        prunedThrough: 500,
        sourceEventId: 501,
        selfPrunedCommitSeq: 0,
      })
    ).toBe(true);
  });

  test.skipIf(!postgresUrl)(
    'real PostgreSQL: snapshot boot avoids double-budgeting completion results and shares dlqEntry.job',
    async () => {
      const ns = namespace('real-pg');
      const writer = new PostgresQueueManager({
        postgres: {
          url: postgresUrl!,
          namespace: ns,
          brokerId: 'mem-writer',
          pollIntervalMs: 25,
          maxSnapshotPayloadBytes: 256 * 1024,
        },
      });
      let reader: PostgresQueueManager | null = null;
      try {
        await writer.waitUntilReady();

        // 4 completed jobs with tiny data + 36 KiB result = 144 KiB results (< 256 KiB total,
        // but 288 KiB > 256 KiB if snapshotBudget.ts double-counts bunqueue_jobs.result + bunqueue_completions.result!).
        const largeResult = 'R'.repeat(36 * 1024);
        const ids: JobId[] = [];
        for (let i = 0; i < 4; i++) {
          const job = await writer.push('q-res', { data: { i } });
          const claimed = await writer.pullWithLock('q-res', 'w', 0, 30_000);
          await writer.ack(job.id, largeResult, claimed.token!);
          ids.push(job.id);
        }

        // 1 failed DLQ job with nested payload.
        const failJob = await writer.push('q-dlq', {
          data: { payload: 'F'.repeat(16 * 1024) },
          maxAttempts: 1,
        });
        const failClaim = await writer.pullWithLock('q-dlq', 'w', 0, 30_000);
        await writer.fail(failJob.id, 'permanent', failClaim.token!);

        // Cold boot with maxSnapshotPayloadBytes = 256 KiB succeeds (no double-counting of results!).
        reader = new PostgresQueueManager({
          postgres: {
            url: postgresUrl!,
            namespace: ns,
            brokerId: 'mem-reader',
            pollIntervalMs: 25,
            maxSnapshotPayloadBytes: 256 * 1024,
          },
        });
        await reader.waitUntilReady();

        const readerSnap = Reflect.get(reader, 'postgresSnapshot') as PostgresQueueSnapshot;
        for (const id of ids) {
          expect(readerSnap.get(id)).not.toBeNull();
          expect(readerSnap.get(id)?.result).toBeUndefined();
        }
        expect(await reader.getResultAsync(ids[3])).toBe(largeResult);

        const dlqRow = readerSnap.get(failJob.id);
        expect(dlqRow).not.toBeNull();
        expect(dlqRow?.dlqEntry).not.toBeNull();
        expect(dlqRow?.dlqEntry?.job).toBe(dlqRow?.job);
      } finally {
        await Promise.allSettled([
          writer.shutdownPostgres(),
          ...(reader ? [reader.shutdownPostgres()] : []),
        ]);
      }
    },
    30_000
  );
});
