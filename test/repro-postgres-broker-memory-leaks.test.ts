import { afterAll, describe, expect, test } from 'bun:test';
import { PostgresQueueManager } from '../src/application/postgresQueueManager';
import { PostgresQueueSnapshot } from '../src/application/postgres-queue-manager/snapshot';
import type { WorkerManager } from '../src/application/workerManager';
import { createDlqEntry, FailureReason } from '../src/domain/types/dlq';
import { createJob, jobId, type JobId } from '../src/domain/types/job';
import { PostgresQueueStore } from '../src/infrastructure/persistence/postgres';
import {
  decodePostgresEvent,
  decodePostgresJob,
  encodePostgresValue,
  eventPayload,
} from '../src/infrastructure/persistence/postgres/codec';
import type { PostgresEventCatchupCursors } from '../src/infrastructure/persistence/postgres/eventCatchupCursors';
import type {
  PostgresJobRow,
  PostgresQueueState,
  PostgresStoredJob,
} from '../src/infrastructure/persistence/postgres/types';
import { cleanupPostgresNamespace, eventually } from './support/postgres-event-race';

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
    concurrencyExpiresAt: null,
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

  test.skipIf(!postgresUrl)(
    'PostgresQueueManagerServices cleans workerRegistrationSeq on client disconnect and stale sweep',
    async () => {
      const ns = namespace('worker-reg-seq');
      const manager = new PostgresQueueManager({
        postgres: {
          url: postgresUrl!,
          namespace: ns,
          brokerId: 'mem-wreg',
          pollIntervalMs: 60_000,
        },
      });
      try {
        await manager.waitUntilReady();
        const workerManager = Reflect.get(manager, 'workerManager') as WorkerManager;
        const seqMap = Reflect.get(manager, 'workerRegistrationSeq') as Map<string, number>;

        const w1 = manager.registerWorker('w1', ['q'], 1, { clientId: 'c1' });
        const w2 = manager.registerWorker('w2', ['q'], 1, { clientId: 'c1' });
        const w3 = manager.registerWorker('w3', ['q'], 1, { clientId: 'c2' });
        expect(seqMap.size).toBe(3);

        expect(manager.unregisterWorkersByClientId('c1')).toBe(2);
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
        await manager.flushPostgresWrites();
      } finally {
        await manager.shutdownPostgres();
      }
    },
    20_000
  );

  test.skipIf(!postgresUrl)(
    'PostgresQueueManagerOperations.forceReleaseClientJobs does not leak 0-lease sessions',
    async () => {
      const ns = namespace('zero-lease-release');
      const manager = new PostgresQueueManager({
        postgres: {
          url: postgresUrl!,
          namespace: ns,
          brokerId: 'mem-zero-rel',
          pollIntervalMs: 60_000,
        },
      });
      try {
        await manager.waitUntilReady();
        for (let i = 0; i < 50; i++) {
          expect(manager.forceReleaseClientJobs(`idle-client-${i}`)).toBe(0);
        }
        const sessions = Reflect.get(manager, 'clientReleaseSessions') as Map<string, unknown>;
        expect(sessions.size).toBe(0);
      } finally {
        await manager.shutdownPostgres();
      }
    },
    20_000
  );

  test.skipIf(!postgresUrl)(
    'PostgresQueueManagerControl.obliterate forgets active lease tokens before removing snapshot rows',
    async () => {
      const ns = namespace('obliterate-tokens');
      const manager = new PostgresQueueManager({
        postgres: {
          url: postgresUrl!,
          namespace: ns,
          brokerId: 'mem-oblit-tok',
          pollIntervalMs: 60_000,
        },
      });
      try {
        await manager.waitUntilReady();
        const snapshot = Reflect.get(manager, 'postgresSnapshot') as PostgresQueueSnapshot;
        const activeTokens = Reflect.get(manager, 'activeTokens') as Map<JobId, string>;
        const clientJobs = Reflect.get(manager, 'clientJobs') as Map<string, Set<JobId>>;

        const victimJob = await manager.push('ephemeral', { data: 1 });
        const survivorJob = await manager.push('keep-me', { data: 2 });
        const victimClaim = await manager.pullWithLock('ephemeral', 'w1', 0, 30_000);
        const survivorClaim = await manager.pullWithLock('keep-me', 'w1', 0, 30_000);
        expect(victimClaim.job?.id).toBe(victimJob.id);
        expect(survivorClaim.job?.id).toBe(survivorJob.id);
        manager.registerClientJob('c-ob', victimJob.id);

        manager.obliterate('ephemeral');

        expect(activeTokens.has(victimJob.id)).toBe(false);
        expect(activeTokens.has(survivorJob.id)).toBe(true);
        expect(activeTokens.size).toBe(1);
        expect(clientJobs.get('c-ob')?.has(victimJob.id) ?? false).toBe(false);
        expect(snapshot.get(victimJob.id)).toBeNull();

        await manager.flushPostgresWrites();
        expect(await manager.getJobState(survivorJob.id)).toBe('active');
      } finally {
        await manager.shutdownPostgres();
      }
    },
    20_000
  );

  test.skipIf(!postgresUrl)(
    'PostgresEventCatchupCursors and PostgresEventStream reclaim queue state on queue-obliterated safely',
    async () => {
      const ns = namespace('event-cursors-oblit');
      const store = new PostgresQueueStore({
        url: postgresUrl!,
        namespace: ns,
        brokerId: 'mem-cursors',
        maxQueueEvents: 2,
        pollIntervalMs: 40,
      });
      try {
        await store.initialize();
        const cursors = Reflect.get(store.events, 'queueCursors') as PostgresEventCatchupCursors;
        const appliedMap = Reflect.get(cursors, 'appliedCommitSeqs') as Map<string, number>;
        const watermarkMap = Reflect.get(cursors, 'handledPruneWatermarks') as Map<string, unknown>;
        const drainStream = () => (store.events as unknown as { drain(): Promise<void> }).drain();

        const queues = Array.from({ length: 12 }, (_, i) => `ephemeral-${i}`);
        for (const q of queues) {
          // Insert 4 jobs (> maxQueueEvents=2) so PG records both events and a prune watermark for q.
          await store.insertMany(
            Array.from({ length: 4 }, (_, j) => createJob(jobId(`${q}-j-${j}`), q, { data: j }))
          );
        }
        expect(
          await eventually(async () => {
            await drainStream();
            return appliedMap.size >= queues.length && watermarkMap.size >= queues.length;
          }, 5_000)
        ).toBe(true);

        for (const q of queues) {
          await store.obliterate(q);
        }

        expect(
          await eventually(async () => {
            await drainStream();
            return appliedMap.size === 0 && watermarkMap.size === 0;
          }, 5_000)
        ).toBe(true);

        // Recreating a previously obliterated queue and observing a newer prune watermark MUST still trigger refresh.
        expect(
          cursors.requiresRefresh({
            queue: 'ephemeral-0',
            commitSeq: 1_000_000,
            prunedCommitSeq: 999_999,
            prunedThrough: 500_000,
            sourceEventId: 500_001,
            selfPrunedCommitSeq: 0,
          })
        ).toBe(true);
      } finally {
        await store.close();
      }
    },
    30_000
  );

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
