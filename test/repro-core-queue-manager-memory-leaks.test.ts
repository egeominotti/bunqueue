import { afterEach, describe, expect, test } from 'bun:test';
import type { Database } from 'bun:sqlite';
import { mkdtempSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { checkExpiredLocks } from '../src/application/lockManager';
import { runMonitoringChecks, type MonitoringState } from '../src/application/monitoringChecks';
import { QueueManager } from '../src/application/queueManager';
import { checkStalledJobs } from '../src/application/stallDetection';
import type { DependencyResultTracker } from '../src/application/dependencyResultTracker';
import type { QueueTelemetryJournal } from '../src/application/queueTelemetryJournal';
import type { JobId } from '../src/domain/types/job';
import type { SqliteStorage } from '../src/infrastructure/persistence/sqlite';

const tempDirs: string[] = [];
const managers: QueueManager[] = [];

function createTempDbPath(): string {
  const dir = mkdtempSync(join(tmpdir(), 'bq-core-mem-leaks-'));
  tempDirs.push(dir);
  return join(dir, 'bunqueue.db');
}

function trackManager(qm: QueueManager): QueueManager {
  managers.push(qm);
  return qm;
}

afterEach(() => {
  while (managers.length > 0) managers.pop()?.shutdown();
  while (tempDirs.length > 0) rmSync(tempDirs.pop()!, { recursive: true, force: true });
});

describe('Core QueueManager zero-business-logic memory leak hardening (Wave 3)', () => {
  test('batch ACK reclaims failedChildrenValues, ignoredChildrenFailures, and SQLite flow_failures rows', async () => {
    const qm = trackManager(new QueueManager({ dataPath: createTempDbPath() }));
    const failedMap = Reflect.get(qm, 'failedChildrenValues') as Map<JobId, Record<string, string>>;
    const ignoredMap = Reflect.get(qm, 'ignoredChildrenFailures') as Map<
      JobId,
      Record<string, string>
    >;
    const storage = Reflect.get(qm, 'storage') as SqliteStorage;

    const createParentWithFailedChild = async (
      queue: string,
      mode: 'continue' | 'ignore',
      tag: string
    ) => {
      const parent = await qm.push(queue, { data: { kind: `${tag}-parent` } });
      const childQueue = `${queue}-children`;
      const child = await qm.push(childQueue, {
        data: { kind: `${tag}-child` },
        maxAttempts: 1,
        parentId: parent.id,
        continueParentOnFailure: mode === 'continue',
        ignoreDependencyOnFailure: mode === 'ignore',
      });
      const pulled = await qm.pull(childQueue);
      expect(pulled?.id).toBe(child.id);
      await qm.fail(child.id, `child-boom-${tag}`);
      return parent;
    };

    // 1. ackBatchWithResults with >4 items (5 jobs) enters finalizeBatchAck() rather than scalar fallback.
    const pContinue1 = await createParentWithFailedChild('q-batch-res', 'continue', 'res-c');
    const pIgnore1 = await createParentWithFailedChild('q-batch-res', 'ignore', 'res-i');
    const fillerRes = [
      await qm.push('q-batch-res', { data: 'fill-1' }),
      await qm.push('q-batch-res', { data: 'fill-2' }),
      await qm.push('q-batch-res', { data: 'fill-3' }),
    ];

    expect(failedMap.has(pContinue1.id)).toBe(true);
    expect(ignoredMap.has(pIgnore1.id)).toBe(true);
    expect(storage.loadFlowFailures().length).toBeGreaterThanOrEqual(2);

    const activeRes = await qm.pullBatch('q-batch-res', 5);
    expect(activeRes).toHaveLength(5);
    await qm.ackBatchWithResults(
      [pContinue1, pIgnore1, ...fillerRes].map((j, idx) => ({ id: j.id, result: { ok: idx } }))
    );

    expect(failedMap.has(pContinue1.id)).toBe(false);
    expect(ignoredMap.has(pIgnore1.id)).toBe(false);
    expect(failedMap.size).toBe(0);
    expect(ignoredMap.size).toBe(0);
    expect(storage.loadFlowFailures()).toHaveLength(0);

    // 2. ackBatch (no results) with >4 items (5 jobs) also enters finalizeBatchAck().
    const pContinue2 = await createParentWithFailedChild('q-batch-plain', 'continue', 'plain-c');
    const pIgnore2 = await createParentWithFailedChild('q-batch-plain', 'ignore', 'plain-i');
    const fillerPlain = [
      await qm.push('q-batch-plain', { data: 'fill-4' }),
      await qm.push('q-batch-plain', { data: 'fill-5' }),
      await qm.push('q-batch-plain', { data: 'fill-6' }),
    ];

    expect(failedMap.has(pContinue2.id)).toBe(true);
    expect(ignoredMap.has(pIgnore2.id)).toBe(true);
    expect(storage.loadFlowFailures().length).toBeGreaterThanOrEqual(2);

    const activePlain = await qm.pullBatch('q-batch-plain', 5);
    expect(activePlain).toHaveLength(5);
    await qm.ackBatch([pContinue2, pIgnore2, ...fillerPlain].map((j) => j.id));

    expect(failedMap.has(pContinue2.id)).toBe(false);
    expect(ignoredMap.has(pIgnore2.id)).toBe(false);
    expect(failedMap.size).toBe(0);
    expect(ignoredMap.size).toBe(0);
    expect(storage.loadFlowFailures()).toHaveLength(0);
  });

  test('non-scalar removals (cancel, discard, drain, obliterate) clean failedChildrenValues and ignoredChildrenFailures', async () => {
    const qm = trackManager(new QueueManager({ dataPath: createTempDbPath() }));
    const failedMap = Reflect.get(qm, 'failedChildrenValues') as Map<JobId, Record<string, string>>;
    const ignoredMap = Reflect.get(qm, 'ignoredChildrenFailures') as Map<
      JobId,
      Record<string, string>
    >;
    const storage = Reflect.get(qm, 'storage') as SqliteStorage;

    const makeParentWithFailures = async (queue: string, tag: string) => {
      const parent = await qm.push(queue, { data: { tag } });
      const childC = await qm.push(queue, {
        data: { tag: `${tag}-c` },
        maxAttempts: 1,
        parentId: parent.id,
        continueParentOnFailure: true,
      });
      const childI = await qm.push(queue, {
        data: { tag: `${tag}-i` },
        maxAttempts: 1,
        parentId: parent.id,
        ignoreDependencyOnFailure: true,
      });
      // Pull only children by pulling until we hold them, keeping parent queued or active as needed.
      const pulled = await qm.pullBatch(queue, 3);
      for (const j of pulled) {
        if (j.id === childC.id) await qm.fail(j.id, 'err-c');
        else if (j.id === childI.id) await qm.fail(j.id, 'err-i');
        else await qm.moveActiveToWait(j.id);
      }
      expect(failedMap.has(parent.id)).toBe(true);
      expect(ignoredMap.has(parent.id)).toBe(true);
      return parent;
    };

    const pCancel = await makeParentWithFailures('q-cancel', 'cancel');
    await qm.cancel(pCancel.id);
    expect(failedMap.has(pCancel.id)).toBe(false);
    expect(ignoredMap.has(pCancel.id)).toBe(false);

    const pDiscard = await makeParentWithFailures('q-discard', 'discard');
    await qm.discard(pDiscard.id);
    expect(failedMap.has(pDiscard.id)).toBe(false);
    expect(ignoredMap.has(pDiscard.id)).toBe(false);

    const pDrain = await makeParentWithFailures('q-drain', 'drain');
    qm.drain('q-drain');
    expect(failedMap.has(pDrain.id)).toBe(false);
    expect(ignoredMap.has(pDrain.id)).toBe(false);

    const pOblit = await makeParentWithFailures('q-oblit', 'oblit');
    qm.obliterate('q-oblit');
    expect(failedMap.has(pOblit.id)).toBe(false);
    expect(ignoredMap.has(pOblit.id)).toBe(false);

    expect(failedMap.size).toBe(0);
    expect(ignoredMap.size).toBe(0);
    expect(storage.loadFlowFailures()).toHaveLength(0);
  });

  test('stall detection and lock expiration to DLQ release DependencyResultTracker.protectedResults pins', async () => {
    const qm = trackManager(new QueueManager({ maxJobResults: 1 }));
    const depTracker = Reflect.get(qm, 'dependencyResults') as DependencyResultTracker;
    const protectedMap = Reflect.get(depTracker, 'protectedResults') as Map<JobId, unknown>;

    // Complete c1 and c2 with results; c3 evicts c1 and c2 from jobResults (maxJobResults=1),
    // leaving c1 and c2 pinned ONLY inside DependencyResultTracker.protectedResults for pStall & pLock.
    const c1 = await qm.push('q-dep', { data: 'c1' });
    const c2 = await qm.push('q-dep', { data: 'c2' });
    const c3 = await qm.push('q-dep', { data: 'c3' });

    const pStall = await qm.push('q-dep', {
      data: 'p-stall',
      dependsOn: [c1.id],
      maxAttempts: 1,
      stallTimeout: 10,
    });
    const pLock = await qm.push('q-dep', {
      data: 'p-lock',
      dependsOn: [c2.id],
      maxAttempts: 1,
    });

    const j1 = await qm.pull('q-dep');
    await qm.ack(j1!.id, { big: 'A'.repeat(256) });
    const j2 = await qm.pull('q-dep');
    await qm.ack(j2!.id, { big: 'B'.repeat(256) });
    const j3 = await qm.pull('q-dep');
    expect(j3?.id).toBe(c3.id);
    await qm.ack(j3!.id, { big: 'C'.repeat(256) });

    // Wait for dependency promotion microtask so pStall and pLock become pullable.
    await Bun.sleep(20);
    expect(protectedMap.has(c1.id)).toBe(true);
    expect(protectedMap.has(c2.id)).toBe(true);

    // Pull pStall and pLock with locks so both are active.
    const pulledA = await qm.pullWithLock('q-dep', 'w1', 0, 10);
    const pulledB = await qm.pullWithLock('q-dep', 'w1', 0, 10);
    expect(pulledA.job).not.toBeNull();
    expect(pulledB.job).not.toBeNull();
    const stallTarget = pulledA.job!.id === pStall.id ? pulledA.job! : pulledB.job!;
    const lockTarget = pulledA.job!.id === pLock.id ? pulledA.job! : pulledB.job!;

    // 1. Force stall-to-DLQ on stallTarget (set stallCount/lastHeartbeat past stall config).
    qm.setStallConfig('q-dep', { enabled: true, stallInterval: 10, maxStalls: 1, gracePeriod: 0 });
    stallTarget.lastHeartbeat = Date.now() - 10_000;
    stallTarget.startedAt = Date.now() - 10_000;
    stallTarget.attempts = stallTarget.maxAttempts;
    const contextFactory = Reflect.get(qm, 'contextFactory') as {
      getBackgroundContext: () => Parameters<typeof checkStalledJobs>[0];
      getLockContext: () => Parameters<typeof checkExpiredLocks>[0];
    };
    const bgCtx = contextFactory.getBackgroundContext();
    await checkStalledJobs(bgCtx);
    // Second sweep confirms stalled candidate -> DLQ.
    await checkStalledJobs(bgCtx);
    expect(protectedMap.has(c1.id)).toBe(false);

    // 2. Force lock-expiration-to-DLQ on lockTarget.
    const jobLocks = Reflect.get(qm, 'jobLocks') as Map<JobId, { expiresAt: number }>;
    const lock = jobLocks.get(lockTarget.id);
    expect(lock).toBeDefined();
    lock!.expiresAt = Date.now() - 10_000;
    lockTarget.attempts = lockTarget.maxAttempts;
    await checkExpiredLocks(contextFactory.getLockContext());

    expect(protectedMap.has(c2.id)).toBe(false);
    expect(protectedMap.size).toBe(0);
  });

  test('QueueTelemetryJournal bounds memory maps by maxCustomIds and MonitoringState cleans removed queues/workers', async () => {
    const qm = trackManager(new QueueManager({ maxCustomIds: 5 }));
    const events: Array<{ event: string; data: Record<string, unknown> }> = [];
    qm.setDashboardEmit((event, data) => events.push({ event, data }));

    // 1. Ephemeral queues in memory-only mode must stay bounded in QueueTelemetryJournal.
    for (let i = 0; i < 20; i++) {
      const q = `ephem-${i}`;
      const j = await qm.push(q, { data: i, removeOnComplete: true });
      const pulled = await qm.pull(q);
      expect(pulled?.id).toBe(j.id);
      await qm.ack(j.id, { i });
    }
    const journal = Reflect.get(qm, 'telemetryJournal') as QueueTelemetryJournal;
    const metricsMap = Reflect.get(journal, 'metrics') as { size: number };
    const eventCountsMap = Reflect.get(journal, 'eventCounts') as { size: number };
    expect(metricsMap.size).toBeLessThanOrEqual(5);
    expect(eventCountsMap.size).toBeLessThanOrEqual(5);
    // Recent queues still report exact lifetime metrics.
    expect(qm.getQueueMetrics('ephem-19', 'completed').meta.count).toBe(1);

    // 2. MonitoringState must reclaim queueIdleSince, queueThresholdEmitted, and workerOverloadedSince on removal.
    const state = Reflect.get(qm, 'monitoringState') as MonitoringState;
    const w = qm.registerWorker('overloaded-w', ['ephem-19'], 1, { clientId: 'mon-client' });
    qm.workerManager.heartbeat(w.id, { activeJobs: 1 });
    await qm.push('mon-q', { data: 1 });
    state.queueIdleSince.set('mon-q', Date.now());
    state.queueThresholdEmitted.add('mon-q');
    runMonitoringChecks({
      queueNamesCache: Reflect.get(qm, 'queueNamesCache') as Set<string>,
      shards: qm.getShards(),
      processingShards: Reflect.get(qm, 'processingShards') as Map<unknown, { queue: string }>[],
      workerManager: qm.workerManager,
      storage: null,
      dashboardEmit: (event, data) => events.push({ event, data }),
      state,
    });
    expect(state.workerOverloadedSince.has(w.id)).toBe(true);

    qm.obliterate('mon-q');
    expect(state.queueIdleSince.has('mon-q')).toBe(false);
    expect(state.queueThresholdEmitted.has('mon-q')).toBe(false);

    qm.unregisterWorkersByClientId('mon-client');
    expect(state.workerOverloadedSince.has(w.id)).toBe(false);
  });

  test('throwing storage.deleteFlowFailure does not abort batch ACK broadcasts, dependent promotion, or obliterate cleanup', async () => {
    const qm = trackManager(new QueueManager({ dataPath: createTempDbPath() }));
    const failedMap = Reflect.get(qm, 'failedChildrenValues') as Map<JobId, Record<string, string>>;
    const storage = Reflect.get(qm, 'storage') as SqliteStorage & { db: Database };
    const db = storage.db;

    const parent = await qm.push('q-diskfull', { data: 'parent', durable: true });
    const child = await qm.push('q-diskfull-child', {
      data: 'child',
      maxAttempts: 1,
      parentId: parent.id,
      continueParentOnFailure: true,
      durable: true,
    });
    const pulledChild = await qm.pull('q-diskfull-child');
    expect(pulledChild?.id).toBe(child.id);
    await qm.fail(child.id, 'child-failed');
    expect(failedMap.has(parent.id)).toBe(true);

    const dependent = await qm.push('q-diskfull-dep', {
      data: 'dep',
      dependsOn: [parent.id],
      durable: true,
    });
    const fillers = [
      await qm.push('q-diskfull', { data: 'f1', durable: true }),
      await qm.push('q-diskfull', { data: 'f2', durable: true }),
      await qm.push('q-diskfull', { data: 'f3', durable: true }),
      await qm.push('q-diskfull', { data: 'f4', durable: true }),
    ];

    // Attach a tiny in-memory DB so SQLite raises a real SQLITE_FULL error on targeted triggers.
    db.run(`ATTACH DATABASE ':memory:' AS bq_ff_full`);
    db.run(`PRAGMA bq_ff_full.max_page_count = 2`);
    db.run(`CREATE TABLE bq_ff_full.sink (blob BLOB)`);
    // Keep obParent buffered (not yet in `jobs`) so deleteJobsForQueue commits cleanly while
    // obliterate's post-commit clearFlowFailures(obParent.id) still hits flow_failures deletion.
    db.run(`CREATE TEMP TRIGGER bq_hold_ob_parent_buffered
      BEFORE INSERT ON jobs
      WHEN NEW.queue = 'q-diskfull-ob'
      BEGIN
        INSERT INTO bq_ff_full.sink VALUES (zeroblob(200000));
      END`);

    try {
      const obParent = await qm.push('q-diskfull-ob', { data: 'ob-parent' });
      const obChild = await qm.push('q-diskfull-ob-child', {
        data: 'ob-child',
        maxAttempts: 1,
        parentId: obParent.id,
        continueParentOnFailure: true,
        durable: true,
      });
      const pulledObChild = await qm.pull('q-diskfull-ob-child');
      expect(pulledObChild?.id).toBe(obChild.id);
      await qm.fail(obChild.id, 'ob-child-failed');
      expect(failedMap.has(obParent.id)).toBe(true);

      const completedEvents: string[] = [];
      qm.subscribe((event) => {
        if (event.eventType === 'completed' && event.queue === 'q-diskfull') {
          completedEvents.push(event.jobId);
        }
      });

      const activeBatch = await qm.pullBatch('q-diskfull', 5);
      expect(activeBatch).toHaveLength(5);

      // Inject genuine SQLITE_FULL on flow_failures DELETE only.
      db.run(`CREATE TEMP TRIGGER bq_fail_flow_failure_delete
        BEFORE DELETE ON flow_failures
        BEGIN
          INSERT INTO bq_ff_full.sink VALUES (zeroblob(200000));
        END`);

      await qm.ackBatchWithResults(
        [parent, ...fillers].map((j, idx) => ({ id: j.id, result: { ok: idx } }))
      );

      expect(storage.loadFlowFailures().some((row) => row.parentId === parent.id)).toBe(true);
      expect(storage.getDiskFullStatus().since).not.toBeNull();
      expect(failedMap.has(parent.id)).toBe(false);
      expect(completedEvents).toHaveLength(5);

      // Dependent promotion was not aborted by deleteFlowFailure hitting SQLITE_FULL.
      await Bun.sleep(20);
      const promoted = await qm.pull('q-diskfull-dep');
      expect(promoted?.id).toBe(dependent.id);

      // Obliterate post-commit RAM cleanup also completes even when deleteFlowFailure hits SQLITE_FULL.
      qm.obliterate('q-diskfull-ob');
      expect(storage.loadFlowFailures().some((row) => row.parentId === obParent.id)).toBe(true);
      expect(failedMap.has(obParent.id)).toBe(false);
      expect(qm.listQueues()).not.toContain('q-diskfull-ob');
    } finally {
      db.run('DROP TRIGGER IF EXISTS temp.bq_fail_flow_failure_delete');
      db.run('DROP TRIGGER IF EXISTS temp.bq_hold_ob_parent_buffered');
      try {
        db.run('DETACH DATABASE bq_ff_full');
      } catch {
        // Already detached
      }
    }
  });
});
