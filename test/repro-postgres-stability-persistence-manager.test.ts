/**
 * Wave 3 stability regressions — real PostgreSQL manager token ownership, projection fencing and bounds.
 * Covers W3-11, W3-12 against real PostgresQueueManager and PostgreSQL.
 */

import { afterAll, describe, expect, test } from 'bun:test';
import type { SQL } from 'bun';
import { PostgresQueueManager } from '../src/application/postgresQueueManager';
import { PostgresDeferredWriteQueue } from '../src/application/postgres-queue-manager/deferredWrites';
import type { PostgresProjectionRefreshes } from '../src/application/postgres-queue-manager/projectionRefreshes';
import type { PostgresQueueSnapshot } from '../src/application/postgres-queue-manager/snapshot';
import { jobId, type JobId } from '../src/domain/types/job';
import {
  cleanupPostgresNamespace,
  deferred,
  eventually,
  postgresManagerStore,
} from './support/postgres-event-race';
import { wrapRealPgWithFaultProxy } from './support/real-pg-fault-proxy';

const postgresUrl = Bun.env.BUNQUEUE_TEST_POSTGRES_URL;
const createdNamespaces: string[] = [];

function makeNamespace(label: string): string {
  const ns = `repro-pg-stab-mgr-${label}-${Date.now()}-${crypto.randomUUID().slice(0, 8)}`;
  createdNamespaces.push(ns);
  return ns;
}

afterAll(async () => {
  if (!postgresUrl) return;
  for (const ns of createdNamespaces) {
    await cleanupPostgresNamespace(postgresUrl, ns);
  }
}, 30_000);

describe('Wave 3 Stability: PostgreSQL manager state and bounds', () => {
  test('W3-12 (bounds): PostgresDeferredWriteQueue retains at most 1000 newest errors', async () => {
    const writes = new PostgresDeferredWriteQueue();
    for (let i = 0; i < 1500; i++) {
      writes.enqueue(async () => {
        throw new Error(`err-${i}`);
      });
    }
    const observed = await writes.drain();
    expect(observed.length).toBeLessThanOrEqual(1000);
    expect((observed.at(-1) as Error).message).toBe('err-1499');
  });

  test.skipIf(!postgresUrl)(
    'W3-11: Postgres ack, fail, and active-token operations do not evict a newer active token on stale-token calls',
    async () => {
      const ns = makeNamespace('w3-11');
      const manager = new PostgresQueueManager({
        postgres: {
          url: postgresUrl!,
          namespace: ns,
          brokerId: 'w3-11-b1',
          pollIntervalMs: 60_000,
        },
      });
      let origSql: SQL | null = null;
      try {
        await manager.waitUntilReady();
        const activeTokens = Reflect.get(manager, 'activeTokens') as Map<JobId, string>;

        // 1) Stale-token ack and fail against an active job must NOT evict the live token.
        const qAck = 'q-token-ack';
        const jAck = await manager.push(qAck, { data: { k: 1 }, maxAttempts: 1 });
        const claimedAck = await manager.pullWithLock(qAck, 'w-ack', 0, 30_000);
        expect(claimedAck.job?.id).toBe(jAck.id);
        const freshToken = claimedAck.token!;
        expect(activeTokens.get(jAck.id)).toBe(freshToken);

        await expect(manager.ack(jAck.id, 'stale-res', 'stale-token')).rejects.toThrow(
          'Invalid or expired lock token'
        );
        expect(activeTokens.get(jAck.id)).toBe(freshToken);
        expect(manager.verifyLock(jAck.id, freshToken)).toBe(true);

        await expect(manager.fail(jAck.id, 'stale-err', 'stale-token')).rejects.toThrow(
          'Invalid or expired lock token'
        );
        expect(activeTokens.get(jAck.id)).toBe(freshToken);
        expect(manager.verifyLock(jAck.id, freshToken)).toBe(true);

        // Complete with the fresh token, then stale-token ack/fail observe already-finalized cleanly.
        await manager.ack(jAck.id, 'real-res', freshToken);
        expect(activeTokens.has(jAck.id)).toBe(false);
        expect(await manager.ack(jAck.id, 'late-res', 'stale-token')).toEqual({
          applied: false,
          reason: 'already-finalized',
        });
        expect(await manager.fail(jAck.id, 'late-err', 'stale-token')).toEqual({
          applied: false,
          reason: 'already-finalized',
        });

        // 2) changeDelay, moveToWaitingChildren, discard reject stale tokens without evicting fresh token,
        // and forget the fresh token when called with the matching token.
        const qDelay = 'q-token-delay';
        const jDelay = await manager.push(qDelay, { data: { k: 2 } });
        const cDelay = await manager.pullWithLock(qDelay, 'w-delay', 0, 30_000);
        const tokDelay = cDelay.token!;
        expect(await manager.changeDelay(jDelay.id, 1_000, 'stale-token')).toBe(false);
        expect(activeTokens.get(jDelay.id)).toBe(tokDelay);
        expect(await manager.changeDelay(jDelay.id, 1_000, tokDelay)).toBe(true);
        expect(activeTokens.has(jDelay.id)).toBe(false);

        const qWaitChild = 'q-token-waitchild';
        const jParent = await manager.push(qWaitChild, { data: { k: 3 } });
        const cParent = await manager.pullWithLock(qWaitChild, 'w-parent', 0, 30_000);
        const tokParent = cParent.token!;
        const jChild = await manager.push('q-token-child', { data: { k: 30 } });
        await manager.updateJobParent(jChild.id, jParent.id);
        expect(await manager.moveToWaitingChildren(jParent.id, 'stale-token')).toBe(false);
        expect(activeTokens.get(jParent.id)).toBe(tokParent);
        expect(await manager.moveToWaitingChildren(jParent.id, tokParent)).toBe(true);
        expect(activeTokens.has(jParent.id)).toBe(false);

        const qDiscard = 'q-token-discard';
        const jDiscard = await manager.push(qDiscard, { data: { k: 4 } });
        const cDiscard = await manager.pullWithLock(qDiscard, 'w-discard', 0, 30_000);
        const tokDiscard = cDiscard.token!;
        expect(await manager.discard(jDiscard.id, 'stale-token')).toBe(false);
        expect(activeTokens.get(jDiscard.id)).toBe(tokDiscard);
        expect(await manager.discard(jDiscard.id, tokDiscard)).toBe(true);
        expect(activeTokens.has(jDiscard.id)).toBe(false);

        // 3) Real post-commit race on moveActiveToWait: old token commits moveActiveToWait -> job is
        // immediately re-claimed with a newer token BEFORE old moveActiveToWait resumes -> newer token stays intact!
        const qRace = 'q-token-race';
        const jRace = await manager.push(qRace, { data: { k: 5 } });
        const cRace1 = await manager.pullWithLock(qRace, 'w-race-1', 0, 30_000);
        const tokRaceOld = cRace1.token!;

        const store = postgresManagerStore(manager);
        origSql = store.context.sql;
        let pauseNextBegin = true;
        const releaseOldMove = deferred<void>();
        try {
          const { sql: raceSql } = wrapRealPgWithFaultProxy(origSql, {
            onBegin: () => {
              if (!pauseNextBegin) return 'forward';
              pauseNextBegin = false;
              return { afterWait: releaseOldMove.promise };
            },
          });
          store.context.sql = raceSql;

          const oldMovePromise = manager.moveActiveToWait(jRace.id, tokRaceOld);
          // Wait until PostgreSQL has actually committed jRace back to 'waiting' while oldMovePromise
          // is still paused on afterWait before returning from begin().
          expect(
            await eventually(async () => {
              const [row] = await origSql!<Array<{ state: string }>>`
                SELECT state FROM bunqueue_jobs
                WHERE namespace = ${ns} AND id = ${String(jRace.id)}
              `;
              return row?.state === 'waiting';
            }, 5_000)
          ).toBe(true);

          // Restore SQL so re-claim runs unblocked while oldMovePromise is paused right after COMMIT.
          store.context.sql = origSql;
          const cRace2 = await manager.pullWithLock(qRace, 'w-race-2', 0, 30_000);
          expect(cRace2.job?.id).toBe(jRace.id);
          const tokRaceNew = cRace2.token!;
          expect(tokRaceNew).not.toBe(tokRaceOld);
          expect(activeTokens.get(jRace.id)).toBe(tokRaceNew);

          releaseOldMove.resolve();
          expect(await oldMovePromise).toBe(true);
          // Must NOT have evicted the newer re-claimed token!
          expect(activeTokens.get(jRace.id)).toBe(tokRaceNew);
          expect(manager.verifyLock(jRace.id, tokRaceNew)).toBe(true);

          // Moving with the matching newer token forgets it cleanly.
          expect(await manager.moveActiveToWait(jRace.id, tokRaceNew)).toBe(true);
          expect(activeTokens.has(jRace.id)).toBe(false);
        } finally {
          releaseOldMove.resolve();
          store.context.sql = origSql;
        }
      } finally {
        if (origSql) postgresManagerStore(manager).context.sql = origSql;
        await manager.shutdownPostgres();
      }
    },
    20_000
  );

  test.skipIf(!postgresUrl)(
    'W3-12: Postgres projection supersede on cancel/removeDlq and drain/obliterate failure reconcile',
    async () => {
      const ns = makeNamespace('w3-12');
      const manager = new PostgresQueueManager({
        postgres: {
          url: postgresUrl!,
          namespace: ns,
          brokerId: 'w3-12-b1',
          pollIntervalMs: 60_000,
        },
      });
      let origSql: SQL | null = null;
      try {
        await manager.waitUntilReady();
        const store = postgresManagerStore(manager);
        const snapshot = Reflect.get(manager, 'postgresSnapshot') as PostgresQueueSnapshot;
        const projectionRefreshes = Reflect.get(
          manager,
          'projectionRefreshes'
        ) as PostgresProjectionRefreshes;
        origSql = store.context.sql;

        // 1) cancel() supersedes an in-flight stale projection refresh so the removed job is not resurrected.
        // Requesting a nonexistent sentinel alongside cancelJob causes loadJobProjections to finish
        // reading the live cancelJob row first, then pause at the completion-tombstone query before returning.
        const cancelJob = await manager.push('q-supersede', { data: { kind: 'cancel' } });
        const cancelReadDone = deferred<void>();
        const releaseCancelRead = deferred<void>();
        let armedCancelRead = true;
        try {
          store.context.sql = wrapRealPgWithFaultProxy(origSql, {
            onQuery: (sqlText) => {
              if (armedCancelRead && sqlText.includes('LEFT JOIN bunqueue_completions AS comp')) {
                armedCancelRead = false;
                return {
                  afterWait: releaseCancelRead.promise,
                  onAfter: () => cancelReadDone.resolve(),
                };
              }
              return 'forward';
            },
          }).sql;

          projectionRefreshes.request(cancelJob.id, 'q-supersede');
          projectionRefreshes.request(jobId('sentinel-missing-cancel'), 'q-supersede');
          await cancelReadDone.promise;
          store.context.sql = origSql;

          expect(await manager.cancel(cancelJob.id)).toBe(true);
          expect(snapshot.get(cancelJob.id)).toBeNull();

          releaseCancelRead.resolve();
          await projectionRefreshes.drain();
          expect(snapshot.get(cancelJob.id)).toBeNull();
        } finally {
          releaseCancelRead.resolve();
          store.context.sql = origSql;
        }

        // 2) removeDlqJobDurable() supersedes an in-flight stale projection refresh as well.
        const dlqJob = await manager.push('q-supersede', { data: { kind: 'dlq' }, maxAttempts: 1 });
        const claimedDlq = await manager.pullWithLock('q-supersede', 'w-dlq', 0, 30_000);
        await manager.fail(dlqJob.id, 'permanent', claimedDlq.token!);
        expect(await manager.getJobState(dlqJob.id)).toBe('failed');

        const dlqReadDone = deferred<void>();
        const releaseDlqRead = deferred<void>();
        let armedDlqRead = true;
        try {
          store.context.sql = wrapRealPgWithFaultProxy(origSql, {
            onQuery: (sqlText) => {
              if (armedDlqRead && sqlText.includes('LEFT JOIN bunqueue_completions AS comp')) {
                armedDlqRead = false;
                return {
                  afterWait: releaseDlqRead.promise,
                  onAfter: () => dlqReadDone.resolve(),
                };
              }
              return 'forward';
            },
          }).sql;

          projectionRefreshes.request(dlqJob.id, 'q-supersede');
          projectionRefreshes.request(jobId('sentinel-missing-dlq'), 'q-supersede');
          await dlqReadDone.promise;
          store.context.sql = origSql;

          expect(await manager.removeDlqJobDurable('q-supersede', dlqJob.id)).toBe(true);
          expect(snapshot.get(dlqJob.id)).toBeNull();

          releaseDlqRead.resolve();
          await projectionRefreshes.drain();
          expect(snapshot.get(dlqJob.id)).toBeNull();
        } finally {
          releaseDlqRead.resolve();
          store.context.sql = origSql;
        }

        // 3) drain() and obliterate() reconcile snapshot rows back when cross-queue dependents protect them.
        const drainProtected = await manager.push('drain-protected-q', { data: { keep: 'drain' } });
        await manager.push('consumer-q', {
          data: { dep: 'drain' },
          dependsOn: [drainProtected.id],
        });
        const obliterateProtected = await manager.push('protected-q', {
          data: { keep: 'obliterate' },
        });
        await manager.push('consumer-q', {
          data: { dep: 'obliterate' },
          dependsOn: [obliterateProtected.id],
        });

        manager.drain('drain-protected-q');
        manager.obliterate('protected-q');
        expect(snapshot.get(drainProtected.id)).toBeNull();
        expect(snapshot.get(obliterateProtected.id)).toBeNull();

        await expect(manager.flushPostgresWrites()).rejects.toThrow(
          'Cannot obliterate queue protected-q'
        );

        // Both were optimistically cleared synchronously, then reconciled back from PostgreSQL.
        expect(snapshot.get(drainProtected.id)).not.toBeNull();
        expect(snapshot.get(obliterateProtected.id)).not.toBeNull();
      } finally {
        if (origSql) postgresManagerStore(manager).context.sql = origSql;
        await manager.shutdownPostgres();
      }
    },
    20_000
  );
});
