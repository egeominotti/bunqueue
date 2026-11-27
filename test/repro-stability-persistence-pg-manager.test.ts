/**
 * Wave 3 pure stability regressions — PostgreSQL manager token ownership, projection fencing and bounds.
 * Covers W3-11, W3-12 without requiring an external PostgreSQL server.
 */

import { describe, test, expect } from 'bun:test';
import { jobId, type JobId } from '../src/domain/types/job';
import { PostgresQueueManagerTerminalDelivery } from '../src/application/postgres-queue-manager/terminalDelivery';
import { PostgresQueueManagerOperations } from '../src/application/postgres-queue-manager/operations';
import { PostgresQueueManagerMaintenance } from '../src/application/postgres-queue-manager/maintenance';
import { PostgresQueueManagerControl } from '../src/application/postgres-queue-manager/control';
import { PostgresDeferredWriteQueue } from '../src/application/postgres-queue-manager/deferredWrites';

describe('Wave 3 Stability: PostgreSQL manager state and bounds', () => {
  test('W3-11: Postgres ack and fail do not evict a newer active token on stale-token calls', async () => {
    const id = jobId('pg-token-race-1');
    const stub = Object.create(PostgresQueueManagerTerminalDelivery.prototype) as Record<
      string,
      unknown
    >;
    const activeTokens = new Map<JobId, string>([[id, 'fresh-token']]);
    Object.assign(stub, {
      activeTokens,
      postgresReady: Promise.resolve(),
      postgresSnapshot: { get: () => undefined },
      postgresStore: {
        complete: async () => ({ applied: false, alreadyFinalized: true, job: null }),
        fail: async () => ({ applied: false, alreadyFinalized: true, job: null }),
      },
      runPostgresOperation: <T>(fn: () => Promise<T>) => fn(),
      tokenFor: (targetId: JobId, supplied?: string) =>
        supplied ?? activeTokens.get(targetId) ?? null,
      forgetToken: (targetId: JobId) => activeTokens.delete(targetId),
      refreshJob: async () => undefined,
    });

    const mgr = stub as unknown as PostgresQueueManagerTerminalDelivery;
    expect(await mgr.ack(id, 'stale-res', 'stale-token')).toEqual({
      applied: false,
      reason: 'already-finalized',
    });
    expect(activeTokens.get(id)).toBe('fresh-token');

    expect(await mgr.fail(id, 'stale-err', 'stale-token')).toEqual({
      applied: false,
      reason: 'already-finalized',
    });
    expect(activeTokens.get(id)).toBe('fresh-token');

    const opsActiveTokens = new Map<JobId, string>([[id, 'fresh-token']]);
    const opsTokenStub = Object.create(PostgresQueueManagerOperations.prototype) as Record<
      string,
      unknown
    >;
    Object.assign(opsTokenStub, {
      activeTokens: opsActiveTokens,
      postgresReady: Promise.resolve(),
      postgresStore: {
        now: async () => Date.now(),
        changeDelay: async () => true,
        moveToWaitingChildren: async () => true,
        discard: async () => true,
      },
      runPostgresOperation: <T>(fn: () => Promise<T>) => fn(),
      tokenFor: (targetId: JobId, supplied?: string) =>
        supplied ?? opsActiveTokens.get(targetId) ?? null,
      forgetToken: (targetId: JobId) => opsActiveTokens.delete(targetId),
      refreshJob: async () => undefined,
    });
    const opsMgr = opsTokenStub as unknown as PostgresQueueManagerOperations;

    for (const runOp of [
      (tok: string) => opsMgr.changeDelay(id, 1000, tok),
      (tok: string) => opsMgr.moveActiveToWait(id, tok),
      (tok: string) => opsMgr.moveToWaitingChildren(id, tok),
      (tok: string) => opsMgr.discard(id, tok),
    ]) {
      opsActiveTokens.set(id, 'fresh-token');
      expect(await runOp('stale-token')).toBe(true);
      expect(opsActiveTokens.get(id)).toBe('fresh-token');
      expect(await runOp('fresh-token')).toBe(true);
      expect(opsActiveTokens.has(id)).toBe(false);
    }
  });

  test('W3-12: Postgres projection supersede on cancel/removeDlq, obliterate failure reconcile, and bounded deferred failures', async () => {
    const writes = new PostgresDeferredWriteQueue();
    for (let i = 0; i < 1500; i++) {
      writes.enqueue(async () => {
        throw new Error(`err-${i}`);
      });
    }
    const observed = await writes.drain();
    expect(observed.length).toBeLessThanOrEqual(1000);
    expect((observed.at(-1) as Error).message).toBe('err-1499');

    const superseded: JobId[] = [];
    const removedIds: JobId[] = [];
    const cancelId = jobId('pg-cancel-1');
    const opsStub = Object.create(PostgresQueueManagerOperations.prototype) as Record<
      string,
      unknown
    >;
    Object.assign(opsStub, {
      postgresReady: Promise.resolve(),
      postgresStore: { cancelReturningQueue: async () => 'q1' },
      runPostgresOperation: <T>(fn: () => Promise<T>) => fn(),
      invalidateQueueRefreshes: () => undefined,
      projectionRefreshes: { supersede: (id: JobId) => superseded.push(id) },
      postgresSnapshot: { remove: (id: JobId) => removedIds.push(id) },
    });
    expect(await (opsStub as unknown as PostgresQueueManagerOperations).cancel(cancelId)).toBe(
      true
    );

    const dlqId = jobId('pg-dlq-1');
    const maintStub = Object.create(PostgresQueueManagerMaintenance.prototype) as Record<
      string,
      unknown
    >;
    Object.assign(maintStub, {
      postgresReady: Promise.resolve(),
      postgresStore: { removeDlq: async () => true },
      runPostgresOperation: <T>(fn: () => Promise<T>) => fn(),
      invalidateQueueRefreshes: () => undefined,
      projectionRefreshes: { supersede: (id: JobId) => superseded.push(id) },
      postgresSnapshot: { remove: (id: JobId) => removedIds.push(id) },
    });
    expect(
      await (maintStub as unknown as PostgresQueueManagerMaintenance).removeDlqJobDurable(
        'q1',
        dlqId
      )
    ).toBe(true);
    expect(superseded).toEqual([cancelId, dlqId]);
    expect(removedIds).toEqual([cancelId, dlqId]);

    const deferredQueue = new PostgresDeferredWriteQueue();
    const refreshed: string[] = [];
    const ctrlStub = Object.create(PostgresQueueManagerControl.prototype) as Record<
      string,
      unknown
    >;
    Object.assign(ctrlStub, {
      operations: { runSync: <T>(fn: () => T) => fn() },
      postgresSnapshot: { removeStates: () => 1 },
      postgresStore: {
        drain: async () => {
          throw new Error('Cross-queue consumer prevents drain');
        },
        obliterate: async () => {
          throw new Error('Cross-queue consumer prevents obliteration');
        },
      },
      enqueueWrite: (op: () => Promise<void>) => deferredQueue.enqueue(op),
      refreshQueueAfterCommit: async (q: string) => {
        refreshed.push(q);
      },
    });
    const ctrlMgr = ctrlStub as unknown as PostgresQueueManagerControl;
    ctrlMgr.drain('drain-protected-q');
    ctrlMgr.obliterate('protected-q');
    const errs = await deferredQueue.drain();
    expect(errs.length).toBe(2);
    expect(refreshed).toEqual(['drain-protected-q', 'protected-q']);
  });
});
