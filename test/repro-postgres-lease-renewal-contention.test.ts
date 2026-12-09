/**
 * Regression: PostgreSQL lease renewal retry and non-blocking projection repair.
 * Uncovered at t=558.5m of Proxmox Soak v3 under tc netem on pg-b1.
 */
import { describe, expect, test } from 'bun:test';
import { createJob, jobId, type JobId } from '../src/domain/types/job';
import { encodePostgresValue } from '../src/infrastructure/persistence/postgres/codec';
import type { PostgresContext } from '../src/infrastructure/persistence/postgres/context';
import { renewPostgresLeases } from '../src/infrastructure/persistence/postgres/leaseRenewal';
import type {
  PostgresJobRow,
  PostgresStoredJob,
} from '../src/infrastructure/persistence/postgres/types';
import { PostgresQueueManagerLease } from '../src/application/postgres-queue-manager/lease';
import { PostgresProjectionRefreshes } from '../src/application/postgres-queue-manager/projectionRefreshes';
import { PostgresQueueSnapshot } from '../src/application/postgres-queue-manager/snapshot';

function buildActiveRow(
  id: JobId,
  token: string,
  now: number,
  leaseDurationMs = 4_000
): PostgresJobRow {
  const job = createJob(id, 'soak-pro', { data: { kind: 'heartbeat' } }, now);
  job.startedAt = now;
  job.lastHeartbeat = now;
  return {
    namespace: 'default',
    id: String(id),
    queue: 'soak-pro',
    state: 'active',
    priority: 0,
    lifo: false,
    run_at: now,
    created_at: now,
    started_at: now,
    completed_at: null,
    attempts: 0,
    max_attempts: 3,
    ttl: null,
    timeout: null,
    custom_id: null,
    unique_key: null,
    unique_expires_at: null,
    parent_id: null,
    group_id: null,
    group_order: null,
    lease_owner: 'worker-1',
    lease_token: token,
    lease_broker_id: 'broker-1',
    lease_broker_session_id: 'session-1',
    lease_until: now + leaseDurationMs,
    lease_duration_ms: leaseDurationMs,
    lease_renewals: 0,
    error: null,
    failure_reason: null,
    result: null,
    dlq_entry: null,
    dlq_retry_state: null,
    payload: encodePostgresValue(job),
    version: 1,
  };
}

function buildStored(id: JobId, token: string, now: number, renewals = 0): PostgresStoredJob {
  const job = createJob(id, 'soak-pro', { data: { kind: 'heartbeat' } }, now);
  job.startedAt = now;
  job.lastHeartbeat = now + renewals * 1_000;
  return {
    job,
    state: 'active',
    result: null,
    error: null,
    dlqEntry: null,
    dlqRetryState: null,
    token,
    leaseOwner: 'worker-1',
    leaseBrokerId: 'broker-1',
    leaseUntil: now + 4_000 + renewals * 1_000,
    leaseDurationMs: 4_000,
    leaseRenewals: renewals,
    version: renewals + 1,
  };
}

describe('PostgreSQL lease renewal contention and non-blocking projection repair', () => {
  test('renewPostgresLeases retries transient 55P03 lock_not_available rollback', async () => {
    const now = Date.now();
    const id = jobId('repro-lease-55p03');
    const token = 'tok-55p03';
    const row = buildActiveRow(id, token, now, 4_000);
    let beginAttempts = 0;

    const fakeSql = {
      begin: async <T>(fn: (tx: unknown) => Promise<T>): Promise<T> => {
        beginAttempts++;
        if (beginAttempts === 1) {
          throw Object.assign(new Error('canceling statement due to lock timeout'), {
            sqlState: '55P03',
          });
        }
        let queryIdx = 0;
        const tx = Object.assign(
          async () => {
            queryIdx++;
            if (queryIdx === 1) return [{ broker_id: 'broker-1' }]; // lockPostgresBrokerSession
            if (queryIdx === 2) return [{ now: now + 1_000 }]; // databaseNow
            if (queryIdx === 3) return [row]; // SELECT ... FOR UPDATE OF job
            if (queryIdx === 4) return [{ id: String(id) }]; // UPDATE ... RETURNING job.id
            return [];
          },
          { array: (values: unknown[]) => values }
        );
        return await fn(tx);
      },
    };

    const ctx = {
      sql: fakeSql,
      config: {
        namespace: 'default',
        brokerId: 'broker-1',
        brokerSessionId: 'session-1',
        leaseDurationMs: 30_000,
      },
    } as unknown as PostgresContext;

    const renewed = await renewPostgresLeases(ctx, [{ id, token }]);
    expect(beginAttempts).toBe(2);
    expect(renewed).toHaveLength(1);
    expect(renewed[0].row.leaseUntil).toBe(now + 1_000 + 4_000);
    expect(renewed[0].row.leaseRenewals).toBe(1);
  });

  test('renewLeaseBatch does not block JobHeartbeat on synchronous refreshJobs when a renewed lease ticket was superseded by concurrent progress/event', async () => {
    const now = Date.now();
    const id = jobId('repro-lease-nonblocking-repair');
    const token = 'tok-concurrent';
    const initialStored = buildStored(id, token, now, 0);
    const renewedStored = buildStored(id, token, now, 1);

    const loadGate = Promise.withResolvers<undefined>();
    let syncRefreshCalls = 0;
    let backgroundLoads = 0;

    const snapshot = new PostgresQueueSnapshot(100, 100);
    snapshot.put(initialStored);
    const activeTokens = new Map<JobId, string>([[id, token]]);

    const projectionRefreshes = new PostgresProjectionRefreshes(
      async (requests) => {
        backgroundLoads++;
        await loadGate.promise;
        return new Map(requests.map((req) => [req.id, { row: renewedStored, completion: null }]));
      },
      (_targetId, projection) => {
        if (projection.row) snapshot.put(projection.row);
      },
      () => {},
      50
    );
    projectionRefreshes.start();

    const fakeManager = Object.assign(
      Object.create(PostgresQueueManagerLease.prototype) as PostgresQueueManagerLease,
      {
        postgresReady: Promise.resolve(),
        postgresSnapshot: snapshot,
        activeTokens,
        projectionRefreshes,
        tokenFor: (target: JobId, explicit?: string) =>
          explicit ?? activeTokens.get(target) ?? null,
        forgetToken: (target: JobId) => activeTokens.delete(target),
        runPostgresOperation: async <T>(fn: () => Promise<T>) => await fn(),
        refreshJobs: async () => {
          syncRefreshCalls++;
          await loadGate.promise;
        },
        postgresStore: {
          renewMany: async () => {
            // Simulate concurrent updateProgress()/event invalidating our direct ticket mid-flight.
            projectionRefreshes.supersede(id);
            return [{ row: renewedStored, token }];
          },
        },
      }
    );

    const heartbeatPromise = fakeManager.heartbeatDurable(id, token);

    const outcome = await Promise.race([
      heartbeatPromise.then((ok) => ({ settled: true, ok })),
      Bun.sleep(150).then(() => ({ settled: false, ok: false })),
    ]);

    try {
      // Must settle immediately without waiting for loadGate (syncRefreshCalls === 0).
      expect(outcome).toEqual({ settled: true, ok: true });
      expect(syncRefreshCalls).toBe(0);

      // Background coalesced repair should have been scheduled and converge once released.
      loadGate.resolve(undefined);
      const deadline = Date.now() + 2_000;
      while (snapshot.get(id)?.leaseRenewals !== 1 && Date.now() < deadline) {
        await Bun.sleep(10);
      }
      await projectionRefreshes.drain();
      expect(backgroundLoads).toBe(1);
      expect(snapshot.get(id)?.leaseRenewals).toBe(1);
    } finally {
      loadGate.resolve(undefined);
      projectionRefreshes.close();
      await projectionRefreshes.drain();
    }
  });

  test('renewLeaseBatch synchronously repairs stale entries and deduplicates mixed/duplicate-id batches', async () => {
    const now = Date.now();
    const id1 = jobId('repro-lease-mixed-1');
    const id2 = jobId('repro-lease-mixed-2');

    const repairedIds: JobId[][] = [];
    let backgroundLoads = 0;
    const snapshot = new PostgresQueueSnapshot(100, 100);
    snapshot.put(buildStored(id1, 'tok-valid', now));
    snapshot.put(buildStored(id2, 'tok-old', now));
    const activeTokens = new Map<JobId, string>([
      [id1, 'tok-valid'],
      [id2, 'tok-old'],
    ]);
    const projectionRefreshes = new PostgresProjectionRefreshes(
      async () => {
        backgroundLoads++;
        return new Map();
      },
      () => {},
      () => {},
      50
    );
    projectionRefreshes.start();

    const fakeManager = Object.assign(
      Object.create(PostgresQueueManagerLease.prototype) as PostgresQueueManagerLease,
      {
        postgresReady: Promise.resolve(),
        postgresSnapshot: snapshot,
        activeTokens,
        projectionRefreshes,
        tokenFor: (target: JobId, explicit?: string) =>
          explicit ?? activeTokens.get(target) ?? null,
        forgetToken: (target: JobId) => activeTokens.delete(target),
        runPostgresOperation: async <T>(fn: () => Promise<T>) => await fn(),
        refreshJobs: async (ids: JobId[]) => {
          repairedIds.push(ids);
        },
        postgresStore: {
          renewMany: async () => {
            // Supersede id1 so it enters deferredRepairs, then gets deduplicated by stale duplicate id1.
            projectionRefreshes.supersede(id1);
            return [{ row: buildStored(id1, 'tok-valid', now, 1), token: 'tok-valid' }];
          },
        },
      }
    );

    try {
      const count = await fakeManager.heartbeatBatchDurable(
        [id1, id1, id2],
        ['tok-valid', 'tok-stale-dup', 'tok-old']
      );
      await Bun.sleep(25);
      await projectionRefreshes.drain();
      expect(count).toBe(1);
      expect(repairedIds).toEqual([[id1, id2]]);
      expect(backgroundLoads).toBe(0);
      expect(activeTokens.get(id1)).toBe('tok-valid');
      expect(activeTokens.has(id2)).toBe(false);
    } finally {
      projectionRefreshes.close();
    }
  });
});
