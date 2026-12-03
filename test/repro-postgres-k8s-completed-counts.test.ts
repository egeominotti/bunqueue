/**
 * Reproduction for K8s Bug 1: PostgreSQL `completed` job counts capped at
 * `maxCompletedJobs` (default 50,000) while PostgreSQL retains all completed rows
 * and SQLite reports the full persisted count.
 */
import { afterAll, describe, expect, test } from 'bun:test';
import { PostgresQueueSnapshot } from '../src/application/postgres-queue-manager/snapshot';
import { PostgresQueueManager } from '../src/application/postgresQueueManager';
import { handleCommand } from '../src/infrastructure/server/handler';
import { createJob, jobId, type JobId } from '../src/domain/types/job';
import type { PostgresStoredJob } from '../src/infrastructure/persistence/postgres';
import { cleanupPostgresNamespace } from './support/postgres-event-race';

function makeCompletedRow(queue: string, index: number): PostgresStoredJob {
  const now = 1_700_000_000_000 + index;
  const id = jobId(`${queue}-job-${index}`);
  const job = {
    ...createJob(id, queue, { data: { name: 'task', index } }, now),
    startedAt: now,
    completedAt: now + 1,
    attempts: 1,
  };
  return {
    job,
    state: 'completed',
    result: { ok: true },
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

describe('K8s Bug 1: PostgreSQL completed counts must not cap at maxCompletedJobs', () => {
  test('PostgresQueueSnapshot preserves total completed count per queue across hot-cache eviction', () => {
    const snapshot = new PostgresQueueSnapshot(3, 3);
    for (let i = 0; i < 6; i++) snapshot.put(makeCompletedRow('emails', i));
    for (let i = 0; i < 4; i++) snapshot.put(makeCompletedRow('webhooks', i));

    // Hot completed cache remains strictly bounded to maxCompletedJobs = 3.
    expect(snapshot.completedIds().size).toBe(3);

    // Reported completed counts must reflect all 10 persisted completed jobs, not 3.
    expect(snapshot.counts('emails').completed).toBe(6);
    expect(snapshot.counts('webhooks').completed).toBe(4);
    expect(snapshot.counts().completed).toBe(10);
    expect(snapshot.countsByQueue().get('emails')?.completed).toBe(6);
    expect(snapshot.countsByQueue().get('webhooks')?.completed).toBe(4);
  });

  const postgresUrl = Bun.env.BUNQUEUE_TEST_POSTGRES_URL;
  const namespaces: string[] = [];

  afterAll(async () => {
    if (!postgresUrl) return;
    for (const ns of namespaces) await cleanupPostgresNamespace(postgresUrl, ns);
  });

  test.skipIf(!postgresUrl)(
    'PostgresQueueManager and GetJobCounts return exact persisted completed counts past maxCompletedJobs',
    async () => {
      const ns = `test-pg-completed-cap-${Date.now()}-${crypto.randomUUID()}`;
      namespaces.push(ns);
      const limits = { maxCompletedJobs: 3, maxJobResults: 3 };
      const writer = new PostgresQueueManager({
        ...limits,
        postgres: { url: postgresUrl!, namespace: ns, brokerId: 'writer', pollIntervalMs: 25 },
      });
      const reader = new PostgresQueueManager({
        ...limits,
        postgres: { url: postgresUrl!, namespace: ns, brokerId: 'reader', pollIntervalMs: 25 },
      });
      try {
        await Promise.all([writer.waitUntilReady(), reader.waitUntilReady()]);
        const ids: JobId[] = [];
        for (let i = 0; i < 8; i++) {
          const pushed = await writer.push('cap-pg', { data: { i } });
          ids.push(pushed.id);
          const pulled = await writer.pullWithLock('cap-pg', 'w1');
          expect(pulled.job?.id).toBe(pushed.id);
          await writer.ack(pushed.id, { i }, pulled.token!);
        }

        // Fresh reader hydrates with maxCompletedJobs = 3 hot-cache cap.
        const fresh = new PostgresQueueManager({
          ...limits,
          postgres: { url: postgresUrl!, namespace: ns, brokerId: 'fresh', pollIntervalMs: 25 },
        });
        try {
          await fresh.waitUntilReady();
          expect(fresh.getCompletedJobs().size).toBe(3);
          expect(fresh.getQueueJobCounts('cap-pg').completed).toBe(8);
          expect(fresh.getStats().completed).toBe(8);

          const tcpRes = await handleCommand(
            { cmd: 'GetJobCounts', queue: 'cap-pg' },
            {
              queueManager: fresh,
              authTokens: new Set(),
              authenticated: true,
              clientId: 'test',
            }
          );
          expect((tcpRes as { counts?: { completed?: number } }).counts?.completed).toBe(8);

          // Removing an evicted completed job updates authoritative PostgreSQL counts too.
          await writer.cancel(ids[0]);
          const afterCancel = await handleCommand(
            { cmd: 'GetJobCounts', queue: 'cap-pg' },
            {
              queueManager: fresh,
              authTokens: new Set(),
              authenticated: true,
              clientId: 'test',
            }
          );
          expect((afterCancel as { counts?: { completed?: number } }).counts?.completed).toBe(7);
          const statsRes = await handleCommand(
            { cmd: 'Stats' },
            {
              queueManager: fresh,
              authTokens: new Set(),
              authenticated: true,
              clientId: 'test',
            }
          );
          expect((statsRes as { stats?: { completed?: number } }).stats?.completed).toBe(7);
        } finally {
          await fresh.shutdownPostgres();
        }
      } finally {
        await Promise.allSettled([writer.shutdownPostgres(), reader.shutdownPostgres()]);
      }
    },
    15_000
  );
});
