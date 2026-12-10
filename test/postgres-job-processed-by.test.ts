/**
 * Issue #220 & #221: PostgreSQL HA persistence & multi-broker parity for job.processedBy.
 *
 * Verifies:
 * - Zero schema migration (POSTGRES_SCHEMA_VERSION stays 27)
 * - Unclaimed waiting job has processedBy === undefined
 * - Lockless anonymous pull/pullBatch NEVER leaks brokerId into job.processedBy
 * - Lockless pull with explicit workerName stamps workerName
 * - Locked pullWithLock/pullBatchWithLock stamps explicit workerName (and falls back to
 *   registered workerManager.get(owner)?.name ?? owner when workerName is omitted)
 * - processedBy replicates across Broker A -> Broker B on active, completed, failed/DLQ,
 *   and overwrites cleanly on retry by a second worker
 */

import { afterAll, describe, expect, test } from 'bun:test';
import { PostgresQueueManager } from '../src/application/postgresQueueManager';
import { POSTGRES_SCHEMA_VERSION } from '../src/infrastructure/persistence/postgres/schema';
import { cleanupPostgresNamespace } from './support/postgres-event-race';

const postgresUrl = Bun.env.BUNQUEUE_TEST_POSTGRES_URL;
const namespaces: string[] = [];

function nextNamespace(label: string): string {
  const ns = `test-processed-by-${label}-${Date.now()}-${crypto.randomUUID()}`;
  namespaces.push(ns);
  return ns;
}

afterAll(async () => {
  if (!postgresUrl) return;
  for (const ns of namespaces) {
    await cleanupPostgresNamespace(postgresUrl, ns);
  }
});

describe.skipIf(!postgresUrl)('PostgreSQL HA job.processedBy & workerName (#220/#221)', () => {
  test('lockless anonymous pulls never leak brokerId while explicit workerName stamps processedBy', async () => {
    expect(POSTGRES_SCHEMA_VERSION).toBeGreaterThanOrEqual(27);
    const ns = nextNamespace('lockless');
    const broker = new PostgresQueueManager({
      postgres: {
        url: postgresUrl!,
        namespace: ns,
        brokerId: 'pg-broker-secret-id',
        pollIntervalMs: 30,
      },
    });
    try {
      await broker.waitUntilReady();
      const j1 = await broker.push('q-lockless', { data: { n: 1 } });
      expect(j1.processedBy).toBeUndefined();

      const anon = await broker.pull('q-lockless', 0);
      expect(anon?.id).toBe(j1.id);
      expect(anon?.processedBy).toBeUndefined();
      await broker.ack(j1.id, { ok: true });
      const anonAfter = await broker.getJob(j1.id);
      expect(anonAfter?.processedBy).toBeUndefined();

      const j2 = await broker.push('q-lockless', { data: { n: 2 } });
      const named = await broker.pull(
        'q-lockless',
        0,
        undefined,
        undefined,
        undefined,
        'gpu-h100-eu'
      );
      expect(named?.id).toBe(j2.id);
      expect(named?.processedBy).toBe('gpu-h100-eu');
      await broker.ack(j2.id, { ok: true });
      const namedAfter = await broker.getJob(j2.id);
      expect(namedAfter?.processedBy).toBe('gpu-h100-eu');

      // Batch lockless anonymous never leaks brokerId
      const j3 = await broker.push('q-lockless', { data: { n: 3 } });
      const batchAnon = await broker.pullBatch('q-lockless', 2, 0);
      expect(batchAnon.map((j) => j.id)).toEqual([j3.id]);
      expect(batchAnon[0].processedBy).toBeUndefined();
    } finally {
      await broker.shutdownPostgres();
    }
  });

  test('2-broker active, completed, DLQ, retry overwrite, and registered-owner fallback', async () => {
    const ns = nextNamespace('multibroker');
    const brokerA = new PostgresQueueManager({
      postgres: { url: postgresUrl!, namespace: ns, brokerId: 'broker-a', pollIntervalMs: 30 },
    });
    const brokerB = new PostgresQueueManager({
      postgres: { url: postgresUrl!, namespace: ns, brokerId: 'broker-b', pollIntervalMs: 30 },
    });
    try {
      await Promise.all([brokerA.waitUntilReady(), brokerB.waitUntilReady()]);

      // 1. Named worker claims on Broker A -> visible as active & completed on Broker B
      const j1 = await brokerA.push('q-ha', { data: { step: 'named' } });
      const claim1 = await brokerA.pullWithLock(
        'q-ha',
        'w-id-1',
        0,
        30_000,
        undefined,
        undefined,
        undefined,
        'gpu-node-alpha'
      );
      expect(claim1.job?.id).toBe(j1.id);
      expect(claim1.job?.processedBy).toBe('gpu-node-alpha');
      expect(claim1.job?.timeline.at(-1)?.worker).toBe('gpu-node-alpha');

      // Fresh read from Broker B after refresh
      const activeOnB = await brokerB.getJob(j1.id);
      expect(activeOnB?.processedBy).toBe('gpu-node-alpha');

      await brokerA.ack(j1.id, { done: 1 }, claim1.token ?? undefined);
      const completedOnB = await brokerB.getJob(j1.id);
      expect(completedOnB?.processedBy).toBe('gpu-node-alpha');

      // 2. Retry handoff: worker-fail fails attempt 1 -> worker-recover completes attempt 2 on Broker B
      const j2 = await brokerA.push('q-ha', {
        data: { step: 'retry' },
        maxAttempts: 2,
        backoff: 0,
      });
      const failClaim = await brokerA.pullWithLock(
        'q-ha',
        'w-fail-id',
        0,
        30_000,
        undefined,
        undefined,
        undefined,
        'gpu-fail-node'
      );
      expect(failClaim.job?.processedBy).toBe('gpu-fail-node');
      await brokerA.fail(j2.id, 'transient oom', failClaim.token ?? undefined);

      const recoverClaim = await brokerB.pullWithLock(
        'q-ha',
        'w-recover-id',
        2_000,
        30_000,
        undefined,
        undefined,
        undefined,
        'gpu-recover-node'
      );
      expect(recoverClaim.job?.id).toBe(j2.id);
      expect(recoverClaim.job?.processedBy).toBe('gpu-recover-node');
      await brokerB.ack(j2.id, { recovered: true }, recoverClaim.token ?? undefined);
      expect((await brokerA.getJob(j2.id))?.processedBy).toBe('gpu-recover-node');

      // 3. DLQ terminal failure preserves processedBy
      const j3 = await brokerA.push('q-ha', { data: { step: 'dlq' }, maxAttempts: 1 });
      const dlqClaim = await brokerB.pullWithLock(
        'q-ha',
        'w-dlq-id',
        0,
        30_000,
        undefined,
        undefined,
        undefined,
        'gpu-dlq-node'
      );
      await brokerB.fail(j3.id, 'fatal error', dlqClaim.token ?? undefined);
      expect((await brokerA.getJob(j3.id))?.processedBy).toBe('gpu-dlq-node');

      // 4. Fallback when workerName omitted on locked pull: registered worker name -> else owner
      const registered = await brokerA.registerWorkerDurable('registered-gpu-01', ['q-ha'], 2, {
        workerId: 'w-reg-id',
      });
      const j4 = await brokerA.push('q-ha', { data: { step: 'fallback-reg' } });
      const regClaim = await brokerA.pullWithLock('q-ha', registered.id, 0, 30_000);
      expect(regClaim.job?.id).toBe(j4.id);
      expect(regClaim.job?.processedBy).toBe('registered-gpu-01');
      await brokerA.ack(j4.id, { ok: true }, regClaim.token ?? undefined);

      const j5 = await brokerA.push('q-ha', { data: { step: 'fallback-owner' } });
      const ownerClaim = await brokerA.pullWithLock('q-ha', 'legacy-owner-xyz', 0, 30_000);
      expect(ownerClaim.job?.id).toBe(j5.id);
      expect(ownerClaim.job?.processedBy).toBe('legacy-owner-xyz');
      await brokerA.ack(j5.id, { ok: true }, ownerClaim.token ?? undefined);

      // 5. Anonymous lockless re-claim after named failure clears stale processedBy
      const j6 = await brokerA.push('q-ha', {
        data: { step: 'anon-clear' },
        maxAttempts: 2,
        backoff: 0,
      });
      const namedFail = await brokerA.pullWithLock(
        'q-ha',
        'w-named-clear',
        0,
        30_000,
        undefined,
        undefined,
        undefined,
        'gpu-named-first'
      );
      expect(namedFail.job?.id).toBe(j6.id);
      expect(namedFail.job?.processedBy).toBe('gpu-named-first');
      await brokerA.fail(j6.id, 'retry-anon', namedFail.token ?? undefined);

      const anonReclaim = await brokerB.pull('q-ha', 0);
      expect(anonReclaim?.id).toBe(j6.id);
      expect(anonReclaim?.processedBy).toBeUndefined();
      await brokerB.ack(j6.id, { anon: true });
      expect((await brokerA.getJob(j6.id))?.processedBy).toBeUndefined();
    } finally {
      await Promise.all([brokerA.shutdownPostgres(), brokerB.shutdownPostgres()]);
    }
  });
});
