/**
 * Wave 3 stability regressions — real PostgreSQL store mutations, relationships and telemetry.
 * Covers W3-08, W3-09, W3-10 against real PostgreSQL.
 */

import { afterAll, describe, expect, test } from 'bun:test';
import { createJob, jobId } from '../src/domain/types/job';
import { PostgresQueueStore } from '../src/infrastructure/persistence/postgres';
import type { PostgresContext } from '../src/infrastructure/persistence/postgres/context';
import { retryPostgresTerminalJob } from '../src/infrastructure/persistence/postgres/destructiveMutations';
import {
  changePostgresDelay,
  changePostgresPriority,
} from '../src/infrastructure/persistence/postgres/mutations';
import {
  removePostgresChildDependency,
  updatePostgresJobParent,
} from '../src/infrastructure/persistence/postgres/relationships';
import { getPostgresQueueMetrics } from '../src/infrastructure/persistence/postgres/telemetry';
import { cleanupPostgresNamespace } from './support/postgres-event-race';
import { wrapRealPgWithFaultProxy } from './support/real-pg-fault-proxy';

const postgresUrl = Bun.env.BUNQUEUE_TEST_POSTGRES_URL;
const createdNamespaces: string[] = [];

function makeNamespace(label: string): string {
  const ns = `repro-pg-stab-store-${label}-${Date.now()}-${crypto.randomUUID().slice(0, 8)}`;
  createdNamespaces.push(ns);
  return ns;
}

afterAll(async () => {
  if (!postgresUrl) return;
  for (const ns of createdNamespaces) {
    await cleanupPostgresNamespace(postgresUrl, ns);
  }
}, 30_000);

describe('Wave 3 Stability: PostgreSQL store mutations, relationships and telemetry', () => {
  test.skipIf(!postgresUrl)(
    'W3-08: removePostgresChildDependency refuses to resurrect active, completed or failed parents',
    async () => {
      const ns = makeNamespace('w3-08');
      const store = new PostgresQueueStore({
        url: postgresUrl!,
        namespace: ns,
        brokerId: 'w3-08-b1',
        pollIntervalMs: 60_000,
      });
      try {
        await store.initialize();

        for (const parentState of ['active', 'completed', 'failed'] as const) {
          const queue = `flow-q-${parentState}`;
          const parentId = jobId(`p-${parentState}`);
          const childId = jobId(`c-${parentState}`);

          await store.insert(createJob(childId, queue, { data: {} }));
          await store.insert(
            createJob(parentId, queue, {
              data: {},
              dependsOn: [childId],
              maxAttempts: 1,
            })
          );
          await updatePostgresJobParent(store.context, childId, parentId);

          // Complete child so parent promotes to waiting, then transition parent to target state.
          const [claimedChild] = await store.claim(queue, 1, 'w-child', 30_000);
          expect(claimedChild?.job.id).toBe(childId);
          expect((await store.complete(childId, claimedChild.token, { ok: true })).applied).toBe(
            true
          );

          const [claimedParent] = await store.claim(queue, 1, 'w-parent', 30_000);
          expect(claimedParent?.job.id).toBe(parentId);
          if (parentState === 'completed') {
            expect(
              (await store.complete(parentId, claimedParent.token, { done: true })).applied
            ).toBe(true);
          } else if (parentState === 'failed') {
            expect(
              (await store.fail({ id: parentId, token: claimedParent.token, error: 'boom' }))
                .applied
            ).toBe(true);
          }

          const { sql: trackedSql, queries } = wrapRealPgWithFaultProxy(store.context.sql);
          const trackedCtx: PostgresContext = { ...store.context, sql: trackedSql };

          expect(await removePostgresChildDependency(trackedCtx, childId)).toBe(false);
          expect(queries.some((q) => q.trim().startsWith('UPDATE bunqueue_jobs'))).toBe(false);
          expect(
            queries.some((q) => q.trim().startsWith('DELETE FROM bunqueue_dependencies'))
          ).toBe(false);
          expect((await store.getJob(parentId))?.state).toBe(parentState);
        }

        // waiting-children parent: detaching its last child removes flow failure rows and promotes parent.
        const wcQueue = 'flow-q-wc';
        const pId = jobId('p-wc');
        const cId = jobId('c-wc');
        await store.insert(createJob(cId, wcQueue, { data: {} }));
        await store.insert(createJob(pId, wcQueue, { data: {}, dependsOn: [cId] }));
        await updatePostgresJobParent(store.context, cId, pId);
        await store.context.sql`
          INSERT INTO bunqueue_flow_failures
            (namespace, parent_id, child_id, child_queue, mode, error, created_at)
          VALUES
            (${ns}, ${String(pId)}, ${String(cId)}, ${wcQueue}, 'continue', 'prior-child-err', ${Date.now()})
          ON CONFLICT DO NOTHING
        `;

        const { sql: wcSql, queries: wcQueries } = wrapRealPgWithFaultProxy(store.context.sql);
        const wcCtx: PostgresContext = { ...store.context, sql: wcSql };

        expect(await removePostgresChildDependency(wcCtx, cId)).toBe(true);
        expect(
          wcQueries.some((q) => q.trim().startsWith('DELETE FROM bunqueue_flow_failures'))
        ).toBe(true);

        const [flowFailureCount] = await store.context.sql<Array<{ count: number }>>`
          SELECT COUNT(*)::int AS count FROM bunqueue_flow_failures
          WHERE namespace = ${ns} AND parent_id = ${String(pId)} AND child_id = ${String(cId)}
        `;
        expect(flowFailureCount.count).toBe(0);
        expect((await store.getJob(pId))?.state).toBe('waiting');
        expect((await store.getJob(cId))?.job.parentId).toBeNull();

        const recentEvents = await store.context.sql<Array<{ event_type: string; job_id: string }>>`
          SELECT event_type, job_id FROM bunqueue_events
          WHERE namespace = ${ns} AND queue = ${wcQueue} AND event_type IN ('updated', 'retried')
          ORDER BY id ASC
        `;
        expect(recentEvents.slice(-2).map((e) => e.event_type)).toEqual(['updated', 'retried']);
      } finally {
        await store.close();
      }
    },
    20_000
  );

  test.skipIf(!postgresUrl)(
    'W3-09: changePriority, changeDelay and retryTerminalJob do not demote resolved-dependency jobs back to waiting-children',
    async () => {
      const ns = makeNamespace('w3-09');
      const store = new PostgresQueueStore({
        url: postgresUrl!,
        namespace: ns,
        brokerId: 'w3-09-b1',
        pollIntervalMs: 60_000,
      });
      try {
        await store.initialize();
        const now = await store.now();

        // Resolved child + waiting parent -> changePriority & changeDelay must NOT demote to waiting-children.
        const childId = jobId('resolved-child');
        const parentId = jobId('resolved-parent');
        await store.insert(createJob(childId, 'flow-q', { data: {}, timestamp: now }));
        await store.insert(
          createJob(parentId, 'flow-q', {
            data: {},
            dependsOn: [childId],
            timestamp: now,
            maxAttempts: 1,
          })
        );
        const [claimedChild] = await store.claim('flow-q', 1, 'w-c', 30_000);
        expect(claimedChild?.job.id).toBe(childId);
        expect((await store.complete(childId, claimedChild.token, { ok: true })).applied).toBe(
          true
        );
        expect((await store.getJob(parentId))?.state).toBe('waiting');

        expect(await changePostgresPriority(store.context, parentId, 10)).toBe(true);
        expect((await store.getJob(parentId))?.state).toBe('prioritized');

        expect(await changePostgresDelay(store.context, parentId, now + 5_000)).toBe(true);
        expect((await store.getJob(parentId))?.state).toBe('delayed');

        // Reset priority to 0, promote back to waiting, claim, and fail parent so it becomes terminal while its dependency is resolved.
        expect(await store.promote(parentId)).toBe(true);
        expect(await changePostgresPriority(store.context, parentId, 0)).toBe(true);
        const [claimedParent] = await store.claim('flow-q', 1, 'w-p', 30_000);
        expect(claimedParent?.job.id).toBe(parentId);
        expect(
          (await store.fail({ id: parentId, token: claimedParent.token, error: 'boom' })).applied
        ).toBe(true);
        expect((await store.getJob(parentId))?.state).toBe('failed');

        const { sql: retryResolvedSql, queries: resolvedQueries } = wrapRealPgWithFaultProxy(
          store.context.sql
        );
        const retryResolvedCtx: PostgresContext = { ...store.context, sql: retryResolvedSql };
        expect(await retryPostgresTerminalJob(retryResolvedCtx, parentId, now)).toBe(true);
        expect((await store.getJob(parentId))?.state).toBe('waiting');
        const lockIdx = resolvedQueries.findIndex((q) => q.includes('pg_advisory_xact_lock'));
        const rowLockIdx = resolvedQueries.findIndex((q) =>
          q.includes('SELECT * FROM bunqueue_jobs')
        );
        expect(lockIdx).toBeGreaterThanOrEqual(0);
        expect(lockIdx).toBeLessThan(rowLockIdx);

        // Unresolved dependency (active parent attaches a dynamic pending child, then fails) ->
        // retrying failed parent MUST return to waiting-children!
        const blockedChildId = jobId('unresolved-child');
        const blockedParentId = jobId('blocked-parent');
        await store.insert(
          createJob(blockedParentId, 'flow-blocked-q', { data: {}, maxAttempts: 1 })
        );
        const [claimedBlockedParent] = await store.claim('flow-blocked-q', 1, 'w-bp', 30_000);
        expect(claimedBlockedParent?.job.id).toBe(blockedParentId);
        await store.insert(createJob(blockedChildId, 'flow-blocked-child-q', { data: {} }));
        await updatePostgresJobParent(store.context, blockedChildId, blockedParentId);
        expect(
          (
            await store.fail({
              id: blockedParentId,
              token: claimedBlockedParent.token,
              error: 'parent-failed-with-pending-child',
            })
          ).applied
        ).toBe(true);
        expect((await store.getJob(blockedParentId))?.state).toBe('failed');
        expect(await retryPostgresTerminalJob(store.context, blockedParentId, now)).toBe(true);
        expect((await store.getJob(blockedParentId))?.state).toBe('waiting-children');

        // Late dependency (present in job.dependsOn, absent from bunqueue_dependencies) -> uses try-lock path.
        const [claimedRetriedParent] = await store.claim('flow-q', 1, 'w-p2', 30_000);
        expect(claimedRetriedParent?.job.id).toBe(parentId);
        expect(
          (await store.fail({ id: parentId, token: claimedRetriedParent.token, error: 'boom-2' }))
            .applied
        ).toBe(true);
        await store.context.sql`
          DELETE FROM bunqueue_dependencies
          WHERE namespace = ${ns} AND job_id = ${String(parentId)}
        `;
        const { sql: lateDepSql, queries: lateDepQueries } = wrapRealPgWithFaultProxy(
          store.context.sql
        );
        const lateDepCtx: PostgresContext = { ...store.context, sql: lateDepSql };
        expect(await retryPostgresTerminalJob(lateDepCtx, parentId, now)).toBe(true);
        expect(lateDepQueries.some((q) => q.includes('pg_try_advisory_xact_lock'))).toBe(true);
        expect((await store.getJob(parentId))?.state).toBe('waiting');
      } finally {
        await store.close();
      }
    },
    20_000
  );

  test.skipIf(!postgresUrl)(
    'W3-10: getPostgresQueueMetrics bounds sparse buckets and avoids spread RangeError',
    async () => {
      const sparseNs = makeNamespace('w3-10-sparse');
      const largeNs = makeNamespace('w3-10-large');
      const sparseStore = new PostgresQueueStore({
        url: postgresUrl!,
        namespace: sparseNs,
        brokerId: 'w3-10-sparse',
        maxMetricDataPoints: 10,
        pollIntervalMs: 60_000,
      });
      const largeStore = new PostgresQueueStore({
        url: postgresUrl!,
        namespace: largeNs,
        brokerId: 'w3-10-large',
        maxMetricDataPoints: 200_000,
        pollIntervalMs: 60_000,
      });
      try {
        await Promise.all([sparseStore.initialize(), largeStore.initialize()]);

        await sparseStore.context.sql`
          INSERT INTO bunqueue_metric_totals (namespace, queue, metric_type, total_count, prev_ts, prev_count)
          VALUES (${sparseNs}, 'metrics-q', 'completed', 10, 1000, 7)
        `;
        await sparseStore.context.sql`
          INSERT INTO bunqueue_metric_buckets (namespace, queue, metric_type, minute, count)
          VALUES
            (${sparseNs}, 'metrics-q', 'completed', 1000, 7),
            (${sparseNs}, 'metrics-q', 'completed', 1, 3)
        `;

        const sparse = await getPostgresQueueMetrics(sparseStore.context, 'metrics-q', 'completed');
        expect(sparse.count).toBe(10);
        expect(sparse.data.length).toBe(10);
        expect(sparse.data[0]).toBe(7);
        expect(sparse.data.every((v) => typeof v === 'number')).toBe(true);

        await largeStore.context.sql`
          INSERT INTO bunqueue_metric_totals (namespace, queue, metric_type, total_count, prev_ts, prev_count)
          VALUES (${largeNs}, 'metrics-q', 'completed', 2, 200000, 1)
        `;
        await largeStore.context.sql`
          INSERT INTO bunqueue_metric_buckets (namespace, queue, metric_type, minute, count)
          VALUES
            (${largeNs}, 'metrics-q', 'completed', 200000, 1),
            (${largeNs}, 'metrics-q', 'completed', 0, 1)
        `;

        const large = await getPostgresQueueMetrics(
          largeStore.context,
          'metrics-q',
          'completed',
          0,
          5
        );
        expect(large.count).toBe(200_000);
        expect(large.data).toEqual([1, 0, 0, 0, 0, 0]);
      } finally {
        await Promise.allSettled([sparseStore.close(), largeStore.close()]);
      }
    },
    20_000
  );
});
