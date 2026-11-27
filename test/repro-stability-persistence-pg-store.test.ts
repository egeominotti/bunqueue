/**
 * Wave 3 pure stability regressions — PostgreSQL store mutations, relationships and telemetry.
 * Covers W3-08, W3-09, W3-10 without requiring an external PostgreSQL server.
 */

import { describe, test, expect } from 'bun:test';
import type { SQL, TransactionSQL } from 'bun';
import { createJob, jobId, type Job, type JobId } from '../src/domain/types/job';
import { encodePostgresValue } from '../src/infrastructure/persistence/postgres/codec';
import type { PostgresContext } from '../src/infrastructure/persistence/postgres/context';
import { removePostgresChildDependency } from '../src/infrastructure/persistence/postgres/relationships';
import {
  changePostgresDelay,
  changePostgresPriority,
} from '../src/infrastructure/persistence/postgres/mutations';
import { retryPostgresTerminalJob } from '../src/infrastructure/persistence/postgres/destructiveMutations';
import { getPostgresQueueMetrics } from '../src/infrastructure/persistence/postgres/telemetry';
import type {
  PostgresJobRow,
  PostgresJobState,
} from '../src/infrastructure/persistence/postgres/types';

interface QueryCall {
  sql: string;
  values: unknown[];
}

function makeJobRow(job: Job, state: PostgresJobState): PostgresJobRow {
  return {
    namespace: 'test-ns',
    id: String(job.id),
    queue: job.queue,
    state,
    priority: job.priority,
    lifo: job.lifo,
    run_at: job.runAt,
    created_at: job.createdAt,
    started_at: job.startedAt,
    completed_at: job.completedAt,
    attempts: job.attempts,
    unique_key: job.uniqueKey,
    unique_expires_at: null,
    custom_id: job.customId,
    parent_id: job.parentId ? String(job.parentId) : null,
    group_id: job.groupId,
    payload: encodePostgresValue(job),
    result: null,
    dlq_entry: null,
    error: null,
    failure_reason: null,
    lease_owner: null,
    lease_broker_id: null,
    lease_broker_session_id: null,
    lease_token: null,
    lease_until: null,
    dlq_retry_state: null,
    version: 1,
  } as unknown as PostgresJobRow;
}

function createMockContext(
  handler: (sql: string, values: unknown[]) => unknown[] | undefined,
  maxMetricDataPoints = 10,
  nowMs = Date.now()
): { ctx: PostgresContext; queries: QueryCall[] } {
  const queries: QueryCall[] = [];
  let nextEventId = 1;
  const exec = async (strings: TemplateStringsArray, ...values: unknown[]) => {
    const sql = strings.join('?').replace(/\s+/g, ' ').trim();
    queries.push({ sql, values });
    const handled = handler(sql, values);
    if (handled !== undefined) return handled;
    if (sql.toLowerCase().includes('extract(epoch')) return [{ now: nowMs }];
    if (sql.startsWith('INSERT INTO bunqueue_events')) return [{ id: nextEventId++ }];
    if (sql.includes('pg_try_advisory_xact_lock')) return [{ locked: false }];
    return [];
  };
  const tx = Object.assign(exec, {
    array: (values: readonly unknown[]) => values,
    notify: async () => undefined,
  }) as unknown as TransactionSQL;
  const sql = Object.assign(exec, {
    array: (values: readonly unknown[]) => values,
    begin: async <T>(fn: (t: TransactionSQL) => Promise<T>): Promise<T> => fn(tx),
  }) as unknown as SQL;
  const ctx = {
    sql,
    config: {
      namespace: 'test-ns',
      brokerId: 'broker-1',
      maxMetricDataPoints,
      maxQueueEvents: 100,
    },
  } as unknown as PostgresContext;
  return { ctx, queries };
}

describe('Wave 3 Stability: PostgreSQL store mutations, relationships and telemetry', () => {
  test('W3-08: removePostgresChildDependency refuses to resurrect active, completed or failed parents', async () => {
    for (const parentState of ['active', 'completed', 'failed'] as const) {
      const parentId = jobId(`p-${parentState}`);
      const childId = jobId(`c-${parentState}`);
      const parent = createJob(parentId, 'flow-q', { data: {}, dependsOn: [childId] });
      parent.childrenIds = [childId];
      const child = createJob(childId, 'flow-q', { data: {} });
      (child as { parentId: JobId | null }).parentId = parentId;

      const { ctx, queries } = createMockContext((sql) => {
        if (sql.includes('SELECT parent_id FROM bunqueue_jobs')) {
          return [{ parent_id: String(parentId) }];
        }
        if (sql.includes('SELECT * FROM bunqueue_jobs')) {
          return [makeJobRow(child, 'completed'), makeJobRow(parent, parentState)];
        }
        if (sql.includes('SELECT COUNT(*)::bigint AS count')) return [{ count: 0 }];
        return undefined;
      });

      expect(await removePostgresChildDependency(ctx, childId)).toBe(false);
      expect(queries.some((q) => q.sql.startsWith('UPDATE bunqueue_jobs'))).toBe(false);
      expect(queries.some((q) => q.sql.startsWith('DELETE FROM bunqueue_dependencies'))).toBe(
        false
      );
    }

    const pId = jobId('p-wc');
    const cId = jobId('c-wc');
    const pJob = createJob(pId, 'flow-q', { data: {}, dependsOn: [cId] });
    pJob.childrenIds = [cId];
    const cJob = createJob(cId, 'flow-q', { data: {} });
    (cJob as { parentId: JobId | null }).parentId = pId;
    const wcMock = createMockContext((sql) => {
      if (sql.includes('SELECT parent_id FROM bunqueue_jobs')) return [{ parent_id: String(pId) }];
      if (sql.includes('SELECT * FROM bunqueue_jobs')) {
        return [makeJobRow(cJob, 'waiting'), makeJobRow(pJob, 'waiting-children')];
      }
      if (sql.includes('SELECT COUNT(*)::bigint AS count')) return [{ count: 0 }];
      return undefined;
    });
    expect(await removePostgresChildDependency(wcMock.ctx, cId)).toBe(true);
    expect(wcMock.queries.some((q) => q.sql.startsWith('DELETE FROM bunqueue_flow_failures'))).toBe(
      true
    );
    expect(
      wcMock.queries
        .filter((q) => q.sql.startsWith('INSERT INTO bunqueue_events'))
        .map((q) => q.values[2])
    ).toEqual(['updated', 'retried']);
  });

  test('W3-09: changePriority, changeDelay and retryTerminalJob do not demote resolved-dependency jobs back to waiting-children', async () => {
    const now = Date.now();
    const childId = jobId('resolved-child');
    const parentId = jobId('resolved-parent');
    const makeParent = () =>
      createJob(parentId, 'flow-q', { data: {}, dependsOn: [childId], timestamp: now });

    const prioMock = createMockContext(
      (sql) => {
        if (sql.includes('SELECT * FROM bunqueue_jobs')) {
          return [makeJobRow(makeParent(), 'waiting')];
        }
        if (sql.startsWith('UPDATE bunqueue_jobs')) {
          return [makeJobRow(makeParent(), 'prioritized')];
        }
        return undefined;
      },
      10,
      now
    );
    expect(await changePostgresPriority(prioMock.ctx, parentId, 10)).toBe(true);
    expect(prioMock.queries.find((q) => q.sql.startsWith('UPDATE bunqueue_jobs'))?.values[1]).toBe(
      'prioritized'
    );

    const delayMock = createMockContext(
      (sql) => {
        if (sql.includes('SELECT * FROM bunqueue_jobs')) {
          return [makeJobRow(makeParent(), 'waiting')];
        }
        if (sql.startsWith('UPDATE bunqueue_jobs')) return [makeJobRow(makeParent(), 'delayed')];
        return undefined;
      },
      10,
      now
    );
    expect(await changePostgresDelay(delayMock.ctx, parentId, now + 5000)).toBe(true);
    expect(delayMock.queries.find((q) => q.sql.startsWith('UPDATE bunqueue_jobs'))?.values[1]).toBe(
      'delayed'
    );

    const retryResolved = createMockContext(
      (sql) => {
        if (sql.includes('SELECT dependency_id FROM bunqueue_dependencies')) {
          return [{ dependency_id: String(childId) }];
        }
        if (sql.includes('SELECT * FROM bunqueue_jobs'))
          return [makeJobRow(makeParent(), 'failed')];
        if (sql.includes('SELECT COUNT(*)::bigint AS count')) return [{ count: 0 }];
        return undefined;
      },
      10,
      now
    );
    expect(await retryPostgresTerminalJob(retryResolved.ctx, parentId, now)).toBe(true);
    expect(
      retryResolved.queries.find((q) => q.sql.startsWith('UPDATE bunqueue_jobs'))?.values[1]
    ).toBe('waiting');
    const lockIdx = retryResolved.queries.findIndex((q) => q.sql.includes('pg_advisory_xact_lock'));
    const rowLockIdx = retryResolved.queries.findIndex((q) =>
      q.sql.includes('SELECT * FROM bunqueue_jobs')
    );
    expect(lockIdx).toBeGreaterThanOrEqual(0);
    expect(lockIdx).toBeLessThan(rowLockIdx);
    const lockNames = retryResolved.queries[lockIdx]?.values[0] as string[];
    expect(lockNames.some((n) => n.includes(String(parentId)))).toBe(true);
    expect(lockNames.some((n) => n.includes(String(childId)))).toBe(true);

    const retryBlocked = createMockContext(
      (sql) => {
        if (sql.includes('SELECT dependency_id FROM bunqueue_dependencies')) {
          return [{ dependency_id: String(childId) }];
        }
        if (sql.includes('SELECT * FROM bunqueue_jobs'))
          return [makeJobRow(makeParent(), 'failed')];
        if (sql.includes('SELECT COUNT(*)::bigint AS count')) return [{ count: 1 }];
        return undefined;
      },
      10,
      now
    );
    expect(await retryPostgresTerminalJob(retryBlocked.ctx, parentId, now)).toBe(true);
    expect(
      retryBlocked.queries.find((q) => q.sql.startsWith('UPDATE bunqueue_jobs'))?.values[1]
    ).toBe('waiting-children');

    const retryLateDep = createMockContext(
      (sql) => {
        if (sql.includes('SELECT dependency_id FROM bunqueue_dependencies')) return [];
        if (sql.includes('pg_try_advisory_xact_lock')) return [{ acquired: true }];
        if (sql.includes('SELECT * FROM bunqueue_jobs'))
          return [makeJobRow(makeParent(), 'failed')];
        if (sql.includes('SELECT COUNT(*)::bigint AS count')) return [{ count: 0 }];
        return undefined;
      },
      10,
      now
    );
    expect(await retryPostgresTerminalJob(retryLateDep.ctx, parentId, now)).toBe(true);
    expect(retryLateDep.queries.some((q) => q.sql.includes('pg_try_advisory_xact_lock'))).toBe(
      true
    );
  });

  test('W3-10: getPostgresQueueMetrics bounds sparse buckets and avoids spread RangeError', async () => {
    const sparseMock = createMockContext((sql) => {
      if (sql.includes('bunqueue_metric_totals')) {
        return [{ total_count: 10, prev_ts: 1000, prev_count: 7 }];
      }
      if (sql.includes('bunqueue_metric_buckets')) {
        return [
          { minute: 1000, count: 7 },
          { minute: 1, count: 3 },
        ];
      }
      return undefined;
    }, 10);

    const sparse = await getPostgresQueueMetrics(sparseMock.ctx, 'metrics-q', 'completed');
    expect(sparse.count).toBe(10);
    expect(sparse.data.length).toBe(10);
    expect(sparse.data[0]).toBe(7);
    expect(sparse.data.every((v) => typeof v === 'number')).toBe(true);

    const largeMock = createMockContext((sql) => {
      if (sql.includes('bunqueue_metric_totals')) {
        return [{ total_count: 2, prev_ts: 200_000, prev_count: 1 }];
      }
      if (sql.includes('bunqueue_metric_buckets')) {
        return [
          { minute: 200_000, count: 1 },
          { minute: 0, count: 1 },
        ];
      }
      return undefined;
    }, 200_000);

    const large = await getPostgresQueueMetrics(largeMock.ctx, 'metrics-q', 'completed', 0, 5);
    expect(large.count).toBe(200_000);
    expect(large.data).toEqual([1, 0, 0, 0, 0, 0]);
  });
});
