import type { CronJob } from '../../../domain/types/cron';
import type { JobId } from '../../../domain/types/job';
import { decodePostgresCompletionResult, decodePostgresJob, numeric } from './codec';
import { loadPostgresCompletionResults } from './completionQueries';
import { getPostgresQueueState } from './control';
import { listPostgresCrons } from './crons';
import type { PostgresContext } from './context';
import {
  loadPostgresLifetimeMetrics,
  type PostgresLifetimeMetricsSnapshot,
} from './lifetimeMetrics';
import {
  countPostgresCompletedByQueue,
  getPostgresCounts,
  listPostgresQueues,
  loadAllPostgresJobs,
  loadQueuePostgresJobs,
} from './queries';
import type {
  PostgresCompletionResult,
  PostgresCounts,
  PostgresJobRow,
  PostgresJobState,
  PostgresQueueState,
  PostgresStoredJob,
} from './types';
import { assertPostgresSnapshotBudget } from './snapshotBudget';

export interface PostgresManagerSnapshot {
  readonly rows: readonly PostgresStoredJob[];
  readonly results: readonly PostgresCompletionResult[];
  readonly crons: readonly CronJob[];
  readonly states: readonly PostgresQueueState[];
  readonly lifetimeMetrics: PostgresLifetimeMetricsSnapshot;
  readonly completedCountsByQueue: ReadonlyMap<string, number>;
}

export interface PostgresQueueReadModel {
  readonly rows: readonly PostgresStoredJob[];
  readonly results: readonly PostgresCompletionResult[];
  readonly state: PostgresQueueState;
  readonly exists: boolean;
  /**
   * The newest journal `commit_seq` of the namespace visible to this snapshot (0: none).
   * The commit sequencer assigns it under a namespace lock held until the commit is
   * visible, so the snapshot holds every journaled commit up to it and none after it.
   */
  readonly horizon: number;
  readonly completedCount: number;
}

export interface PostgresProjectionRequest {
  readonly id: JobId;
  readonly queue: string;
}

export interface PostgresJobProjection {
  readonly row: PostgresStoredJob | null;
  readonly completion: PostgresCompletionResult | null;
}

/** Load one transactionally coherent manager bootstrap projection. */
export async function loadPostgresManagerSnapshot(
  ctx: PostgresContext
): Promise<PostgresManagerSnapshot> {
  return await ctx.sql.begin('isolation level repeatable read read only', async (tx) => {
    await assertPostgresSnapshotBudget(ctx, tx);
    const [rows, results, crons, queues, lifetimeMetrics, completedCountsByQueue] =
      await Promise.all([
        loadAllPostgresJobs(ctx, tx, false),
        loadPostgresCompletionResults(ctx, undefined, tx),
        listPostgresCrons(ctx, tx),
        listPostgresQueues(ctx, tx),
        loadPostgresLifetimeMetrics(ctx, tx),
        countPostgresCompletedByQueue(ctx, tx),
      ]);
    const states = await Promise.all(queues.map((queue) => getPostgresQueueState(ctx, queue, tx)));
    return { rows, results, crons, states, lifetimeMetrics, completedCountsByQueue };
  });
}

/** Load jobs, results, and policy for one queue from the same MVCC snapshot. */
export async function loadPostgresQueueReadModel(
  ctx: PostgresContext,
  queue: string
): Promise<PostgresQueueReadModel> {
  return await ctx.sql.begin('isolation level repeatable read read only', async (tx) => {
    await assertPostgresSnapshotBudget(ctx, tx, queue);
    const [rows, results, state, [presence], [journal], queueCounts] = await Promise.all([
      loadQueuePostgresJobs(ctx, queue, tx, false),
      loadPostgresCompletionResults(ctx, queue, tx),
      getPostgresQueueState(ctx, queue, tx),
      tx<{ exists: boolean }[]>`
        SELECT EXISTS (
          SELECT 1 FROM bunqueue_jobs
          WHERE namespace = ${ctx.config.namespace} AND queue = ${queue}
          UNION ALL
          SELECT 1 FROM bunqueue_queue_state
          WHERE namespace = ${ctx.config.namespace} AND queue = ${queue}
        ) AS exists
      `,
      tx<{ horizon: number | string | bigint | null }[]>`
        SELECT MAX(commit_seq) AS horizon FROM bunqueue_event_commits
        WHERE namespace = ${ctx.config.namespace} AND commit_seq IS NOT NULL
      `,
      getPostgresCounts(ctx, queue, tx),
    ]);
    const horizon = numeric(journal.horizon) ?? 0;
    return {
      rows,
      results,
      state,
      exists: presence.exists,
      horizon,
      completedCount: queueCounts.completed,
    };
  });
}

interface JoinedProjectionRow extends PostgresJobRow {
  readonly req_id: string;
  readonly comp_job_id: string | null;
  readonly comp_queue: string | null;
  readonly comp_result: Uint8Array | null;
}

/** Single-RTT batch load: jobs + fallback completion tombstones via conditional LEFT JOIN. */
export async function loadPostgresJobProjections(
  ctx: PostgresContext,
  requests: readonly PostgresProjectionRequest[]
): Promise<ReadonlyMap<JobId, PostgresJobProjection>> {
  if (requests.length === 0) return new Map();
  const uniqueIds = [...new Set(requests.map(({ id }) => String(id)))];
  const ns = ctx.config.namespace;
  const rows = await ctx.sql<JoinedProjectionRow[]>`
    SELECT
      req.id AS req_id,
      job.namespace, job.id, job.queue, job.payload, job.state, job.priority, job.lifo,
      job.run_at, job.created_at, job.started_at, job.completed_at, job.last_heartbeat,
      job.state_meta, job.attempts, job.max_attempts, job.ttl, job.timeout, job.unique_key,
      job.unique_expires_at, job.custom_id, job.group_id, job.group_order, job.parent_id,
      job.lease_owner, job.lease_broker_id, job.lease_broker_session_id, job.lease_token,
      job.lease_until, job.lease_duration_ms, job.lease_renewals, job.weight, job.tags,
      job.result, job.dlq_entry, job.dlq_retry_state, job.error, job.failure_reason,
      job.version,
      comp.job_id AS comp_job_id,
      comp.queue AS comp_queue,
      comp.result AS comp_result
    FROM unnest(${ctx.sql.array(uniqueIds, 'TEXT')}) AS req(id)
    LEFT JOIN bunqueue_jobs AS job
      ON job.namespace = ${ns} AND job.id = req.id
    LEFT JOIN bunqueue_completions AS comp
      ON job.id IS NULL
     AND comp.namespace = ${ns} AND comp.job_id = req.id
  `;
  const byId = new Map<string, PostgresJobProjection>();
  for (const row of rows) {
    if (row.id !== null) {
      byId.set(row.req_id, { row: decodePostgresJob(row), completion: null });
    } else if (row.comp_job_id !== null && row.comp_queue !== null) {
      byId.set(row.req_id, {
        row: null,
        completion: {
          jobId: requests.find((r) => String(r.id) === row.req_id)!.id,
          queue: row.comp_queue,
          result: decodePostgresCompletionResult(
            row.comp_result,
            `postgresCompletion:${row.req_id}`
          ),
          pinned: false,
        },
      });
    } else {
      byId.set(row.req_id, { row: null, completion: null });
    }
  }
  return new Map(
    requests.map(({ id }) => [id, byId.get(String(id)) ?? { row: null, completion: null }])
  );
}

/** Authoritative queue job counts and paused status in 1 SQL round-trip on 1 pool connection. */
export async function getPostgresQueueCountsAndPaused(
  ctx: PostgresContext,
  queue: string
): Promise<{ counts: PostgresCounts; isPaused: boolean }> {
  const ns = ctx.config.namespace;
  const rows = await ctx.sql<
    Array<{
      state: PostgresJobState | null;
      count: number | string | bigint;
      paused: boolean | null;
    }>
  >`
    SELECT state, COUNT(*)::bigint AS count, NULL::boolean AS paused
    FROM bunqueue_jobs
    WHERE namespace = ${ns} AND queue = ${queue}
    GROUP BY state
    UNION ALL
    SELECT NULL::text AS state, 0::bigint AS count, paused
    FROM bunqueue_queue_state
    WHERE namespace = ${ns} AND queue = ${queue}
  `;
  const byState = new Map<PostgresJobState, number>();
  let isPaused = false;
  for (const row of rows) {
    if (row.state !== null) byState.set(row.state, Number(row.count));
    else if (row.paused !== null) isPaused = row.paused;
  }
  return {
    counts: {
      waiting: byState.get('waiting') ?? 0,
      active: byState.get('active') ?? 0,
      completed: byState.get('completed') ?? 0,
      failed: byState.get('failed') ?? 0,
      delayed: byState.get('delayed') ?? 0,
      prioritized: byState.get('prioritized') ?? 0,
      waitingChildren: byState.get('waiting-children') ?? 0,
    },
    isPaused,
  };
}
