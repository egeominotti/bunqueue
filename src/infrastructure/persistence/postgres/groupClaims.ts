import type { TransactionSQL } from 'bun';
import type { GroupPullOptions } from '../../../domain/types/group';
import type { PostgresContext } from './context';
import type { PostgresJobRow } from './types';

/** Assign durable rotation positions to every pending group lacking one. */
export async function ensurePostgresGroupStates(
  tx: TransactionSQL,
  ctx: PostgresContext,
  queue: string,
  sequence: number
): Promise<number> {
  const assigned = await tx<{ group_id: string }[]>`
    WITH RECURSIVE distinct_groups(group_id) AS (
      SELECT (
        SELECT job.group_id
        FROM bunqueue_jobs AS job
        WHERE job.namespace = ${ctx.config.namespace} AND job.queue = ${queue}
          AND job.group_id IS NOT NULL
          AND job.state IN ('waiting', 'prioritized', 'delayed')
        ORDER BY job.group_id ASC
        LIMIT 1
      )
      UNION ALL
      SELECT (
        SELECT job.group_id
        FROM bunqueue_jobs AS job
        WHERE job.namespace = ${ctx.config.namespace} AND job.queue = ${queue}
          AND job.group_id > d.group_id
          AND job.state IN ('waiting', 'prioritized', 'delayed')
        ORDER BY job.group_id ASC
        LIMIT 1
      )
      FROM distinct_groups AS d
      WHERE d.group_id IS NOT NULL
    ), unsequenced AS (
      SELECT d.group_id, (
        SELECT MIN(job.group_order)
        FROM bunqueue_jobs AS job
        WHERE job.namespace = ${ctx.config.namespace} AND job.queue = ${queue}
          AND job.group_id = d.group_id
          AND job.state IN ('waiting', 'prioritized', 'delayed')
      ) AS first_order
      FROM distinct_groups AS d
      LEFT JOIN bunqueue_group_state AS groups
        ON groups.namespace = ${ctx.config.namespace} AND groups.queue = ${queue}
       AND groups.group_id = d.group_id
      WHERE d.group_id IS NOT NULL AND groups.last_served IS NULL
    ), ordered AS (
      SELECT group_id,
             row_number() OVER (ORDER BY first_order, group_id) AS position
      FROM unsequenced
    )
    INSERT INTO bunqueue_group_state (namespace, queue, group_id, last_served)
    SELECT ${ctx.config.namespace}, ${queue}, group_id, ${sequence} + position
    FROM ordered
    ON CONFLICT (namespace, queue, group_id) DO UPDATE
    SET last_served = EXCLUDED.last_served
    WHERE bunqueue_group_state.last_served IS NULL
    RETURNING group_id
  `;
  if (assigned.length === 0) return sequence;
  const next = sequence + assigned.length;
  await tx`
    UPDATE bunqueue_queue_state SET group_sequence = ${next}
    WHERE namespace = ${ctx.config.namespace} AND queue = ${queue}
  `;
  return next;
}

/** Reset fixed windows when they expire or a worker changes the effective defaults. */
export async function refreshPostgresGroupRateWindows(
  tx: TransactionSQL,
  ctx: PostgresContext,
  queue: string,
  options: GroupPullOptions | undefined,
  now: number
): Promise<void> {
  if (!options?.limit) return;
  const { max, duration } = options.limit;
  await tx`
    UPDATE bunqueue_group_state AS groups
    SET rate_window_started_at = ${now}, rate_count = 0,
        rate_effective_max = COALESCE(groups.rate_limit, ${max}),
        rate_effective_duration_ms = COALESCE(groups.rate_duration_ms, ${duration})
    WHERE groups.namespace = ${ctx.config.namespace} AND groups.queue = ${queue}
      AND EXISTS (
        SELECT 1 FROM bunqueue_jobs AS job
        WHERE job.namespace = groups.namespace AND job.queue = groups.queue
          AND job.group_id = groups.group_id
          AND job.state IN ('waiting', 'prioritized', 'delayed')
      )
      AND (
        groups.rate_window_started_at IS NULL
        OR groups.rate_effective_max IS DISTINCT FROM COALESCE(groups.rate_limit, ${max})
        OR groups.rate_effective_duration_ms IS DISTINCT FROM
             COALESCE(groups.rate_duration_ms, ${duration})
        OR groups.rate_window_started_at + COALESCE(groups.rate_duration_ms, ${duration}) <= ${now}
      )
  `;
}

/** Record the worker's group concurrency default on pending/active group rows. */
export async function recordPostgresWorkerGroupConcurrency(
  tx: TransactionSQL,
  ctx: PostgresContext,
  queue: string,
  options: GroupPullOptions | undefined
): Promise<void> {
  if (options?.concurrency === undefined || options.affinity === null) return;
  const affinity = typeof options.affinity === 'string' ? options.affinity : null;
  await tx`
    UPDATE bunqueue_group_state AS groups
    SET last_worker_concurrency = ${options.concurrency}
    WHERE groups.namespace = ${ctx.config.namespace}
      AND groups.queue = ${queue}
      AND (CAST(${affinity} AS TEXT) IS NULL OR groups.group_id = CAST(${affinity} AS TEXT))
      AND groups.last_worker_concurrency IS DISTINCT FROM ${options.concurrency}
      AND EXISTS (
        SELECT 1 FROM bunqueue_jobs AS job
        WHERE job.namespace = groups.namespace AND job.queue = groups.queue
          AND job.group_id = groups.group_id
          AND job.state IN ('waiting', 'prioritized', 'delayed', 'active')
      )
  `;
}

export interface PreparedPostgresGroupClaimTurns {
  readonly entries: ReadonlyArray<readonly [string, { last: number; weight: number }]>;
  readonly nextSequence: number;
  readonly hasRateLimit: boolean;
  readonly workerConcurrency: number | null;
}

export function preparePostgresGroupClaimTurns(
  rows: readonly PostgresJobRow[],
  options: GroupPullOptions | undefined,
  sequence: number
): PreparedPostgresGroupClaimTurns | null {
  const grouped = rows.filter((row) => row.group_id !== null);
  if (grouped.length === 0) return null;
  const hasRateLimit = options?.limit !== undefined;
  const turns = new Map<string, { last: number; weight: number }>();
  for (let index = 0; index < grouped.length; index++) {
    const row = grouped[index];
    const groupId = row.group_id!;
    const current = turns.get(groupId);
    turns.set(groupId, {
      last: sequence + index + 1,
      weight: hasRateLimit ? (current?.weight ?? 0) + Math.max(1, Number(row.weight ?? 1)) : 0,
    });
  }
  return {
    entries: [...turns.entries()],
    nextSequence: sequence + grouped.length,
    hasRateLimit,
    workerConcurrency: options?.concurrency ?? null,
  };
}

/** Consume group budgets and move the durable round-robin cursor after row locks are secured. */
export async function commitPostgresGroupClaims(
  tx: TransactionSQL,
  ctx: PostgresContext,
  input: {
    queue: string;
    rows: readonly PostgresJobRow[];
    options?: GroupPullOptions;
    sequence: number;
  }
): Promise<void> {
  const prepared = preparePostgresGroupClaimTurns(input.rows, input.options, input.sequence);
  if (!prepared) return;
  const { queue } = input;
  const { entries, nextSequence, hasRateLimit, workerConcurrency } = prepared;
  await tx`
    WITH updated_groups AS (
      UPDATE bunqueue_group_state AS groups
      SET last_served = batch.last_served,
          rate_count = groups.rate_count + CASE WHEN ${hasRateLimit}
            THEN batch.claimed_weight ELSE 0 END,
          last_worker_concurrency = COALESCE(
            CAST(${workerConcurrency} AS BIGINT),
            groups.last_worker_concurrency
          )
      FROM unnest(
        ${tx.array(
          entries.map(([groupId]) => groupId),
          'TEXT'
        )},
        ${tx.array(
          entries.map(([, value]) => value.last),
          'BIGINT'
        )},
        ${tx.array(
          entries.map(([, value]) => value.weight),
          'BIGINT'
        )}
      ) AS batch(group_id, last_served, claimed_weight)
      WHERE groups.namespace = ${ctx.config.namespace} AND groups.queue = ${queue}
        AND groups.group_id = batch.group_id
    )
    UPDATE bunqueue_queue_state SET group_sequence = ${nextSequence}
    WHERE namespace = ${ctx.config.namespace} AND queue = ${queue}
  `;
}
