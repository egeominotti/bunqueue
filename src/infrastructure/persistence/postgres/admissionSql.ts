import type { TransactionSQL } from 'bun';
import type { Job } from '../../../domain/types/job';
import { resolveJobWeight } from '../../../domain/types/jobWeight';
import { encodePostgresValue } from './codec';
import {
  buildPostgresEventPayload,
  finalizePostgresEventAfterInsert,
  type PostgresContext,
} from './context';
import { postgresJobTags } from './jobTags';
import { postgresPriorityColumn } from './priorityColumn';

/** Remove every child row of a replaced terminal generation in 1 multi-CTE round-trip. */
export async function deleteTerminalPostgresGeneration(
  tx: TransactionSQL,
  ctx: PostgresContext,
  id: string
): Promise<void> {
  const ns = ctx.config.namespace;
  await tx`
    WITH d_logs AS (
      DELETE FROM bunqueue_job_logs WHERE namespace = ${ns} AND job_id = ${id}
    ), d_links AS (
      DELETE FROM bunqueue_repeat_links
      WHERE namespace = ${ns} AND (original_id = ${id} OR successor_id = ${id})
    ), d_flow AS (
      DELETE FROM bunqueue_flow_failures WHERE namespace = ${ns} AND parent_id = ${id}
    ), d_deps AS (
      DELETE FROM bunqueue_dependencies WHERE namespace = ${ns} AND job_id = ${id}
    ), d_comp AS (
      DELETE FROM bunqueue_completions WHERE namespace = ${ns} AND job_id = ${id}
    )
    DELETE FROM bunqueue_jobs WHERE namespace = ${ns} AND id = ${id}
  `;
}

/**
 * Insert one admitted job, its batched dependencies, optional queue registration,
 * and optional `'pushed'` journal event in 1 CTE statement, then finalize retention/notify.
 */
export async function insertAdmittedPostgresRow(
  tx: TransactionSQL,
  ctx: PostgresContext,
  job: Job,
  state: 'waiting' | 'prioritized' | 'delayed' | 'waiting-children',
  now: number,
  preparedFlow: boolean
): Promise<number | undefined> {
  const ns = ctx.config.namespace;
  const depIds = [...new Set(job.dependsOn.map(String))];
  const uniqueExpiresAt =
    job.uniqueKey && !job.deduplicationKeepLastIfActive && job.deduplicationTtl !== null
      ? now + job.deduplicationTtl
      : null;
  const jobPayload = encodePostgresValue(job);
  const tagsArr = tx.array(postgresJobTags(job), 'TEXT');
  const depIdsArr = tx.array(depIds, 'TEXT');

  if (preparedFlow) {
    await tx`
      WITH inserted_job AS (
        INSERT INTO bunqueue_jobs (
          namespace, id, queue, payload, state, priority, lifo, run_at, created_at,
          started_at, completed_at, attempts, max_attempts, ttl, timeout, unique_key,
          unique_expires_at, custom_id, group_id, group_order, parent_id, weight, tags
        ) VALUES (
          ${ns}, ${String(job.id)}, ${job.queue}, ${jobPayload},
          ${state}, ${postgresPriorityColumn(job.priority)}, ${job.lifo}, ${job.runAt}, ${job.createdAt},
          ${job.startedAt}, ${job.completedAt}, ${job.attempts}, ${job.maxAttempts}, ${job.ttl},
          ${job.timeout}, ${job.uniqueKey}, ${uniqueExpiresAt}, ${job.customId}, ${job.groupId},
          CASE WHEN CAST(${job.groupId} AS TEXT) IS NULL
            THEN NULL ELSE nextval('bunqueue_group_order_seq') END,
          ${job.parentId}, ${resolveJobWeight(job)}, ${tagsArr}
        )
        RETURNING id
      )
      INSERT INTO bunqueue_dependencies (namespace, job_id, dependency_id)
      SELECT ${ns}, ${String(job.id)}, dep.id
      FROM unnest(${depIdsArr}) AS dep(id)
      WHERE EXISTS (SELECT 1 FROM inserted_job)
      ON CONFLICT DO NOTHING
    `;
    return undefined;
  }

  const pushedPayload = buildPostgresEventPayload({
    queue: job.queue,
    type: 'pushed',
    jobId: job.id,
    occurredAt: now,
    job,
    state,
  });
  const [ev] = await tx<Array<{ id: number | string | bigint }>>`
    WITH inserted_job AS (
      INSERT INTO bunqueue_jobs (
        namespace, id, queue, payload, state, priority, lifo, run_at, created_at,
        started_at, completed_at, attempts, max_attempts, ttl, timeout, unique_key,
        unique_expires_at, custom_id, group_id, group_order, parent_id, weight, tags
      ) VALUES (
        ${ns}, ${String(job.id)}, ${job.queue}, ${jobPayload},
        ${state}, ${postgresPriorityColumn(job.priority)}, ${job.lifo}, ${job.runAt}, ${job.createdAt},
        ${job.startedAt}, ${job.completedAt}, ${job.attempts}, ${job.maxAttempts}, ${job.ttl},
        ${job.timeout}, ${job.uniqueKey}, ${uniqueExpiresAt}, ${job.customId}, ${job.groupId},
        CASE WHEN CAST(${job.groupId} AS TEXT) IS NULL
          THEN NULL ELSE nextval('bunqueue_group_order_seq') END,
        ${job.parentId}, ${resolveJobWeight(job)}, ${tagsArr}
      )
      RETURNING id
    ), inserted_deps AS (
      INSERT INTO bunqueue_dependencies (namespace, job_id, dependency_id)
      SELECT ${ns}, ${String(job.id)}, dep.id
      FROM unnest(${depIdsArr}) AS dep(id)
      WHERE EXISTS (SELECT 1 FROM inserted_job)
      ON CONFLICT DO NOTHING
    ), registered_queue AS (
      INSERT INTO bunqueue_queue_state (namespace, queue)
      SELECT ${ns}, ${job.queue}
      WHERE EXISTS (SELECT 1 FROM inserted_job)
      ON CONFLICT (namespace, queue) DO NOTHING
    ), inserted_event AS (
      INSERT INTO bunqueue_events
        (namespace, queue, event_type, job_id, occurred_at, payload)
      SELECT ${ns}, ${job.queue}, 'pushed', ${String(job.id)}, ${now}, ${pushedPayload}
      WHERE EXISTS (SELECT 1 FROM inserted_job)
      RETURNING id
    )
    SELECT id FROM inserted_event
  `;
  return await finalizePostgresEventAfterInsert(
    tx,
    ctx,
    { queue: job.queue, type: 'pushed', occurredAt: now, state },
    Number(ev.id)
  );
}
