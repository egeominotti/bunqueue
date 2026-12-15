import type { TransactionSQL } from 'bun';
import {
  jobId as toJobId,
  MAX_TIMELINE_ENTRIES,
  type Job,
  type JobId,
} from '../../../domain/types/job';
import type {
  MoveToWaitingChildrenOpts,
  MoveToWaitingChildrenOutcome,
} from '../../../application/operations/jobStateTransitions';
import { decodePostgresJob, encodePostgresValue } from './codec';
import { databaseNow, recordPostgresEvent, type PostgresContext } from './context';
import { lockPostgresDependencyCompletions } from './dependencyPromotion';
import { lockPostgresFlowParent } from './flowFailures';
import { postgresPriorityColumn } from './priorityColumn';
import { runPostgresTransactionWithRetry } from './transactionRetry';
import type { PostgresJobRow } from './types';

const LIVE_CHILD_STATES = new Set([
  'waiting',
  'prioritized',
  'delayed',
  'waiting-children',
  'active',
]);

async function readDependencyIds(
  sql: PostgresContext['sql'] | TransactionSQL,
  ctx: PostgresContext,
  id: JobId
): Promise<string[]> {
  const rows = await sql<{ dependency_id: string }[]>`
    SELECT dependency_id FROM bunqueue_dependencies
    WHERE namespace = ${ctx.config.namespace} AND job_id = ${String(id)}
    ORDER BY dependency_id
  `;
  return rows.map((row) => row.dependency_id);
}

async function classifyDependencies(
  tx: TransactionSQL,
  ctx: PostgresContext,
  depIds: readonly string[]
): Promise<{ live: string[]; dead: string[] }> {
  if (depIds.length === 0) return { live: [], dead: [] };
  const arr = tx.array([...depIds], 'TEXT');
  const [completedRows, jobRows] = await Promise.all([
    tx<{ job_id: string }[]>`
      SELECT job_id FROM bunqueue_completions
      WHERE namespace = ${ctx.config.namespace} AND job_id = ANY(${arr})
    `,
    tx<{ id: string; state: string }[]>`
      SELECT id, state FROM bunqueue_jobs
      WHERE namespace = ${ctx.config.namespace} AND id = ANY(${arr})
    `,
  ]);
  const completed = new Set(completedRows.map((row) => row.job_id));
  const stateById = new Map(jobRows.map((row) => [row.id, row.state]));
  const live: string[] = [];
  const dead: string[] = [];
  for (const depId of depIds) {
    const state = stateById.get(depId);
    if (completed.has(depId) || state === 'completed') continue;
    if (state !== undefined && LIVE_CHILD_STATES.has(state)) live.push(depId);
    else dead.push(depId);
  }
  return { live, dead };
}

async function saveWaitingChildren(
  tx: TransactionSQL,
  ctx: PostgresContext,
  job: Job,
  now: number
): Promise<void> {
  await tx`
    UPDATE bunqueue_jobs
    SET payload = ${encodePostgresValue(job)}, last_heartbeat = NULL, state_meta = NULL,
        state = 'waiting-children',
        priority = ${postgresPriorityColumn(job.priority)},
        lifo = ${job.lifo}, run_at = ${job.runAt}, started_at = NULL,
        completed_at = ${job.completedAt}, attempts = ${job.attempts},
        lease_owner = NULL, lease_broker_id = NULL, lease_broker_session_id = NULL,
        lease_token = NULL, lease_until = NULL, lease_duration_ms = NULL,
        lease_renewals = 0, version = version + 1
    WHERE namespace = ${ctx.config.namespace} AND id = ${String(job.id)}
  `;
  await recordPostgresEvent(tx, ctx, {
    queue: job.queue,
    type: 'waiting-children',
    jobId: job.id,
    occurredAt: now,
    job,
    state: 'waiting-children',
  });
}

/**
 * Atomically move an active parent to `waiting-children` under canonical PG lock order:
 * `dependencyCompletions -> flowParent -> bunqueue_jobs FOR UPDATE`.
 */
export async function movePostgresJobToWaitingChildrenOutcome(
  ctx: PostgresContext,
  id: JobId,
  token?: string,
  opts?: MoveToWaitingChildrenOpts
): Promise<MoveToWaitingChildrenOutcome> {
  let candidateDepIds = await readDependencyIds(ctx.sql, ctx, id);
  if (opts?.child && !candidateDepIds.includes(opts.child.id)) {
    candidateDepIds = [...candidateDepIds, opts.child.id].sort();
  }

  for (let attempt = 0; attempt < 8; attempt++) {
    const lockedSet = new Set(candidateDepIds);
    const step = await runPostgresTransactionWithRetry(
      ctx,
      async (tx): Promise<{ retryDeps: string[] } | { outcome: MoveToWaitingChildrenOutcome }> => {
        if (candidateDepIds.length > 0) {
          await lockPostgresDependencyCompletions(
            tx,
            ctx,
            candidateDepIds.map((depId) => toJobId(depId))
          );
        }
        await lockPostgresFlowParent(tx, ctx, id);
        const rows = await tx<PostgresJobRow[]>`
          SELECT * FROM bunqueue_jobs
          WHERE namespace = ${ctx.config.namespace} AND id = ${String(id)}
          FOR UPDATE
        `;
        const row = rows[0] ?? null;
        if (!row || !['waiting', 'prioritized', 'delayed', 'active'].includes(row.state)) {
          return { outcome: 'not-active' };
        }
        const now = await databaseNow(tx);
        if (
          row.state === 'active' &&
          (row.lease_token !== token || Number(row.lease_until ?? 0) <= now)
        ) {
          return { outcome: 'invalid-token' };
        }

        const currentDepIds = await readDependencyIds(tx, ctx, id);
        const missingLocks = currentDepIds.filter((depId) => !lockedSet.has(depId));
        if (missingLocks.length > 0) {
          return { retryDeps: [...new Set([...candidateDepIds, ...currentDepIds])].sort() };
        }

        const job = decodePostgresJob(row).job;
        let useDeps = false;
        if (opts?.child) {
          const childId = toJobId(opts.child.id);
          if (childId === id) throw new Error('A job cannot be its own child');
          const [childRow] = await tx<{ state: string }[]>`
            SELECT state FROM bunqueue_jobs
            WHERE namespace = ${ctx.config.namespace}
              AND id = ${String(childId)}
              AND queue = ${opts.child.queue}
          `;
          if (!childRow || !LIVE_CHILD_STATES.has(childRow.state)) {
            return { outcome: 'children-done' };
          }
          // Prune any pre-existing dead dependencies before adding this live child.
          const existingDeps = [...new Set([...currentDepIds, ...job.dependsOn.map(String)])];
          const { dead } = await classifyDependencies(tx, ctx, existingDeps);
          if (dead.length > 0) {
            const deadSet = new Set(dead);
            (job as { dependsOn: JobId[] }).dependsOn = job.dependsOn.filter(
              (depId) => !deadSet.has(String(depId))
            );
            await tx`
              DELETE FROM bunqueue_dependencies
              WHERE namespace = ${ctx.config.namespace}
                AND job_id = ${String(id)}
                AND dependency_id = ANY(${tx.array(dead, 'TEXT')})
            `;
          }
          if (!job.dependsOn.includes(childId)) {
            (job as { dependsOn: JobId[] }).dependsOn = [...job.dependsOn, childId];
          }
          if (!job.childrenIds.includes(childId)) job.childrenIds = [...job.childrenIds, childId];
          await tx`
            INSERT INTO bunqueue_dependencies (namespace, job_id, dependency_id)
            VALUES (${ctx.config.namespace}, ${String(id)}, ${String(childId)})
            ON CONFLICT DO NOTHING
          `;
          useDeps = true;
        } else {
          const depUnion = [...new Set([...currentDepIds, ...job.dependsOn.map(String)])];
          const { live, dead } = await classifyDependencies(tx, ctx, depUnion);
          const dynamicChildLinkedThisRun =
            job.dynamicChildStartedAt !== undefined &&
            job.dynamicChildStartedAt === (job.startedAt ?? 1);
          if (live.length > 0) {
            if (dead.length > 0) {
              const deadSet = new Set(dead);
              (job as { dependsOn: JobId[] }).dependsOn = job.dependsOn.filter(
                (depId) => !deadSet.has(String(depId))
              );
              await tx`
                DELETE FROM bunqueue_dependencies
                WHERE namespace = ${ctx.config.namespace}
                  AND job_id = ${String(id)}
                  AND dependency_id = ANY(${tx.array(dead, 'TEXT')})
              `;
            }
            useDeps = true;
          } else if (dynamicChildLinkedThisRun) {
            return { outcome: 'children-done' };
          }
        }
        delete job.dynamicChildStartedAt;

        job.startedAt = null;
        if (useDeps) delete job.manuallyParked;
        else job.manuallyParked = true;
        if (job.timeline.length < MAX_TIMELINE_ENTRIES) {
          job.timeline.push({ state: 'waiting-children', timestamp: now });
        }
        await saveWaitingChildren(tx, ctx, job, now);
        return { outcome: 'moved' };
      }
    );
    if ('outcome' in step) return step.outcome;
    candidateDepIds = step.retryDeps;
  }
  throw new Error(`Could not stabilize dependency locks for parent job ${String(id)}`);
}

export async function movePostgresJobToWaitingChildren(
  ctx: PostgresContext,
  id: JobId,
  token?: string,
  opts?: MoveToWaitingChildrenOpts
): Promise<boolean> {
  return (await movePostgresJobToWaitingChildrenOutcome(ctx, id, token, opts)) === 'moved';
}
