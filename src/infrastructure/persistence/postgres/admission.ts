import type { TransactionSQL } from 'bun';
import { GroupMaxSizeExceededError } from '../../../domain/types/errors';
import { MAX_TIMELINE_ENTRIES, type Job, type JobId } from '../../../domain/types/job';
import { acquireCoalescedAdmissionLocks } from './admissionLocksSql';
import { linkedPostgresParentQueue, lockPostgresAdmissionParent } from './admissionParent';
import type { PostgresAdmissionResult } from './admissionResult';
import { deleteTerminalPostgresGeneration, insertAdmittedPostgresRow } from './admissionSql';
import { rebasePostgresJobClock } from './batchAdmissionSql';
import { decodePostgresJob, postgresStateForJob } from './codec';
import {
  assertNoLivePostgresCompletionConsumers,
  retirePostgresCompletionGenerations,
} from './completionLifecycle';
import { recordPostgresEvent, type PostgresContext } from './context';
import {
  clearPostgresDeduplication,
  extendPostgresDeduplication,
  recordPostgresDeduplicationRemoval,
  reschedulePostgresDeduplication,
  storePostgresDedupNextJob,
} from './deduplication';
import {
  assertPostgresDependenciesExist,
  postgresDependenciesSatisfied,
  tryLockPostgresDependencyCompletions,
} from './dependencyPromotion';
import { updatePostgresJobParentInTransaction } from './relationships';
import { assertPostgresOperationNotAborted } from './transactionRetry';
import type { PostgresJobRow, PostgresStoredJob } from './types';

function isLive(state: string): boolean {
  return ['waiting', 'prioritized', 'delayed', 'waiting-children', 'active'].includes(state);
}

async function findById(
  tx: TransactionSQL,
  ctx: PostgresContext,
  id: string
): Promise<PostgresStoredJob | null> {
  const rows = await tx<PostgresJobRow[]>`
    SELECT * FROM bunqueue_jobs
    WHERE namespace = ${ctx.config.namespace} AND id = ${id}
    FOR UPDATE
  `;
  return rows[0] ? decodePostgresJob(rows[0]) : null;
}

async function findByUniqueKey(
  tx: TransactionSQL,
  ctx: PostgresContext,
  job: Job
): Promise<PostgresJobRow | null> {
  if (!job.uniqueKey) return null;
  const rows = await tx<PostgresJobRow[]>`
    SELECT * FROM bunqueue_jobs
    WHERE namespace = ${ctx.config.namespace}
      AND queue = ${job.queue}
      AND unique_key = ${job.uniqueKey}
      AND state IN ('waiting', 'prioritized', 'delayed', 'waiting-children', 'active')
    ORDER BY created_at, id
    LIMIT 1
    FOR UPDATE
  `;
  return rows[0] ?? null;
}

export interface AdmitPostgresJobOptions {
  readonly rejectExisting?: boolean;
  readonly linkParent?: boolean;
  readonly dependencyLocksHeld?: boolean;
  readonly queueLifecycleLocksHeld?: boolean;
  readonly dependencyExistenceCheckDeferred?: boolean;
  readonly completionConsumerExemptions?: readonly JobId[];
  /** Flow caller already holds identity locks and batches completion, queue, and event writes. */
  readonly preparedFlow?: { readonly now: number };
  readonly groupMaxSize?: number;
  readonly groupCapacityLocksHeld?: boolean;
  readonly rebaseTimestamps?: boolean;
  readonly signal?: AbortSignal;
}

/** Insert one job inside the caller's transaction and return its authoritative generation. */
export async function admitPostgresJob(
  tx: TransactionSQL,
  ctx: PostgresContext,
  inputJob: Job,
  options: AdmitPostgresJobOptions = {}
): Promise<PostgresAdmissionResult> {
  let job = inputJob;
  const parentQueue = options.linkParent === false ? null : linkedPostgresParentQueue(job);
  const queues = options.queueLifecycleLocksHeld ? [] : [job.queue];
  const groupCapacities =
    job.groupId && options.groupMaxSize !== undefined && !options.groupCapacityLocksHeld
      ? [{ queue: job.queue, groupId: job.groupId }]
      : [];
  const dependencyIds = options.dependencyLocksHeld ? [] : [job.id, ...job.dependsOn];
  let now: number;
  if (parentQueue) {
    await acquireCoalescedAdmissionLocks(tx, ctx, { queues, groupCapacities, dependencyIds });
    await lockPostgresAdmissionParent(tx, ctx, job, parentQueue);
    const postParent = await acquireCoalescedAdmissionLocks(tx, ctx, {
      admissionJobs: options.preparedFlow ? [] : [job],
      sampleClock: !options.preparedFlow,
    });
    now = options.preparedFlow?.now ?? postParent.now!;
  } else {
    const preamble = await acquireCoalescedAdmissionLocks(tx, ctx, {
      queues,
      groupCapacities,
      dependencyIds,
      admissionJobs: options.preparedFlow ? [] : [job],
      sampleClock: !options.preparedFlow,
    });
    now = options.preparedFlow?.now ?? preamble.now!;
  }
  assertPostgresOperationNotAborted(options.signal);
  if (options.rebaseTimestamps) job = rebasePostgresJobClock(job, now, true);
  const existingById = await findById(tx, ctx, String(job.id));
  if (existingById) {
    if (options.rejectExisting) throw new Error(`Flow job ${String(job.id)} already exists`);
    if (isLive(existingById.state)) {
      return { job: existingById.job, inserted: false, state: existingById.state };
    }
  }

  let existingByKeyRow = await findByUniqueKey(tx, ctx, job);
  if (
    existingByKeyRow &&
    existingByKeyRow.unique_expires_at !== null &&
    Number(existingByKeyRow.unique_expires_at) <= now
  ) {
    await clearPostgresDeduplication(tx, ctx, existingByKeyRow, now);
    existingByKeyRow = null;
  }
  if (existingByKeyRow) {
    let existingByKey = decodePostgresJob(existingByKeyRow);
    if (job.deduplicationKeepLastIfActive && existingByKeyRow.state === 'active') {
      existingByKey = await storePostgresDedupNextJob(tx, ctx, existingByKeyRow, job, now);
      return { job: existingByKey.job, inserted: false, state: existingByKey.state };
    }
    if (job.deduplicationReplace) {
      if (existingByKeyRow.state === 'active') {
        await clearPostgresDeduplication(tx, ctx, existingByKeyRow, now);
      } else {
        const acquired = await tryLockPostgresDependencyCompletions(tx, ctx, [
          existingByKey.job.id,
        ]);
        if (!acquired) {
          await recordPostgresEvent(tx, ctx, {
            queue: existingByKey.job.queue,
            type: 'duplicated',
            jobId: existingByKey.job.id,
            occurredAt: now,
            job: existingByKey.job,
            state: existingByKey.state,
          });
          return { job: existingByKey.job, inserted: false, state: existingByKey.state };
        }
        await assertNoLivePostgresCompletionConsumers(tx, ctx, [existingByKey.job.id]);
        await deleteTerminalPostgresGeneration(tx, ctx, existingByKeyRow.id);
        await recordPostgresDeduplicationRemoval(tx, ctx, existingByKeyRow, now);
      }
    } else if (
      job.deduplicationReschedule &&
      ['waiting', 'prioritized', 'delayed'].includes(existingByKeyRow.state)
    ) {
      const delayMs = Math.max(0, job.runAt - job.createdAt);
      const extendTtl =
        job.deduplicationExtend &&
        job.deduplicationTtl !== null &&
        !job.deduplicationKeepLastIfActive
          ? job.deduplicationTtl
          : null;
      existingByKey = await reschedulePostgresDeduplication(
        tx,
        ctx,
        existingByKeyRow,
        now + delayMs,
        extendTtl,
        now
      );
      return { job: existingByKey.job, inserted: false, state: existingByKey.state };
    } else {
      if (
        job.deduplicationExtend &&
        job.deduplicationTtl !== null &&
        !job.deduplicationReschedule
      ) {
        existingByKey = await extendPostgresDeduplication(
          tx,
          ctx,
          existingByKeyRow,
          job.deduplicationTtl,
          now
        );
      }
      await recordPostgresEvent(tx, ctx, {
        queue: existingByKey.job.queue,
        type: 'duplicated',
        jobId: existingByKey.job.id,
        occurredAt: now,
        job: existingByKey.job,
        state: existingByKey.state,
      });
      return { job: existingByKey.job, inserted: false, state: existingByKey.state };
    }
  }

  if (existingById) {
    await assertNoLivePostgresCompletionConsumers(
      tx,
      ctx,
      [job.id],
      options.completionConsumerExemptions
    );
    await deleteTerminalPostgresGeneration(tx, ctx, String(job.id));
  } else if (!options.preparedFlow) {
    await retirePostgresCompletionGenerations(
      tx,
      ctx,
      [job.id],
      options.completionConsumerExemptions
    );
  }
  if (!options.dependencyExistenceCheckDeferred) {
    await assertPostgresDependenciesExist(tx, ctx, job.dependsOn);
  }
  if (job.groupId && options.groupMaxSize !== undefined) {
    const [group] = await tx<{ count: number | string | bigint }[]>`
      SELECT COUNT(*)::bigint AS count FROM bunqueue_jobs
      WHERE namespace = ${ctx.config.namespace} AND queue = ${job.queue}
        AND group_id = ${job.groupId} AND state IN ('waiting', 'prioritized', 'delayed')
    `;
    if (Number(group.count) >= options.groupMaxSize) {
      throw new GroupMaxSizeExceededError(
        `Group ${job.groupId} has reached its maximum size of ${options.groupMaxSize}`
      );
    }
  }
  if (job.runAt === job.createdAt) job.runAt = now;
  const state = postgresStateForJob(
    job,
    await postgresDependenciesSatisfied(tx, ctx, job.dependsOn),
    now
  );
  const timelineIndex =
    job.timeline.length < MAX_TIMELINE_ENTRIES ? job.timeline.length : undefined;
  if (timelineIndex !== undefined) job.timeline.push({ state, timestamp: now });
  const pushedEventId = await insertAdmittedPostgresRow(
    tx,
    ctx,
    job,
    state,
    now,
    Boolean(options.preparedFlow)
  );
  if (parentQueue && job.parentId) {
    await updatePostgresJobParentInTransaction(tx, ctx, job.id, job.parentId, true);
  }
  return { job, inserted: true, state, pushedEventId, timelineIndex };
}
