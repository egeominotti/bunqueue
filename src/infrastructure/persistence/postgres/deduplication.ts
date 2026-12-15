import type { TransactionSQL } from 'bun';
import {
  createJob,
  generateJobId,
  jobId as toJobId,
  type Job,
  type JobInput,
} from '../../../domain/types/job';
import { decodePostgresJob, encodePostgresValue } from './codec';
import {
  databaseNow,
  recordPostgresEvent,
  runPostgresPostCommitMaintenance,
  type PostgresContext,
} from './context';
import type { PostgresJobRow, PostgresStoredJob } from './types';
import { runPostgresTransactionWithRetry } from './transactionRetry';

/** Clear a live deduplication owner and publish the new authoritative payload. */
export async function clearPostgresDeduplication(
  tx: TransactionSQL,
  ctx: PostgresContext,
  row: PostgresJobRow,
  now: number
): Promise<PostgresStoredJob> {
  const stored = decodePostgresJob(row);
  const updatedJob: Job = { ...stored.job, uniqueKey: null };
  delete updatedJob.deduplicationNextJob;
  await tx`
    UPDATE bunqueue_jobs
    SET payload = ${encodePostgresValue(updatedJob)}, last_heartbeat = NULL, state_meta = NULL,
        unique_key = NULL, unique_expires_at = NULL, version = version + 1
    WHERE namespace = ${ctx.config.namespace} AND id = ${row.id}
  `;
  await recordPostgresEvent(tx, ctx, {
    queue: updatedJob.queue,
    type: 'updated',
    jobId: updatedJob.id,
    occurredAt: now,
    job: updatedJob,
    state: row.state,
  });
  return { ...stored, job: updatedJob, version: stored.version + 1 };
}

async function recordDuplicatedEvent(
  tx: TransactionSQL,
  ctx: PostgresContext,
  job: Job,
  state: PostgresJobRow['state'],
  now: number
): Promise<void> {
  await recordPostgresEvent(tx, ctx, {
    queue: job.queue,
    type: 'duplicated',
    jobId: job.id,
    occurredAt: now,
    job,
    state,
  });
}

function buildNextInputFromJob(job: Job): JobInput {
  return {
    name: job.name,
    data: job.data,
    priority: job.priority,
    delay: job.runAt > job.createdAt ? job.runAt - job.createdAt : undefined,
    maxAttempts: job.maxAttempts,
    backoff: job.backoffConfig ?? job.backoff,
    ttl: job.ttl ?? undefined,
    timeout: job.timeout ?? undefined,
    uniqueKey: job.uniqueKey ?? undefined,
    customId: job.customId ?? undefined,
    dependsOn: job.dependsOn.length > 0 ? job.dependsOn : undefined,
    parentId: job.parentId ?? undefined,
    tags: job.tags.length > 0 ? job.tags : undefined,
    groupId: job.groupId ?? undefined,
    lifo: job.lifo || undefined,
    removeOnComplete: job.removeOnComplete,
    removeOnFail: job.removeOnFail,
    stallTimeout: job.stallTimeout ?? undefined,
    repeat: job.repeat ?? undefined,
    dedup: {
      ttl: job.deduplicationTtl ?? undefined,
      extend: job.deduplicationExtend || undefined,
      replace: job.deduplicationReplace || undefined,
      reschedule: job.deduplicationReschedule || undefined,
      keepLastIfActive: true,
    },
    deferredFailure: job.deferredFailure,
    stackTraceLimit: job.stackTraceLimit,
    keepLogs: job.keepLogs ?? undefined,
    sizeLimit: job.sizeLimit ?? undefined,
    failParentOnFailure: job.failParentOnFailure || undefined,
    removeDependencyOnFailure: job.removeDependencyOnFailure || undefined,
    continueParentOnFailure: job.continueParentOnFailure || undefined,
    ignoreDependencyOnFailure: job.ignoreDependencyOnFailure || undefined,
    debounceId: job.debounceId ?? undefined,
    debounceTtl: job.debounceTtl ?? undefined,
    weight: job.weight,
    telemetry: job.telemetry,
  };
}

/** Store/overwrite the pending successor payload on an active job (`keepLastIfActive`). */
export async function storePostgresDedupNextJob(
  tx: TransactionSQL,
  ctx: PostgresContext,
  row: PostgresJobRow,
  incomingJob: Job,
  now: number
): Promise<PostgresStoredJob> {
  const stored = decodePostgresJob(row);
  const updatedJob: Job = {
    ...stored.job,
    deduplicationNextJob: buildNextInputFromJob(incomingJob),
  };
  await tx`
    UPDATE bunqueue_jobs
    SET payload = ${encodePostgresValue(updatedJob)}, last_heartbeat = NULL, state_meta = NULL,
        unique_expires_at = NULL, version = version + 1
    WHERE namespace = ${ctx.config.namespace} AND id = ${row.id}
  `;
  await recordDuplicatedEvent(tx, ctx, updatedJob, stored.state, now);
  return { ...stored, job: updatedJob, version: stored.version + 1 };
}

/**
 * Enqueue a stored `keepLastIfActive` successor in a dedicated post-commit transaction
 * so canonical PG lock order (`queueLifecycle -> ... -> admissionKeys -> bunqueue_jobs`)
 * is never inverted and concurrent obliteration never rolls back a terminal ACK/FAIL.
 */
export async function admitPostgresDedupNextJobPostCommit(
  ctx: PostgresContext,
  queue: string,
  nextInput: JobInput | undefined,
  admit: (
    tx: TransactionSQL,
    ctx: PostgresContext,
    successor: Job,
    options: { linkParent?: boolean }
  ) => Promise<unknown>
): Promise<void> {
  if (!nextInput) return;
  await runPostgresPostCommitMaintenance(ctx, `dedup-next:${queue}`, async () => {
    await runPostgresTransactionWithRetry(ctx, async (tx) => {
      const now = await databaseNow(tx);
      const id = nextInput.customId ? toJobId(nextInput.customId) : generateJobId();
      const successor = createJob(id, queue, nextInput, now);
      await admit(tx, ctx, successor, { linkParent: Boolean(successor.parentId) });
    });
  });
}

/** Persist a newer extend window so every broker observes the same deduplication metadata. */
export async function extendPostgresDeduplication(
  tx: TransactionSQL,
  ctx: PostgresContext,
  row: PostgresJobRow,
  ttl: number,
  now: number
): Promise<PostgresStoredJob> {
  const stored = decodePostgresJob(row);
  const updatedJob = { ...stored.job, deduplicationTtl: ttl };
  await tx`
    UPDATE bunqueue_jobs
    SET payload = ${encodePostgresValue(updatedJob)}, last_heartbeat = NULL, state_meta = NULL,
        unique_expires_at = ${now + ttl}, version = version + 1
    WHERE namespace = ${ctx.config.namespace} AND id = ${row.id}
  `;
  return { ...stored, job: updatedJob, version: stored.version + 1 };
}

/** Reschedule a waiting/prioritized/delayed deduplication owner's runAt atomically. */
export async function reschedulePostgresDeduplication(
  tx: TransactionSQL,
  ctx: PostgresContext,
  row: PostgresJobRow,
  newRunAt: number,
  extendTtl: number | null,
  now: number
): Promise<PostgresStoredJob> {
  const stored = decodePostgresJob(row);
  const updatedJob: Job = {
    ...stored.job,
    runAt: newRunAt,
    ...(extendTtl !== null && { deduplicationTtl: extendTtl }),
  };
  const nextState =
    newRunAt > now ? 'delayed' : updatedJob.priority > 0 ? 'prioritized' : 'waiting';
  const uniqueExpiresAt =
    extendTtl !== null
      ? now + extendTtl
      : row.unique_expires_at === null
        ? null
        : Number(row.unique_expires_at);
  await tx`
    UPDATE bunqueue_jobs
    SET payload = ${encodePostgresValue(updatedJob)}, run_at = ${newRunAt}, state = ${nextState},
        last_heartbeat = NULL, state_meta = NULL,
        unique_expires_at = ${uniqueExpiresAt}, version = version + 1
    WHERE namespace = ${ctx.config.namespace} AND id = ${row.id}
  `;
  await recordDuplicatedEvent(tx, ctx, updatedJob, nextState, now);
  return { ...stored, job: updatedJob, state: nextState, version: stored.version + 1 };
}

/** Filter atomic flow trees whose root uniqueKey is already live in PostgreSQL. */
export async function filterPostgresFlowRootDedup(
  tx: TransactionSQL,
  ctx: PostgresContext,
  created: readonly Job[],
  now: number
): Promise<{ admittedIndices: number[]; deduplicated: Job[] }> {
  const parentOf = new Map<string, string | null>(
    created.map((job) => [String(job.id), job.parentId ? String(job.parentId) : null])
  );
  const rootOf = (id: string): string => {
    let cur = id;
    while (parentOf.get(cur)) cur = parentOf.get(cur)!;
    return cur;
  };
  const skippedRoots = new Set<string>();
  const deduplicated: Job[] = [];
  const seenKeys = new Map<string, Job>();
  for (const job of created) {
    if (job.parentId !== null) continue;
    const key = job.uniqueKey ?? job.debounceId;
    if (!key) continue;
    const rows = await tx<PostgresJobRow[]>`
      SELECT * FROM bunqueue_jobs
      WHERE namespace = ${ctx.config.namespace} AND queue = ${job.queue} AND unique_key = ${key}
        AND state IN ('waiting', 'prioritized', 'delayed', 'waiting-children', 'active')
      ORDER BY created_at, id LIMIT 1 FOR UPDATE
    `;
    let row: PostgresJobRow | null = rows[0] ?? null;
    if (row && row.unique_expires_at !== null && Number(row.unique_expires_at) <= now) {
      await clearPostgresDeduplication(tx, ctx, row, now);
      row = null;
    }
    if (row) {
      let existing = decodePostgresJob(row);
      if (
        job.deduplicationExtend &&
        job.deduplicationTtl !== null &&
        !job.deduplicationKeepLastIfActive
      ) {
        existing = await extendPostgresDeduplication(tx, ctx, row, job.deduplicationTtl, now);
      }
      await recordDuplicatedEvent(tx, ctx, existing.job, existing.state, now);
      skippedRoots.add(String(job.id));
      deduplicated.push(existing.job);
      continue;
    }
    const batchKey = `${job.queue}\0${key}`;
    const prior = seenKeys.get(batchKey);
    if (prior) {
      const priorState =
        prior.dependsOn.length > 0
          ? 'waiting-children'
          : prior.runAt > now
            ? 'delayed'
            : prior.priority > 0
              ? 'prioritized'
              : 'waiting';
      await recordDuplicatedEvent(tx, ctx, prior, priorState, now);
      skippedRoots.add(String(job.id));
      deduplicated.push(prior);
    } else {
      seenKeys.set(batchKey, job);
    }
  }
  const admittedIndices: number[] = [];
  for (let i = 0; i < created.length; i++) {
    if (!skippedRoots.has(rootOf(String(created[i].id)))) admittedIndices.push(i);
  }
  return { admittedIndices, deduplicated };
}

/** Publish deletion of a pending generation replaced within the same transaction. */
export async function recordPostgresDeduplicationRemoval(
  tx: TransactionSQL,
  ctx: PostgresContext,
  row: PostgresJobRow,
  now: number
): Promise<void> {
  const stored = decodePostgresJob(row);
  await recordPostgresEvent(tx, ctx, {
    queue: stored.job.queue,
    type: 'removed',
    jobId: stored.job.id,
    occurredAt: now,
    job: stored.job,
    state: stored.state,
    removed: true,
  });
}
