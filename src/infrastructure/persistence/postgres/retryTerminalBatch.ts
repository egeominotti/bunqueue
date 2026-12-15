import type { RetryCompletedOptions } from '../../../application/completedRetry';
import type {
  MoveToDelayedEngineOpts,
  RetryJobEngineOpts,
} from '../../../application/operations/jobFieldsUpdate';
import type {
  MoveToWaitingChildrenOpts,
  MoveToWaitingChildrenOutcome,
} from '../../../application/operations/jobStateTransitions';
import {
  clearIdleClientReleaseSession,
  getOrCreateClientReleaseSession,
  runClientReleaseSession,
  type ClientReleaseDeps,
  type ClientReleaseSession,
} from '../../../application/postgres-queue-manager/clientRelease';
import {
  runDirectPostgresMutation,
  type DirectMutationContext,
} from '../../../application/postgres-queue-manager/directMutations';
import { delayArgument } from '../../../domain/job/options';
import type { DlqEntry, DlqFilter } from '../../../domain/types/dlq';
import type { JobId } from '../../../domain/types/job';
import type { ChangePostgresDelayOptions } from './delayMutations';
import { retryPostgresTerminalJob } from './destructiveMutations';
import { movePostgresJobToWaitingChildrenOutcome } from './mutations';
import type { PostgresQueueStore } from './store';

export function buildPostgresDelayOptions(
  rawDelay: number,
  opts?: MoveToDelayedEngineOpts
): ChangePostgresDelayOptions {
  return {
    relativeDelayMs: Math.max(0, delayArgument(rawDelay)),
    fieldsToUpdate: opts?.fieldsToUpdate,
    skipAttempt: opts?.skipAttempt,
  };
}

export function hasV6RetryOptions(options: RetryCompletedOptions): boolean {
  return (
    options.fieldsToUpdate !== undefined ||
    options.resetAttemptsMade !== undefined ||
    options.resetAttemptsStarted !== undefined
  );
}

export async function runPostgresCancel(
  ctx: DirectMutationContext,
  store: PostgresQueueStore,
  id: JobId
): Promise<boolean> {
  const queue = await store.cancelReturningQueue(id);
  if (queue === null) return false;
  ctx.invalidateQueueRefreshes(queue, id);
  ctx.projectionRefreshes?.supersede(id);
  ctx.forgetToken(id);
  ctx.snapshot.remove(id);
  return true;
}

async function finishTokenTransition(
  ctx: DirectMutationContext,
  id: JobId,
  usedToken: string | undefined,
  detachUnowned = false
): Promise<void> {
  if (usedToken !== undefined && ctx.activeTokens.get(id) === usedToken) ctx.forgetToken(id);
  else if (detachUnowned && !ctx.activeTokens.has(id)) ctx.detachClient(id);
  await ctx.refreshJob(id);
}

export async function runPostgresWaitingChildrenOutcome(
  ctx: DirectMutationContext,
  store: PostgresQueueStore,
  id: JobId,
  usedToken: string | undefined,
  opts?: MoveToWaitingChildrenOpts
): Promise<MoveToWaitingChildrenOutcome> {
  const outcome = store.context
    ? await movePostgresJobToWaitingChildrenOutcome(store.context, id, usedToken, opts)
    : (await store.moveToWaitingChildren(id, usedToken))
      ? 'moved'
      : 'not-active';
  if (outcome === 'moved') await finishTokenTransition(ctx, id, usedToken);
  return outcome;
}

export async function runPostgresDiscard(
  ctx: DirectMutationContext,
  store: PostgresQueueStore,
  id: JobId,
  usedToken: string | undefined
): Promise<boolean> {
  const removed = await store.discard(id, usedToken);
  if (removed) await finishTokenTransition(ctx, id, usedToken, true);
  return removed;
}

export async function runPostgresRemoveDeduplicationKey(
  ctx: DirectMutationContext,
  store: PostgresQueueStore,
  queue: string,
  key: string
): Promise<number> {
  const job = ctx.snapshot.getByUniqueKey(queue, key);
  if (!job) return 0;
  const removed = await runDirectPostgresMutation(ctx, job.id, () =>
    store.clearUniqueKeyWithResult(job.id)
  );
  return removed ? 1 : 0;
}

export function enqueueClientRelease(
  sessions: Map<string, ClientReleaseSession>,
  clientId: string,
  deps: ClientReleaseDeps,
  enqueueWrite: (op: () => Promise<void>) => void
): number {
  const session = getOrCreateClientReleaseSession(sessions, clientId, deps);
  const tracked = session?.leases.size ?? 0;
  if (tracked > 0 && session) {
    try {
      enqueueWrite(() =>
        runClientReleaseSession(sessions, clientId, deps)
          .then(() => undefined)
          .finally(() => clearIdleClientReleaseSession(sessions, clientId, session))
      );
    } catch (error) {
      clearIdleClientReleaseSession(sessions, clientId, session);
      throw error;
    }
  }
  return tracked;
}

function matchesFilter(entry: DlqEntry, filter: DlqFilter, now: number): boolean {
  if (filter.reason && entry.reason !== filter.reason) return false;
  if (filter.olderThan !== undefined && entry.enteredAt >= filter.olderThan) return false;
  if (filter.newerThan !== undefined && entry.enteredAt <= filter.newerThan) return false;
  if (
    filter.expired !== undefined &&
    (entry.expiresAt !== null && entry.expiresAt <= now) !== filter.expired
  ) {
    return false;
  }
  return true;
}

function boundedLimit(value: number | undefined): number {
  if (value === undefined) return Number.MAX_SAFE_INTEGER;
  return Number.isFinite(value) && value > 0 ? Math.floor(value) : 0;
}

export async function retryPostgresDlqWithOpts(
  store: PostgresQueueStore,
  queue: string,
  id?: JobId,
  count?: number,
  filter?: DlqFilter,
  opts?: RetryJobEngineOpts
): Promise<number> {
  const limit = boundedLimit(count ?? filter?.limit);
  if (limit === 0) return 0;
  const now = await store.now();
  let entries = await store.getDlq(queue, 2_147_483_647);
  if (id) entries = entries.filter((entry) => entry.job.id === id);
  if (filter) entries = entries.filter((entry) => matchesFilter(entry, filter, now));
  const offset = Math.max(0, filter?.offset ?? 0);
  let retried = 0;
  for (const entry of entries.slice(offset, offset + limit)) {
    if (await retryPostgresTerminalJob(store.context, entry.job.id, undefined, opts)) retried++;
  }
  return retried;
}

export async function retryPostgresCompletedWithOpts(
  store: PostgresQueueStore,
  queue: string,
  id?: JobId,
  options: RetryCompletedOptions = {}
): Promise<number> {
  const limit = boundedLimit(options.limit);
  if (limit === 0) return 0;
  let rows = await store.list(queue, {
    states: ['completed'],
    limit: 2_147_483_647,
    asc: true,
  });
  if (id) rows = rows.filter((row) => row.job.id === id);
  if (options.timestamp !== undefined) {
    rows = rows.filter((row) => (row.job.completedAt ?? Infinity) <= options.timestamp!);
  }
  let retried = 0;
  for (const row of rows.slice(0, limit)) {
    if (await retryPostgresTerminalJob(store.context, row.job.id, undefined, options)) retried++;
  }
  return retried;
}
