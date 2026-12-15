import type { SQL, TransactionSQL } from 'bun';
import type { DlqEntry, DlqRetryState } from '../../../domain/types/dlq';
import type { Job, JobId } from '../../../domain/types/job';
import { eventPayload } from './codec';
import {
  recordPostgresEventPruneWatermarks,
  summarizePostgresPrunedEvents,
} from './eventPruneWatermarks';
import { tryPrunePostgresQueueEventsInline } from './eventRetention';
import { POSTGRES_EVENT_CHANNEL } from './schema';
import { recordPostgresMetricAdditions } from './metricWrites';
import type { PostgresJobState, ResolvedPostgresStorageConfig } from './types';

export type PostgresReadSql = SQL | TransactionSQL;

export interface PostgresContext {
  sql: SQL;
  readonly config: ResolvedPostgresStorageConfig;
  poolerFallback?: boolean;
  retiredBrokerSessionIds?: Set<string>;
  readonly isDraining?: () => boolean;
  readonly postCommitMaintenance?: (
    subsystem: string,
    operation: () => Promise<unknown>
  ) => Promise<void>;
}

/** All broker session UUIDv7 tokens minted by this broker process (active, retired, and extra). */
export function postgresBrokerOwnedSessionIds(
  ctx: PostgresContext,
  extra: readonly string[] = []
): string[] {
  const ids = new Set<string>([ctx.config.brokerSessionId]);
  if (ctx.retiredBrokerSessionIds) {
    for (const id of ctx.retiredBrokerSessionIds) ids.add(id);
  }
  for (const id of extra) {
    if (id) ids.add(id);
  }
  return [...ids];
}

/** Run work that follows an already committed transition without changing its outcome. */
export async function runPostgresPostCommitMaintenance(
  ctx: PostgresContext,
  subsystem: string,
  operation: () => Promise<unknown>
): Promise<void> {
  if (ctx.postCommitMaintenance) {
    await ctx.postCommitMaintenance(subsystem, operation);
    return;
  }
  await operation();
}

export async function databaseNow(tx: SQL | TransactionSQL): Promise<number> {
  const [row] = await tx<{ now: number | string | bigint }[]>`
    SELECT floor(extract(epoch from clock_timestamp()) * 1000)::bigint AS now
  `;
  return Number(row.now);
}

export interface RecordPostgresEventInput {
  readonly queue: string;
  readonly type: string;
  readonly jobId: JobId;
  readonly occurredAt: number;
  readonly job?: Job;
  readonly state?: PostgresJobState;
  readonly result?: unknown;
  readonly error?: string;
  readonly removed?: boolean;
  readonly dlqEntry?: DlqEntry | null;
  readonly dlqRetryState?: DlqRetryState | null;
  readonly prunedJobIds?: readonly JobId[];
  readonly groupId?: string;
  readonly deferMetrics?: boolean;
}

export function buildPostgresEventPayload(input: RecordPostgresEventInput): Uint8Array {
  return eventPayload({
    ...(input.job && { job: input.job }),
    ...(input.state && { state: input.state }),
    ...(Object.hasOwn(input, 'result') && { result: input.result }),
    ...(input.error !== undefined && { error: input.error }),
    ...(input.removed !== undefined && { removed: input.removed }),
    ...(Object.hasOwn(input, 'dlqEntry') && { dlqEntry: input.dlqEntry }),
    ...(Object.hasOwn(input, 'dlqRetryState') && { dlqRetryState: input.dlqRetryState }),
    ...(input.prunedJobIds !== undefined && {
      prunedJobIds: input.prunedJobIds.map(String),
    }),
    ...(input.groupId !== undefined && { groupId: input.groupId }),
  });
}

/** Finalize metrics, inline event retention, watermarks, and notify AFTER `INSERT INTO bunqueue_events`. */
export async function finalizePostgresEventAfterInsert(
  tx: TransactionSQL,
  ctx: PostgresContext,
  input: Pick<RecordPostgresEventInput, 'queue' | 'type' | 'occurredAt' | 'state' | 'deferMetrics'>,
  eventId: number
): Promise<number> {
  const metricType = input.deferMetrics
    ? null
    : input.type === 'completed'
      ? 'completed'
      : input.type === 'failed' && input.state === 'failed'
        ? 'failed'
        : null;
  if (metricType) {
    await recordPostgresMetricAdditions(
      tx,
      ctx,
      metricType,
      [{ queue: input.queue, count: 1 }],
      input.occurredAt
    );
  }
  const eventLimit = ctx.config.maxQueueEvents;
  const basePayload = {
    namespace: ctx.config.namespace,
    queue: input.queue,
    brokerId: ctx.config.brokerId,
    eventId,
    eventStartId: eventId,
    eventEndId: eventId,
    invalidateQueue: input.type.startsWith('queue-'),
  };
  const {
    acquired: retentionLockAcquired,
    pruned,
    notified,
  } = await tryPrunePostgresQueueEventsInline(tx, ctx, input.queue, eventLimit, {
    channel: POSTGRES_EVENT_CHANNEL,
    payloadIfBelowCap: JSON.stringify(basePayload),
    payloadIfContended: JSON.stringify({ ...basePayload, retentionRequested: true }),
  });
  if (notified) return eventId;
  const prune = summarizePostgresPrunedEvents(pruned);
  const { prunedThrough } = prune;
  if (prunedThrough > 0) {
    await recordPostgresEventPruneWatermarks(tx, ctx, [
      { queue: input.queue, sourceEventId: eventId, ...prune },
    ]);
  }
  await tx.notify(
    POSTGRES_EVENT_CHANNEL,
    JSON.stringify({
      ...basePayload,
      ...(prunedThrough > 0 && { prunedThrough }),
      ...(!retentionLockAcquired && { retentionRequested: true }),
    })
  );
  return eventId;
}

export async function recordPostgresEvent(
  tx: TransactionSQL,
  ctx: PostgresContext,
  input: RecordPostgresEventInput
): Promise<number> {
  const payload = buildPostgresEventPayload(input);
  const [row] = await tx<{ id: number | string | bigint }[]>`
    INSERT INTO bunqueue_events
      (namespace, queue, event_type, job_id, occurred_at, payload)
    VALUES
      (${ctx.config.namespace}, ${input.queue}, ${input.type}, ${String(input.jobId)},
       ${input.occurredAt}, ${payload})
    RETURNING id
  `;
  return await finalizePostgresEventAfterInsert(tx, ctx, input, Number(row.id));
}
