import type { TransactionSQL } from 'bun';
import type { Job } from '../../../domain/types/job';
import { eventPayload } from './codec';
import type { PostgresContext } from './context';
import {
  recordPostgresEventPruneWatermarks,
  summarizePostgresPrunedEvents,
  type PostgresEventPruneWatermarkInput,
} from './eventPruneWatermarks';
import { tryPrunePostgresQueueEventsInline } from './eventRetention';
import { POSTGRES_EVENT_CHANNEL } from './schema';
import type { PostgresJobState } from './types';

export interface PostgresBatchJobEventInput {
  readonly job: Job;
  readonly type: string;
  readonly state?: PostgresJobState;
  readonly result?: unknown;
  readonly error?: string;
  readonly removed?: boolean;
  readonly token?: string | null;
  readonly leaseOwner?: string | null;
  readonly leaseBrokerId?: string | null;
  readonly leaseUntil?: number | null;
  readonly leaseDurationMs?: number | null;
}

interface EventRange {
  readonly ids: number[];
  readonly startId: number;
  readonly endId: number;
}

interface TrimResult {
  readonly watermarks: Map<string, number>;
  readonly skippedQueues: Set<string>;
}

export function buildPostgresBatchEventPayload(input: PostgresBatchJobEventInput): Uint8Array {
  return eventPayload({
    job: input.job,
    ...(input.state && { state: input.state }),
    ...(Object.hasOwn(input, 'result') && { result: input.result }),
    ...(input.error !== undefined && { error: input.error }),
    ...(input.removed !== undefined && { removed: input.removed }),
    ...(input.token !== undefined && { token: input.token }),
    ...(input.leaseOwner !== undefined && { leaseOwner: input.leaseOwner }),
    ...(input.leaseBrokerId !== undefined && { leaseBrokerId: input.leaseBrokerId }),
    ...(input.leaseUntil !== undefined && { leaseUntil: input.leaseUntil }),
    ...(input.leaseDurationMs !== undefined && { leaseDurationMs: input.leaseDurationMs }),
  });
}

function summarizeEventRange(ids: number[]): EventRange {
  let startId = ids[0] ?? 0;
  let endId = startId;
  for (let i = 1; i < ids.length; i++) {
    const id = ids[i];
    if (id < startId) startId = id;
    if (id > endId) endId = id;
  }
  return { ids, startId, endId };
}

async function insertEvents(
  tx: TransactionSQL,
  ctx: PostgresContext,
  inputs: readonly PostgresBatchJobEventInput[],
  now: number
): Promise<EventRange> {
  const inserted = await tx<Array<{ id: number | string | bigint }>>`
    INSERT INTO bunqueue_events
      (namespace, queue, event_type, job_id, occurred_at, payload)
    SELECT
      ${ctx.config.namespace}, batch.queue, batch.event_type, batch.job_id, ${now},
      batch.payload
    FROM unnest(
      ${tx.array(
        inputs.map((input) => input.job.queue),
        'TEXT'
      )},
      ${tx.array(
        inputs.map((input) => input.type),
        'TEXT'
      )},
      ${tx.array(
        inputs.map((input) => String(input.job.id)),
        'TEXT'
      )},
      ${tx.array(
        inputs.map((input) => buildPostgresBatchEventPayload(input)),
        'BYTEA'
      )}
    ) WITH ORDINALITY AS batch(queue, event_type, job_id, payload, position)
    ORDER BY batch.position
    RETURNING id
  `;
  return summarizeEventRange(inserted.map((row) => Number(row.id)));
}

async function trimEvents(
  tx: TransactionSQL,
  ctx: PostgresContext,
  queues: readonly string[],
  sourceEventId: number
): Promise<TrimResult> {
  const watermarks: PostgresEventPruneWatermarkInput[] = [];
  const skippedQueues = new Set<string>();
  for (const queue of [...queues].sort()) {
    const { acquired, pruned } = await tryPrunePostgresQueueEventsInline(
      tx,
      ctx,
      queue,
      ctx.config.maxQueueEvents
    );
    if (!acquired) {
      skippedQueues.add(queue);
      continue;
    }
    const prune = summarizePostgresPrunedEvents(pruned);
    if (prune.prunedThrough > 0) watermarks.push({ queue, sourceEventId, ...prune });
  }
  await recordPostgresEventPruneWatermarks(tx, ctx, watermarks);
  return {
    watermarks: new Map(watermarks.map(({ queue, prunedThrough }) => [queue, prunedThrough])),
    skippedQueues,
  };
}

/** Finalize queue event retention, watermarks, and wakeups AFTER a fused `INSERT INTO bunqueue_events`. */
export async function finalizePostgresJobEventsAfterInsert(
  tx: TransactionSQL,
  ctx: PostgresContext,
  queuesInput: readonly string[],
  ids: number[]
): Promise<number[]> {
  if (ids.length === 0) return [];
  const queues = [...new Set(queuesInput)];
  const eventRange = summarizeEventRange(ids);
  if (queues.length === 1) {
    const queue = queues[0];
    const basePayload = {
      namespace: ctx.config.namespace,
      queue,
      brokerId: ctx.config.brokerId,
      eventStartId: eventRange.startId,
      eventEndId: eventRange.endId,
    };
    const { acquired, pruned, notified } = await tryPrunePostgresQueueEventsInline(
      tx,
      ctx,
      queue,
      ctx.config.maxQueueEvents,
      {
        channel: POSTGRES_EVENT_CHANNEL,
        payloadIfBelowCap: JSON.stringify(basePayload),
        payloadIfContended: JSON.stringify({ ...basePayload, retentionRequested: true }),
      }
    );
    if (notified) return eventRange.ids;
    const prune = summarizePostgresPrunedEvents(pruned);
    const hasWatermark = acquired && prune.prunedThrough > 0;
    if (hasWatermark) {
      await recordPostgresEventPruneWatermarks(tx, ctx, [
        { queue, sourceEventId: eventRange.endId, ...prune },
      ]);
    }
    await tx.notify(
      POSTGRES_EVENT_CHANNEL,
      JSON.stringify({
        ...basePayload,
        ...(hasWatermark && {
          prunedThrough: prune.prunedThrough,
          scanPruneWatermarks: true,
        }),
        ...(!acquired && { retentionRequested: true }),
      })
    );
    return eventRange.ids;
  }

  const { watermarks, skippedQueues } = await trimEvents(tx, ctx, queues, eventRange.endId);
  const payloads = queues.map((queue) => {
    const prunedThrough = watermarks.get(queue);
    return JSON.stringify({
      namespace: ctx.config.namespace,
      queue,
      brokerId: ctx.config.brokerId,
      eventStartId: eventRange.startId,
      eventEndId: eventRange.endId,
      ...(prunedThrough !== undefined && { prunedThrough }),
      ...(skippedQueues.has(queue) && { retentionRequested: true }),
      ...(watermarks.size > 0 && { scanPruneWatermarks: true }),
    });
  });
  await tx`
    SELECT pg_notify(${POSTGRES_EVENT_CHANNEL}, batch.payload)
    FROM unnest(${tx.array(payloads, 'TEXT')}) AS batch(payload)
  `;
  return eventRange.ids;
}

/** Persist job events while amortizing retention and wakeups per affected queue. */
export async function recordPostgresJobEvents(
  tx: TransactionSQL,
  ctx: PostgresContext,
  inputs: readonly PostgresBatchJobEventInput[],
  now: number
): Promise<number[]> {
  if (inputs.length === 0) return [];
  const queues = [...new Set(inputs.map((input) => input.job.queue))];
  const eventRange = await insertEvents(tx, ctx, inputs, now);
  return await finalizePostgresJobEventsAfterInsert(tx, ctx, queues, eventRange.ids);
}
