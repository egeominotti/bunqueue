import { EventType, type JobEvent } from '../../../domain/types/queue';
import { decodePostgresEvent, numeric } from './codec';
import type { PostgresContext } from './context';
import type { PostgresStoreEvent } from './types';

export interface PostgresReplayedQueueEvent {
  readonly id: string;
  readonly event: JobEvent & { readonly eventId: string };
}

export interface PostgresEventJournalCursor {
  readonly commitSeq: number;
  readonly eventId: number;
}

export interface PostgresJournalEvent {
  readonly commitSeq: number;
  readonly event: PostgresStoreEvent;
}

interface JournalEventRow {
  readonly id: number | string | bigint;
  readonly queue: string;
  readonly event_type: string;
  readonly job_id: string;
  readonly occurred_at: number | string | bigint;
  readonly payload: Uint8Array | null;
  readonly commit_seq: number | string | bigint;
}

export async function latestPostgresEventJournalBaseline(
  ctx: PostgresContext
): Promise<{ commitSeq: number; latestEventId: number }> {
  const [row] = await ctx.sql<
    Array<{
      commit_seq: number | string | bigint | null;
      latest_event_id: number | string | bigint | null;
    }>
  >`
    SELECT
      (
        SELECT MAX(commit_seq) FROM bunqueue_event_commits
        WHERE namespace = ${ctx.config.namespace} AND commit_seq IS NOT NULL
      ) AS commit_seq,
      (
        SELECT MAX(id) FROM bunqueue_events
        WHERE namespace = ${ctx.config.namespace}
      ) AS latest_event_id
  `;
  return {
    commitSeq: numeric(row.commit_seq) ?? 0,
    latestEventId: numeric(row.latest_event_id) ?? 0,
  };
}

/** Load events in commit order, independent of physical BIGSERIAL allocation. */
export async function loadPostgresJournalEventsAfter(
  ctx: PostgresContext,
  cursor: PostgresEventJournalCursor,
  limit = 1000
): Promise<PostgresJournalEvent[]> {
  const rows = await ctx.sql<JournalEventRow[]>`
    SELECT event.id, event.queue, event.event_type, event.job_id,
           event.occurred_at, event.payload, journal.commit_seq
    FROM bunqueue_event_commits AS journal
    JOIN bunqueue_events AS event
      ON event.namespace = journal.namespace
     AND event.transaction_id = journal.transaction_id
    WHERE journal.namespace = ${ctx.config.namespace}
      AND journal.commit_seq IS NOT NULL
      AND journal.commit_seq >= ${cursor.commitSeq}
      AND (journal.commit_seq, event.id) > (${cursor.commitSeq}, ${cursor.eventId})
    ORDER BY journal.commit_seq, event.id
    LIMIT ${Math.max(1, limit)}
  `;
  return rows.map((row) => ({
    commitSeq: numeric(row.commit_seq) ?? 0,
    event: decodePostgresEvent(row),
  }));
}

/**
 * Remove commit envelopes after every referenced event and watermark is gone.
 *
 * Invariant: the namespace's `MAX(commit_seq)` never decreases. The newest envelope always
 * keeps an event or watermark: retention keeps each queue's newest events, and only a
 * later journaled transaction (with a higher `commit_seq`) deletes them or supersedes a
 * watermark (obliteration journals its own queue event). Full-queue refreshes
 * use that maximum as their snapshot horizon (`loadPostgresQueueReadModel`); if it could
 * decrease, a newer read model could be dropped as older than one already installed, and
 * the queue's local view would stay at that one until its next refresh.
 */
export async function prunePostgresEventCommits(
  ctx: PostgresContext,
  limit = 10_000,
  maxBatches = 8
): Promise<number> {
  const batchSize = Math.max(1, limit);
  const batchLimit = Math.max(1, maxBatches);
  let total = 0;
  for (let batch = 0; batch < batchLimit; batch++) {
    const deleted = await ctx.sql<{ transaction_id: number | string | bigint }[]>`
    WITH candidates AS MATERIALIZED (
      SELECT journal.namespace, journal.transaction_id
      FROM bunqueue_event_commits AS journal
      WHERE journal.namespace = ${ctx.config.namespace}
        AND journal.commit_seq IS NOT NULL
        AND NOT EXISTS (
          SELECT 1 FROM bunqueue_events AS event
          WHERE event.namespace = journal.namespace
            AND event.transaction_id = journal.transaction_id
        )
        AND NOT EXISTS (
          SELECT 1 FROM bunqueue_event_prune_watermarks AS watermark
          WHERE watermark.namespace = journal.namespace
            AND watermark.transaction_id = journal.transaction_id
        )
      ORDER BY journal.commit_seq
      LIMIT ${batchSize}
      FOR UPDATE SKIP LOCKED
    )
    DELETE FROM bunqueue_event_commits AS journal
    USING candidates
    WHERE journal.namespace = candidates.namespace
      AND journal.transaction_id = candidates.transaction_id
    RETURNING journal.transaction_id
  `;
    total += deleted.length;
    if (deleted.length < batchSize) break;
  }
  return total;
}

const VALID_QUEUE_EVENT_TYPES = new Set<string>([
  EventType.Pushed,
  EventType.Pulled,
  EventType.Completed,
  EventType.Failed,
  EventType.Progress,
  EventType.Stalled,
  EventType.Removed,
  EventType.Delayed,
  EventType.Duplicated,
  EventType.Retried,
  EventType.WaitingChildren,
  EventType.Drained,
  EventType.Paused,
  EventType.Resumed,
  EventType.GroupsPaused,
  EventType.GroupsResumed,
  EventType.Cleaned,
  EventType.Custom,
]);

type ParsedReplayCursor = 'tail' | 'all' | { readonly ts: number | null; readonly seq: number };

function parseReplayCursor(lastEventId: string): ParsedReplayCursor {
  if (lastEventId === '$') return 'tail';
  if (lastEventId === '' || lastEventId === '0' || lastEventId === '0-0') return 'all';
  const dash = /^(\d+)-(\d+)$/.exec(lastEventId);
  if (dash) {
    const ts = Number(dash[1]);
    const seq = Number(dash[2]);
    return Number.isSafeInteger(ts) && Number.isSafeInteger(seq) ? { ts, seq } : 'tail';
  }
  if (/^\d+$/.test(lastEventId)) {
    const seq = Number(lastEventId);
    return Number.isSafeInteger(seq) ? { ts: null, seq } : 'tail';
  }
  return 'tail';
}

function toReplayedQueueEvent(
  event: PostgresStoreEvent & { readonly eventId: string }
): PostgresReplayedQueueEvent | null {
  if (!VALID_QUEUE_EVENT_TYPES.has(event.type)) return null;
  const mapped = event.type as EventType;
  const resultObj =
    event.result && typeof event.result === 'object' && !Array.isArray(event.result)
      ? (event.result as Record<string, unknown>)
      : null;
  const dedupId =
    mapped === EventType.Duplicated
      ? (event.job?.uniqueKey ?? event.job?.debounceId ?? undefined)
      : undefined;
  const groupId =
    mapped === EventType.GroupsPaused || mapped === EventType.GroupsResumed
      ? (event.groupId ?? (typeof resultObj?.groupId === 'string' ? resultObj.groupId : undefined))
      : undefined;
  return {
    id: event.eventId,
    event: {
      eventType: mapped,
      queue: event.queue,
      jobId: event.jobId,
      timestamp: event.occurredAt,
      eventId: event.eventId,
      ...(groupId !== undefined && { groupId }),
      ...(event.job?.name !== undefined && { name: event.job.name }),
      ...(Object.hasOwn(event, 'result') && { data: event.result }),
      ...(event.error !== undefined && { error: event.error }),
      ...(mapped === EventType.Progress &&
        typeof event.job?.progress === 'number' && { progress: event.job.progress }),
      ...(mapped === EventType.Failed && {
        terminal: event.state === 'failed',
        ...(event.job && { attemptsMade: event.job.attempts }),
      }),
      ...(dedupId !== undefined && { deduplicationId: dedupId }),
      ...(mapped === EventType.Cleaned &&
        typeof resultObj?.count === 'number' && { count: resultObj.count }),
      ...(mapped === EventType.Custom &&
        typeof resultObj?.eventName === 'string' && { customEventName: resultObj.eventName }),
    },
  };
}

/** Replay committed queue events strictly after `lastEventId` in commit order. */
export async function loadPostgresQueueEventsSince(
  ctx: PostgresContext,
  queue: string,
  lastEventId: string,
  limit = 1_000
): Promise<PostgresReplayedQueueEvent[]> {
  const cursor = parseReplayCursor(lastEventId);
  if (cursor === 'tail' || limit <= 0) return [];
  const ns = ctx.config.namespace;
  const boundedLimit = Math.max(1, Math.floor(limit));
  let rows: JournalEventRow[];
  if (cursor === 'all') {
    rows = await ctx.sql<JournalEventRow[]>`
      SELECT event.id, event.queue, event.event_type, event.job_id,
             event.occurred_at, event.payload, journal.commit_seq
      FROM bunqueue_event_commits AS journal
      JOIN bunqueue_events AS event
        ON event.namespace = journal.namespace AND event.transaction_id = journal.transaction_id
      WHERE journal.namespace = ${ns} AND journal.commit_seq IS NOT NULL AND event.queue = ${queue}
      ORDER BY journal.commit_seq DESC, event.id DESC
      LIMIT ${boundedLimit}
    `;
  } else if (cursor.ts !== null) {
    rows = await ctx.sql<JournalEventRow[]>`
      WITH anchor AS (
        SELECT j.commit_seq, e.id FROM bunqueue_event_commits AS j
        JOIN bunqueue_events AS e
          ON e.namespace = j.namespace AND e.transaction_id = j.transaction_id
        WHERE j.namespace = ${ns} AND j.commit_seq IS NOT NULL
          AND e.queue = ${queue} AND e.id = ${cursor.seq} AND e.occurred_at = ${cursor.ts}
        LIMIT 1
      )
      SELECT event.id, event.queue, event.event_type, event.job_id,
             event.occurred_at, event.payload, journal.commit_seq
      FROM bunqueue_event_commits AS journal
      JOIN bunqueue_events AS event
        ON event.namespace = journal.namespace AND event.transaction_id = journal.transaction_id
      LEFT JOIN anchor ON TRUE
      WHERE journal.namespace = ${ns} AND journal.commit_seq IS NOT NULL AND event.queue = ${queue}
        AND (
          (anchor.commit_seq IS NOT NULL AND (journal.commit_seq, event.id) > (anchor.commit_seq, anchor.id))
          OR (anchor.commit_seq IS NULL AND (event.occurred_at, event.id) > (${cursor.ts}::bigint, ${cursor.seq}::bigint))
        )
      ORDER BY journal.commit_seq DESC, event.id DESC
      LIMIT ${boundedLimit}
    `;
  } else {
    rows = await ctx.sql<JournalEventRow[]>`
      WITH anchor AS (
        SELECT j.commit_seq, e.id FROM bunqueue_event_commits AS j
        JOIN bunqueue_events AS e
          ON e.namespace = j.namespace AND e.transaction_id = j.transaction_id
        WHERE j.namespace = ${ns} AND j.commit_seq IS NOT NULL
          AND e.queue = ${queue} AND e.id = ${cursor.seq}
        LIMIT 1
      )
      SELECT event.id, event.queue, event.event_type, event.job_id,
             event.occurred_at, event.payload, journal.commit_seq
      FROM bunqueue_event_commits AS journal
      JOIN bunqueue_events AS event
        ON event.namespace = journal.namespace AND event.transaction_id = journal.transaction_id
      LEFT JOIN anchor ON TRUE
      WHERE journal.namespace = ${ns} AND journal.commit_seq IS NOT NULL AND event.queue = ${queue}
        AND (
          (anchor.commit_seq IS NOT NULL AND (journal.commit_seq, event.id) > (anchor.commit_seq, anchor.id))
          OR (anchor.commit_seq IS NULL AND event.id > ${cursor.seq}::bigint)
        )
      ORDER BY journal.commit_seq DESC, event.id DESC
      LIMIT ${boundedLimit}
    `;
  }
  const out: PostgresReplayedQueueEvent[] = [];
  for (let i = rows.length - 1; i >= 0; i--) {
    const mapped = toReplayedQueueEvent(decodePostgresEvent(rows[i]));
    if (mapped) out.push(mapped);
  }
  return out;
}
