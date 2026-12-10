/** PostgreSQL persistence operations for incremental per-job streaming. */

import type { JobId } from '../../../domain/types/job';
import {
  MAX_STREAM_BYTES_PER_JOB,
  MAX_STREAM_CHUNKS_PER_JOB,
  assertStreamChunkData,
  normalizeStreamEvent,
  normalizeStreamToken,
  type JobStreamReceipt,
} from '../../../domain/types/jobStream';
import { LRUMap } from '../../../shared/lruMap';
import { encodePostgresValue } from './codec';
import type { PostgresContext } from './context';
import { POSTGRES_JOB_STREAM_CHANNEL } from './jobStreamSchema';
import { runPostgresTransactionWithRetry } from './transactionRetry';

export { getPostgresJobStream, pruneExpiredPostgresJobStreams } from './jobStreamQueries';

const MAX_CACHED_STREAM_BUDGETS = 4_096;
const MAX_STREAM_APPEND_ATTEMPTS = 5;

interface StreamBudgetEntry {
  readonly lastSeq: number;
  readonly upperBoundBytes: number;
}

const streamBudgets = new WeakMap<PostgresContext, LRUMap<string, StreamBudgetEntry>>();

function getStreamBudgets(ctx: PostgresContext): LRUMap<string, StreamBudgetEntry> {
  let cache = streamBudgets.get(ctx);
  if (!cache) {
    cache = new LRUMap<string, StreamBudgetEntry>(MAX_CACHED_STREAM_BUDGETS);
    streamBudgets.set(ctx, cache);
  }
  return cache;
}

function updateStreamBudgetCache(
  cache: LRUMap<string, StreamBudgetEntry>,
  cacheKey: string,
  seq: number,
  exactBytes: number | null,
  expectedSeq: number,
  canSkipByteTrim: boolean,
  predictedBytes: number
): void {
  const prev = cache.get(cacheKey);
  if (prev && seq < prev.lastSeq) return;
  if (exactBytes !== null) {
    cache.set(cacheKey, { lastSeq: seq, upperBoundBytes: exactBytes });
  } else if (seq === expectedSeq && canSkipByteTrim) {
    cache.set(cacheKey, { lastSeq: seq, upperBoundBytes: predictedBytes });
  } else {
    cache.delete(cacheKey);
  }
}

export async function appendPostgresJobStreamChunk(
  ctx: PostgresContext,
  id: JobId,
  data: unknown,
  event?: string,
  token?: string
): Promise<JobStreamReceipt> {
  const normalizedEvent = normalizeStreamEvent(event);
  assertStreamChunkData(data);
  const normalizedToken = normalizeStreamToken(token);
  const encodedPayload = encodePostgresValue(data);
  const payloadBytes = encodedPayload.byteLength;
  const namespace = ctx.config.namespace;
  const jobKey = String(id);
  const cache = getStreamBudgets(ctx);
  const cacheKey = `${namespace}\0${jobKey}`;

  const committed = await runPostgresTransactionWithRetry(
    ctx,
    async (tx) => {
      const [locked] = await tx<
        Array<{
          state: string;
          lease_token: string | null;
          lease_until: number | string | bigint | null;
          now_ms: number | string | bigint;
        }>
      >`
        WITH locked AS MATERIALIZED (
          SELECT state, lease_token, lease_until
          FROM bunqueue_jobs
          WHERE namespace = ${namespace} AND id = ${jobKey}
          FOR UPDATE
        )
        SELECT
          locked.state,
          locked.lease_token,
          locked.lease_until,
          floor(extract(epoch from clock_timestamp()) * 1000)::bigint AS now_ms
        FROM locked
      `;
      if (!locked || locked.state !== 'active') {
        cache.delete(cacheKey);
        throw new Error('Job not found or not active');
      }
      const nowMs = Number(locked.now_ms);
      if (normalizedToken !== undefined) {
        if (locked.lease_token !== normalizedToken || Number(locked.lease_until ?? 0) <= nowMs) {
          throw new Error('Invalid or expired lock token');
        }
      } else if (locked.lease_token !== null && Number(locked.lease_until ?? 0) <= nowMs) {
        throw new Error('Invalid or expired lock token');
      }

      const cached = cache.get(cacheKey);
      const expectedSeq = cached ? cached.lastSeq + 1 : 1;
      const predictedBytes = (cached?.upperBoundBytes ?? 0) + payloadBytes;
      const canSkipByteTrim = predictedBytes <= MAX_STREAM_BYTES_PER_JOB;

      const [result] = await tx<
        Array<{
          seq: number | string | bigint;
          created_at: number | string | bigint;
          exact_bytes: number | string | bigint | null;
        }>
      >`
        WITH next_seq AS (
          SELECT COALESCE((
            SELECT seq
            FROM bunqueue_job_streams
            WHERE namespace = ${namespace} AND job_id = ${jobKey}
            ORDER BY seq DESC
            LIMIT 1
          ), 0) + 1 AS seq
        ),
        inserted AS (
          INSERT INTO bunqueue_job_streams (namespace, job_id, seq, event, payload, created_at)
          SELECT ${namespace}, ${jobKey}, next_seq.seq, ${normalizedEvent}, ${encodedPayload}, ${nowMs}
          FROM next_seq
          RETURNING seq, created_at
        ),
        trimmed_count AS (
          DELETE FROM bunqueue_job_streams
          WHERE namespace = ${namespace} AND job_id = ${jobKey}
            AND (SELECT seq FROM inserted) > ${MAX_STREAM_CHUNKS_PER_JOB}
            AND seq <= (SELECT seq - ${MAX_STREAM_CHUNKS_PER_JOB} FROM inserted)
          RETURNING seq
        ),
        need_byte_trim AS (
          SELECT seq
          FROM inserted
          WHERE NOT (${canSkipByteTrim}::boolean AND seq = ${expectedSeq}::bigint)
        ),
        ranked_existing AS (
          SELECT
            s.seq,
            SUM(octet_length(s.payload)) OVER (ORDER BY s.seq DESC) + ${payloadBytes}::bigint AS cumulative_bytes
          FROM bunqueue_job_streams AS s
          WHERE EXISTS (SELECT 1 FROM need_byte_trim)
            AND s.namespace = ${namespace} AND s.job_id = ${jobKey}
            AND s.seq > GREATEST(0, (SELECT seq - ${MAX_STREAM_CHUNKS_PER_JOB} FROM inserted))
        ),
        trimmed_bytes AS (
          DELETE FROM bunqueue_job_streams
          WHERE namespace = ${namespace} AND job_id = ${jobKey}
            AND EXISTS (SELECT 1 FROM need_byte_trim)
            AND seq IN (
              SELECT seq FROM ranked_existing WHERE cumulative_bytes > ${MAX_STREAM_BYTES_PER_JOB}
            )
          RETURNING seq
        ),
        notified AS (
          SELECT pg_notify(
            ${POSTGRES_JOB_STREAM_CHANNEL},
            json_build_object(
              'namespace', ${namespace}::text,
              'jobId', ${jobKey}::text,
              'seq', inserted.seq
            )::text
          ) AS sent
          FROM inserted
        )
        SELECT
          (SELECT seq FROM inserted) AS seq,
          (SELECT created_at FROM inserted) AS created_at,
          CASE
            WHEN EXISTS (SELECT 1 FROM need_byte_trim) THEN COALESCE(
              (SELECT MAX(cumulative_bytes) FROM ranked_existing
               WHERE cumulative_bytes <= ${MAX_STREAM_BYTES_PER_JOB}),
              ${payloadBytes}::bigint
            )
            ELSE NULL
          END AS exact_bytes,
          (SELECT COUNT(*) FROM trimmed_count) AS count_trimmed,
          (SELECT COUNT(*) FROM trimmed_bytes) AS bytes_trimmed,
          (SELECT sent IS NOT NULL FROM notified) AS notified
      `;

      return {
        seq: Number(result.seq),
        timestamp: Number(result.created_at),
        exactBytes: result.exact_bytes === null ? null : Number(result.exact_bytes),
        expectedSeq,
        canSkipByteTrim,
        predictedBytes,
      };
    },
    { maxAttempts: MAX_STREAM_APPEND_ATTEMPTS }
  );

  updateStreamBudgetCache(
    cache,
    cacheKey,
    committed.seq,
    committed.exactBytes,
    committed.expectedSeq,
    committed.canSkipByteTrim,
    committed.predictedBytes
  );
  return { seq: committed.seq, event: normalizedEvent, timestamp: committed.timestamp };
}
