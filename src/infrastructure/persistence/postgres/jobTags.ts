import type { TransactionSQL } from 'bun';
import type { Job } from '../../../domain/types/job';
import { decodePostgresValue } from './codec';

const BACKFILL_BATCH_SIZE = 1000;

export function postgresJobTags(job: Pick<Job, 'tags'>): string[] {
  if (!Array.isArray(job.tags) || job.tags.length === 0) return [];
  const tags: string[] = [];
  for (const tag of job.tags) {
    if (typeof tag === 'string' && tag.length > 0 && !tag.includes('\0') && !tags.includes(tag)) {
      tags.push(tag);
    }
  }
  return tags;
}

interface TagBackfillRow {
  namespace: string;
  id: string;
  payload: Uint8Array;
}

/**
 * Backfill `bunqueue_jobs.tags` from MessagePack `payload` for pre-existing live jobs
 * upgraded from schema v25 or repaired after column drift. Uses keyset pagination so
 * large upgrades stay bounded in memory.
 */
export async function backfillPostgresJobTags(tx: TransactionSQL): Promise<void> {
  let lastNamespace = '';
  let lastId = '';
  let hasCursor = false;
  while (true) {
    const rows = hasCursor
      ? await tx<TagBackfillRow[]>`
          SELECT namespace, id, payload
          FROM bunqueue_jobs
          WHERE state IN ('waiting', 'prioritized', 'delayed', 'waiting-children', 'active', 'failed')
            AND cardinality(tags) = 0
            AND (namespace, id) > (${lastNamespace}, ${lastId})
          ORDER BY namespace, id
          LIMIT ${BACKFILL_BATCH_SIZE}
        `
      : await tx<TagBackfillRow[]>`
          SELECT namespace, id, payload
          FROM bunqueue_jobs
          WHERE state IN ('waiting', 'prioritized', 'delayed', 'waiting-children', 'active', 'failed')
            AND cardinality(tags) = 0
          ORDER BY namespace, id
          LIMIT ${BACKFILL_BATCH_SIZE}
        `;
    if (rows.length === 0) return;

    const namespaces: string[] = [];
    const ids: string[] = [];
    const tagsJson: string[] = [];
    for (const row of rows) {
      const decoded = decodePostgresValue<unknown>(
        row.payload,
        null,
        `postgresTagsBackfill:${row.id}`
      );
      const rawTags =
        decoded !== null && typeof decoded === 'object'
          ? (decoded as { tags?: unknown }).tags
          : undefined;
      const tags = postgresJobTags({ tags: rawTags as string[] });
      if (tags.length > 0) {
        namespaces.push(row.namespace);
        ids.push(row.id);
        tagsJson.push(JSON.stringify(tags));
      }
    }

    if (ids.length > 0) {
      await tx`
        UPDATE bunqueue_jobs AS job
        SET tags = ARRAY(SELECT jsonb_array_elements_text(batch.tags_json::jsonb))
        FROM unnest(
          ${tx.array(namespaces, 'TEXT')},
          ${tx.array(ids, 'TEXT')},
          ${tx.array(tagsJson, 'TEXT')}
        ) AS batch(namespace, id, tags_json)
        WHERE job.namespace = batch.namespace AND job.id = batch.id
      `;
    }

    if (rows.length < BACKFILL_BATCH_SIZE) return;
    const last = rows[rows.length - 1];
    lastNamespace = last.namespace;
    lastId = last.id;
    hasCursor = true;
  }
}
