/**
 * O(1) set-based SQL bulk delivery CTE for PostgreSQL v31 HA Relay publish.
 *
 * Replaces the per-node INSERT + WITH overflow + UPDATE + pg_notify loop (2N + 1 RTTs)
 * with a single statement regardless of matched node count:
 * - Inserts all inbox rows for locked target nodes in one pass (`ins`).
 * - Exploits the exact `seq <= max_len` invariant: because `seq` starts at 1 and increments
 *   by 1 per publish on a `FOR UPDATE`-locked node row, overflow is mathematically impossible
 *   while `t.seq <= t.max_len`, avoiding inbox trim scans completely until a node can exceed cap.
 * - When `t.seq > t.max_len`, trims pre-existing rows using a backward index-only `LATERAL`
 *   scan with `OFFSET (t.max_len - 1)` (under PostgreSQL CTE snapshot visibility, `overflow`
 *   sees pre-existing rows without `ins`, so keeping `max_len - 1` existing + 1 inserted
 *   leaves at most `max_len` rows and counts exact `dropped` increments).
 * - Updates `next_seq` and `dropped` for all matched nodes and emits `pg_notify` in the same RTT.
 */

import type { TransactionSQL } from 'bun';
import { POSTGRES_RELAY_CHANNEL } from './relaySchema';

export interface PostgresRelayDeliveryTarget {
  readonly nodeId: string;
  readonly seq: number;
  readonly maxLen: number;
  readonly endpointIds: readonly string[];
}

export interface PostgresRelayBulkPublishParams {
  readonly ns: string;
  readonly relayNs: string;
  readonly mid: string;
  readonly topic: string;
  readonly data: string;
  readonly nowMs: number;
  readonly targets: readonly PostgresRelayDeliveryTarget[];
  readonly notifyPayload: string;
}

export async function executePostgresRelayBulkPublish(
  tx: TransactionSQL,
  params: PostgresRelayBulkPublishParams
): Promise<void> {
  const { ns, relayNs, mid, topic, data, nowMs, targets, notifyPayload } = params;
  if (targets.length === 0) return;

  const nodeIds = tx.array(
    targets.map((t) => t.nodeId),
    'TEXT'
  );
  const seqs = tx.array(
    targets.map((t) => t.seq),
    'BIGINT'
  );
  const maxLens = tx.array(
    targets.map((t) => t.maxLen),
    'INTEGER'
  );
  const endpointIdsJson = tx.array(
    targets.map((t) => JSON.stringify(t.endpointIds)),
    'TEXT'
  );

  await tx`
    WITH targets AS (
      SELECT
        u.node_id,
        u.seq,
        u.max_len,
        ARRAY(SELECT jsonb_array_elements_text(u.endpoint_ids_json::jsonb)) AS endpoint_ids
      FROM unnest(${nodeIds}, ${seqs}, ${maxLens}, ${endpointIdsJson})
        AS u(node_id, seq, max_len, endpoint_ids_json)
    ),
    ins AS (
      INSERT INTO bunqueue_relay_inbox (
        namespace, relay_namespace, node_id, seq, mid, topic, data, ts, endpoint_ids
      )
      SELECT ${ns}, ${relayNs}, t.node_id, t.seq, ${mid}, ${topic}, ${data}, ${nowMs}, t.endpoint_ids
      FROM targets AS t
      RETURNING node_id
    ),
    overflow AS MATERIALIZED (
      SELECT t.node_id, o.seq, o.row_ctid
      FROM targets AS t
      CROSS JOIN LATERAL (
        SELECT i.seq, i.ctid AS row_ctid
        FROM bunqueue_relay_inbox AS i
        WHERE i.namespace = ${ns}
          AND i.relay_namespace = ${relayNs}
          AND i.node_id = t.node_id
        ORDER BY i.seq DESC
        OFFSET (t.max_len - 1)
      ) AS o
      WHERE t.seq > t.max_len
    ),
    deleted AS (
      DELETE FROM bunqueue_relay_inbox AS i
      USING overflow AS ov
      WHERE i.ctid = ov.row_ctid
        AND i.namespace = ${ns}
        AND i.relay_namespace = ${relayNs}
        AND i.node_id = ov.node_id
        AND i.seq = ov.seq
      RETURNING i.node_id
    ),
    drop_counts AS (
      SELECT node_id, COUNT(*)::bigint AS dropped_delta
      FROM deleted
      GROUP BY node_id
    ),
    updated_nodes AS (
      UPDATE bunqueue_relay_nodes AS n
      SET next_seq = t.seq + 1,
          dropped = n.dropped + COALESCE(d.dropped_delta, 0)
      FROM targets AS t
      LEFT JOIN drop_counts AS d ON d.node_id = t.node_id
      WHERE n.namespace = ${ns}
        AND n.relay_namespace = ${relayNs}
        AND n.node_id = t.node_id
      RETURNING n.node_id
    )
    SELECT
      (SELECT COUNT(*) FROM ins) AS inserted_count,
      (SELECT COUNT(*) FROM updated_nodes) AS updated_count,
      pg_notify(${POSTGRES_RELAY_CHANNEL}, ${notifyPayload}) AS notified
  `;
}
