/** Notify sizing, authoritative hub batch reads, and idle-safe periodic sweep for PG Relay. */

import type * as Relay from '../../../domain/types/relay';
import * as m from '../../../domain/relay/topicMatcher';
import type { PostgresContext } from './context';
import { runPostgresTransactionWithRetry } from './transactionRetry';

type Num = string | number;
const MAX_NOTIFY_NODES = 200;
const MAX_NOTIFY_BYTES = 7_500;
const SWEEP_BATCH_LIMIT = 500;

export interface PostgresRelayInboxBatch {
  readonly nodeExists: boolean;
  readonly backlog: number;
  readonly dropped: number;
  readonly entries: Relay.RelayInboxEntry[];
}

export function buildRelayNotifyPayload(
  namespace: string,
  relayNamespace: string,
  deliveredNodes: readonly string[],
  mid: string
): string {
  if (deliveredNodes.length <= MAX_NOTIFY_NODES) {
    const targeted = JSON.stringify({ namespace, relayNamespace, nodeIds: deliveredNodes, mid });
    if (Buffer.byteLength(targeted, 'utf8') <= MAX_NOTIFY_BYTES) return targeted;
  }
  const nsBroadcast = JSON.stringify({ namespace, relayNamespace, broadcast: true, mid });
  if (Buffer.byteLength(nsBroadcast, 'utf8') <= MAX_NOTIFY_BYTES) return nsBroadcast;
  const clusterBroadcast = JSON.stringify({ namespace, broadcast: true });
  if (Buffer.byteLength(clusterBroadcast, 'utf8') <= MAX_NOTIFY_BYTES) return clusterBroadcast;
  return '{"broadcast":true}';
}

export async function readPostgresRelayInboxBatch(
  ctx: PostgresContext,
  relayNs: string,
  nodeId: string,
  afterSeq = 0,
  limit = 500
): Promise<PostgresRelayInboxBatch> {
  m.validateRelayId(relayNs, 'namespace');
  m.validateRelayId(nodeId, 'nodeId');
  m.validateNonNegativeInt(afterSeq, 'afterSeq');
  m.validatePositiveInt(limit, 'limit');

  const rows = await ctx.sql<
    Array<{
      node_backlog: Num;
      node_dropped: Num;
      seq: Num | null;
      mid: string | null;
      topic: string | null;
      data: string | null;
      ts: Num | null;
      endpoint_ids: string[] | null;
    }>
  >`
    SELECT
      n.dropped AS node_dropped,
      (SELECT COUNT(*)::bigint FROM bunqueue_relay_inbox AS cnt
       WHERE cnt.namespace = n.namespace AND cnt.relay_namespace = n.relay_namespace
         AND cnt.node_id = n.node_id) AS node_backlog,
      i.seq, i.mid, i.topic, i.data, i.ts, i.endpoint_ids
    FROM bunqueue_relay_nodes AS n
    LEFT JOIN LATERAL (
      SELECT seq, mid, topic, data, ts, endpoint_ids
      FROM bunqueue_relay_inbox
      WHERE namespace = n.namespace AND relay_namespace = n.relay_namespace
        AND node_id = n.node_id AND seq > ${afterSeq}
      ORDER BY seq ASC
      LIMIT ${limit}
    ) AS i ON TRUE
    WHERE n.namespace = ${ctx.config.namespace}
      AND n.relay_namespace = ${relayNs}
      AND n.node_id = ${nodeId}
    ORDER BY i.seq ASC NULLS LAST
  `;

  if (rows.length === 0) {
    return { nodeExists: false, backlog: 0, dropped: 0, entries: [] };
  }

  const entries: Relay.RelayInboxEntry[] = [];
  for (const r of rows) {
    if (r.seq === null) continue;
    entries.push({
      seq: Number(r.seq),
      mid: r.mid!,
      topic: r.topic!,
      data: r.data!,
      ts: Number(r.ts!),
      endpointIds: Array.isArray(r.endpoint_ids) ? [...r.endpoint_ids] : [],
    });
  }
  return {
    nodeExists: true,
    backlog: Number(rows[0].node_backlog),
    dropped: Number(rows[0].node_dropped),
    entries,
  };
}

/** Idle-safe cross-namespace sweep of expired Relay nodes and retained entries (0 tx when idle). */
export async function sweepAllPostgresRelayExpiredNodes(ctx: PostgresContext): Promise<number> {
  const ns = ctx.config.namespace;
  const [probe] = await ctx.sql<Array<{ has_nodes: boolean; has_retained: boolean }>>`
    WITH clock AS (SELECT floor(extract(epoch from clock_timestamp()) * 1000)::bigint AS now_ms)
    SELECT
      EXISTS(
        SELECT 1 FROM bunqueue_relay_nodes
        WHERE namespace = ${ns} AND lease_until <= (SELECT now_ms FROM clock)
      ) AS has_nodes,
      EXISTS(
        SELECT 1 FROM bunqueue_relay_retained
        WHERE namespace = ${ns} AND expires_at <= (SELECT now_ms FROM clock)
      ) AS has_retained
  `;
  if (!probe?.has_nodes && !probe?.has_retained) return 0;

  return await runPostgresTransactionWithRetry(ctx, async (tx) => {
    const [clock] = await tx<Array<{ now_ms: Num }>>`
      SELECT floor(extract(epoch from clock_timestamp()) * 1000)::bigint AS now_ms
    `;
    const nowMs = Number(clock.now_ms);
    let swept = 0;

    if (probe.has_nodes) {
      const expired = await tx<Array<{ relay_namespace: string; node_id: string }>>`
        SELECT relay_namespace, node_id
        FROM bunqueue_relay_nodes
        WHERE namespace = ${ns} AND lease_until <= ${nowMs}
        ORDER BY relay_namespace COLLATE "C" ASC, node_id COLLATE "C" ASC
        LIMIT ${SWEEP_BATCH_LIMIT}
        FOR UPDATE SKIP LOCKED
      `;
      if (expired.length > 0) {
        const relayNamespaces = tx.array(
          expired.map((r) => r.relay_namespace),
          'TEXT'
        );
        const nodeIds = tx.array(
          expired.map((r) => r.node_id),
          'TEXT'
        );
        await tx`
          DELETE FROM bunqueue_relay_subscriptions AS s
          USING unnest(${relayNamespaces}, ${nodeIds}) AS t(relay_namespace, node_id)
          WHERE s.namespace = ${ns}
            AND s.relay_namespace = t.relay_namespace
            AND s.node_id = t.node_id
        `;
        await tx`
          DELETE FROM bunqueue_relay_inbox AS i
          USING unnest(${relayNamespaces}, ${nodeIds}) AS t(relay_namespace, node_id)
          WHERE i.namespace = ${ns}
            AND i.relay_namespace = t.relay_namespace
            AND i.node_id = t.node_id
        `;
        await tx`
          DELETE FROM bunqueue_relay_nodes AS n
          USING unnest(${relayNamespaces}, ${nodeIds}) AS t(relay_namespace, node_id)
          WHERE n.namespace = ${ns}
            AND n.relay_namespace = t.relay_namespace
            AND n.node_id = t.node_id
        `;
        swept += expired.length;
      }
    }

    if (probe.has_retained) {
      const retained = await tx<Array<{ topic: string }>>`
        DELETE FROM bunqueue_relay_retained
        WHERE namespace = ${ns} AND expires_at <= ${nowMs}
        RETURNING topic
      `;
      swept += retained.length;
    }

    return swept;
  });
}

export async function unregisterPostgresRelayNode(
  ctx: PostgresContext,
  relayNs: string,
  nodeId: string
): Promise<boolean> {
  m.validateRelayId(relayNs, 'namespace');
  m.validateRelayId(nodeId, 'nodeId');
  const ns = ctx.config.namespace;
  return await runPostgresTransactionWithRetry(ctx, async (tx) => {
    const [locked] = await tx<Array<{ node_id: string }>>`
      SELECT node_id FROM bunqueue_relay_nodes
      WHERE namespace = ${ns} AND relay_namespace = ${relayNs} AND node_id = ${nodeId}
      FOR UPDATE
    `;
    if (!locked) return false;
    await tx`
      DELETE FROM bunqueue_relay_subscriptions
      WHERE namespace = ${ns} AND relay_namespace = ${relayNs} AND node_id = ${nodeId}
    `;
    await tx`
      DELETE FROM bunqueue_relay_inbox
      WHERE namespace = ${ns} AND relay_namespace = ${relayNs} AND node_id = ${nodeId}
    `;
    await tx`
      DELETE FROM bunqueue_relay_nodes
      WHERE namespace = ${ns} AND relay_namespace = ${relayNs} AND node_id = ${nodeId}
    `;
    return true;
  });
}
