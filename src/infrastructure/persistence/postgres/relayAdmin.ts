/** Admin queries and inbox/retained helpers for PostgreSQL v31 native Relay. */

import type * as Relay from '../../../domain/types/relay';
import * as m from '../../../domain/relay/topicMatcher';
import type { PostgresContext } from './context';

export { unregisterPostgresRelayNode } from './relayMaintenance';

type Num = string | number;
interface NodeAdminRow {
  node_id: string;
  info: string;
  registered_at: Num;
  lease_until: Num;
  last_heartbeat: Num | null;
  dropped: Num;
  backlog: Num;
  subscriptions: Num;
  now_ms: Num;
}
function validateIds(relayNs: string, nodeId?: string, endpointId?: string): void {
  m.validateRelayId(relayNs, 'namespace');
  if (nodeId !== undefined) m.validateRelayId(nodeId, 'nodeId');
  if (endpointId !== undefined) m.validateRelayId(endpointId, 'endpointId');
}
function validateSlice(start: number, end: number): void {
  m.validateSafeInt(start, 'start');
  m.validateSafeInt(end, 'end');
}

function parseNodeInfo(raw: string): Relay.RelayNodeInfo {
  try {
    return JSON.parse(raw) as Relay.RelayNodeInfo;
  } catch {
    return {};
  }
}

export async function getPostgresRelayCounts(ctx: PostgresContext, relayNs: string) {
  validateIds(relayNs);
  const ns = ctx.config.namespace;
  const [row] = await ctx.sql<
    Array<{ nodes: Num; subscriptions: Num; patterns: Num; retained: Num }>
  >`
    WITH clock AS (SELECT floor(extract(epoch from clock_timestamp()) * 1000)::bigint AS now_ms)
    SELECT
      (SELECT COUNT(*) FROM bunqueue_relay_nodes
       WHERE namespace = ${ns} AND relay_namespace = ${relayNs}) AS nodes,
      (SELECT COUNT(*) FROM bunqueue_relay_subscriptions
       WHERE namespace = ${ns} AND relay_namespace = ${relayNs}) AS subscriptions,
      (SELECT COUNT(DISTINCT pattern) FROM bunqueue_relay_subscriptions
       WHERE namespace = ${ns} AND relay_namespace = ${relayNs}) AS patterns,
      (SELECT COUNT(*) FROM bunqueue_relay_retained
       WHERE namespace = ${ns} AND relay_namespace = ${relayNs}
         AND expires_at > (SELECT now_ms FROM clock)) AS retained
  `;
  return {
    nodes: Number(row?.nodes ?? 0),
    subscriptions: Number(row?.subscriptions ?? 0),
    patterns: Number(row?.patterns ?? 0),
    retained: Number(row?.retained ?? 0),
  };
}

export async function getPostgresRelayNodes(
  ctx: PostgresContext,
  relayNs: string,
  start = 0,
  end = -1
): Promise<Relay.RelayNodeState[]> {
  validateIds(relayNs);
  validateSlice(start, end);
  const ns = ctx.config.namespace;
  const rows = await ctx.sql<NodeAdminRow[]>`
    WITH clock AS (SELECT floor(extract(epoch from clock_timestamp()) * 1000)::bigint AS now_ms),
    inbox_counts AS (
      SELECT node_id, COUNT(*)::bigint AS backlog FROM bunqueue_relay_inbox
      WHERE namespace = ${ns} AND relay_namespace = ${relayNs} GROUP BY node_id
    ),
    sub_counts AS (
      SELECT node_id, COUNT(*)::bigint AS subscriptions FROM bunqueue_relay_subscriptions
      WHERE namespace = ${ns} AND relay_namespace = ${relayNs} GROUP BY node_id
    )
    SELECT n.node_id, n.info, n.registered_at, n.lease_until, n.last_heartbeat, n.dropped,
           COALESCE(i.backlog, 0) AS backlog, COALESCE(s.subscriptions, 0) AS subscriptions,
           clock.now_ms
    FROM bunqueue_relay_nodes AS n
    CROSS JOIN clock
    LEFT JOIN inbox_counts AS i ON i.node_id = n.node_id
    LEFT JOIN sub_counts AS s ON s.node_id = n.node_id
    WHERE n.namespace = ${ns} AND n.relay_namespace = ${relayNs}
    ORDER BY n.registered_at ASC, n.node_id COLLATE "C" ASC
  `;
  return m.sliceInclusive(rows, start, end).map((row) => {
    const leaseUntil = Number(row.lease_until);
    const state: Relay.RelayNodeState = {
      id: row.node_id,
      info: parseNodeInfo(row.info),
      registeredAt: Number(row.registered_at),
      leaseUntil,
      backlog: Number(row.backlog),
      dropped: Number(row.dropped),
      subscriptions: Number(row.subscriptions),
    };
    if (row.last_heartbeat !== null && leaseUntil > Number(row.now_ms)) {
      state.lastHeartbeat = Number(row.last_heartbeat);
    }
    return state;
  });
}

export async function getPostgresRelaySubscriptions(
  ctx: PostgresContext,
  relayNs: string,
  filter?: Relay.RelaySubscriptionFilter,
  start = 0,
  end = -1
): Promise<Relay.RelaySubscriptionState[]> {
  validateIds(relayNs);
  validateSlice(start, end);
  const ns = ctx.config.namespace;
  const byNode = filter && 'nodeId' in filter ? filter.nodeId : null;
  const byPattern = filter && 'pattern' in filter ? filter.pattern : null;
  const rows =
    byPattern !== null
      ? await ctx.sql<Array<{ node_id: string; endpoint_id: string; pattern: string }>>`
          SELECT node_id, endpoint_id, pattern FROM bunqueue_relay_subscriptions
          WHERE namespace = ${ns} AND relay_namespace = ${relayNs} AND pattern = ${byPattern}
          ORDER BY pattern COLLATE "C" ASC, node_id COLLATE "C" ASC, endpoint_id COLLATE "C" ASC
        `
      : await ctx.sql<Array<{ node_id: string; endpoint_id: string; pattern: string }>>`
          SELECT node_id, endpoint_id, pattern FROM bunqueue_relay_subscriptions
          WHERE namespace = ${ns} AND relay_namespace = ${relayNs}
            AND (${byNode}::text IS NULL OR node_id = ${byNode})
          ORDER BY node_id COLLATE "C" ASC, endpoint_id COLLATE "C" ASC, pattern COLLATE "C" ASC
        `;
  return m.sliceInclusive(rows, start, end).map((row) => ({
    nodeId: row.node_id,
    endpointId: row.endpoint_id,
    pattern: row.pattern,
  }));
}

export async function getPostgresRelayPatterns(
  ctx: PostgresContext,
  relayNs: string,
  start = 0,
  end = -1
): Promise<Relay.RelayPatternState[]> {
  validateIds(relayNs);
  validateSlice(start, end);
  const rows = await ctx.sql<Array<{ pattern: string; subscriptions: Num }>>`
    SELECT pattern, COUNT(*)::bigint AS subscriptions
    FROM bunqueue_relay_subscriptions
    WHERE namespace = ${ctx.config.namespace} AND relay_namespace = ${relayNs}
    GROUP BY pattern ORDER BY pattern COLLATE "C" ASC
  `;
  return m.sliceInclusive(rows, start, end).map((r) => ({
    pattern: r.pattern,
    subscriptions: Number(r.subscriptions),
  }));
}

export async function getPostgresRelayRetained(
  ctx: PostgresContext,
  relayNs: string,
  start = 0,
  end = -1
): Promise<Relay.RelayRetainedState[]> {
  validateIds(relayNs);
  validateSlice(start, end);
  const rows = await ctx.sql<
    Array<{ topic: string; mid: string; ts: Num; expires_at: Num; data: string }>
  >`
    SELECT topic, mid, ts, expires_at, data FROM bunqueue_relay_retained
    WHERE namespace = ${ctx.config.namespace} AND relay_namespace = ${relayNs}
      AND expires_at > floor(extract(epoch from clock_timestamp()) * 1000)::bigint
    ORDER BY expires_at ASC, topic COLLATE "C" ASC
  `;
  return m.sliceInclusive(rows, start, end).map((r) => ({
    topic: r.topic,
    mid: r.mid,
    ts: Number(r.ts),
    expiresAt: Number(r.expires_at),
    data: r.data,
  }));
}

export async function readPostgresRelayInbox(
  ctx: PostgresContext,
  relayNs: string,
  nodeId: string,
  afterSeq = 0,
  limit = 1000
): Promise<Relay.RelayInboxEntry[]> {
  validateIds(relayNs, nodeId);
  m.validateNonNegativeInt(afterSeq, 'afterSeq');
  m.validatePositiveInt(limit, 'limit');
  const rows = await ctx.sql<
    Array<{ seq: Num; mid: string; topic: string; data: string; ts: Num; endpoint_ids: string[] }>
  >`
    SELECT seq, mid, topic, data, ts, endpoint_ids FROM bunqueue_relay_inbox
    WHERE namespace = ${ctx.config.namespace} AND relay_namespace = ${relayNs}
      AND node_id = ${nodeId} AND seq > ${afterSeq}
    ORDER BY seq ASC LIMIT ${limit}
  `;
  return rows.map((r) => ({
    seq: Number(r.seq),
    mid: r.mid,
    topic: r.topic,
    data: r.data,
    ts: Number(r.ts),
    endpointIds: Array.isArray(r.endpoint_ids) ? [...r.endpoint_ids] : [],
  }));
}

export async function ackPostgresRelayInbox(
  ctx: PostgresContext,
  relayNs: string,
  nodeId: string,
  upToSeq: number
): Promise<number> {
  validateIds(relayNs, nodeId);
  m.validateNonNegativeInt(upToSeq, 'upToSeq');
  const rows = await ctx.sql<Array<{ seq: Num }>>`
    DELETE FROM bunqueue_relay_inbox
    WHERE namespace = ${ctx.config.namespace} AND relay_namespace = ${relayNs}
      AND node_id = ${nodeId} AND seq <= ${upToSeq}
    RETURNING seq
  `;
  return rows.length;
}

export async function deletePostgresRelayRetained(
  ctx: PostgresContext,
  relayNs: string,
  topic: string
) {
  validateIds(relayNs);
  m.validateRelayTopic(topic);
  const [row] = await ctx.sql<Array<{ was_unexpired: boolean }>>`
    DELETE FROM bunqueue_relay_retained
    WHERE namespace = ${ctx.config.namespace} AND relay_namespace = ${relayNs} AND topic = ${topic}
    RETURNING (expires_at > floor(extract(epoch from clock_timestamp()) * 1000)::bigint) AS was_unexpired
  `;
  return Boolean(row?.was_unexpired);
}

export async function unsubscribePostgresRelay(
  ctx: PostgresContext,
  relayNs: string,
  nodeId: string,
  endpointId: string,
  pattern?: string
): Promise<number> {
  validateIds(relayNs, nodeId, endpointId);
  if (pattern !== undefined) m.validateRelayPattern(pattern);
  const rows = await ctx.sql<Array<{ pattern: string }>>`
    DELETE FROM bunqueue_relay_subscriptions
    WHERE namespace = ${ctx.config.namespace} AND relay_namespace = ${relayNs}
      AND node_id = ${nodeId} AND endpoint_id = ${endpointId}
      AND (${pattern ?? null}::text IS NULL OR pattern = ${pattern ?? null})
    RETURNING pattern
  `;
  return rows.length;
}

export async function getPostgresRelayNamespaces(ctx: PostgresContext): Promise<string[]> {
  const ns = ctx.config.namespace;
  const rows = await ctx.sql<Array<{ relay_namespace: string }>>`
    WITH clock AS (SELECT floor(extract(epoch from clock_timestamp()) * 1000)::bigint AS now_ms)
    SELECT relay_namespace FROM (
      SELECT DISTINCT relay_namespace FROM bunqueue_relay_nodes WHERE namespace = ${ns}
      UNION
      SELECT DISTINCT relay_namespace FROM bunqueue_relay_subscriptions WHERE namespace = ${ns}
      UNION
      SELECT DISTINCT relay_namespace FROM bunqueue_relay_retained
      WHERE namespace = ${ns} AND expires_at > (SELECT now_ms FROM clock)
    ) AS active
    ORDER BY relay_namespace COLLATE "C" ASC
  `;
  return rows.map((row) => row.relay_namespace);
}
