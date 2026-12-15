/** Transactional PostgreSQL v31 operations for HA native Relay. */

import { RelayError, RelayErrorCode } from '../../../domain/types/relay';
import type * as Relay from '../../../domain/types/relay';
import * as m from '../../../domain/relay/topicMatcher';
import type { PostgresContext } from './context';
import { buildRelayNotifyPayload } from './relayMaintenance';
import { POSTGRES_RELAY_CHANNEL } from './relaySchema';
import { runPostgresTransactionWithRetry } from './transactionRetry';

export {
  ackPostgresRelayInbox,
  deletePostgresRelayRetained,
  readPostgresRelayInbox,
  unregisterPostgresRelayNode,
  unsubscribePostgresRelay,
} from './relayAdmin';

export interface PostgresRelayPublishOpts {
  retainMs: number;
  maxSize: number;
  ts?: number;
}

type Num = string | number;

function formatMid(ts: number, seq: number): string {
  return `${String(ts).padStart(15, '0')}-${String(seq).padStart(12, '0')}`;
}

function validateIds(relayNamespace: string, nodeId?: string, endpointId?: string): void {
  m.validateRelayId(relayNamespace, 'namespace');
  if (nodeId !== undefined) m.validateRelayId(nodeId, 'nodeId');
  if (endpointId !== undefined) m.validateRelayId(endpointId, 'endpointId');
}

export async function registerPostgresRelayNode(
  ctx: PostgresContext,
  relayNs: string,
  nodeId: string,
  info: Relay.RelayNodeInfo,
  leaseMs: number,
  inboxMax: number
): Promise<Relay.RelayNodeState> {
  validateIds(relayNs, nodeId);
  m.validatePositiveInt(leaseMs, 'leaseDurationMs');
  m.validateInboxMaxLength(inboxMax);
  const ns = ctx.config.namespace;
  const infoJson = JSON.stringify(info);

  return await runPostgresTransactionWithRetry(ctx, async (tx) => {
    const [row] = await tx<Array<{ registered_at: Num; lease_until: Num }>>`
      WITH clock AS (SELECT floor(extract(epoch from clock_timestamp()) * 1000)::bigint AS now_ms)
      INSERT INTO bunqueue_relay_nodes (
        namespace, relay_namespace, node_id, info, registered_at, lease_until,
        last_heartbeat, inbox_max_length, dropped, next_seq
      )
      SELECT ${ns}, ${relayNs}, ${nodeId}, ${infoJson}, clock.now_ms,
             clock.now_ms + ${leaseMs}::bigint, NULL, ${inboxMax}, 0, 1
      FROM clock
      ON CONFLICT (namespace, relay_namespace, node_id) DO UPDATE SET
        info = EXCLUDED.info, registered_at = EXCLUDED.registered_at,
        lease_until = EXCLUDED.lease_until, last_heartbeat = NULL,
        inbox_max_length = EXCLUDED.inbox_max_length, dropped = 0, next_seq = 1
      RETURNING registered_at, lease_until
    `;
    await tx`
      DELETE FROM bunqueue_relay_subscriptions
      WHERE namespace = ${ns} AND relay_namespace = ${relayNs} AND node_id = ${nodeId}
    `;
    await tx`
      DELETE FROM bunqueue_relay_inbox
      WHERE namespace = ${ns} AND relay_namespace = ${relayNs} AND node_id = ${nodeId}
    `;
    return {
      id: nodeId,
      info: { ...info },
      registeredAt: Number(row.registered_at),
      leaseUntil: Number(row.lease_until),
      backlog: 0,
      dropped: 0,
      subscriptions: 0,
    };
  });
}

export async function heartbeatPostgresRelayNode(
  ctx: PostgresContext,
  relayNs: string,
  nodeId: string,
  leaseMs: number
): Promise<Relay.RelayHeartbeatResult> {
  validateIds(relayNs, nodeId);
  m.validatePositiveInt(leaseMs, 'leaseDurationMs');
  const ns = ctx.config.namespace;

  return await runPostgresTransactionWithRetry(ctx, async (tx) => {
    const [row] = await tx<Array<{ lease_until: Num; dropped: Num; backlog: Num }>>`
      WITH clock AS (SELECT floor(extract(epoch from clock_timestamp()) * 1000)::bigint AS now_ms),
      updated AS (
        UPDATE bunqueue_relay_nodes
        SET last_heartbeat = (SELECT now_ms FROM clock),
            lease_until = (SELECT now_ms FROM clock) + ${leaseMs}::bigint
        WHERE namespace = ${ns} AND relay_namespace = ${relayNs} AND node_id = ${nodeId}
        RETURNING lease_until, dropped
      )
      SELECT updated.lease_until, updated.dropped,
        (SELECT COUNT(*) FROM bunqueue_relay_inbox
         WHERE namespace = ${ns} AND relay_namespace = ${relayNs} AND node_id = ${nodeId}) AS backlog
      FROM updated
    `;
    if (!row) throw new RelayError(RelayErrorCode.NodeNotRegistered, `node "${nodeId}" missing`);
    return {
      backlog: Number(row.backlog),
      dropped: Number(row.dropped),
      leaseUntil: Number(row.lease_until),
    };
  });
}

export async function sweepPostgresRelayExpiredNodes(
  ctx: PostgresContext,
  relayNs: string
): Promise<string[]> {
  validateIds(relayNs);
  const ns = ctx.config.namespace;

  return await runPostgresTransactionWithRetry(ctx, async (tx) => {
    const [clock] = await tx<Array<{ now_ms: Num }>>`
      SELECT floor(extract(epoch from clock_timestamp()) * 1000)::bigint AS now_ms
    `;
    const nowMs = Number(clock.now_ms);
    const expired = await tx<Array<{ node_id: string }>>`
      SELECT node_id FROM bunqueue_relay_nodes
      WHERE namespace = ${ns} AND relay_namespace = ${relayNs} AND lease_until <= ${nowMs}
      ORDER BY node_id COLLATE "C" ASC
      FOR UPDATE
    `;
    const ids = expired.map((r) => r.node_id);
    if (ids.length > 0) {
      const idArray = tx.array(ids, 'TEXT');
      await tx`
        WITH del_subs AS (
          DELETE FROM bunqueue_relay_subscriptions
          WHERE namespace = ${ns} AND relay_namespace = ${relayNs} AND node_id = ANY(${idArray})
        ),
        del_inbox AS (
          DELETE FROM bunqueue_relay_inbox
          WHERE namespace = ${ns} AND relay_namespace = ${relayNs} AND node_id = ANY(${idArray})
        )
        DELETE FROM bunqueue_relay_nodes
        WHERE namespace = ${ns} AND relay_namespace = ${relayNs} AND node_id = ANY(${idArray})
      `;
    }
    await tx`
      DELETE FROM bunqueue_relay_retained
      WHERE namespace = ${ns} AND relay_namespace = ${relayNs} AND expires_at <= ${nowMs}
    `;
    return ids;
  });
}

export async function subscribePostgresRelay(
  ctx: PostgresContext,
  relayNs: string,
  nodeId: string,
  endpointId: string,
  pattern: string
): Promise<Relay.RelayRetainedMessage | null> {
  validateIds(relayNs, nodeId, endpointId);
  m.validateRelayPattern(pattern);
  const ns = ctx.config.namespace;

  return await runPostgresTransactionWithRetry(ctx, async (tx) => {
    const [node] = await tx<Array<{ node_id: string }>>`
      SELECT node_id FROM bunqueue_relay_nodes
      WHERE namespace = ${ns} AND relay_namespace = ${relayNs} AND node_id = ${nodeId}
      FOR SHARE
    `;
    if (!node) throw new RelayError(RelayErrorCode.NodeNotRegistered, `node "${nodeId}" missing`);
    await tx`
      INSERT INTO bunqueue_relay_subscriptions (namespace, relay_namespace, node_id, endpoint_id, pattern)
      VALUES (${ns}, ${relayNs}, ${nodeId}, ${endpointId}, ${pattern})
      ON CONFLICT DO NOTHING
    `;
    if (m.isWildcardPattern(pattern)) return null;
    const [ret] = await tx<Array<{ mid: string; ts: Num; data: string }>>`
      SELECT mid, ts, data FROM bunqueue_relay_retained
      WHERE namespace = ${ns} AND relay_namespace = ${relayNs} AND topic = ${pattern}
        AND expires_at > floor(extract(epoch from clock_timestamp()) * 1000)::bigint
    `;
    return ret ? { mid: ret.mid, ts: Number(ret.ts), data: ret.data } : null;
  });
}

export async function publishPostgresRelay(
  ctx: PostgresContext,
  relayNs: string,
  topic: string,
  data: string,
  opts: PostgresRelayPublishOpts
): Promise<Relay.RelayPublishResult> {
  validateIds(relayNs);
  m.validateRelayTopic(topic);
  if (typeof data !== 'string') throw new TypeError('serializedData must be a string');
  m.validatePositiveInt(opts.maxSize, 'maxSize');
  m.validateRetainMs(opts.retainMs);
  if (m.utf8ByteLength(data) > opts.maxSize) {
    throw new RelayError(RelayErrorCode.DataTooLarge, `payload exceeds ${opts.maxSize} bytes`);
  }
  const ns = ctx.config.namespace;

  return await runPostgresTransactionWithRetry(ctx, async (tx) => {
    const [meta] = await tx<Array<{ now_ms: Num; mid_seq: Num }>>`
      SELECT floor(extract(epoch from clock_timestamp()) * 1000)::bigint AS now_ms,
             nextval('bunqueue_relay_mid_seq') AS mid_seq
    `;
    const nowMs = Number(meta.now_ms);
    const mid = formatMid(nowMs, Number(meta.mid_seq));
    if (opts.retainMs > 0) {
      await tx`
        INSERT INTO bunqueue_relay_retained (namespace, relay_namespace, topic, mid, ts, expires_at, data)
        VALUES (${ns}, ${relayNs}, ${topic}, ${mid}, ${nowMs}, ${nowMs + opts.retainMs}, ${data})
        ON CONFLICT (namespace, relay_namespace, topic) DO UPDATE SET
          mid = EXCLUDED.mid, ts = EXCLUDED.ts, expires_at = EXCLUDED.expires_at, data = EXCLUDED.data
      `;
    }
    const candidates = await tx<Array<{ node_id: string; endpoint_id: string; pattern: string }>>`
      SELECT s.node_id, s.endpoint_id, s.pattern
      FROM bunqueue_relay_subscriptions AS s
      JOIN bunqueue_relay_nodes AS n
        ON n.namespace = s.namespace AND n.relay_namespace = s.relay_namespace AND n.node_id = s.node_id
      WHERE s.namespace = ${ns} AND s.relay_namespace = ${relayNs} AND n.lease_until > ${nowMs}
    `;
    const matchedByNode = new Map<string, Set<string>>();
    for (const row of candidates) {
      if (!m.matchRelayTopic(row.pattern, topic)) continue;
      let eps = matchedByNode.get(row.node_id);
      if (!eps) matchedByNode.set(row.node_id, (eps = new Set<string>()));
      eps.add(row.endpoint_id);
    }
    if (matchedByNode.size === 0) return { mid, nodes: 0, endpoints: 0 };

    const targetIds = [...matchedByNode.keys()].sort(m.compareAscii);
    const locked = await tx<Array<{ node_id: string; next_seq: Num; inbox_max_length: number }>>`
      SELECT node_id, next_seq, inbox_max_length FROM bunqueue_relay_nodes
      WHERE namespace = ${ns} AND relay_namespace = ${relayNs}
        AND node_id = ANY(${tx.array(targetIds, 'TEXT')}) AND lease_until > ${nowMs}
      ORDER BY node_id COLLATE "C" ASC
      FOR UPDATE
    `;
    const deliveredNodes: string[] = [];
    let endpoints = 0;
    for (const node of locked) {
      const eps = [...(matchedByNode.get(node.node_id) ?? [])].sort(m.compareAscii);
      if (eps.length === 0) continue;
      const seq = Number(node.next_seq);
      const maxLen = Math.max(1, Number(node.inbox_max_length));
      await tx`
        INSERT INTO bunqueue_relay_inbox (namespace, relay_namespace, node_id, seq, mid, topic, data, ts, endpoint_ids)
        VALUES (${ns}, ${relayNs}, ${node.node_id}, ${seq}, ${mid}, ${topic}, ${data}, ${nowMs}, ${tx.array(eps, 'TEXT')})
      `;
      await tx`
        WITH overflow AS (
          SELECT seq FROM bunqueue_relay_inbox
          WHERE namespace = ${ns} AND relay_namespace = ${relayNs} AND node_id = ${node.node_id}
          ORDER BY seq DESC OFFSET ${maxLen}
        ),
        deleted AS (
          DELETE FROM bunqueue_relay_inbox
          WHERE namespace = ${ns} AND relay_namespace = ${relayNs}
            AND node_id = ${node.node_id} AND seq IN (SELECT seq FROM overflow)
          RETURNING seq
        )
        UPDATE bunqueue_relay_nodes
        SET next_seq = ${seq + 1}, dropped = dropped + (SELECT COUNT(*) FROM deleted)
        WHERE namespace = ${ns} AND relay_namespace = ${relayNs} AND node_id = ${node.node_id}
      `;
      deliveredNodes.push(node.node_id);
      endpoints += eps.length;
    }
    if (deliveredNodes.length > 0) {
      const payload = buildRelayNotifyPayload(ns, relayNs, deliveredNodes, mid);
      await tx`SELECT pg_notify(${POSTGRES_RELAY_CHANNEL}, ${payload})`;
    }
    return { mid, nodes: deliveredNodes.length, endpoints };
  });
}
