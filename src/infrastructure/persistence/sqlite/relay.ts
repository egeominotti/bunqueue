/** SQLite persistence for BullMQ v6.7.14 native Relay state (schema v41). */

import type {
  PersistedRelayInboxEntry,
  PersistedRelayNode,
  PersistedRelayRetained,
  PersistedRelaySubscription,
  RelayNodeInfo,
  RelayPersistenceAdapter,
  RelayPersistenceSnapshot,
  RelayPublishPersistenceBatch,
} from '../../../domain/types/relay';
import { SqliteTelemetry } from './telemetry';

interface DbRelayNodeRow {
  namespace: string;
  id: string;
  info: string;
  registered_at: number;
  lease_until: number;
  last_heartbeat: number | null;
  inbox_max_length: number;
  dropped: number;
  next_seq: number;
}
interface DbRelaySubRow {
  namespace: string;
  node_id: string;
  endpoint_id: string;
  pattern: string;
}
interface DbRelayRetainedRow {
  namespace: string;
  topic: string;
  mid: string;
  ts: number;
  expires_at: number;
  data: string;
}
interface DbRelayInboxRow {
  namespace: string;
  node_id: string;
  seq: number;
  mid: string;
  topic: string;
  data: string;
  ts: number;
  endpoint_ids: string;
}

function parseJson<T>(raw: string, fallback: T): T {
  try {
    return JSON.parse(raw) as T;
  } catch {
    return fallback;
  }
}

export abstract class SqliteRelay extends SqliteTelemetry implements RelayPersistenceAdapter {
  private deleteNodeRows(namespace: string, nodeId: string): void {
    this.db
      .query('DELETE FROM relay_subscriptions WHERE namespace = ? AND node_id = ?')
      .run(namespace, nodeId);
    this.db
      .query('DELETE FROM relay_inbox WHERE namespace = ? AND node_id = ?')
      .run(namespace, nodeId);
  }

  registerRelayNodeTx(node: PersistedRelayNode): void {
    this.safeWrite(() => {
      this.db.transaction(() => {
        this.deleteNodeRows(node.namespace, node.id);
        this.db
          .query(
            `INSERT INTO relay_nodes
             (namespace, id, info, registered_at, lease_until, last_heartbeat, inbox_max_length, dropped, next_seq)
             VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
             ON CONFLICT(namespace, id) DO UPDATE SET
               info = excluded.info, registered_at = excluded.registered_at,
               lease_until = excluded.lease_until, last_heartbeat = excluded.last_heartbeat,
               inbox_max_length = excluded.inbox_max_length, dropped = excluded.dropped,
               next_seq = excluded.next_seq`
          )
          .run(
            node.namespace,
            node.id,
            JSON.stringify(node.info),
            node.registeredAt,
            node.leaseUntil,
            node.lastHeartbeat,
            node.inboxMaxLength,
            node.dropped,
            node.nextSeq
          );
      })();
    });
  }

  updateRelayNodeHeartbeat(
    namespace: string,
    nodeId: string,
    lastHeartbeat: number,
    leaseUntil: number
  ): void {
    this.safeWrite(() => {
      this.db
        .query(
          'UPDATE relay_nodes SET last_heartbeat = ?, lease_until = ? WHERE namespace = ? AND id = ?'
        )
        .run(lastHeartbeat, leaseUntil, namespace, nodeId);
    });
  }

  deleteRelayNode(namespace: string, nodeId: string): void {
    this.safeWrite(() => {
      this.db.transaction(() => {
        this.deleteNodeRows(namespace, nodeId);
        this.db
          .query('DELETE FROM relay_nodes WHERE namespace = ? AND id = ?')
          .run(namespace, nodeId);
      })();
    });
  }

  sweepRelayNamespace(namespace: string, expiredNodeIds: readonly string[], now: number): void {
    this.safeWrite(() => {
      this.db.transaction(() => {
        for (const nodeId of expiredNodeIds) {
          this.deleteNodeRows(namespace, nodeId);
          this.db
            .query('DELETE FROM relay_nodes WHERE namespace = ? AND id = ?')
            .run(namespace, nodeId);
        }
        this.db
          .query('DELETE FROM relay_retained WHERE namespace = ? AND expires_at <= ?')
          .run(namespace, now);
      })();
    });
  }

  saveRelaySubscription(sub: PersistedRelaySubscription): void {
    this.safeWrite(() => {
      this.db
        .query(
          'INSERT OR IGNORE INTO relay_subscriptions (namespace, node_id, endpoint_id, pattern) VALUES (?, ?, ?, ?)'
        )
        .run(sub.namespace, sub.nodeId, sub.endpointId, sub.pattern);
    });
  }

  deleteRelaySubscription(
    namespace: string,
    nodeId: string,
    endpointId: string,
    pattern?: string
  ): void {
    this.safeWrite(() => {
      if (pattern !== undefined) {
        this.db
          .query(
            'DELETE FROM relay_subscriptions WHERE namespace = ? AND node_id = ? AND endpoint_id = ? AND pattern = ?'
          )
          .run(namespace, nodeId, endpointId, pattern);
      } else {
        this.db
          .query(
            'DELETE FROM relay_subscriptions WHERE namespace = ? AND node_id = ? AND endpoint_id = ?'
          )
          .run(namespace, nodeId, endpointId);
      }
    });
  }

  deleteRelayRetained(namespace: string, topic: string): void {
    this.safeWrite(() => {
      this.db
        .query('DELETE FROM relay_retained WHERE namespace = ? AND topic = ?')
        .run(namespace, topic);
    });
  }

  persistRelayPublish(batch: RelayPublishPersistenceBatch): void {
    this.safeWrite(() => {
      this.db.transaction(() => {
        if (batch.retained) {
          const r = batch.retained;
          this.db
            .query(
              `INSERT INTO relay_retained (namespace, topic, mid, ts, expires_at, data)
               VALUES (?, ?, ?, ?, ?, ?)
               ON CONFLICT(namespace, topic) DO UPDATE SET
                 mid = excluded.mid, ts = excluded.ts,
                 expires_at = excluded.expires_at, data = excluded.data`
            )
            .run(r.namespace, r.topic, r.mid, r.ts, r.expiresAt, r.data);
        }
        for (const e of batch.inboxEntries) {
          this.db
            .query(
              'INSERT INTO relay_inbox (namespace, node_id, seq, mid, topic, data, ts, endpoint_ids) VALUES (?, ?, ?, ?, ?, ?, ?, ?)'
            )
            .run(
              e.namespace,
              e.nodeId,
              e.seq,
              e.mid,
              e.topic,
              e.data,
              e.ts,
              JSON.stringify(e.endpointIds)
            );
        }
        for (const u of batch.nodeUpdates) {
          if (u.trimUpToSeq !== undefined) {
            this.db
              .query('DELETE FROM relay_inbox WHERE namespace = ? AND node_id = ? AND seq <= ?')
              .run(u.namespace, u.nodeId, u.trimUpToSeq);
          }
          this.db
            .query(
              'UPDATE relay_nodes SET next_seq = ?, dropped = ? WHERE namespace = ? AND id = ?'
            )
            .run(u.nextSeq, u.dropped, u.namespace, u.nodeId);
        }
      })();
    });
  }

  ackRelayInbox(namespace: string, nodeId: string, upToSeq: number): void {
    this.safeWrite(() => {
      this.db
        .query('DELETE FROM relay_inbox WHERE namespace = ? AND node_id = ? AND seq <= ?')
        .run(namespace, nodeId, upToSeq);
    });
  }

  loadRelaySnapshot(): RelayPersistenceSnapshot {
    const nodes: PersistedRelayNode[] = this.db
      .query<DbRelayNodeRow, []>('SELECT * FROM relay_nodes ORDER BY namespace, registered_at, id')
      .all()
      .map((r) => ({
        namespace: r.namespace,
        id: r.id,
        info: parseJson<RelayNodeInfo>(r.info, {}),
        registeredAt: r.registered_at,
        leaseUntil: r.lease_until,
        lastHeartbeat: r.last_heartbeat,
        inboxMaxLength: r.inbox_max_length,
        dropped: r.dropped,
        nextSeq: r.next_seq,
      }));
    const subscriptions: PersistedRelaySubscription[] = this.db
      .query<DbRelaySubRow, []>(
        'SELECT * FROM relay_subscriptions ORDER BY namespace, node_id, endpoint_id, pattern'
      )
      .all()
      .map((r) => ({
        namespace: r.namespace,
        nodeId: r.node_id,
        endpointId: r.endpoint_id,
        pattern: r.pattern,
      }));
    const retained: PersistedRelayRetained[] = this.db
      .query<DbRelayRetainedRow, []>(
        'SELECT * FROM relay_retained ORDER BY namespace, expires_at, topic'
      )
      .all()
      .map((r) => ({
        namespace: r.namespace,
        topic: r.topic,
        mid: r.mid,
        ts: r.ts,
        expiresAt: r.expires_at,
        data: r.data,
      }));
    const inbox: PersistedRelayInboxEntry[] = this.db
      .query<DbRelayInboxRow, []>('SELECT * FROM relay_inbox ORDER BY namespace, node_id, seq')
      .all()
      .map((r) => ({
        namespace: r.namespace,
        nodeId: r.node_id,
        seq: r.seq,
        mid: r.mid,
        topic: r.topic,
        data: r.data,
        ts: r.ts,
        endpointIds: parseJson<string[]>(r.endpoint_ids, []),
      }));
    return { nodes, subscriptions, retained, inbox };
  }
}
