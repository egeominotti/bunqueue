/** Prepared statements and cached transaction closures for SQLite v41 Relay persistence. */

import type { Database } from 'bun:sqlite';
import type {
  PersistedRelayInboxEntry,
  PersistedRelayNode,
  PersistedRelayRetained,
  PersistedRelaySubscription,
  RelayNodeInfo,
  RelayPersistenceSnapshot,
  RelayPublishPersistenceBatch,
} from '../../../domain/types/relay';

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

function prepareRelayStatements(db: Database) {
  return {
    deleteNodeSubs: db.prepare(
      'DELETE FROM relay_subscriptions WHERE namespace = ? AND node_id = ?'
    ),
    deleteNodeInbox: db.prepare('DELETE FROM relay_inbox WHERE namespace = ? AND node_id = ?'),
    upsertNode: db.prepare(
      `INSERT INTO relay_nodes
       (namespace, id, info, registered_at, lease_until, last_heartbeat, inbox_max_length, dropped, next_seq)
       VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
       ON CONFLICT(namespace, id) DO UPDATE SET
         info = excluded.info, registered_at = excluded.registered_at,
         lease_until = excluded.lease_until, last_heartbeat = excluded.last_heartbeat,
         inbox_max_length = excluded.inbox_max_length, dropped = excluded.dropped,
         next_seq = excluded.next_seq`
    ),
    updateHeartbeat: db.prepare(
      'UPDATE relay_nodes SET last_heartbeat = ?, lease_until = ? WHERE namespace = ? AND id = ?'
    ),
    deleteNode: db.prepare('DELETE FROM relay_nodes WHERE namespace = ? AND id = ?'),
    deleteExpiredRetained: db.prepare(
      'DELETE FROM relay_retained WHERE namespace = ? AND expires_at <= ?'
    ),
    saveSubscription: db.prepare(
      'INSERT OR IGNORE INTO relay_subscriptions (namespace, node_id, endpoint_id, pattern) VALUES (?, ?, ?, ?)'
    ),
    deleteSubPattern: db.prepare(
      'DELETE FROM relay_subscriptions WHERE namespace = ? AND node_id = ? AND endpoint_id = ? AND pattern = ?'
    ),
    deleteSubAll: db.prepare(
      'DELETE FROM relay_subscriptions WHERE namespace = ? AND node_id = ? AND endpoint_id = ?'
    ),
    deleteRetained: db.prepare('DELETE FROM relay_retained WHERE namespace = ? AND topic = ?'),
    upsertRetained: db.prepare(
      `INSERT INTO relay_retained (namespace, topic, mid, ts, expires_at, data)
       VALUES (?, ?, ?, ?, ?, ?)
       ON CONFLICT(namespace, topic) DO UPDATE SET
         mid = excluded.mid, ts = excluded.ts,
         expires_at = excluded.expires_at, data = excluded.data`
    ),
    insertInbox: db.prepare(
      'INSERT INTO relay_inbox (namespace, node_id, seq, mid, topic, data, ts, endpoint_ids) VALUES (?, ?, ?, ?, ?, ?, ?, ?)'
    ),
    trimInbox: db.prepare(
      'DELETE FROM relay_inbox WHERE namespace = ? AND node_id = ? AND seq <= ?'
    ),
    updateNodeSeqDropped: db.prepare(
      'UPDATE relay_nodes SET next_seq = ?, dropped = ? WHERE namespace = ? AND id = ?'
    ),
    selectNodes: db.prepare('SELECT * FROM relay_nodes ORDER BY namespace, registered_at, id'),
    selectSubs: db.prepare(
      'SELECT * FROM relay_subscriptions ORDER BY namespace, node_id, endpoint_id, pattern'
    ),
    selectRetained: db.prepare(
      'SELECT * FROM relay_retained ORDER BY namespace, expires_at, topic'
    ),
    selectInbox: db.prepare('SELECT * FROM relay_inbox ORDER BY namespace, node_id, seq'),
  };
}

type RelayStatements = ReturnType<typeof prepareRelayStatements>;

/** Owns pre-compiled SQLite Relay statements and cached transaction closures. */
export class SqliteRelayStore {
  private readonly stmts: RelayStatements;
  readonly registerNodeTx: (node: PersistedRelayNode) => void;
  readonly deleteNodeTx: (namespace: string, nodeId: string) => void;
  readonly sweepNamespaceTx: (
    namespace: string,
    expiredNodeIds: readonly string[],
    now: number
  ) => void;
  readonly persistPublishTx: (batch: RelayPublishPersistenceBatch) => void;

  constructor(db: Database) {
    this.stmts = prepareRelayStatements(db);

    this.registerNodeTx = db.transaction((node: PersistedRelayNode) => {
      this.stmts.deleteNodeSubs.run(node.namespace, node.id);
      this.stmts.deleteNodeInbox.run(node.namespace, node.id);
      this.stmts.upsertNode.run(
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
    });

    this.deleteNodeTx = db.transaction((namespace: string, nodeId: string) => {
      this.stmts.deleteNodeSubs.run(namespace, nodeId);
      this.stmts.deleteNodeInbox.run(namespace, nodeId);
      this.stmts.deleteNode.run(namespace, nodeId);
    });

    this.sweepNamespaceTx = db.transaction(
      (namespace: string, expiredNodeIds: readonly string[], now: number) => {
        for (const nodeId of expiredNodeIds) {
          this.stmts.deleteNodeSubs.run(namespace, nodeId);
          this.stmts.deleteNodeInbox.run(namespace, nodeId);
          this.stmts.deleteNode.run(namespace, nodeId);
        }
        this.stmts.deleteExpiredRetained.run(namespace, now);
      }
    );

    this.persistPublishTx = db.transaction((batch: RelayPublishPersistenceBatch) => {
      if (batch.retained) {
        const r = batch.retained;
        this.stmts.upsertRetained.run(r.namespace, r.topic, r.mid, r.ts, r.expiresAt, r.data);
      }
      for (const e of batch.inboxEntries) {
        this.stmts.insertInbox.run(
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
          this.stmts.trimInbox.run(u.namespace, u.nodeId, u.trimUpToSeq);
        }
        this.stmts.updateNodeSeqDropped.run(u.nextSeq, u.dropped, u.namespace, u.nodeId);
      }
    });
  }

  updateHeartbeat(
    namespace: string,
    nodeId: string,
    lastHeartbeat: number,
    leaseUntil: number
  ): void {
    this.stmts.updateHeartbeat.run(lastHeartbeat, leaseUntil, namespace, nodeId);
  }

  saveSubscription(sub: PersistedRelaySubscription): void {
    this.stmts.saveSubscription.run(sub.namespace, sub.nodeId, sub.endpointId, sub.pattern);
  }

  deleteSubscription(
    namespace: string,
    nodeId: string,
    endpointId: string,
    pattern?: string
  ): void {
    if (pattern !== undefined) {
      this.stmts.deleteSubPattern.run(namespace, nodeId, endpointId, pattern);
    } else {
      this.stmts.deleteSubAll.run(namespace, nodeId, endpointId);
    }
  }

  deleteRetained(namespace: string, topic: string): void {
    this.stmts.deleteRetained.run(namespace, topic);
  }

  ackInbox(namespace: string, nodeId: string, upToSeq: number): void {
    this.stmts.trimInbox.run(namespace, nodeId, upToSeq);
  }

  loadSnapshot(): RelayPersistenceSnapshot {
    const nodes: PersistedRelayNode[] = (this.stmts.selectNodes.all() as DbRelayNodeRow[]).map(
      (r) => ({
        namespace: r.namespace,
        id: r.id,
        info: parseJson<RelayNodeInfo>(r.info, {}),
        registeredAt: r.registered_at,
        leaseUntil: r.lease_until,
        lastHeartbeat: r.last_heartbeat,
        inboxMaxLength: r.inbox_max_length,
        dropped: r.dropped,
        nextSeq: r.next_seq,
      })
    );
    const subscriptions: PersistedRelaySubscription[] = (
      this.stmts.selectSubs.all() as DbRelaySubRow[]
    ).map((r) => ({
      namespace: r.namespace,
      nodeId: r.node_id,
      endpointId: r.endpoint_id,
      pattern: r.pattern,
    }));
    const retained: PersistedRelayRetained[] = (
      this.stmts.selectRetained.all() as DbRelayRetainedRow[]
    ).map((r) => ({
      namespace: r.namespace,
      topic: r.topic,
      mid: r.mid,
      ts: r.ts,
      expiresAt: r.expires_at,
      data: r.data,
    }));
    const inbox: PersistedRelayInboxEntry[] = (
      this.stmts.selectInbox.all() as DbRelayInboxRow[]
    ).map((r) => ({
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
