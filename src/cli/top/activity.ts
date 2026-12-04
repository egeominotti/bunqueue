/** Real-time snapshot diffing for live Activity feed and per-queue delta trends. */

import { safeLabel } from './dlqCluster';
import type { ActivityEvent, TopSnapshot } from './types';

export const MAX_ACTIVITY_EVENTS = 120;

export interface SnapshotDiffResult {
  readonly events: readonly ActivityEvent[];
  readonly queueDeltas: Readonly<Record<string, number>>;
}

/** Compare consecutive snapshots to surface live operational events and queue deltas. */
export function diffSnapshotEvents(
  prev: TopSnapshot | null,
  next: TopSnapshot
): SnapshotDiffResult {
  const queueDeltas = Object.create(null) as Record<string, number>;
  const events: ActivityEvent[] = [];
  const at = next.timestamp || Date.now();

  if (!prev) {
    const clusterTag =
      next.cluster && next.cluster.totalCount > 1
        ? `, ${next.cluster.onlineCount}/${next.cluster.totalCount} nodes`
        : '';
    events.push({
      at,
      level: 'ok',
      message: `Connected to ${safeLabel(next.host)}:${next.port} (${next.queues.length} queues, ${next.workers.active}/${next.workers.total} workers${clusterTag})`,
    });
    if (next.stats.dlq > 0) {
      events.push({
        at,
        level: 'warn',
        message: `${next.stats.dlq} jobs currently in DLQ across broker`,
      });
    }
    return { events, queueDeltas };
  }

  const prevQueues = new Map(prev.queues.map((q) => [q.name, q]));
  for (const q of next.queues) {
    const old = prevQueues.get(q.name);
    const label = safeLabel(q.name);
    if (!old) {
      queueDeltas[q.name] = q.waiting + q.prioritized;
      events.push({ at, level: 'info', message: `Queue "${label}" appeared` });
      continue;
    }

    const oldWait = old.waiting + old.prioritized;
    const newWait = q.waiting + q.prioritized;
    queueDeltas[q.name] = newWait - oldWait;

    if (!old.paused && q.paused) {
      events.push({ at, level: 'warn', message: `Queue "${label}" paused` });
    } else if (old.paused && !q.paused) {
      events.push({ at, level: 'ok', message: `Queue "${label}" resumed` });
    }

    const dlqDiff = q.dlq - old.dlq;
    if (dlqDiff > 0) {
      events.push({
        at,
        level: 'error',
        message: `DLQ +${dlqDiff} on "${label}" (total ${q.dlq})`,
      });
    } else if (dlqDiff < 0) {
      events.push({
        at,
        level: 'ok',
        message: `DLQ ${dlqDiff} on "${label}" (remaining ${q.dlq})`,
      });
    }
  }

  const workerDelta = next.workers.active - prev.workers.active;
  if (workerDelta > 0) {
    events.push({
      at,
      level: 'ok',
      message: `${workerDelta} worker${workerDelta === 1 ? '' : 's'} became active (${next.workers.active}/${next.workers.total})`,
    });
  } else if (workerDelta < 0) {
    events.push({
      at,
      level: 'warn',
      message: `${Math.abs(workerDelta)} worker${workerDelta === -1 ? '' : 's'} went offline/stale (${next.workers.active}/${next.workers.total})`,
    });
  }

  if (!prev.storage.diskFull && next.storage.diskFull) {
    events.push({
      at,
      level: 'error',
      message: `Disk full detected on broker${next.storage.error ? `: ${safeLabel(next.storage.error)}` : ''}`,
    });
  } else if (prev.storage.diskFull && !next.storage.diskFull) {
    events.push({ at, level: 'ok', message: 'Broker storage recovered' });
  }

  if (prev.cluster && next.cluster) {
    const prevNodes = new Map(prev.cluster.nodes.map((n) => [n.id, n]));
    const nextNodes = new Map(next.cluster.nodes.map((n) => [n.id, n]));
    for (const node of next.cluster.nodes) {
      const old = prevNodes.get(node.id);
      const label = safeLabel(node.label);
      if (!old) {
        events.push({
          at,
          level: 'ok',
          message: `Cluster node "${label}" joined (${node.status})`,
        });
      } else if (old.status !== node.status) {
        const level =
          node.status === 'offline' || node.status === 'stale'
            ? 'error'
            : node.status === 'degraded'
              ? 'warn'
              : 'ok';
        events.push({
          at,
          level,
          message: `Cluster node "${label}" changed ${old.status} -> ${node.status}`,
        });
      }
    }
    for (const old of prev.cluster.nodes) {
      if (!nextNodes.has(old.id)) {
        events.push({ at, level: 'warn', message: `Cluster node "${safeLabel(old.label)}" left` });
      }
    }
  }

  return { events, queueDeltas };
}

/** Prepend newest activity events while respecting MAX_ACTIVITY_EVENTS cap. */
export function prependActivity(
  existing: readonly ActivityEvent[],
  incoming: readonly ActivityEvent[]
): readonly ActivityEvent[] {
  if (incoming.length === 0) return existing;
  const merged = [...[...incoming].reverse(), ...existing];
  return merged.length > MAX_ACTIVITY_EVENTS ? merged.slice(0, MAX_ACTIVITY_EVENTS) : merged;
}
