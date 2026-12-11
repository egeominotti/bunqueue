import type { DlqEntry } from '../types/dlq';
import type { ResolvedKeepJobs } from '../types/jobs/retention';
import type { DlqStatsCallback } from './dlqShard';

/**
 * Apply BullMQ `removeOnFail` age/count/limit pruning on a chronological queue DLQ array
 * (oldest first, newest last), updating shard counters and invoking eviction cleanup.
 */
export function pruneDlqEntriesByRetention(
  entries: DlqEntry[],
  retention: ResolvedKeepJobs,
  now: number,
  stats: DlqStatsCallback
): DlqEntry[] {
  if (retention.mode !== 'prune' || entries.length === 0) return [];
  const evicted: DlqEntry[] = [];

  if (retention.ageSeconds !== undefined) {
    const cutoff = now - Math.round(retention.ageSeconds * 1000);
    let remainingBudget = retention.limit;
    let writeIdx = 0;
    for (let i = 0; i < entries.length; i++) {
      const entry = entries[i];
      if (remainingBudget > 0 && entry.enteredAt <= cutoff) {
        evicted.push(entry);
        remainingBudget--;
      } else {
        entries[writeIdx++] = entry;
      }
    }
    entries.length = writeIdx;
  }

  if (retention.count !== undefined && entries.length > retention.count) {
    const excess = entries.length - retention.count;
    const removed = entries.splice(0, excess);
    for (const entry of removed) evicted.push(entry);
  }

  if (evicted.length > 0) {
    stats.decrementDlq(evicted.length);
    for (const entry of evicted) stats.onEvict?.(entry);
  }
  return evicted;
}
