import type { JobLocation } from '../types/queue';

const MAX_INTERNED_LOCATIONS = 16_384;

const queueLocations = new Map<string, Extract<JobLocation, { type: 'queue' }>>();
const dlqLocations = new Map<string, Extract<JobLocation, { type: 'dlq' }>>();

/**
 * Interned immutable queue location (one flyweight per queue instead of one per job).
 *
 * NOTE: `type: 'processing'` locations MUST NEVER be interned — `clientOwnership.ts` and
 * `cleanupTasks.ts` rely on fresh per-delivery object identity to distinguish deliveries.
 */
export function queueJobLocation(
  shardIdx: number,
  queueName: string
): Extract<JobLocation, { type: 'queue' }> {
  let loc = queueLocations.get(queueName);
  if (loc !== undefined && loc.shardIdx === shardIdx) return loc;
  loc = Object.freeze({ type: 'queue' as const, shardIdx, queueName });
  if (queueLocations.size >= MAX_INTERNED_LOCATIONS) queueLocations.clear();
  queueLocations.set(queueName, loc);
  return loc;
}

/** Interned immutable DLQ location (one flyweight per queue). */
export function dlqJobLocation(queueName: string): Extract<JobLocation, { type: 'dlq' }> {
  let loc = dlqLocations.get(queueName);
  if (!loc) {
    loc = Object.freeze({ type: 'dlq' as const, queueName });
    if (dlqLocations.size >= MAX_INTERNED_LOCATIONS) dlqLocations.clear();
    dlqLocations.set(queueName, loc);
  }
  return loc;
}
