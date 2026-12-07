import type { JobId } from '../../domain/types/job';
import type { PostgresStoredJob } from '../../infrastructure/persistence/postgres';
import { LRUMap } from '../../shared/lru';

const BASE_ROW_OVERHEAD_BYTES = 256;
const MAX_WALK_NODES = 2_048;

/**
 * Fast, allocation-free byte estimate for a decoded JS value stored in the
 * PostgreSQL broker's in-memory read-model cache. Used to bound completed-job
 * and result memory so large payloads cannot OOM a container.
 */
export function estimateValueBytes(value: unknown): number {
  if (value === null || value === undefined) return 0;
  let bytes = 0;
  let nodes = 0;
  const seen = new Set<object>();
  const stack: unknown[] = [value];

  while (stack.length > 0 && nodes < MAX_WALK_NODES) {
    const current = stack.pop();
    nodes++;
    if (current === null || current === undefined) continue;
    const kind = typeof current;
    if (kind === 'string') {
      bytes += (current as string).length;
      continue;
    }
    if (kind === 'number' || kind === 'boolean' || kind === 'bigint') {
      bytes += 8;
      continue;
    }
    if (kind !== 'object') continue;
    const obj = current as object;
    if (seen.has(obj)) continue;
    seen.add(obj);
    if (ArrayBuffer.isView(obj)) {
      bytes += obj.byteLength;
      continue;
    }
    if (obj instanceof ArrayBuffer) {
      bytes += obj.byteLength;
      continue;
    }
    if (Array.isArray(obj)) {
      bytes += 32;
      for (let i = 0; i < obj.length && stack.length < MAX_WALK_NODES; i++) {
        stack.push(obj[i]);
      }
      continue;
    }
    bytes += 48;
    const entries = Object.entries(obj as Record<string, unknown>);
    for (let i = 0; i < entries.length && stack.length < MAX_WALK_NODES; i++) {
      bytes += entries[i][0].length + 8;
      stack.push(entries[i][1]);
    }
  }
  return bytes;
}

/** Strip completion `result` before storing a row in `jobs` without mutating caller input. */
export function stripSnapshotResult(row: PostgresStoredJob): PostgresStoredJob {
  return row.result === undefined ? row : { ...row, result: undefined };
}

/** Estimate memory footprint of one completed row in `PostgresQueueSnapshot` (excluding `result`). */
export function estimateStoredJobBytes(row: PostgresStoredJob): number {
  return BASE_ROW_OVERHEAD_BYTES + estimateValueBytes(row.job.data);
}

/** Count- and byte-bounded LRU cache for completion results in `PostgresQueueSnapshot`. */
export class BoundedResultCache {
  private readonly entries: LRUMap<JobId, { queue: string; result: unknown; bytes: number }>;
  private readonly entryBytes = new Map<JobId, number>();
  private totalBytes = 0;

  constructor(
    private readonly maxItems: number,
    private readonly maxBytes: number
  ) {
    this.entries = new LRUMap(Math.max(0, maxItems), (evictedId, evicted) => {
      this.entryBytes.delete(evictedId);
      this.totalBytes = Math.max(0, this.totalBytes - evicted.bytes);
    });
  }

  clear(): void {
    this.entries.clear();
    this.entryBytes.clear();
    this.totalBytes = 0;
  }

  get(id: JobId): unknown {
    return this.entries.get(id)?.result;
  }

  has(id: JobId): boolean {
    return this.entries.has(id);
  }

  keys(): IterableIterator<JobId> {
    return this.entries.keys();
  }

  set(id: JobId, queue: string, result: unknown): void {
    this.delete(id);
    if (this.maxItems <= 0) return;
    const bytes = estimateValueBytes(result);
    if (bytes > this.maxBytes) return;
    this.entries.set(id, { queue, result, bytes });
    this.entryBytes.set(id, bytes);
    this.totalBytes += bytes;
    while (this.totalBytes > this.maxBytes) {
      const oldest = this.entries.keys().next().value;
      if (oldest === undefined) break;
      this.delete(oldest);
    }
  }

  delete(id: JobId): void {
    const bytes = this.entryBytes.get(id);
    if (bytes === undefined) return;
    this.entryBytes.delete(id);
    this.entries.delete(id);
    this.totalBytes = Math.max(0, this.totalBytes - bytes);
  }

  deleteQueue(queue: string, keep: (id: JobId) => boolean): void {
    const toDelete: JobId[] = [];
    for (const [id, entry] of this.entries) {
      if (entry.queue === queue && !keep(id)) toDelete.push(id);
    }
    for (const id of toDelete) this.delete(id);
  }
}

interface CompletedFloor {
  readonly completedAt: number;
  readonly id: string;
}

/**
 * Tracks per-queue evicted completed counts alongside bounded evicted-ID and
 * hydrated-floor markers so re-reads (`reconcile`) or duplicate oversized puts
 * cannot double-count already-evicted completed rows.
 */
export class EvictedCompletedTracker {
  readonly counts = new Map<string, number>();
  private readonly knownIds = new Map<JobId, string>();
  private readonly knownByQueue = new Map<string, Set<JobId>>();
  private readonly hydratedFloors = new Map<string, CompletedFloor>();
  private readonly maxKnownIds: number;

  constructor(maxCompletedJobs: number) {
    this.maxKnownIds = Math.max(1_024, maxCompletedJobs);
  }

  clear(): void {
    this.counts.clear();
    this.knownIds.clear();
    this.knownByQueue.clear();
    this.hydratedFloors.clear();
  }

  resetQueue(queue: string): void {
    this.counts.delete(queue);
    this.hydratedFloors.delete(queue);
    const ids = this.knownByQueue.get(queue);
    if (!ids) return;
    for (const id of ids) this.knownIds.delete(id);
    this.knownByQueue.delete(queue);
  }

  markEvicted(id: JobId, queue: string): void {
    this.counts.set(queue, (this.counts.get(queue) ?? 0) + 1);
    this.rememberKnown(id, queue);
  }

  recordOversized(row: PostgresStoredJob, wasTracked: boolean): void {
    if (wasTracked || !this.isAlreadyEvicted(row)) {
      this.markEvicted(row.job.id, row.job.queue);
    } else {
      this.rememberKnown(row.job.id, row.job.queue);
    }
  }

  rememberKnown(id: JobId, queue: string): void {
    this.forgetKnown(id);
    this.knownIds.set(id, queue);
    let ids = this.knownByQueue.get(queue);
    if (!ids) {
      ids = new Set();
      this.knownByQueue.set(queue, ids);
    }
    ids.add(id);
    if (this.knownIds.size > this.maxKnownIds) {
      const oldest = this.knownIds.keys().next().value;
      if (oldest !== undefined) this.forgetKnown(oldest);
    }
  }

  isAlreadyEvicted(row: PostgresStoredJob): boolean {
    const queue = row.job.queue;
    if (this.knownIds.get(row.job.id) === queue) return true;
    if ((this.counts.get(queue) ?? 0) <= 0) return false;
    const floor = this.hydratedFloors.get(queue);
    if (!floor) return false;
    const completedAt = row.job.completedAt ?? 0;
    return (
      completedAt < floor.completedAt ||
      (completedAt === floor.completedAt && String(row.job.id) < floor.id)
    );
  }

  consumeIfEvicted(row: PostgresStoredJob): void {
    if (!this.isAlreadyEvicted(row)) return;
    this.forgetKnown(row.job.id);
    this.decrement(row.job.queue);
  }

  consumeById(id: JobId): void {
    const queue = this.forgetKnown(id);
    if (queue !== undefined) this.decrement(queue);
  }

  captureAllFloors(jobs: ReadonlyMap<JobId, PostgresStoredJob>): void {
    this.hydratedFloors.clear();
    const globalFloor = this.findMinFloor(jobs);
    for (const [queue, count] of this.counts) {
      if (count > 0) this.captureQueueFloor(jobs, queue, globalFloor);
    }
  }

  captureQueueFloor(
    jobs: ReadonlyMap<JobId, PostgresStoredJob>,
    queue: string,
    fallbackFloor: CompletedFloor | null = null
  ): void {
    if ((this.counts.get(queue) ?? 0) <= 0) {
      this.hydratedFloors.delete(queue);
      return;
    }
    const floor = this.findMinFloor(jobs, queue) ?? fallbackFloor;
    if (floor) this.hydratedFloors.set(queue, floor);
    else this.hydratedFloors.delete(queue);
  }

  private findMinFloor(
    jobs: ReadonlyMap<JobId, PostgresStoredJob>,
    queue?: string
  ): CompletedFloor | null {
    let floor: CompletedFloor | null = null;
    for (const row of jobs.values()) {
      if (row.state !== 'completed' || (queue !== undefined && row.job.queue !== queue)) continue;
      const completedAt = row.job.completedAt ?? 0;
      const id = String(row.job.id);
      if (
        !floor ||
        completedAt < floor.completedAt ||
        (completedAt === floor.completedAt && id < floor.id)
      ) {
        floor = { completedAt, id };
      }
    }
    return floor;
  }

  private forgetKnown(id: JobId): string | undefined {
    const queue = this.knownIds.get(id);
    if (queue === undefined) return undefined;
    this.knownIds.delete(id);
    const ids = this.knownByQueue.get(queue);
    if (ids) {
      ids.delete(id);
      if (ids.size === 0) this.knownByQueue.delete(queue);
    }
    return queue;
  }

  private decrement(queue: string): void {
    const current = this.counts.get(queue) ?? 0;
    if (current <= 1) this.resetQueue(queue);
    else this.counts.set(queue, current - 1);
  }
}
