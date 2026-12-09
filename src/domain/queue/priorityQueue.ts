import { type Job, type JobId, isExpired, isReady } from '../types/job';
import { PriorityHeapStorage, type PriorityQueueComparator } from './priorityHeapStorage';
import {
  PriorityQueueCounters,
  scanQueueStates,
  type QueueStateCounts,
} from './priorityQueueCounters';
import { DueTracker } from './priorityQueueDue';
import { comparePriorityEntries } from './priorityQueueOrder';

export type { PriorityQueueComparator };

export interface PriorityQueueHooks {
  onInsert(job: Job): boolean;
  onRemove(job: Job): boolean;
}

export type PriorityQueueOrder = (job: Job) => bigint | null;

/** Indexed map-backed 4-ary heap using compact parallel arrays (0 HeapEntry/BigInt allocations). */
export class IndexedPriorityQueue {
  private readonly heap: PriorityHeapStorage;
  private readonly jobs: Map<JobId, Job> = new Map();
  private genOverride: Map<JobId, number> | null = null;
  private staleCounts: Map<JobId, number> | null = null;
  private counters: PriorityQueueCounters | null = null;
  private due: DueTracker | null = null;
  private idleHint = false;
  private generation = 0;
  private hooksActive = false;
  private readonly trackAllGenerations: boolean;

  constructor(
    private readonly hooks?: PriorityQueueHooks,
    compare: PriorityQueueComparator = comparePriorityEntries,
    private readonly order?: PriorityQueueOrder,
    private readonly trackDue = false
  ) {
    const customCompare = compare === comparePriorityEntries ? null : compare;
    this.trackAllGenerations = customCompare !== null;
    this.heap = new PriorityHeapStorage(customCompare, Boolean(order));
  }

  get size(): number {
    return this.jobs.size;
  }

  get isEmpty(): boolean {
    return this.jobs.size === 0;
  }

  push(job: Job): void {
    this.insert(job);
  }

  private insert(job: Job): void {
    const prev = this.jobs.get(job.id);
    if (prev) {
      this.counters?.remove(prev);
      if (!this.trackAllGenerations) this.incrementStale(job.id);
    }
    let gen = 0;
    if (
      this.trackAllGenerations ||
      prev !== undefined ||
      this.staleCounts?.has(job.id) ||
      this.genOverride?.has(job.id)
    ) {
      gen = ++this.generation;
      this.genOverride ??= new Map();
      this.genOverride.set(job.id, gen);
    }
    this.jobs.set(job.id, job);
    this.counters?.add(job.id, job);
    this.due?.add(job, this.jobs);

    const ord = this.order ? this.order(job) : null;
    this.heap.pushEntry(
      job.id,
      job.priority,
      job.runAt,
      job.lifo,
      gen,
      ord === null ? undefined : ord
    );
    if (this.hooks && (this.hooksActive || job.groupId)) {
      this.hooksActive = this.hooks.onInsert(job);
    }
  }

  pop(): Job | null {
    while (this.heap.length > 0) {
      const id = this.heap.jobId[0];
      const gen = this.heap.gen[0];
      const job = this.jobs.get(id);
      const expected = this.genOverride ? (this.genOverride.get(id) ?? 0) : 0;
      this.heap.removeTop();
      if (!job || gen !== expected) {
        if (!this.trackAllGenerations) this.decrementStale(id);
        continue;
      }

      this.jobs.delete(id);
      if (this.genOverride) {
        this.genOverride.delete(id);
        if (this.genOverride.size === 0) this.genOverride = null;
      }
      this.counters?.remove(job);
      this.due = null;
      this.idleHint = false;
      if (this.hooks && this.hooksActive) {
        this.hooksActive = this.hooks.onRemove(job);
      }
      return job;
    }
    this.genOverride = null;
    this.staleCounts = null;
    return null;
  }

  peek(): Job | null {
    while (this.heap.length > 0) {
      const id = this.heap.jobId[0];
      const gen = this.heap.gen[0];
      const job = this.jobs.get(id);
      const expected = this.genOverride ? (this.genOverride.get(id) ?? 0) : 0;
      if (!job || gen !== expected) {
        this.heap.removeTop();
        if (!this.trackAllGenerations) this.decrementStale(id);
        continue;
      }
      return job;
    }
    this.genOverride = null;
    this.staleCounts = null;
    return null;
  }

  find(jobId: JobId): Job | null {
    return this.jobs.get(jobId) ?? null;
  }

  has(jobId: JobId): boolean {
    return this.jobs.has(jobId);
  }

  remove(jobId: JobId): Job | null {
    const job = this.jobs.get(jobId);
    if (!job) return null;

    this.jobs.delete(jobId);
    if (this.genOverride) {
      this.genOverride.delete(jobId);
      if (this.genOverride.size === 0) this.genOverride = null;
    }
    if (!this.trackAllGenerations) this.incrementStale(jobId);
    this.counters?.remove(job);
    if (this.hooks && this.hooksActive) {
      this.hooksActive = this.hooks.onRemove(job);
    }
    return job;
  }

  updatePriority(jobId: JobId, newPriority: number, newLifo?: boolean): boolean {
    const job = this.jobs.get(jobId);
    if (!job) return false;
    const lifo = newLifo ?? job.lifo;
    return this.reinsert(job, (target) => {
      (target as { priority: number; lifo: boolean }).priority = newPriority;
      (target as { priority: number; lifo: boolean }).lifo = lifo;
    });
  }

  updateRunAt(jobId: JobId, newRunAt: number): boolean {
    const job = this.jobs.get(jobId);
    if (!job) return false;
    return this.reinsert(job, (target) => {
      target.runAt = newRunAt;
    });
  }

  countsPerPriority(): ReadonlyMap<number, number> {
    this.counters ??= new PriorityQueueCounters(this.jobs, Date.now());
    return this.counters.byPriority;
  }

  countStatesAt(now: number): QueueStateCounts {
    this.counters ??= new PriorityQueueCounters(this.jobs, now);
    return this.counters.countAt(now, this.jobs.size) ?? scanQueueStates(this.jobs.values(), now);
  }

  idleRunAt(now: number): number | null | undefined {
    if (!this.due) {
      if (!this.idleHint) return undefined;
      const top = this.peek();
      if (top && (isReady(top, now) || isExpired(top, now))) return undefined;
      this.due = new DueTracker();
      this.due.rebuild(this.jobs);
    }
    return this.due.idleRunAt(now, this.jobs);
  }

  markExhausted(): void {
    this.idleHint = this.trackDue;
  }

  values(): Job[] {
    return Array.from(this.jobs.values());
  }

  valuesIter(): IterableIterator<Job> {
    return this.jobs.values();
  }

  forEachJob(visit: (job: Job) => void): void {
    for (const job of this.jobs.values()) visit(job);
  }

  clear(): void {
    if (this.hooks) {
      for (const job of this.jobs.values()) {
        if (!this.hooksActive) break;
        this.hooksActive = this.hooks.onRemove(job);
      }
    }
    this.heap.clear();
    this.jobs.clear();
    this.genOverride = null;
    this.staleCounts = null;
    this.counters = null;
    this.due = null;
    this.idleHint = false;
    this.generation = 0;
    this.hooksActive = false;
  }

  getStaleRatio(): number {
    if (this.heap.length === 0) return 0;
    return 1 - this.jobs.size / this.heap.length;
  }

  compact(): void {
    if (this.heap.length === 0) return;
    const resetGen = !this.trackAllGenerations;
    this.heap.compactLive((id, gen) => {
      const expected = this.genOverride ? (this.genOverride.get(id) ?? 0) : 0;
      return this.jobs.has(id) && gen === expected;
    }, resetGen);
    if (resetGen) this.genOverride = null;
    this.staleCounts = null;
    this.counters?.compact();
    this.due?.rebuild(this.jobs);
  }

  needsCompaction(threshold: number = 0.2): boolean {
    return this.getStaleRatio() > threshold;
  }

  private incrementStale(id: JobId): void {
    this.staleCounts ??= new Map();
    this.staleCounts.set(id, (this.staleCounts.get(id) ?? 0) + 1);
  }

  private decrementStale(id: JobId): void {
    if (!this.staleCounts) return;
    const count = this.staleCounts.get(id);
    if (count === undefined) return;
    if (count <= 1) {
      this.staleCounts.delete(id);
      if (this.staleCounts.size === 0) this.staleCounts = null;
    } else {
      this.staleCounts.set(id, count - 1);
    }
  }

  private reinsert(job: Job, mutate: (job: Job) => void): boolean {
    this.jobs.delete(job.id);
    this.counters?.remove(job);
    if (this.genOverride) {
      this.genOverride.delete(job.id);
      if (this.genOverride.size === 0) this.genOverride = null;
    }
    if (!this.trackAllGenerations) this.incrementStale(job.id);
    mutate(job);
    this.insert(job);
    return true;
  }
}
