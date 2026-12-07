import type { DlqEntry, DlqFilter } from '../../domain/types/dlq';
import type { Job, JobId } from '../../domain/types/job';
import type { JobLocation } from '../../domain/types/queue';
import type {
  ClaimedPostgresJob,
  PostgresCompletionResult,
  PostgresCounts,
  PostgresJobState,
  PostgresQueueState,
  PostgresStoredJob,
  PostgresStoreEvent,
} from '../../infrastructure/persistence/postgres';
import { buildAppliedEventRow, buildClaimedSnapshotRow } from './batchSnapshot';
import {
  BoundedResultCache,
  EvictedCompletedTracker,
  estimateStoredJobBytes,
  stripSnapshotResult,
} from './snapshotBytes';
import * as snapshotViews from './snapshotViews';

/** Eventually-consistent read model; PostgreSQL remains authoritative for every transition. */
export class PostgresQueueSnapshot {
  private readonly jobs = new Map<JobId, PostgresStoredJob>();
  private readonly results: BoundedResultCache;
  private readonly queues = new Map<string, PostgresQueueState>();
  private readonly knownQueues = new Set<string>();
  private readonly completedOrder = new Map<JobId, number>();
  private readonly evicted: EvictedCompletedTracker;
  private completedBytes = 0;

  constructor(
    private readonly maxCompletedJobs: number,
    maxJobResults: number,
    private readonly maxCompletedPayloadBytes = 16 * 1024 * 1024
  ) {
    this.results = new BoundedResultCache(maxJobResults, maxCompletedPayloadBytes);
    this.evicted = new EvictedCompletedTracker(maxCompletedJobs);
  }

  hydrate(
    rows: readonly PostgresStoredJob[],
    completedCountsByQueue?: ReadonlyMap<string, number>,
    results?: readonly PostgresCompletionResult[]
  ): void {
    this.jobs.clear();
    this.completedOrder.clear();
    this.knownQueues.clear();
    this.evicted.clear();
    this.completedBytes = 0;
    for (const row of rows) this.put(row, results !== undefined);
    if (results !== undefined) this.hydrateResults(results);
    if (completedCountsByQueue) {
      snapshotViews.reconcileAllEvictedCompleted(
        this.jobs,
        this.evicted.counts,
        this.knownQueues,
        completedCountsByQueue
      );
      this.evicted.captureAllFloors(this.jobs);
    }
  }

  /** Install a queue's read model; jobs `keep` selects keep their local rows and results. */
  replaceQueue(
    queue: string,
    rows: readonly PostgresStoredJob[],
    state: PostgresQueueState,
    completions?: readonly PostgresCompletionResult[],
    keep: (id: JobId) => boolean = () => false,
    completedCount?: number
  ): void {
    this.evicted.resetQueue(queue);
    for (const [id, row] of this.jobs) {
      if (row.job.queue === queue && !keep(id)) this.remove(id);
    }
    this.results.deleteQueue(queue, keep);
    for (const row of rows) if (!keep(row.job.id)) this.put(row, completions !== undefined);
    for (const entry of completions ?? []) {
      if (!keep(entry.jobId)) this.results.set(entry.jobId, entry.queue, entry.result);
    }
    this.queues.set(queue, state);
    this.knownQueues.add(queue);
    if (completedCount !== undefined) {
      this.reconcileCompletedCount(queue, completedCount);
      this.evicted.captureQueueFloor(this.jobs, queue);
    }
  }

  removeQueue(queue: string, keep: (id: JobId) => boolean = () => false): JobId[] {
    const removed: JobId[] = [];
    this.evicted.resetQueue(queue);
    for (const [id, row] of this.jobs) {
      if (row.job.queue !== queue || keep(id)) continue;
      this.remove(id);
      removed.push(id);
    }
    this.results.deleteQueue(queue, keep);
    this.queues.delete(queue);
    if (this.ids(queue).length === 0) this.knownQueues.delete(queue);
    return removed;
  }

  hydrateResults(entries: readonly PostgresCompletionResult[]): void {
    this.results.clear();
    for (const entry of entries) this.results.set(entry.jobId, entry.queue, entry.result);
  }

  put(row: PostgresStoredJob, preserveExistingResult = false): void {
    this.knownQueues.add(row.job.queue);
    const wasTracked = this.jobs.has(row.job.id);
    this.untrackCompleted(row.job.id);
    if (row.state === 'completed') {
      if (!preserveExistingResult) this.results.set(row.job.id, row.job.queue, row.result);
      const bytes = estimateStoredJobBytes(row);
      if (this.maxCompletedJobs <= 0 || bytes > this.maxCompletedPayloadBytes) {
        this.jobs.delete(row.job.id);
        this.evicted.recordOversized(row, wasTracked);
        return;
      }
      if (!wasTracked) this.evicted.consumeIfEvicted(row);
      this.jobs.set(row.job.id, stripSnapshotResult(row));
      this.completedOrder.set(row.job.id, bytes);
      this.completedBytes += bytes;
      this.trimCompletedJobs();
      return;
    }
    this.evicted.consumeById(row.job.id);
    this.jobs.set(row.job.id, stripSnapshotResult(row));
    this.results.delete(row.job.id);
  }

  claim(claimed: ClaimedPostgresJob): void {
    this.put(buildClaimedSnapshotRow(claimed, this.jobs.get(claimed.job.id)));
  }

  remove(id: JobId): void {
    this.jobs.delete(id);
    this.untrackCompleted(id);
    this.evicted.consumeById(id);
    this.results.delete(id);
  }

  evictPrunedResult(id: JobId): void {
    if (!this.jobs.has(id)) this.results.delete(id);
  }

  reconcile(
    id: JobId,
    row: PostgresStoredJob | null,
    completion: PostgresCompletionResult | null
  ): void {
    if (row) return this.put(row);
    this.remove(id);
    if (completion) this.results.set(completion.jobId, completion.queue, completion.result);
  }

  setQueueState(state: PostgresQueueState): void {
    this.queues.set(state.queue, state);
    this.knownQueues.add(state.queue);
  }

  apply(event: PostgresStoreEvent): void {
    if (event.type === 'completions-pruned') {
      for (const id of event.prunedJobIds ?? []) this.evictPrunedResult(id);
      return;
    }
    if (event.type === 'dlq-pruned') {
      for (const id of event.prunedJobIds ?? []) {
        if (this.jobs.get(id)?.state === 'failed') this.remove(id);
      }
      return;
    }
    const hasResult = Object.hasOwn(event, 'result');
    if (event.removed || event.type === 'removed') {
      this.remove(event.jobId);
      if (event.type === 'completed' && event.state === 'completed' && hasResult) {
        this.results.set(event.jobId, event.queue, event.result);
      }
      return;
    }
    const next = buildAppliedEventRow(event, this.jobs.get(event.jobId));
    if (next) this.put(next, next.state === 'completed' && !hasResult);
    else if (hasResult) this.results.set(event.jobId, event.queue, event.result);
  }

  get(id: JobId): PostgresStoredJob | null {
    return this.jobs.get(id) ?? null;
  }

  getResult(id: JobId): unknown {
    return this.results.get(id);
  }

  hasResult(id: JobId): boolean {
    return this.results.has(id);
  }

  locations(): Map<JobId, JobLocation> {
    return snapshotViews.buildSnapshotLocations(this.jobs);
  }

  completedIds(): Set<JobId> {
    return new Set(
      [...this.jobs.values()].flatMap((row) => (row.state === 'completed' ? [row.job.id] : []))
    );
  }

  completionIds(): Set<JobId> {
    return new Set([...this.completedIds(), ...this.results.keys()]);
  }

  private untrackCompleted(id: JobId): void {
    const prev = this.completedOrder.get(id);
    if (prev === undefined) return;
    this.completedOrder.delete(id);
    this.completedBytes = Math.max(0, this.completedBytes - prev);
  }

  private trimCompletedJobs(): void {
    while (
      this.completedOrder.size > this.maxCompletedJobs ||
      this.completedBytes > this.maxCompletedPayloadBytes
    ) {
      const oldest = this.completedOrder.keys().next().value;
      if (oldest === undefined) return;
      const evicted = this.jobs.get(oldest);
      this.untrackCompleted(oldest);
      this.jobs.delete(oldest);
      if (evicted?.state === 'completed') {
        this.evicted.markEvicted(oldest, evicted.job.queue);
      }
    }
  }

  reconcileCompletedCount(queue: string, dbTotal: number): void {
    if (!this.knownQueues.has(queue)) return;
    snapshotViews.reconcileEvictedCompleted(
      this.jobs,
      this.evicted.counts,
      this.knownQueues,
      queue,
      dbTotal
    );
    if (!this.evicted.counts.has(queue)) this.evicted.resetQueue(queue);
  }
  getByCustomId(customId: string): Job | null {
    return snapshotViews.findSnapshotJob(this.jobs, (job) => job.customId === customId);
  }
  getByUniqueKey(queue: string, key: string): Job | null {
    return snapshotViews.findSnapshotJob(
      this.jobs,
      (j) => j.queue === queue && j.uniqueKey === key
    );
  }
  ids(queue: string, states?: readonly PostgresJobState[]): JobId[] {
    return snapshotViews.snapshotJobIds(this.jobs, queue, states);
  }

  removeStates(queue: string, states: readonly PostgresJobState[]): number {
    if (states.includes('completed')) this.evicted.resetQueue(queue);
    let count = 0;
    for (const [id, row] of this.jobs) {
      if (row.job.queue !== queue || !states.includes(row.state)) continue;
      this.remove(id);
      count++;
    }
    return count;
  }

  queueState(queue: string): PostgresQueueState | null {
    return this.queues.get(queue) ?? null;
  }
  queueNames(): string[] {
    return [...this.knownQueues].sort();
  }
  list(
    queue: string,
    options: { state?: string | string[]; start?: number; end?: number; asc?: boolean } = {}
  ): Job[] {
    return snapshotViews.listSnapshotJobs(this.jobs, this.queues, queue, options);
  }
  counts(queue?: string): PostgresCounts {
    return snapshotViews.countSnapshotJobs(this.jobs, queue, this.evicted.counts);
  }
  countsByQueue(): ReadonlyMap<string, PostgresCounts> {
    return snapshotViews.countSnapshotJobsByQueue(this.jobs, this.knownQueues, this.evicted.counts);
  }
  priorities(queue: string): Record<number, number> {
    return snapshotViews.countSnapshotPriorities(this.jobs, queue);
  }
  dlq(queue: string, filter?: DlqFilter): DlqEntry[] {
    return snapshotViews.listSnapshotDlq(this.jobs, queue, filter);
  }
  size(): number {
    return this.jobs.size;
  }
}
