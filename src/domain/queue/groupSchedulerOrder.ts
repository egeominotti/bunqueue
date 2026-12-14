import { copyGroupFifoOrder, getGroupFifoOrder } from '../job/groupFifoOrder';
import { sliceInclusiveRange } from '../types/group';
import { cloneJob, type Job, type JobId } from '../types/job';
import type { HeapEntry } from '../types/priorityQueue';
import { IndexedPriorityQueue } from './priorityQueue';

export type GroupPlacement =
  { kind: 'plain' } | { kind: 'group'; groupId: string } | { kind: 'delayed' };

export interface GroupLane {
  readonly jobs: IndexedPriorityQueue;
  previous: string;
  next: string;
  inRotation: boolean;
}

export interface GroupQueueState {
  readonly jobs: Map<JobId, Job>;
  readonly placements: Map<JobId, GroupPlacement>;
  readonly plain: IndexedPriorityQueue;
  readonly delayed: IndexedPriorityQueue;
  readonly lanes: Map<string, GroupLane>;
  readonly groupCounts: Map<string, number>;
  groupedCount: number;
  cursor: string | null;
  rotationSize: number;
}

export interface GroupEligibility {
  eligible: boolean;
  retryAt: number | null;
}

export interface GroupCandidate {
  job: Job | null;
  nextRunAt: number | null;
}

export function orderedGroupClone(job: Job, runAt = job.runAt): Job {
  const clone = cloneJob(job, { lifo: false, runAt });
  copyGroupFifoOrder(job, clone);
  return clone;
}

export function nextGroupCheckAt(job: Job): number {
  if (job.ttl === null) return job.runAt;
  return Math.min(job.runAt, job.createdAt + job.ttl + 1);
}

function compareOrder(left: bigint, right: bigint): number {
  return left < right ? -1 : left > right ? 1 : 0;
}

export function compareGroupFifoEntries(left: HeapEntry, right: HeapEntry): number {
  if (left.priority !== right.priority) return left.priority - right.priority;
  const order = compareOrder(
    left.groupFifoOrder ?? left.generation,
    right.groupFifoOrder ?? right.generation
  );
  if (order !== 0) return order;
  return left.jobId < right.jobId ? -1 : left.jobId > right.jobId ? 1 : 0;
}

export function compareGroupWakeEntries(left: HeapEntry, right: HeapEntry): number {
  if (left.runAt !== right.runAt) return left.runAt - right.runAt;
  if (left.groupFifoOrder !== undefined && right.groupFifoOrder !== undefined) {
    const order = compareOrder(left.groupFifoOrder, right.groupFifoOrder);
    if (order !== 0) return order;
  }
  return left.jobId < right.jobId ? -1 : left.jobId > right.jobId ? 1 : 0;
}

export function createGroupQueueState(): GroupQueueState {
  return {
    jobs: new Map(),
    placements: new Map(),
    plain: new IndexedPriorityQueue(),
    delayed: new IndexedPriorityQueue(undefined, compareGroupWakeEntries, getGroupFifoOrder),
    lanes: new Map(),
    groupCounts: new Map(),
    groupedCount: 0,
    cursor: null,
    rotationSize: 0,
  };
}

export function compactGroupState(state: GroupQueueState, staleThreshold: number): void {
  if (state.plain.needsCompaction(staleThreshold)) state.plain.compact();
  if (state.delayed.needsCompaction(staleThreshold)) state.delayed.compact();
  for (const lane of state.lanes.values()) {
    if (lane.jobs.needsCompaction(staleThreshold)) lane.jobs.compact();
  }
}

export function attachGroupLane(state: GroupQueueState, groupId: string, lane: GroupLane): void {
  if (state.cursor === null) {
    lane.previous = groupId;
    lane.next = groupId;
    state.cursor = groupId;
  } else {
    const cursor = state.lanes.get(state.cursor)!;
    const tail = state.lanes.get(cursor.previous)!;
    lane.previous = cursor.previous;
    lane.next = state.cursor;
    tail.next = groupId;
    cursor.previous = groupId;
  }
  lane.inRotation = true;
  state.rotationSize++;
}

export function detachGroupLane(state: GroupQueueState, groupId: string, lane: GroupLane): void {
  if (!lane.inRotation) return;
  if (state.rotationSize === 1) {
    state.cursor = null;
  } else {
    const previous = state.lanes.get(lane.previous)!;
    const next = state.lanes.get(lane.next)!;
    previous.next = lane.next;
    next.previous = lane.previous;
    if (state.cursor === groupId) state.cursor = lane.next;
  }
  lane.inRotation = false;
  state.rotationSize--;
  if (lane.jobs.isEmpty && !state.groupCounts.has(groupId)) state.lanes.delete(groupId);
}

/** Deterministic group order matching PG `bunqueue_jobs_group_ready_idx`. */
export function compareGroupJobsForListing(left: Job, right: Job): number {
  if (left.priority !== right.priority) return left.priority - right.priority;
  if (left.runAt !== right.runAt) return left.runAt - right.runAt;
  const order = compareOrder(getGroupFifoOrder(left) ?? 0n, getGroupFifoOrder(right) ?? 0n);
  if (order !== 0) return order;
  return left.id < right.id ? -1 : left.id > right.id ? 1 : 0;
}

export function listPendingGroupEntries(
  state: GroupQueueState | undefined
): Array<{ id: string; count: number }> {
  if (!state || state.groupCounts.size === 0) return [];
  const entries: Array<{ id: string; count: number }> = [];
  for (const [id, count] of state.groupCounts) {
    if (count > 0) entries.push({ id, count });
  }
  entries.sort((left, right) => (left.id < right.id ? -1 : left.id > right.id ? 1 : 0));
  return entries;
}

export function listGroupJobs(
  state: GroupQueueState | undefined,
  groupId: string,
  start = 0,
  end = -1
): Job[] {
  if (!state || (state.groupCounts.get(groupId) ?? 0) === 0) return [];
  const jobs: Job[] = [];
  for (const job of state.jobs.values()) {
    if (job.groupId === groupId) jobs.push(job);
  }
  jobs.sort(compareGroupJobsForListing);
  return sliceInclusiveRange(jobs, start, end);
}

export function countGroupJobPriorities(
  state: GroupQueueState | undefined,
  groupId: string,
  priorities?: readonly number[]
): Record<string, number> {
  const counts = new Map<number, number>();
  if (state && (state.groupCounts.get(groupId) ?? 0) > 0) {
    for (const job of state.jobs.values()) {
      if (job.groupId !== groupId) continue;
      counts.set(job.priority, (counts.get(job.priority) ?? 0) + 1);
    }
  }
  if (priorities !== undefined) {
    const result: Record<string, number> = {};
    for (const priority of priorities) {
      result[String(priority)] = counts.get(priority) ?? 0;
    }
    return result;
  }
  const result: Record<string, number> = {};
  for (const [priority, count] of [...counts.entries()].sort(([a], [b]) => a - b)) {
    result[String(priority)] = count;
  }
  return result;
}
