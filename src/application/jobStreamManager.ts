/** Per-job incremental streaming coordination inside QueueManager. */

import type { JobId, JobLock } from '../domain/types/job';
import { EventType, type JobEvent, type JobLocation } from '../domain/types/queue';
import {
  assertStreamChunkData,
  normalizeAfterSeq,
  normalizeStreamEvent,
  normalizeStreamLimit,
  normalizeStreamToken,
  type JobStreamReceipt,
  type JobStreamResult,
  type JobStreamSubscriber,
} from '../domain/types/jobStream';
import type { JobStreamStore } from '../domain/queue/jobStreamStore';

export interface JobStreamManagerContext {
  readonly jobIndex: Map<JobId, JobLocation>;
  readonly jobLocks: Map<JobId, JobLock>;
  readonly jobStreamStore: JobStreamStore;
  readonly completedJobs: { has(id: JobId): boolean };
  verifyLock(id: JobId, token: string): boolean;
  getResult(id: JobId): unknown;
  getRemovedResult(id: JobId): { found: boolean; result: unknown };
  getDlqError(id: JobId, queueName: string): string | undefined;
}

export function appendJobStreamChunk(
  id: JobId,
  data: unknown,
  ctx: JobStreamManagerContext,
  event?: string,
  token?: string
): JobStreamReceipt {
  const normalizedEvent = normalizeStreamEvent(event);
  const byteSize = assertStreamChunkData(data);
  const normalizedToken = normalizeStreamToken(token);

  const location = ctx.jobIndex.get(id);
  if (location?.type !== 'processing') {
    throw new Error('Job not found or not active');
  }

  const now = Date.now();
  if (normalizedToken !== undefined) {
    if (!ctx.verifyLock(id, normalizedToken)) {
      throw new Error('Invalid or expired lock token');
    }
  } else {
    const lock = ctx.jobLocks.get(id);
    if (lock && lock.expiresAt <= now) {
      throw new Error('Invalid or expired lock token');
    }
  }

  const chunk = ctx.jobStreamStore.append(
    String(id),
    data,
    normalizedEvent,
    now,
    byteSize,
    location.queueName
  );
  return { seq: chunk.seq, event: chunk.event, timestamp: chunk.timestamp };
}

export function resolveJobStreamSnapshot(
  id: JobId,
  ctx: JobStreamManagerContext,
  afterSeq?: number,
  limit?: number
): JobStreamResult {
  const normalizedAfter = normalizeAfterSeq(afterSeq);
  const normalizedLimit = normalizeStreamLimit(limit);
  const now = Date.now();
  const base = ctx.jobStreamStore.read(String(id), normalizedAfter, normalizedLimit, now);
  if (base.closed) return base;

  const location = ctx.jobIndex.get(id);
  if (location) {
    if (location.type === 'processing') {
      return { ...base, closed: false, state: 'active' };
    }
    if (location.type === 'queue') {
      return { ...base, closed: false, state: 'waiting' };
    }
    if (location.type === 'completed') {
      const result = ctx.getResult(id);
      return {
        ...base,
        closed: true,
        state: 'completed',
        ...(result !== undefined && { result }),
      };
    }
    const error = ctx.getDlqError(id, location.queueName);
    return {
      ...base,
      closed: true,
      state: 'failed',
      ...(error !== undefined && { error }),
    };
  }

  const removed = ctx.getRemovedResult(id);
  if (removed.found) {
    return {
      ...base,
      closed: true,
      state: 'completed',
      ...(removed.result !== undefined && { result: removed.result }),
    };
  }
  if (ctx.completedJobs.has(id)) {
    const result = ctx.getResult(id);
    return {
      ...base,
      closed: true,
      state: 'completed',
      ...(result !== undefined && { result }),
    };
  }
  return { ...base, closed: true, state: 'unknown' };
}

export function subscribeJobStreamSync(
  id: JobId,
  afterSeq: number | undefined,
  subscriber: JobStreamSubscriber,
  ctx: JobStreamManagerContext
): { readonly snapshot: JobStreamResult; readonly unsubscribe: () => void } {
  const normalizedAfter = normalizeAfterSeq(afterSeq);
  // Capture-before-replay: register live listener BEFORE reading snapshot.
  const unsubscribe = ctx.jobStreamStore.subscribe(String(id), subscriber);
  const snapshot = resolveJobStreamSnapshot(id, ctx, normalizedAfter);
  if (snapshot.closed) unsubscribe();
  return { snapshot, unsubscribe };
}

export function handleJobStreamLifecycleEvent(event: JobEvent, store: JobStreamStore): void {
  const id = String(event.jobId);
  if (!id) return;
  switch (event.eventType) {
    case EventType.Completed:
      store.markTerminal(id, 'completed', event.timestamp, {
        ...(event.data !== undefined && { result: event.data }),
      });
      return;
    case EventType.Failed:
      // Retryable failures (terminal === false) MUST keep the stream open for the next attempt.
      if (event.terminal === false) return;
      store.markTerminal(id, 'failed', event.timestamp, {
        ...(event.error !== undefined && { error: event.error }),
      });
      return;
    case EventType.Removed:
      store.markTerminal(id, 'unknown', event.timestamp);
      return;
    case EventType.Retried:
    case EventType.Pushed:
      store.reopen(id);
      return;
    default:
      return;
  }
}
