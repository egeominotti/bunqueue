/** Bounded in-memory per-job chunk ring buffer and live subscriber registry. */

import {
  MAX_STREAM_BYTES_PER_JOB,
  MAX_STREAM_CHUNKS_PER_JOB,
  MAX_STREAM_JOBS,
  STREAM_CLOSED_TTL_MS,
  type JobStreamChunk,
  type JobStreamEndEvent,
  type JobStreamResult,
  type JobStreamSubscriber,
} from '../types/jobStream';

export interface JobStreamStoreOptions {
  readonly maxChunksPerJob?: number;
  readonly maxBytesPerJob?: number;
  readonly maxJobs?: number;
  readonly closedTtlMs?: number;
}

interface StoredChunk {
  readonly chunk: JobStreamChunk;
  readonly bytes: number;
}

interface JobStreamEntry {
  queue?: string;
  lastSeq: number;
  bytes: number;
  chunks: StoredChunk[];
  closed: boolean;
  closedAt: number | null;
  finalState?: string;
  result?: unknown;
  error?: string;
}

export class JobStreamStore {
  private readonly maxChunksPerJob: number;
  private readonly maxBytesPerJob: number;
  private readonly maxJobs: number;
  private readonly closedTtlMs: number;
  private readonly entries = new Map<string, JobStreamEntry>();
  private readonly subscribers = new Map<string, Set<JobStreamSubscriber>>();

  constructor(options: JobStreamStoreOptions = {}) {
    this.maxChunksPerJob = options.maxChunksPerJob ?? MAX_STREAM_CHUNKS_PER_JOB;
    this.maxBytesPerJob = options.maxBytesPerJob ?? MAX_STREAM_BYTES_PER_JOB;
    this.maxJobs = options.maxJobs ?? MAX_STREAM_JOBS;
    this.closedTtlMs = options.closedTtlMs ?? STREAM_CLOSED_TTL_MS;
  }

  get size(): number {
    return this.entries.size;
  }

  get subscriberCount(): number {
    let total = 0;
    for (const set of this.subscribers.values()) total += set.size;
    return total;
  }

  has(jobId: string): boolean {
    return this.entries.has(jobId);
  }

  hasSubscribers(jobId: string): boolean {
    const subs = this.subscribers.get(jobId);
    return subs !== undefined && subs.size > 0;
  }

  append(
    jobId: string,
    data: unknown,
    event: string,
    now: number,
    byteSize: number,
    queue?: string
  ): JobStreamChunk {
    let entry = this.entries.get(jobId);
    if (entry) {
      this.entries.delete(jobId);
      this.entries.set(jobId, entry);
      if (queue !== undefined) entry.queue = queue;
      if (entry.closed) {
        entry.closed = false;
        entry.closedAt = null;
        entry.finalState = undefined;
        entry.result = undefined;
        entry.error = undefined;
      }
    } else {
      this.evictIfFull(now);
      entry = {
        queue,
        lastSeq: 0,
        bytes: 0,
        chunks: [],
        closed: false,
        closedAt: null,
      };
      this.entries.set(jobId, entry);
    }

    const chunk: JobStreamChunk = {
      seq: ++entry.lastSeq,
      event,
      data,
      timestamp: now,
    };
    entry.chunks.push({ chunk, bytes: byteSize });
    entry.bytes += byteSize;

    while (
      entry.chunks.length > 1 &&
      (entry.chunks.length > this.maxChunksPerJob || entry.bytes > this.maxBytesPerJob)
    ) {
      const removed = entry.chunks.shift()!;
      entry.bytes -= removed.bytes;
    }

    const subs = this.subscribers.get(jobId);
    if (subs) {
      for (const sub of [...subs]) {
        try {
          sub.onChunk(chunk);
        } catch {
          // Subscriber isolation: one listener cannot break streaming for others.
        }
      }
    }
    return chunk;
  }

  reopen(jobId: string): void {
    const entry = this.entries.get(jobId);
    if (!entry || !entry.closed) return;
    entry.closed = false;
    entry.closedAt = null;
    entry.finalState = undefined;
    entry.result = undefined;
    entry.error = undefined;
  }

  markTerminal(
    jobId: string,
    state: string,
    now: number,
    outcome?: { readonly result?: unknown; readonly error?: string }
  ): void {
    const entry = this.entries.get(jobId);
    const subs = this.subscribers.get(jobId);
    if (!entry && (!subs || subs.size === 0)) return;

    if (entry) {
      entry.closed = true;
      entry.closedAt = now;
      entry.finalState = state;
      entry.result = outcome?.result;
      entry.error = outcome?.error;
    }

    if (subs) {
      this.subscribers.delete(jobId);
      const done: JobStreamEndEvent = {
        type: 'done',
        jobId,
        state,
        ...(outcome?.result !== undefined && { result: outcome.result }),
        ...(outcome?.error !== undefined && { error: outcome.error }),
      };
      for (const sub of [...subs]) {
        try {
          sub.onDone(done);
        } catch {
          // Listener isolation.
        }
      }
    }
  }

  read(jobId: string, afterSeq: number, limit?: number, now = Date.now()): JobStreamResult {
    const entry = this.entries.get(jobId);
    if (!entry) {
      return { chunks: [], closed: false, truncated: false };
    }
    if (entry.closed && entry.closedAt !== null && now - entry.closedAt > this.closedTtlMs) {
      this.entries.delete(jobId);
      return { chunks: [], closed: false, truncated: false };
    }

    const filtered: JobStreamChunk[] = [];
    for (let i = 0; i < entry.chunks.length; i++) {
      const chunk = entry.chunks[i].chunk;
      if (chunk.seq > afterSeq) {
        filtered.push(chunk);
        if (limit !== undefined && filtered.length >= limit) break;
      }
    }
    const truncated = filtered.length > 0 && filtered[0].seq > afterSeq + 1;

    return {
      chunks: filtered,
      closed: entry.closed,
      ...(entry.finalState !== undefined && { state: entry.finalState }),
      ...(entry.result !== undefined && { result: entry.result }),
      ...(entry.error !== undefined && { error: entry.error }),
      truncated,
    };
  }

  subscribe(jobId: string, subscriber: JobStreamSubscriber): () => void {
    let set = this.subscribers.get(jobId);
    if (!set) {
      set = new Set<JobStreamSubscriber>();
      this.subscribers.set(jobId, set);
    }
    set.add(subscriber);
    return () => {
      const current = this.subscribers.get(jobId);
      if (!current) return;
      current.delete(subscriber);
      if (current.size === 0) this.subscribers.delete(jobId);
    };
  }

  delete(jobId: string, now = Date.now()): void {
    this.markTerminal(jobId, 'unknown', now);
    this.entries.delete(jobId);
  }

  markQueueObliterated(queue: string, now = Date.now()): void {
    for (const [id, entry] of [...this.entries]) {
      if (entry.queue !== queue) continue;
      this.markTerminal(id, 'unknown', now);
      this.entries.delete(id);
    }
  }

  pruneExpired(now = Date.now()): number {
    let removed = 0;
    for (const [id, entry] of [...this.entries]) {
      if (entry.closed && entry.closedAt !== null && now - entry.closedAt > this.closedTtlMs) {
        this.entries.delete(id);
        removed++;
      }
    }
    return removed;
  }

  clear(): void {
    for (const [jobId, subs] of [...this.subscribers]) {
      const done: JobStreamEndEvent = { type: 'done', jobId, state: 'unknown' };
      for (const sub of [...subs]) {
        try {
          sub.onDone(done);
        } catch {
          // Ignore shutdown listener errors.
        }
      }
    }
    this.subscribers.clear();
    this.entries.clear();
  }

  private evictIfFull(now: number): void {
    if (this.entries.size < this.maxJobs) return;
    // Prefer evicting an expired closed entry first, then oldest closed entry, then LRU oldest.
    let oldestClosed: string | null = null;
    for (const [id, entry] of this.entries) {
      if (entry.closed && entry.closedAt !== null && now - entry.closedAt > this.closedTtlMs) {
        this.entries.delete(id);
        return;
      }
      if (entry.closed && oldestClosed === null) oldestClosed = id;
    }
    if (oldestClosed !== null) {
      this.entries.delete(oldestClosed);
      return;
    }
    const oldest = this.entries.keys().next().value;
    if (oldest !== undefined) this.entries.delete(oldest);
  }
}
