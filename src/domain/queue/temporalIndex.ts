import type { JobId } from '../types/job';
import {
  CHUNK_CAP,
  type QueueChunkList,
  type TemporalChunk,
  chunkHasJobAt,
  compareTemporalKey,
  findChunkIndex,
  findOldestPosInChunk,
  insertIntoChunk,
  maybeCompactHead,
  newChunk,
  removeAtInChunk,
  splitTemporalChunk,
} from './temporalChunk';

export interface TemporalEntry {
  createdAt: number;
  jobId: JobId;
  queue: string;
}

type ChunkRef = TemporalChunk | TemporalChunk[];

/** Compact chunked temporal index: ~20x fewer heap objects than SkipList with O(1) monotonic push/pop. */
export class TemporalIndex {
  private readonly queues = new Map<string, QueueChunkList>();
  private readonly chunkByJobId = new Map<JobId, ChunkRef>();
  private entryCount = 0;

  get size(): number {
    return this.entryCount;
  }

  add(createdAt: number, jobId: JobId, queue: string): void {
    const existing = this.chunkByJobId.get(jobId);
    if (existing && this.hasJobAt(existing, queue, jobId, createdAt)) return;

    let list = this.queues.get(queue);
    if (!list) {
      list = { chunks: [newChunk(queue)], head: 0 };
      this.queues.set(queue, list);
    }

    const lastIdx = list.chunks.length - 1;
    let chunk = list.chunks[lastIdx];

    if (chunk.len === 0) {
      chunk.ts[0] = createdAt;
      chunk.ids[0] = jobId;
      chunk.len = 1;
    } else {
      const lastPos = chunk.len - 1;
      const cmpLast = compareTemporalKey(createdAt, jobId, chunk.ts[lastPos], chunk.ids[lastPos]);
      if (cmpLast > 0) {
        if (chunk.len < CHUNK_CAP) {
          chunk.ts[chunk.len] = createdAt;
          chunk.ids[chunk.len] = jobId;
          chunk.len++;
        } else {
          chunk = newChunk(queue);
          chunk.ts[0] = createdAt;
          chunk.ids[0] = jobId;
          chunk.len = 1;
          list.chunks.push(chunk);
        }
      } else {
        const targetIdx = findChunkIndex(list, createdAt, jobId);
        chunk = this.insertSorted(list, targetIdx, list.chunks[targetIdx], createdAt, jobId);
      }
    }

    this.trackChunkRef(jobId, chunk);
    this.entryCount++;
  }

  getOldJobs(
    queue: string,
    threshold: number,
    limit: number
  ): Array<{ jobId: JobId; createdAt: number }> {
    if (limit <= 0) return [];
    const list = this.queues.get(queue);
    if (!list) return [];

    const result: Array<{ jobId: JobId; createdAt: number }> = [];
    for (let ci = list.head; ci < list.chunks.length && result.length < limit; ci++) {
      const chunk = list.chunks[ci];
      for (let i = 0; i < chunk.len && result.length < limit; i++) {
        const ts = chunk.ts[i];
        if (ts > threshold) return result;
        result.push({ jobId: chunk.ids[i], createdAt: ts });
      }
    }
    return result;
  }

  remove(jobId: JobId): void {
    const ref = this.chunkByJobId.get(jobId);
    if (!ref) return;

    if (!Array.isArray(ref)) {
      const pos = findOldestPosInChunk(ref, jobId);
      if (pos === -1) return;
      removeAtInChunk(ref, pos);
      if (findOldestPosInChunk(ref, jobId) === -1) this.chunkByJobId.delete(jobId);
      this.entryCount--;
      if (ref.len === 0) this.removeEmptyChunk(ref);
      return;
    }

    let bestIdx = -1;
    let bestPos = -1;
    let bestTs = Number.POSITIVE_INFINITY;
    for (let i = 0; i < ref.length; i++) {
      const chunk = ref[i];
      const pos = findOldestPosInChunk(chunk, jobId);
      if (pos !== -1 && (bestIdx === -1 || chunk.ts[pos] < bestTs)) {
        bestTs = chunk.ts[pos];
        bestIdx = i;
        bestPos = pos;
      }
    }
    if (bestIdx === -1) return;

    const targetChunk = ref[bestIdx];
    removeAtInChunk(targetChunk, bestPos);
    this.entryCount--;
    if (findOldestPosInChunk(targetChunk, jobId) === -1) {
      ref.splice(bestIdx, 1);
      if (ref.length === 0) this.chunkByJobId.delete(jobId);
      else if (ref.length === 1) this.chunkByJobId.set(jobId, ref[0]);
    }
    if (targetChunk.len === 0) this.removeEmptyChunk(targetChunk);
  }

  clearQueue(queue: string): void {
    const list = this.queues.get(queue);
    if (!list) return;

    for (let ci = list.head; ci < list.chunks.length; ci++) {
      const chunk = list.chunks[ci];
      for (let i = 0; i < chunk.len; i++) {
        this.untrackChunkRef(chunk.ids[i], chunk);
      }
      this.entryCount -= chunk.len;
    }
    this.queues.delete(queue);
  }

  cleanOrphaned(validJobIds: { has(jobId: JobId): boolean }): number {
    let removed = 0;
    for (const [queue, list] of this.queues) {
      let writeChunk = list.head;
      for (let ci = list.head; ci < list.chunks.length; ci++) {
        const chunk = list.chunks[ci];
        let w = 0;
        for (let r = 0; r < chunk.len; r++) {
          const id = chunk.ids[r];
          if (validJobIds.has(id)) {
            if (w !== r) {
              chunk.ts[w] = chunk.ts[r];
              chunk.ids[w] = id;
            }
            w++;
          } else {
            this.chunkByJobId.delete(id);
            removed++;
          }
        }
        for (let k = w; k < chunk.len; k++) chunk.ids[k] = undefined as unknown as JobId;
        chunk.len = w;
        if (w > 0) list.chunks[writeChunk++] = chunk;
      }
      list.chunks.length = writeChunk;
      if (list.head >= list.chunks.length) this.queues.delete(queue);
      else maybeCompactHead(list);
    }
    this.entryCount -= removed;
    return removed;
  }

  clear(): void {
    this.queues.clear();
    this.chunkByJobId.clear();
    this.entryCount = 0;
  }

  private hasJobAt(ref: ChunkRef, queue: string, jobId: JobId, createdAt: number): boolean {
    if (!Array.isArray(ref)) return chunkHasJobAt(ref, queue, jobId, createdAt);
    for (let i = 0; i < ref.length; i++) {
      if (chunkHasJobAt(ref[i], queue, jobId, createdAt)) return true;
    }
    return false;
  }

  private insertSorted(
    list: QueueChunkList,
    chunkIdx: number,
    chunk: TemporalChunk,
    createdAt: number,
    jobId: JobId
  ): TemporalChunk {
    if (chunk.len === CHUNK_CAP) {
      const right = splitTemporalChunk(list, chunkIdx, chunk);
      for (let i = 0; i < right.len; i++) {
        this.replaceChunkRef(right.ids[i], chunk, right);
      }
      if (
        compareTemporalKey(createdAt, jobId, chunk.ts[chunk.len - 1], chunk.ids[chunk.len - 1]) > 0
      ) {
        chunk = right;
      }
    }
    insertIntoChunk(chunk, createdAt, jobId);
    return chunk;
  }

  private removeEmptyChunk(chunk: TemporalChunk): void {
    const list = this.queues.get(chunk.queue);
    if (!list) return;
    if (list.chunks[list.head] === chunk) {
      list.chunks[list.head] = undefined as unknown as TemporalChunk;
      list.head++;
      if (list.head >= list.chunks.length) this.queues.delete(chunk.queue);
      else maybeCompactHead(list);
      return;
    }
    const idx = list.chunks.indexOf(chunk, list.head);
    if (idx !== -1) list.chunks.splice(idx, 1);
    if (list.head >= list.chunks.length) this.queues.delete(chunk.queue);
    else maybeCompactHead(list);
  }

  private trackChunkRef(jobId: JobId, chunk: TemporalChunk): void {
    const existing = this.chunkByJobId.get(jobId);
    if (!existing) {
      this.chunkByJobId.set(jobId, chunk);
    } else if (existing === chunk) {
      // Same chunk holds multiple timestamps for this jobId; keep single ref.
    } else if (Array.isArray(existing)) {
      if (!existing.includes(chunk)) existing.push(chunk);
    } else {
      this.chunkByJobId.set(jobId, [existing, chunk]);
    }
  }

  private replaceChunkRef(jobId: JobId, from: TemporalChunk, to: TemporalChunk): void {
    const existing = this.chunkByJobId.get(jobId);
    if (!existing) return;
    if (!Array.isArray(existing)) {
      if (existing === from) {
        this.chunkByJobId.set(jobId, findOldestPosInChunk(from, jobId) !== -1 ? [from, to] : to);
      }
      return;
    }
    if (!existing.includes(to)) existing.push(to);
    if (findOldestPosInChunk(from, jobId) === -1) {
      const idx = existing.indexOf(from);
      if (idx !== -1) existing.splice(idx, 1);
      if (existing.length === 1) this.chunkByJobId.set(jobId, existing[0]);
    }
  }

  private untrackChunkRef(jobId: JobId, chunk: TemporalChunk): void {
    const existing = this.chunkByJobId.get(jobId);
    if (!existing) return;
    if (!Array.isArray(existing)) {
      if (existing === chunk) this.chunkByJobId.delete(jobId);
      return;
    }
    const idx = existing.indexOf(chunk);
    if (idx !== -1) existing.splice(idx, 1);
    if (existing.length === 0) this.chunkByJobId.delete(jobId);
    else if (existing.length === 1) this.chunkByJobId.set(jobId, existing[0]);
  }
}
