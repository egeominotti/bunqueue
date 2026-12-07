import type { JobId } from '../types/job';

export const CHUNK_CAP = 128;
const CHUNK_HALF = CHUNK_CAP >> 1;

export interface TemporalChunk {
  readonly queue: string;
  readonly ts: Float64Array;
  readonly ids: JobId[];
  len: number;
}

export interface QueueChunkList {
  chunks: TemporalChunk[];
  head: number;
}

export function newChunk(queue: string): TemporalChunk {
  return { queue, ts: new Float64Array(CHUNK_CAP), ids: new Array<JobId>(CHUNK_CAP), len: 0 };
}

export function compareTemporalKey(tsA: number, idA: JobId, tsB: number, idB: JobId): number {
  return tsA - tsB || (idA < idB ? -1 : idA > idB ? 1 : 0);
}

export function chunkHasJobAt(
  chunk: TemporalChunk,
  queue: string,
  jobId: JobId,
  createdAt: number
): boolean {
  if (chunk.queue !== queue) return false;
  for (let i = 0; i < chunk.len; i++) {
    if (chunk.ts[i] === createdAt && chunk.ids[i] === jobId) return true;
  }
  return false;
}

export function findOldestPosInChunk(chunk: TemporalChunk, jobId: JobId): number {
  for (let i = 0; i < chunk.len; i++) {
    if (chunk.ids[i] === jobId) return i;
  }
  return -1;
}

export function findChunkIndex(list: QueueChunkList, createdAt: number, jobId: JobId): number {
  let lo = list.head;
  let hi = list.chunks.length - 1;
  while (lo < hi) {
    const mid = (lo + hi) >>> 1;
    const chunk = list.chunks[mid];
    const last = chunk.len - 1;
    if (compareTemporalKey(createdAt, jobId, chunk.ts[last], chunk.ids[last]) > 0) lo = mid + 1;
    else hi = mid;
  }
  return lo;
}

export function splitTemporalChunk(
  list: QueueChunkList,
  chunkIdx: number,
  chunk: TemporalChunk
): TemporalChunk {
  const right = newChunk(chunk.queue);
  for (let i = 0; i < CHUNK_HALF; i++) {
    const src = CHUNK_HALF + i;
    right.ts[i] = chunk.ts[src];
    right.ids[i] = chunk.ids[src];
    chunk.ids[src] = undefined as unknown as JobId;
  }
  chunk.len = CHUNK_HALF;
  right.len = CHUNK_HALF;
  list.chunks.splice(chunkIdx + 1, 0, right);
  return right;
}

export function insertIntoChunk(chunk: TemporalChunk, createdAt: number, jobId: JobId): void {
  let lo = 0;
  let hi = chunk.len;
  while (lo < hi) {
    const mid = (lo + hi) >>> 1;
    if (compareTemporalKey(chunk.ts[mid], chunk.ids[mid], createdAt, jobId) < 0) lo = mid + 1;
    else hi = mid;
  }
  for (let i = chunk.len; i > lo; i--) {
    chunk.ts[i] = chunk.ts[i - 1];
    chunk.ids[i] = chunk.ids[i - 1];
  }
  chunk.ts[lo] = createdAt;
  chunk.ids[lo] = jobId;
  chunk.len++;
}

export function removeAtInChunk(chunk: TemporalChunk, pos: number): void {
  const last = chunk.len - 1;
  for (let i = pos; i < last; i++) {
    chunk.ts[i] = chunk.ts[i + 1];
    chunk.ids[i] = chunk.ids[i + 1];
  }
  chunk.ids[last] = undefined as unknown as JobId;
  chunk.len = last;
}

export function maybeCompactHead(list: QueueChunkList): void {
  if (list.head >= 64 && list.head * 2 >= list.chunks.length) {
    list.chunks = list.chunks.slice(list.head);
    list.head = 0;
  }
}
