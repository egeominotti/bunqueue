/** Incremental per-job streaming types, pre-I/O validation, and command helpers. */

import type { Command, Response } from './connection-types.js';

export const DEFAULT_STREAM_EVENT = 'chunk';
export const RESERVED_STREAM_EVENTS = new Set<string>(['done']);
export const MAX_STREAM_EVENT_LENGTH = 64;
export const MAX_STREAM_JOB_ID_LENGTH = 256;
export const MAX_STREAM_CHUNK_BYTES = 64 * 1024;
export const MAX_STREAM_CHUNKS_PER_JOB = 1_024;
const utf8Encoder = new TextEncoder();

export interface JobStreamChunk {
  readonly seq: number;
  readonly event: string;
  readonly data: unknown;
  readonly timestamp: number;
}

export interface JobStreamReceipt {
  readonly seq: number;
  readonly event: string;
  readonly timestamp: number;
}

export interface JobStreamResult {
  readonly chunks: JobStreamChunk[];
  readonly closed: boolean;
  readonly state?: string;
  readonly result?: unknown;
  readonly error?: string;
  readonly truncated: boolean;
}

export interface JobStreamEndEvent {
  readonly type: 'done';
  readonly jobId: string;
  readonly state: string;
  readonly result?: unknown;
  readonly error?: string;
  readonly truncated?: boolean;
}

export type JobStreamEvent = ({ readonly type: 'chunk' } & JobStreamChunk) | JobStreamEndEvent;

export interface StreamChunkOptions {
  readonly event?: string;
}

export interface GetJobStreamOptions {
  readonly afterSeq?: number;
  readonly limit?: number;
}

export interface StreamJobOptions {
  readonly afterSeq?: number;
  readonly signal?: AbortSignal;
}

export type CommandCaller = (command: Command) => Promise<Response>;

export function normalizeJobId(value: unknown): string {
  if (typeof value !== 'string' || value.length === 0 || value.length > MAX_STREAM_JOB_ID_LENGTH) {
    throw new Error(
      `Job ID must be a non-empty string (1..${MAX_STREAM_JOB_ID_LENGTH} characters)`
    );
  }
  return value;
}

export function normalizeStreamEvent(value: unknown): string {
  if (value === undefined || value === null) return DEFAULT_STREAM_EVENT;
  if (typeof value !== 'string') {
    throw new Error('Stream event name must be a string');
  }
  const trimmed = value.trim();
  if (trimmed.length === 0 || trimmed.length > MAX_STREAM_EVENT_LENGTH) {
    throw new Error(`Stream event name must be 1 to ${MAX_STREAM_EVENT_LENGTH} characters`);
  }
  if (/[\r\n\0]/.test(value)) {
    throw new Error('Stream event name cannot contain CR, LF, or NUL characters');
  }
  if (RESERVED_STREAM_EVENTS.has(trimmed)) {
    throw new Error(`Stream event name "${trimmed}" is reserved`);
  }
  return trimmed;
}

export function assertStreamChunkData(data: unknown): number {
  if (data === undefined) {
    throw new Error('Stream chunk data is required');
  }
  let serialized: string;
  try {
    const json = JSON.stringify(data);
    if (json === undefined) {
      throw new Error('Stream chunk data must be JSON-serializable');
    }
    serialized = json;
  } catch (err) {
    if (err instanceof Error && err.message.startsWith('Stream chunk data')) throw err;
    throw new Error('Stream chunk data must be JSON-serializable');
  }
  const bytes = utf8Encoder.encode(serialized).byteLength;
  if (bytes > MAX_STREAM_CHUNK_BYTES) {
    throw new Error(
      `Stream chunk data (${bytes} bytes) exceeds maximum ${MAX_STREAM_CHUNK_BYTES} bytes`
    );
  }
  return bytes;
}

export function normalizeAfterSeq(value: unknown): number {
  if (value === undefined || value === null) return 0;
  if (typeof value !== 'number' || !Number.isSafeInteger(value) || value < 0) {
    throw new Error('afterSeq must be a non-negative safe integer');
  }
  return value;
}

export function normalizeStreamLimit(value: unknown): number | undefined {
  if (value === undefined || value === null) return undefined;
  if (typeof value !== 'number' || !Number.isSafeInteger(value) || value < 1) {
    throw new Error('limit must be a positive safe integer');
  }
  return Math.min(value, MAX_STREAM_CHUNKS_PER_JOB);
}

export async function sendJobStreamChunk(
  call: CommandCaller,
  id: string,
  data: unknown,
  opts?: StreamChunkOptions,
  token?: string
): Promise<JobStreamReceipt> {
  const validId = normalizeJobId(id);
  const event = normalizeStreamEvent(opts?.event);
  assertStreamChunkData(data);
  const response = await call({
    cmd: 'StreamChunk',
    id: validId,
    data,
    event,
    ...(token ? { token } : {}),
  });
  const payload = response.data as Partial<JobStreamReceipt> | undefined;
  return {
    seq: typeof payload?.seq === 'number' ? payload.seq : 0,
    event: typeof payload?.event === 'string' ? payload.event : event,
    timestamp: typeof payload?.timestamp === 'number' ? payload.timestamp : Date.now(),
  };
}

export async function getJobStream(
  call: CommandCaller,
  id: string,
  opts?: GetJobStreamOptions
): Promise<JobStreamResult> {
  const validId = normalizeJobId(id);
  const afterSeq = normalizeAfterSeq(opts?.afterSeq);
  const limit = normalizeStreamLimit(opts?.limit);
  const response = await call({
    cmd: 'GetJobStream',
    id: validId,
    afterSeq,
    ...(limit !== undefined ? { limit } : {}),
  });
  const payload = response.data as Partial<JobStreamResult> | undefined;
  return {
    chunks: Array.isArray(payload?.chunks) ? (payload.chunks as JobStreamChunk[]) : [],
    closed: payload?.closed === true,
    ...(typeof payload?.state === 'string' ? { state: payload.state } : {}),
    ...(payload?.result !== undefined ? { result: payload.result } : {}),
    ...(typeof payload?.error === 'string' ? { error: payload.error } : {}),
    truncated: payload?.truncated === true,
  };
}
