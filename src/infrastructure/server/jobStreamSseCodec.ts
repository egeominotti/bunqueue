/** SSE framing and query parsing helpers for per-job streaming HTTP endpoints. */

import type { JobStreamChunk, JobStreamEndEvent } from '../../domain/types/jobStream';
import { sseTextEncoder } from './sse/constants';

export function parseNonNegativeQueryInt(raw: string | null): number | null {
  if (raw === null || raw.trim() === '') return null;
  if (!/^\d+$/.test(raw.trim())) return Number.NaN;
  const parsed = Number(raw.trim());
  return Number.isSafeInteger(parsed) ? parsed : Number.NaN;
}

function safeJson(value: unknown): string {
  try {
    return JSON.stringify(value) ?? 'null';
  } catch {
    return 'null';
  }
}

export function encodeChunkFrame(chunk: JobStreamChunk): Uint8Array {
  const payload = safeJson({
    seq: chunk.seq,
    event: chunk.event,
    data: chunk.data,
    timestamp: chunk.timestamp,
  });
  return sseTextEncoder.encode(`id: ${chunk.seq}\nevent: ${chunk.event}\ndata: ${payload}\n\n`);
}

export function encodeDoneFrame(done: JobStreamEndEvent): Uint8Array {
  const payload = safeJson({
    jobId: done.jobId,
    state: done.state,
    ...(done.result !== undefined && { result: done.result }),
    ...(done.error !== undefined && { error: done.error }),
    ...(done.truncated && { truncated: true }),
  });
  return sseTextEncoder.encode(`event: done\ndata: ${payload}\n\n`);
}

export function isServiceUnavailableError(sanitizedMessage: string): boolean {
  return (
    sanitizedMessage === 'Internal server error' ||
    /unavailable|overloaded|shutting down|shutdown|aborted|degraded/i.test(sanitizedMessage)
  );
}
