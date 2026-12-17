/** Per-job Server-Sent Events (SSE) and JSON snapshot endpoint handler. */

import { jobId } from '../../domain/types/job';
import {
  MAX_STREAM_BYTES_PER_JOB,
  normalizeAfterSeq,
  normalizeStreamLimit,
  type JobStreamChunk,
  type JobStreamEndEvent,
} from '../../domain/types/jobStream';
import { sanitizeServerError } from './errors';
import { handleCommand } from './handler';
import { jsonResponse } from './httpEndpoints';
import { resolveCorsHeaderValue } from './httpSecurity';
import {
  encodeChunkFrame,
  encodeDoneFrame,
  isServiceUnavailableError,
  parseNonNegativeQueryInt,
} from './jobStreamSseCodec';
import {
  MAX_SSE_CLIENTS,
  SSE_EMPTY_CHUNK,
  SSE_HEARTBEAT_MS,
  SSE_MAX_BACKPRESSURE_BYTES,
  sseTextEncoder,
} from './sse/constants';
import type { HandlerContext } from './types';

let activeJobStreamSseClients = 0;

/** Max queued outbound SSE bytes before closing a stalled live reader (4x 2 MiB ring cap). */
const SSE_JOB_STREAM_MAX_QUEUE_BYTES = MAX_STREAM_BYTES_PER_JOB * 4;

export async function handleJobStreamHttpGet(
  request: Request,
  rawJobId: string,
  context: HandlerContext,
  cors: Set<string>
): Promise<Response> {
  if (!rawJobId || rawJobId.length > 256) {
    return jsonResponse({ ok: false, error: 'Job ID must be a non-empty string' }, 400, cors);
  }

  const url = new URL(request.url);
  const queryAfter = parseNonNegativeQueryInt(url.searchParams.get('afterSeq'));
  const headerAfter = parseNonNegativeQueryInt(request.headers.get('Last-Event-ID'));
  const rawAfter = queryAfter !== null ? queryAfter : headerAfter;
  let afterSeq = 0;
  if (rawAfter !== null) {
    try {
      afterSeq = normalizeAfterSeq(rawAfter);
    } catch {
      return jsonResponse(
        { ok: false, error: 'afterSeq must be a non-negative safe integer' },
        400,
        cors
      );
    }
  }

  if (url.searchParams.get('mode') === 'json') {
    const rawLimit = parseNonNegativeQueryInt(url.searchParams.get('limit'));
    let limit: number | undefined;
    if (rawLimit !== null) {
      try {
        limit = normalizeStreamLimit(rawLimit);
      } catch {
        return jsonResponse(
          { ok: false, error: 'limit must be a positive safe integer' },
          400,
          cors
        );
      }
    }
    const result = await handleCommand(
      { cmd: 'GetJobStream', id: rawJobId, afterSeq, limit },
      context
    );
    const status = result.ok
      ? 200
      : typeof result.error === 'string' && isServiceUnavailableError(result.error)
        ? 503
        : 400;
    return jsonResponse(result, status, cors);
  }

  if (context.connectionSignal?.aborted) {
    return new Response(null, { status: 499 });
  }
  if (activeJobStreamSseClients >= MAX_SSE_CLIENTS) {
    return jsonResponse({ ok: false, error: 'Too many SSE connections' }, 503, cors);
  }

  activeJobStreamSseClients++;
  const { allowOrigin, varyOrigin } = resolveCorsHeaderValue(cors, request.headers.get('origin'));
  let closed = false;
  let slotReleased = false;
  let ready = false;
  let lastSentSeq = afterSeq;
  let unsubscribe: (() => void) | null = null;
  let heartbeatTimer: ReturnType<typeof setInterval> | null = null;
  let streamController: ReadableStreamDefaultController<Uint8Array> | null = null;
  const pendingChunks: JobStreamChunk[] = [];
  let pendingDone: JobStreamEndEvent | null = null;
  const outboundQueue: Uint8Array[] = [];
  let outboundBytes = 0;
  let doneQueued = false;

  const cleanup = () => {
    closed = true;
    outboundQueue.length = 0;
    outboundBytes = 0;
    if (!slotReleased) {
      slotReleased = true;
      activeJobStreamSseClients = Math.max(0, activeJobStreamSseClients - 1);
    }
    if (heartbeatTimer) {
      clearInterval(heartbeatTimer);
      heartbeatTimer = null;
    }
    context.connectionSignal?.removeEventListener('abort', onAbort);
    if (unsubscribe) {
      const fn = unsubscribe;
      unsubscribe = null;
      try {
        fn();
      } catch {
        /* ignore teardown errors */
      }
    }
  };

  const closeStream = () => {
    const controller = streamController;
    streamController = null;
    cleanup();
    if (!controller) return;
    try {
      controller.close();
    } catch {
      /* already closed */
    }
  };

  const onAbort = () => closeStream();
  context.connectionSignal?.addEventListener('abort', onAbort, { once: true });

  const drainQueue = () => {
    if (closed || !streamController) return;
    while (outboundQueue.length > 0) {
      if (streamController.desiredSize !== null && streamController.desiredSize <= 0) {
        return;
      }
      const next = outboundQueue.shift()!;
      outboundBytes = Math.max(0, outboundBytes - next.byteLength);
      try {
        streamController.enqueue(next);
      } catch {
        closeStream();
        return;
      }
    }
    if (doneQueued) {
      closeStream();
    }
  };

  const enqueueFrame = (bytes: Uint8Array, isDone = false) => {
    if (closed) return;
    if (!isDone && outboundBytes + bytes.byteLength > SSE_JOB_STREAM_MAX_QUEUE_BYTES) {
      closeStream();
      return;
    }
    outboundQueue.push(bytes);
    outboundBytes += bytes.byteLength;
    if (isDone) doneQueued = true;
    drainQueue();
  };

  const emitChunk = (chunk: JobStreamChunk) => {
    if (closed || chunk.seq <= lastSentSeq) return;
    lastSentSeq = chunk.seq;
    enqueueFrame(encodeChunkFrame(chunk));
  };

  const emitDone = (done: JobStreamEndEvent) => {
    if (closed || doneQueued) return;
    enqueueFrame(encodeDoneFrame(done), true);
  };

  let attached: Awaited<ReturnType<HandlerContext['queueManager']['subscribeJobStreamAsync']>>;
  try {
    attached = await context.queueManager.subscribeJobStreamAsync(jobId(rawJobId), afterSeq, {
      onChunk(chunk) {
        if (closed) return;
        if (!ready) {
          pendingChunks.push(chunk);
          return;
        }
        emitChunk(chunk);
      },
      onDone(done) {
        if (closed) return;
        if (!ready) {
          pendingDone = done;
          return;
        }
        emitDone(done);
      },
    });
  } catch (err) {
    cleanup();
    const message = sanitizeServerError(err);
    const status = isServiceUnavailableError(message) ? 503 : 400;
    return jsonResponse({ ok: false, error: message }, status, cors);
  }

  unsubscribe = attached.unsubscribe;
  if (closed || context.connectionSignal?.aborted) {
    cleanup();
    return new Response(null, { status: 499 });
  }

  const stream = new ReadableStream<Uint8Array>(
    {
      start(controller) {
        if (closed) {
          try {
            controller.close();
          } catch {
            /* already closed */
          }
          return;
        }
        streamController = controller;
        ready = true;
        for (let i = 0; i < attached.snapshot.chunks.length; i++)
          emitChunk(attached.snapshot.chunks[i]);
        for (let i = 0; i < pendingChunks.length; i++) emitChunk(pendingChunks[i]);
        pendingChunks.length = 0;

        if (attached.snapshot.closed) {
          emitDone({
            type: 'done',
            jobId: rawJobId,
            state: attached.snapshot.state ?? 'unknown',
            ...(attached.snapshot.result !== undefined && { result: attached.snapshot.result }),
            ...(attached.snapshot.error !== undefined && { error: attached.snapshot.error }),
            ...(attached.snapshot.truncated && { truncated: true }),
          });
          return;
        }
        if (pendingDone) {
          const done = pendingDone;
          pendingDone = null;
          emitDone(done);
          return;
        }
        if (!closed && !doneQueued && lastSentSeq === afterSeq) {
          enqueueFrame(sseTextEncoder.encode(':connected\n\n'));
        }
        if (closed) return;

        const heartbeat = sseTextEncoder.encode(':heartbeat\n\n');
        heartbeatTimer = setInterval(() => {
          if (closed || !streamController || outboundQueue.length > 0) return;
          const probe =
            streamController.desiredSize !== null && streamController.desiredSize <= 0
              ? SSE_EMPTY_CHUNK
              : heartbeat;
          try {
            streamController.enqueue(probe);
          } catch {
            closeStream();
          }
        }, SSE_HEARTBEAT_MS);
      },
      pull() {
        drainQueue();
      },
      cancel() {
        cleanup();
      },
    },
    new ByteLengthQueuingStrategy({ highWaterMark: SSE_MAX_BACKPRESSURE_BYTES })
  );

  return new Response(stream, {
    status: 200,
    headers: {
      'Content-Type': 'text/event-stream; charset=utf-8',
      'Cache-Control': 'no-cache, no-transform',
      Connection: 'keep-alive',
      'X-Accel-Buffering': 'no',
      ...(allowOrigin !== null ? { 'Access-Control-Allow-Origin': allowOrigin } : {}),
      ...(varyOrigin ? { Vary: 'Origin' } : {}),
    },
  });
}
