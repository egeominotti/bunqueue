/** Shared client operations for job.stream(), queue.getJobStream(), and queue.streamJob(). */

import { jobId } from '../../../domain/types/job';
import {
  assertStreamChunkData,
  normalizeAfterSeq,
  normalizeStreamEvent,
  normalizeStreamLimit,
  type GetJobStreamOptions,
  type JobStreamChunk,
  type JobStreamEndEvent,
  type JobStreamEvent,
  type JobStreamReceipt,
  type JobStreamResult,
  type StreamChunkOptions,
  type StreamJobOptions,
} from '../../../domain/types/jobStream';
import { getSharedManager } from '../../manager';
import { streamJobOverTcp } from '../../queue-events/tcpJobStreamSubscription';
import type { TcpConnectionPool } from '../../tcpPool';
import type { ConnectionOptions } from '../../types';
import type { TcpConnection } from '../../worker/types';

export interface JobStreamSendContext {
  readonly embedded: boolean;
  readonly tcp: TcpConnectionPool | TcpConnection | null;
  readonly dataPath?: string;
}

export async function sendJobStreamChunk(
  ctx: JobStreamSendContext,
  id: string,
  data: unknown,
  opts?: StreamChunkOptions,
  token?: string
): Promise<JobStreamReceipt> {
  const event = normalizeStreamEvent(opts?.event);
  assertStreamChunkData(data);

  if (ctx.embedded) {
    return await getSharedManager(ctx.dataPath).streamJobChunkAsync(jobId(id), data, event, token);
  }
  if (!ctx.tcp) {
    throw new Error('stream: no connection');
  }
  const response = await ctx.tcp.send({
    cmd: 'StreamChunk',
    id,
    data,
    event,
    ...(token !== undefined && { token }),
  });
  if (response.ok !== true) {
    throw new Error(typeof response.error === 'string' ? response.error : 'StreamChunk failed');
  }
  const payload = response.data as Partial<JobStreamReceipt> | undefined;
  return {
    seq: typeof payload?.seq === 'number' ? payload.seq : 0,
    event: typeof payload?.event === 'string' ? payload.event : event,
    timestamp: typeof payload?.timestamp === 'number' ? payload.timestamp : Date.now(),
  };
}

export async function getJobStream(
  ctx: JobStreamSendContext,
  id: string,
  opts?: GetJobStreamOptions
): Promise<JobStreamResult> {
  const afterSeq = normalizeAfterSeq(opts?.afterSeq);
  const limit = normalizeStreamLimit(opts?.limit);

  if (ctx.embedded) {
    return await getSharedManager(ctx.dataPath).getJobStreamAsync(jobId(id), afterSeq, limit);
  }
  if (!ctx.tcp) {
    throw new Error('getJobStream: no connection');
  }
  const response = await ctx.tcp.send({
    cmd: 'GetJobStream',
    id,
    afterSeq,
    ...(limit !== undefined && { limit }),
  });
  if (response.ok !== true) {
    throw new Error(typeof response.error === 'string' ? response.error : 'GetJobStream failed');
  }
  const payload = response.data as Partial<JobStreamResult> | undefined;
  return {
    chunks: Array.isArray(payload?.chunks) ? (payload.chunks as JobStreamChunk[]) : [],
    closed: payload?.closed === true,
    ...(typeof payload?.state === 'string' && { state: payload.state }),
    ...(payload?.result !== undefined && { result: payload.result }),
    ...(typeof payload?.error === 'string' && { error: payload.error }),
    truncated: payload?.truncated === true,
  };
}

async function* streamJobEmbedded(
  dataPath: string | undefined,
  id: string,
  opts?: StreamJobOptions
): AsyncGenerator<JobStreamEvent, void, void> {
  const afterSeq = normalizeAfterSeq(opts?.afterSeq);
  const signal = opts?.signal;
  if (signal?.aborted) return;

  const queue: JobStreamEvent[] = [];
  let finished = false;
  let notify: (() => void) | null = null;
  let lastSeenSeq = afterSeq;

  const wake = () => {
    const fn = notify;
    notify = null;
    fn?.();
  };

  const push = (ev: JobStreamEvent) => {
    if (finished) return;
    if (ev.type === 'chunk') {
      if (ev.seq <= lastSeenSeq) return;
      lastSeenSeq = ev.seq;
      queue.push(ev);
      wake();
      return;
    }
    finished = true;
    queue.push(ev);
    wake();
  };

  const onAbort = () => {
    finished = true;
    wake();
  };
  signal?.addEventListener('abort', onAbort, { once: true });

  let ready = false;
  const pending: JobStreamChunk[] = [];
  let pendingDone: JobStreamEndEvent | null = null;
  let unsubscribe: (() => void) | null = null;

  try {
    const attached = await getSharedManager(dataPath).subscribeJobStreamAsync(jobId(id), afterSeq, {
      onChunk(chunk) {
        if (finished) return;
        if (!ready) {
          pending.push(chunk);
          return;
        }
        push({ type: 'chunk', ...chunk });
      },
      onDone(done) {
        if (finished) return;
        if (!ready) {
          pendingDone = done;
          return;
        }
        push(done);
      },
    });
    unsubscribe = attached.unsubscribe;
    if (finished || signal?.aborted) return;

    const { snapshot } = attached;
    ready = true;
    for (let i = 0; i < snapshot.chunks.length; i++) {
      push({ type: 'chunk', ...snapshot.chunks[i] });
    }
    for (let i = 0; i < pending.length; i++) {
      push({ type: 'chunk', ...pending[i] });
    }
    pending.length = 0;

    if (snapshot.closed) {
      push({
        type: 'done',
        jobId: id,
        state: snapshot.state ?? 'unknown',
        ...(snapshot.result !== undefined && { result: snapshot.result }),
        ...(snapshot.error !== undefined && { error: snapshot.error }),
        ...(snapshot.truncated && { truncated: true }),
      });
    } else if (pendingDone) {
      push(pendingDone);
      pendingDone = null;
    }

    while (true) {
      if (queue.length > 0) {
        const next = queue.shift()!;
        yield next;
        if (next.type === 'done') return;
        continue;
      }
      if (finished || signal?.aborted) return;
      await new Promise<void>((resolve) => {
        notify = resolve;
      });
    }
  } finally {
    signal?.removeEventListener('abort', onAbort);
    unsubscribe?.();
  }
}

export function streamJob(
  ctx: JobStreamSendContext,
  connection: ConnectionOptions | undefined,
  id: string,
  opts?: StreamJobOptions
): AsyncIterable<JobStreamEvent> {
  if (ctx.embedded) return streamJobEmbedded(ctx.dataPath, id, opts);
  return streamJobOverTcp(connection, id, opts);
}
