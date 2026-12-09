/** Per-connection TCP SubscribeJobStream / UnsubscribeJobStream lifecycle manager. */

import type { Socket } from 'bun';
import type { Command } from '../../../domain/types/command';
import { jobId } from '../../../domain/types/job';
import {
  normalizeAfterSeq,
  type JobStreamChunk,
  type JobStreamEndEvent,
} from '../../../domain/types/jobStream';
import type { Response } from '../../../domain/types/response';
import * as resp from '../../../domain/types/response';
import { encodeMessagePack } from '../../../shared/msgpack';
import { sanitizeServerError } from '../errors';
import { FrameParser } from '../protocol';
import type { TcpConnectionData } from '../types/tcpServer';
import type { TcpConnectionRegistry } from './connections';

type JobStreamCommand = Extract<Command, { cmd: 'SubscribeJobStream' | 'UnsubscribeJobStream' }>;

const MAX_JOB_STREAMS_PER_CONNECTION = 64;

interface ActiveJobStreamSub {
  unsubscribe: () => void;
  detached: boolean;
}

const socketSubscriptions = new WeakMap<
  Socket<TcpConnectionData>,
  Map<string, ActiveJobStreamSub>
>();

function getOrCreateSocketMap(socket: Socket<TcpConnectionData>): Map<string, ActiveJobStreamSub> {
  let subs = socketSubscriptions.get(socket);
  if (!subs) {
    subs = new Map<string, ActiveJobStreamSub>();
    socketSubscriptions.set(socket, subs);
    const cleanupAll = () => detachAllJobStreams(socket);
    if (socket.data.abortController.signal.aborted) {
      cleanupAll();
    } else {
      socket.data.abortController.signal.addEventListener('abort', cleanupAll, { once: true });
    }
  }
  return subs;
}

export function detachAllJobStreams(socket: Socket<TcpConnectionData>): void {
  const subs = socketSubscriptions.get(socket);
  if (!subs) return;
  for (const sub of [...subs.values()]) {
    if (!sub.detached) {
      sub.detached = true;
      try {
        sub.unsubscribe();
      } catch {
        // Ignore teardown errors on closing socket.
      }
    }
  }
  subs.clear();
}

function detachOneJobStream(socket: Socket<TcpConnectionData>, id: string): void {
  const subs = socketSubscriptions.get(socket);
  const existing = subs?.get(id);
  if (!existing) return;
  subs!.delete(id);
  if (!existing.detached) {
    existing.detached = true;
    try {
      existing.unsubscribe();
    } catch {
      // Ignore unsubscribe errors.
    }
  }
}

function writeFrame(
  socket: Socket<TcpConnectionData>,
  registry: TcpConnectionRegistry,
  payload: Record<string, unknown>
): boolean {
  if (socket.data.abortController.signal.aborted) return false;
  if (registry.connections.get(socket.data.state.clientId) !== socket) return false;
  try {
    const frame = FrameParser.frame(encodeMessagePack(payload));
    socket.data.writeQueue.write(socket, frame);
    return !registry.dropForWriteOverflow(socket);
  } catch {
    return false;
  }
}

export async function handleJobStreamSubscription(
  command: JobStreamCommand,
  socket: Socket<TcpConnectionData>,
  registry: TcpConnectionRegistry,
  onPostWrite?: (fn: () => void) => void
): Promise<Response> {
  const { ctx } = socket.data;
  const reqId = typeof command.reqId === 'string' ? command.reqId : undefined;
  if (ctx.authTokens.size > 0 && !ctx.authenticated) {
    return resp.error('Not authenticated', reqId);
  }

  if (command.cmd === 'UnsubscribeJobStream') {
    if (command.id !== undefined) {
      if (typeof command.id !== 'string' || command.id.length === 0 || command.id.length > 256) {
        return resp.error('Job ID must be a non-empty string', reqId);
      }
      detachOneJobStream(socket, command.id);
    } else {
      detachAllJobStreams(socket);
    }
    return resp.ok(undefined, reqId);
  }

  if (typeof command.id !== 'string' || command.id.length === 0 || command.id.length > 256) {
    return resp.error('Job ID must be a non-empty string', reqId);
  }
  let afterSeq: number;
  try {
    afterSeq = normalizeAfterSeq(command.afterSeq);
  } catch (err) {
    return resp.error(sanitizeServerError(err), reqId);
  }

  if (
    socket.data.abortController.signal.aborted ||
    registry.connections.get(socket.data.state.clientId) !== socket
  ) {
    return resp.error('Connection closed', reqId);
  }

  const targetId = command.id;
  const subs = getOrCreateSocketMap(socket);
  detachOneJobStream(socket, targetId);
  if (subs.size >= MAX_JOB_STREAMS_PER_CONNECTION) {
    return resp.error(
      `Too many active job stream subscriptions (max ${MAX_JOB_STREAMS_PER_CONNECTION})`,
      reqId
    );
  }

  let ready = false;
  let lastSentSeq = afterSeq;
  let ended = false;
  const pendingChunks: JobStreamChunk[] = [];
  let pendingDone: JobStreamEndEvent | null = null;

  const entry: ActiveJobStreamSub = { unsubscribe: () => undefined, detached: false };
  subs.set(targetId, entry);

  const emitChunk = (chunk: JobStreamChunk): void => {
    if (ended || entry.detached || chunk.seq <= lastSentSeq) return;
    lastSentSeq = chunk.seq;
    if (!writeFrame(socket, registry, { type: 'stream', jobId: targetId, chunk })) {
      detachOneJobStream(socket, targetId);
    }
  };

  const emitDone = (done: JobStreamEndEvent): void => {
    if (ended || entry.detached) return;
    ended = true;
    detachOneJobStream(socket, targetId);
    writeFrame(socket, registry, {
      type: 'streamEnd',
      jobId: targetId,
      state: done.state,
      ...(done.result !== undefined && { result: done.result }),
      ...(done.error !== undefined && { error: done.error }),
      ...(done.truncated && { truncated: true }),
    });
  };

  try {
    const { snapshot, unsubscribe } = await ctx.queueManager.subscribeJobStreamAsync(
      jobId(targetId),
      afterSeq,
      {
        onChunk(chunk) {
          if (entry.detached || ended) return;
          if (!ready) {
            pendingChunks.push(chunk);
            return;
          }
          emitChunk(chunk);
        },
        onDone(done) {
          if (entry.detached || ended) return;
          if (!ready) {
            pendingDone = done;
            return;
          }
          emitDone(done);
        },
      }
    );

    if (entry.detached || socket.data.abortController.signal.aborted) {
      unsubscribe();
      return resp.error('Connection closed', reqId);
    }
    entry.unsubscribe = unsubscribe;

    // Run replay synchronously right after tcp.ts writes the SubscribeJobStream ACK.
    const flushReplay = (): void => {
      if (entry.detached || ended || socket.data.abortController.signal.aborted) return;
      ready = true;
      for (let i = 0; i < snapshot.chunks.length; i++) emitChunk(snapshot.chunks[i]);
      for (let i = 0; i < pendingChunks.length; i++) emitChunk(pendingChunks[i]);
      pendingChunks.length = 0;

      if (snapshot.closed) {
        emitDone({
          type: 'done',
          jobId: targetId,
          state: snapshot.state ?? 'unknown',
          ...(snapshot.result !== undefined && { result: snapshot.result }),
          ...(snapshot.error !== undefined && { error: snapshot.error }),
          ...(snapshot.truncated && { truncated: true }),
        });
      } else if (pendingDone) {
        const done = pendingDone;
        pendingDone = null;
        emitDone(done);
      }
    };
    if (onPostWrite) onPostWrite(flushReplay);
    else queueMicrotask(flushReplay);

    return resp.data(
      {
        subscribed: true,
        id: targetId,
        closed: snapshot.closed,
        ...(snapshot.state !== undefined && { state: snapshot.state }),
        truncated: snapshot.truncated,
      },
      reqId
    );
  } catch (err) {
    detachOneJobStream(socket, targetId);
    return resp.error(sanitizeServerError(err), reqId);
  }
}
