/**
 * SSE Handler - Server-Sent Events with Last-Event-ID replay, heartbeat, and backpressure.
 */

import type { QueueManager } from '../../application/queueManager';
import type { JobEvent } from '../../domain/types/queue';
import { uuid } from '../../shared/hash';
import type { BufferedSseEvent, SseClient } from './types/sse';
import {
  MAX_SSE_CLIENTS,
  SSE_EMPTY_CHUNK,
  SSE_HEARTBEAT_MS,
  SSE_MAX_BACKPRESSURE_BYTES,
  SSE_RETRY_MS,
  sseTextEncoder,
} from './sse/constants';
import { bufferSseEvent, replaySseEvents } from './sse/eventBuffer';
import { LazyBroadcastTimers } from './ws/broadcastTimers';
import { WS_EVENT_MAP } from './ws/constants';

export type { SseClient } from './types/sse';

function safeJsonStringify(value: unknown): string | null {
  try {
    return JSON.stringify(value);
  } catch {
    return null;
  }
}

/**
 * SSE Handler - manages Server-Sent Events clients with full event parity
 */
export class SseHandler {
  private readonly clients = new Map<string, SseClient>();
  private eventId = 0;
  private queueManager: QueueManager | null = null;
  private readonly timers: LazyBroadcastTimers;
  private readonly eventBuffer: BufferedSseEvent[] = [];
  droppedMessages = 0;

  constructor() {
    this.timers = new LazyBroadcastTimers({
      hasClients: () => this.clients.size > 0,
      clientCount: () => this.clients.size,
      emit: (event, data) => this.sendTypedEvent(event, data),
      healthChannel: 'sse',
      heartbeat: { intervalMs: SSE_HEARTBEAT_MS, onTick: () => this.sendHeartbeat() },
    });
  }

  /** Get client count */
  get size(): number {
    return this.clients.size;
  }

  private enqueueChunk(client: SseClient, chunk: Uint8Array): boolean {
    // Live streams above highWaterMark report desiredSize < 0; empty closed streams report 0.
    // Closed backpressured streams keep desiredSize < 0 and are pruned by sendHeartbeat().
    if (client.controller.desiredSize !== null && client.controller.desiredSize < 0) {
      this.droppedMessages++;
      return true;
    }
    try {
      client.controller.enqueue(chunk);
      return true;
    } catch {
      return false;
    }
  }

  // ── Lifecycle ──────────────────────────────────────────────

  /** Enable periodic broadcasts (timers arm lazily while at least one client is connected) */
  startBroadcasts(qm: QueueManager): void {
    this.queueManager = qm;
    this.timers.enable(qm);
  }

  private pruneDisconnected(ids: readonly string[]): void {
    if (ids.length === 0) return;
    for (const id of ids) this.clients.delete(id);
    if (this.clients.size === 0) this.timers.disarm();
  }

  // ── Heartbeat ──────────────────────────────────────────────

  /** Send heartbeat comment to all clients, prune dead ones (including closed backpressured streams) */
  private sendHeartbeat(): void {
    if (this.clients.size === 0) return;
    const heartbeat = sseTextEncoder.encode(`:heartbeat\n\n`);
    const disconnected: string[] = [];

    for (const [clientId, client] of this.clients) {
      const chunk =
        client.controller.desiredSize !== null && client.controller.desiredSize < 0
          ? SSE_EMPTY_CHUNK
          : heartbeat;
      try {
        client.controller.enqueue(chunk);
      } catch {
        disconnected.push(clientId);
      }
    }

    this.pruneDisconnected(disconnected);
  }

  // ── Job event broadcasting ─────────────────────────────────

  /** Broadcast job event to matching clients (with typed SSE event field) */
  broadcast(event: JobEvent): void {
    // Early-return with no clients (mirrors wsHandler.broadcast) to avoid O(N²) counts.
    if (this.clients.size === 0) return;

    const id = ++this.eventId;
    const eventName = WS_EVENT_MAP[event.eventType] ?? `job:${event.eventType}`;

    const eventData: Record<string, unknown> = {
      queue: event.queue,
      jobId: event.jobId,
      timestamp: event.timestamp,
    };
    if (event.error) eventData.error = event.error;
    if (event.progress !== undefined) eventData.progress = event.progress;
    if (event.prev) eventData.prev = event.prev;
    if (event.delay !== undefined) eventData.delay = event.delay;
    if (event.groupId !== undefined) eventData.groupId = event.groupId;

    const data = safeJsonStringify(eventData);
    if (data === null) return;
    this.bufferEvent(id, eventName, data, event.queue);
    const msg = sseTextEncoder.encode(`id: ${id}\nevent: ${eventName}\ndata: ${data}\n\n`);
    const disconnected: string[] = [];
    for (const [clientId, client] of this.clients) {
      if (!client.queueFilter || client.queueFilter === event.queue) {
        if (!this.enqueueChunk(client, msg)) disconnected.push(clientId);
      }
    }
    this.pruneDisconnected(disconnected);
    this.timers.scheduleQueueCounts(event.queue);
  }

  // ── Dashboard / system event broadcasting ──────────────────

  /** Emit a typed event (dashboard events: worker, queue control, DLQ, etc.) */
  emitEvent(event: string, data: Record<string, unknown>): void {
    this.sendTypedEvent(event, data);
  }

  /** Send typed SSE event to all clients (system events bypass queue filter) */
  private sendTypedEvent(eventName: string, data: Record<string, unknown>): void {
    if (this.clients.size === 0) return;
    const id = ++this.eventId;
    const jsonData = safeJsonStringify(data);
    if (jsonData === null) return;

    const msg = sseTextEncoder.encode(`id: ${id}\nevent: ${eventName}\ndata: ${jsonData}\n\n`);
    const disconnected: string[] = [];

    for (const [clientId, client] of this.clients) {
      if (!this.enqueueChunk(client, msg)) disconnected.push(clientId);
    }

    this.pruneDisconnected(disconnected);
  }

  // ── Event buffer (ring buffer for Last-Event-ID replay) ────

  private bufferEvent(id: number, event: string, data: string, queue: string): void {
    bufferSseEvent(this.eventBuffer, { id, event, data, queue });
  }

  /** Replay missed events for a reconnecting client */
  private replayEvents(client: SseClient, lastEventId: number): void {
    replaySseEvents(this.eventBuffer, client, lastEventId);
  }

  // ── Client connection ──────────────────────────────────────

  /** Create SSE response for a new client */
  createResponse(queueFilter: string | null, corsOrigin: string, lastEventId?: string): Response {
    if (this.clients.size >= MAX_SSE_CLIENTS) {
      return new Response('Too many SSE connections', { status: 503 });
    }

    const clientId = uuid();
    const resumeId = lastEventId ? parseInt(lastEventId, 10) : 0;

    const stream = new ReadableStream(
      {
        start: (controller) => {
          const client: SseClient = { id: clientId, controller, queueFilter };
          // Retry interval + connected confirmation in a single chunk before registration
          // so a synchronous enqueue throw (which skips cancel()) cannot leak client or timers.
          controller.enqueue(
            sseTextEncoder.encode(
              `retry: ${SSE_RETRY_MS}\ndata: {"connected":true,"clientId":"${clientId}"}\n\n`
            )
          );
          this.clients.set(clientId, client);
          this.timers.ensureArmed();

          // Replay missed events on reconnection
          if (resumeId > 0) {
            try {
              this.replayEvents(client, resumeId);
            } catch (err) {
              this.clients.delete(clientId);
              if (this.clients.size === 0) this.timers.disarm();
              throw err;
            }
          }
        },
        cancel: () => {
          this.clients.delete(clientId);
          if (this.clients.size === 0) this.timers.disarm();
          this.queueManager?.unregisterWorkersByClientId(clientId);
          this.queueManager?.releaseClientJobs(clientId).catch(() => {
            // Client cleanup is best-effort during transport cancellation.
          });
        },
      },
      new ByteLengthQueuingStrategy({ highWaterMark: SSE_MAX_BACKPRESSURE_BYTES })
    );

    return new Response(stream, {
      headers: {
        'Content-Type': 'text/event-stream',
        'Cache-Control': 'no-cache',
        Connection: 'keep-alive',
        ...(corsOrigin ? { 'Access-Control-Allow-Origin': corsOrigin } : {}),
      },
    });
  }

  /** Close all connections and stop all timers */
  closeAll(): void {
    this.timers.disable();
    for (const [, client] of this.clients) {
      try {
        client.controller.close();
      } catch {
        /* ignore */
      }
    }
    this.clients.clear();
  }

  /** Get clients map (for backward compatibility) */
  getClients(): Map<string, SseClient> {
    return this.clients;
  }
}
