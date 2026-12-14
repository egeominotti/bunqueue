/**
 * WebSocket Handler — pub/sub with dashboard events (Subscribe/Unsubscribe, wildcard
 * matching, periodic health/stats/storage snapshots, coalesced queue:counts, legacy JSON).
 */

import type { ServerWebSocket } from 'bun';
import type { QueueManager } from '../../application/queueManager';
import type { JobEvent } from '../../domain/types/queue';
import { handleCommand, type HandlerContext } from './handler';
import { sanitizeServerError } from './errors';
import { serializeResponse, errorResponse } from './protocol';
import { getRateLimiter } from './rateLimiter';
import { MAX_REQ_ID_LENGTH } from './tcp/constants';
import type { WsData } from './types/ws';
import { LazyBroadcastTimers } from './ws/broadcastTimers';
import {
  matchesWsSubscription,
  MAX_WS_CLIENTS,
  textDecoder,
  WS_BACKPRESSURE_BYTES,
  WS_EVENT_MAP,
  WS_SETTLEMENT_COMMANDS,
} from './ws/constants';
import { handleWsSubscribe, handleWsUnsubscribe } from './ws/subscriptions';

export type { WsData } from './types/ws';

export class WsHandler {
  private readonly clients = new Map<string, ServerWebSocket<WsData>>();
  private readonly timers: LazyBroadcastTimers;
  droppedMessages = 0;

  constructor(private readonly requireAuth = false) {
    this.timers = new LazyBroadcastTimers({
      hasClients: () => this.clients.size > 0,
      clientCount: () => this.clients.size,
      emit: (event, data) => this.emit(event, data),
    });
  }

  get size(): number {
    return this.clients.size;
  }

  /** Check if a new connection can be accepted */
  canAccept(): boolean {
    return this.clients.size < MAX_WS_CLIENTS;
  }

  /** Send with backpressure detection — returns false if client is dead */
  private safeSend(ws: ServerWebSocket<WsData>, data: string): boolean {
    try {
      const buffered = typeof ws.getBufferedAmount === 'function' ? ws.getBufferedAmount() : 0;
      if (buffered > WS_BACKPRESSURE_BYTES) {
        this.droppedMessages++;
        return true; // alive but slow — skip this message, don't disconnect
      }
      ws.send(data);
      return true;
    } catch {
      return false; // dead connection
    }
  }

  /** Enable periodic broadcasts (timers arm lazily while at least one client is connected) */
  startBroadcasts(qm: QueueManager): void {
    this.timers.enable(qm);
  }

  /** Stop periodic broadcasts and disable lazy re-arming until startBroadcasts() is called */
  stopBroadcasts(): void {
    this.timers.disable();
  }

  private pruneDead(dead: readonly string[]): void {
    if (dead.length === 0) return;
    for (const id of dead) this.clients.delete(id);
    if (this.clients.size === 0) this.timers.disarm();
  }

  // ── Event broadcasting ───────────────────────────────────

  /** Emit a dashboard event to subscribed clients */
  emitEvent(event: string, data: Record<string, unknown>): void {
    this.emit(event, data);
  }

  /** Core emit: sends { event, ts, data } to matching clients */
  private emit(event: string, data: Record<string, unknown>): void {
    if (this.clients.size === 0) return;

    let msg: string | null = null;
    const dead: string[] = [];

    for (const [id, ws] of this.clients) {
      if (this.requireAuth && !ws.data.authenticated) continue;
      if (ws.data.subscriptions && matchesWsSubscription(event, ws.data.subscriptions)) {
        if (msg === null) {
          try {
            msg = JSON.stringify({ event, ts: Date.now(), data });
          } catch {
            return;
          }
        }
        if (!this.safeSend(ws, msg)) dead.push(id);
      }
    }

    this.pruneDead(dead);
  }

  /** Broadcast job event (from eventsManager) + emit queue:counts */
  broadcast(event: JobEvent): void {
    if (this.clients.size === 0) return;

    const dashEvent = WS_EVENT_MAP[event.eventType] ?? `job:${event.eventType}`;

    // Build new-format data
    const eventData: Record<string, unknown> = {
      queue: event.queue,
      jobId: event.jobId,
    };
    if (event.error) eventData.error = event.error;
    if (event.progress !== undefined) eventData.progress = event.progress;
    if (event.prev) eventData.prev = event.prev;
    if (event.delay !== undefined) eventData.delay = event.delay;
    if (event.groupId !== undefined) eventData.groupId = event.groupId;

    let newMsg: string | null = null;
    let legacyMsg: string | null = null;
    const dead: string[] = [];

    for (const [id, ws] of this.clients) {
      if (this.requireAuth && !ws.data.authenticated) continue;
      if (ws.data.queueFilter && ws.data.queueFilter !== event.queue) continue;

      if (ws.data.subscriptions === null) {
        if (legacyMsg === null) {
          try {
            legacyMsg = JSON.stringify(event);
          } catch {
            return;
          }
        }
        if (!this.safeSend(ws, legacyMsg)) dead.push(id);
      } else if (matchesWsSubscription(dashEvent, ws.data.subscriptions)) {
        if (newMsg === null) {
          try {
            newMsg = JSON.stringify({ event: dashEvent, ts: event.timestamp, data: eventData });
          } catch {
            return;
          }
        }
        if (!this.safeSend(ws, newMsg)) dead.push(id);
      }
    }

    this.pruneDead(dead);

    // Counts are eventually exact, but coalesced so a PUSHB does not perform
    // one full queue scan per inserted job.
    this.timers.scheduleQueueCounts(event.queue);
  }

  // ── Connection lifecycle ─────────────────────────────────

  onOpen(ws: ServerWebSocket<WsData>): void {
    this.clients.set(ws.data.id, ws);
    this.timers.ensureArmed();
  }

  onClose(ws: ServerWebSocket<WsData>): void {
    this.clients.delete(ws.data.id);
    if (this.clients.size === 0) this.timers.disarm();
  }

  // ── Message handling ─────────────────────────────────────

  private sendReply(ws: ServerWebSocket<WsData>, data: string): void {
    try {
      ws.send(data);
    } catch {
      // Socket closed/errored mid-command; close handler cleans up.
    }
  }

  private rejectRateLimit(
    ws: ServerWebSocket<WsData>,
    ctx: HandlerContext,
    reqId?: string
  ): boolean {
    if (getRateLimiter().isAllowed(ws.data.id)) return false;
    ctx.queueManager.emitDashboardEvent('ratelimit:hit', { clientId: ws.data.id });
    this.sendReply(ws, errorResponse('Rate limit exceeded', reqId));
    return true;
  }

  async onMessage(
    ws: ServerWebSocket<WsData>,
    message: string | Buffer,
    ctx: HandlerContext
  ): Promise<void> {
    const isAuthed = ctx.authTokens.size === 0 || ws.data.authenticated;
    if (!isAuthed && this.rejectRateLimit(ws, ctx)) return;
    const text = typeof message === 'string' ? message : textDecoder.decode(message);

    let raw: unknown;
    try {
      raw = JSON.parse(text);
    } catch {
      if (isAuthed && this.rejectRateLimit(ws, ctx)) return;
      this.sendReply(ws, errorResponse('Invalid JSON'));
      return;
    }
    if (!raw || typeof raw !== 'object' || Array.isArray(raw)) {
      if (isAuthed && this.rejectRateLimit(ws, ctx)) return;
      this.sendReply(ws, errorResponse('Invalid command'));
      return;
    }
    const parsed = raw as Record<string, unknown>;
    const rawReqId = parsed['reqId'];
    const reqId =
      typeof rawReqId === 'string' && rawReqId.length <= MAX_REQ_ID_LENGTH ? rawReqId : undefined;
    const cmdName = typeof parsed['cmd'] === 'string' ? parsed['cmd'] : '';
    if (isAuthed && !WS_SETTLEMENT_COMMANDS.has(cmdName) && this.rejectRateLimit(ws, ctx, reqId)) {
      return;
    }
    if (parsed['cmd'] === 'Subscribe' || parsed['cmd'] === 'Unsubscribe') {
      if (ctx.authTokens.size > 0 && !ws.data.authenticated) {
        this.sendReply(ws, errorResponse('Not authenticated', reqId));
        return;
      }
      const subCmd = { events: parsed['events'] as string[] | undefined, reqId };
      if (parsed['cmd'] === 'Subscribe') handleWsSubscribe(ws, subCmd);
      else handleWsUnsubscribe(ws, subCmd);
      return;
    }
    if (typeof parsed['cmd'] !== 'string' || parsed['cmd'].length === 0) {
      this.sendReply(ws, errorResponse('Invalid command', reqId));
      return;
    }
    const cmd = parsed as unknown as Parameters<typeof handleCommand>[0];
    try {
      const response = await handleCommand(cmd, ctx);
      if (cmd.cmd === 'Auth' && response.ok) ws.data.authenticated = true;
      ws.send(serializeResponse(response));
    } catch (err) {
      this.sendReply(ws, errorResponse(sanitizeServerError(err), reqId));
    }
  }

  getClients(): Map<string, ServerWebSocket<WsData>> {
    return this.clients;
  }
}
