import type { ServerWebSocket } from 'bun';
import { errorResponse } from '../protocol';
import type { WsData } from '../types/ws';
import { VALID_WS_PATTERNS } from './constants';

function safeReply(websocket: ServerWebSocket<WsData>, payload: string): void {
  try {
    websocket.send(payload);
  } catch {
    // Socket closed/errored mid-command; close handler cleans up.
  }
}

export function handleWsSubscribe(
  websocket: ServerWebSocket<WsData>,
  command: { events?: string[]; reqId?: string }
): void {
  const reqId = typeof command.reqId === 'string' ? command.reqId : undefined;
  const events = command.events;
  if (!Array.isArray(events) || events.length === 0) {
    safeReply(websocket, errorResponse('events must be a non-empty array', reqId));
    return;
  }
  const invalid = events.filter((event) => !VALID_WS_PATTERNS.has(event));
  if (invalid.length > 0) {
    safeReply(websocket, errorResponse(`Invalid: ${invalid.join(', ')}`, reqId));
    return;
  }
  websocket.data.subscriptions ??= new Set();
  for (const event of events) websocket.data.subscriptions.add(event);
  safeReply(
    websocket,
    JSON.stringify({
      ok: true,
      subscribed: [...websocket.data.subscriptions],
      reqId,
    })
  );
}

export function handleWsUnsubscribe(
  websocket: ServerWebSocket<WsData>,
  command: { events?: string[]; reqId?: string }
): void {
  const reqId = typeof command.reqId === 'string' ? command.reqId : undefined;
  if (!websocket.data.subscriptions) {
    safeReply(websocket, JSON.stringify({ ok: true, subscribed: [], reqId }));
    return;
  }
  const events = command.events;
  if (!Array.isArray(events) || events.length === 0) websocket.data.subscriptions.clear();
  else for (const event of events) websocket.data.subscriptions.delete(event);
  safeReply(
    websocket,
    JSON.stringify({
      ok: true,
      subscribed: [...websocket.data.subscriptions],
      reqId,
    })
  );
}
