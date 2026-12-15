import type { Socket } from 'bun';
import type { Command } from '../../../domain/types/command';
import type { JobEvent } from '../../../domain/types/queue';
import type { Response } from '../../../domain/types/response';
import * as resp from '../../../domain/types/response';
import { encodeFramedMessagePack } from '../../../shared/msgpack';
import { sanitizeServerError } from '../errors';
import { validateQueueName } from '../protocol';
import type { TcpConnectionData } from '../types/tcpServer';
import type { TcpConnectionRegistry } from './connections';
import { acceptsEventType, validateEventTypes } from './eventFanout';
import { handleJobStreamSubscription } from './jobStreamSubscriptions';
import { handleRelaySubscription } from './relaySubscriptions';

type EventCommand = Extract<Command, { cmd: 'SubscribeEvents' | 'UnsubscribeEvents' }>;
type TransportSubscriptionCommand = Extract<
  Command,
  {
    cmd:
      | 'SubscribeEvents'
      | 'UnsubscribeEvents'
      | 'SubscribeJobStream'
      | 'UnsubscribeJobStream'
      | 'RelaySubscribe'
      | 'RelayUnsubscribe';
  }
>;

export function isTransportSubscriptionCommand(cmd: Command): cmd is TransportSubscriptionCommand {
  return (
    cmd.cmd === 'SubscribeEvents' ||
    cmd.cmd === 'UnsubscribeEvents' ||
    cmd.cmd === 'SubscribeJobStream' ||
    cmd.cmd === 'UnsubscribeJobStream' ||
    cmd.cmd === 'RelaySubscribe' ||
    cmd.cmd === 'RelayUnsubscribe'
  );
}

export function handleSubscriptionIfMatched(
  command: Command,
  socket: Socket<TcpConnectionData>,
  registry: TcpConnectionRegistry,
  onPostWrite?: (fn: () => void) => void
): Response | Promise<Response> | null {
  if (!isTransportSubscriptionCommand(command)) return null;
  if (command.cmd === 'SubscribeJobStream' || command.cmd === 'UnsubscribeJobStream') {
    return handleJobStreamSubscription(command, socket, registry, onPostWrite);
  }
  if (command.cmd === 'RelaySubscribe' || command.cmd === 'RelayUnsubscribe') {
    return handleRelaySubscription(command, socket, registry, onPostWrite);
  }
  return handleEventSubscription(command, socket, registry, onPostWrite);
}

function writeEventFrame(
  socket: Socket<TcpConnectionData>,
  registry: TcpConnectionRegistry,
  event: JobEvent
): boolean {
  if (socket.data.abortController.signal.aborted) return false;
  if (registry.connections.get(socket.data.state.clientId) !== socket) return false;
  try {
    socket.data.writeQueue.write(socket, encodeFramedMessagePack({ type: 'event', event }));
    return !registry.dropForWriteOverflow(socket);
  } catch {
    return false;
  }
}

const eventSubGeneration = new WeakMap<Socket<TcpConnectionData>, number>();

function bumpSubscriptionGeneration(socket: Socket<TcpConnectionData>): number {
  const next = (eventSubGeneration.get(socket) ?? 0) + 1;
  eventSubGeneration.set(socket, next);
  return next;
}

function isCurrentSubscription(
  socket: Socket<TcpConnectionData>,
  registry: TcpConnectionRegistry,
  gen: number
): boolean {
  return (
    !socket.data.abortController.signal.aborted &&
    registry.connections.get(socket.data.state.clientId) === socket &&
    eventSubGeneration.get(socket) === gen
  );
}

async function handleEventSubscriptionWithReplay(
  command: Extract<EventCommand, { cmd: 'SubscribeEvents' }>,
  socket: Socket<TcpConnectionData>,
  registry: TcpConnectionRegistry,
  reqId: string | undefined,
  gen: number,
  onPostWrite?: (fn: () => void) => void
): Promise<Response> {
  const { ctx } = socket.data;
  const signal = socket.data.abortController.signal;
  if (signal.aborted || registry.connections.get(socket.data.state.clientId) !== socket) {
    return resp.error('Connection closed', reqId);
  }

  const filter = command.eventTypes ? new Set(command.eventTypes) : null;
  const bufferedLive: JobEvent[] = [];
  let tempUnsub: (() => void) | null = ctx.queueManager.subscribe((event) => {
    if (event.queue === command.queue && acceptsEventType(filter, event.eventType)) {
      bufferedLive.push(event);
    }
  });
  const detachTemp = (): void => {
    if (!tempUnsub) return;
    const unsub = tempUnsub;
    tempUnsub = null;
    unsub();
  };
  const onAbort = (): void => {
    bumpSubscriptionGeneration(socket);
    detachTemp();
  };
  signal.addEventListener('abort', onAbort, { once: true });

  try {
    const replayed = await ctx.queueManager.getEventsSinceAsync(
      command.queue,
      command.lastEventId!
    );
    if (signal.aborted || registry.connections.get(socket.data.state.clientId) !== socket) {
      signal.removeEventListener('abort', onAbort);
      detachTemp();
      return resp.error('Connection closed', reqId);
    }
    if (!isCurrentSubscription(socket, registry, gen)) {
      signal.removeEventListener('abort', onAbort);
      detachTemp();
      return resp.ok(undefined, reqId);
    }

    const flushReplay = (): void => {
      signal.removeEventListener('abort', onAbort);
      detachTemp();
      if (!isCurrentSubscription(socket, registry, gen)) return;
      const seenIds = new Set<string>();
      for (const item of replayed) {
        seenIds.add(item.id);
        if (!acceptsEventType(filter, item.event.eventType)) continue;
        if (!writeEventFrame(socket, registry, item.event)) return;
      }
      for (const ev of bufferedLive) {
        if (ev.eventId && seenIds.has(ev.eventId)) continue;
        if (!writeEventFrame(socket, registry, ev)) return;
      }
      bufferedLive.length = 0;
      if (!isCurrentSubscription(socket, registry, gen)) return;
      registry.subscribeEvents(socket, command.queue, command.eventTypes);
    };
    if (onPostWrite) onPostWrite(flushReplay);
    else queueMicrotask(flushReplay);
    return resp.ok(undefined, reqId);
  } catch (err) {
    signal.removeEventListener('abort', onAbort);
    detachTemp();
    return resp.error(sanitizeServerError(err), reqId);
  }
}

export function handleEventSubscription(
  command: EventCommand,
  socket: Socket<TcpConnectionData>,
  registry: TcpConnectionRegistry,
  onPostWrite?: (fn: () => void) => void
): Response | Promise<Response> {
  const { ctx } = socket.data;
  const reqId = typeof command.reqId === 'string' ? command.reqId : undefined;
  if (ctx.authTokens.size > 0 && !ctx.authenticated) {
    return resp.error('Not authenticated', reqId);
  }

  if (command.cmd === 'UnsubscribeEvents') {
    bumpSubscriptionGeneration(socket);
    registry.unsubscribeEvents(socket);
    return resp.ok(undefined, reqId);
  }

  const validationError = validateQueueName(command.queue);
  if (validationError) return resp.error(validationError, reqId);
  const eventTypesError = validateEventTypes(command.eventTypes);
  if (eventTypesError) return resp.error(eventTypesError, reqId);
  if (command.lastEventId !== undefined) {
    if (typeof command.lastEventId !== 'string' || command.lastEventId.length > 128) {
      return resp.error('lastEventId must be a string of at most 128 characters', reqId);
    }
    if (command.lastEventId !== '$') {
      const gen = bumpSubscriptionGeneration(socket);
      registry.unsubscribeEvents(socket);
      return handleEventSubscriptionWithReplay(command, socket, registry, reqId, gen, onPostWrite);
    }
  }
  bumpSubscriptionGeneration(socket);
  registry.subscribeEvents(socket, command.queue, command.eventTypes);
  return resp.ok(undefined, reqId);
}
