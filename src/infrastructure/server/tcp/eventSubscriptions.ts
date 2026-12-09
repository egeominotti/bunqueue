import type { Socket } from 'bun';
import type { Command } from '../../../domain/types/command';
import type { Response } from '../../../domain/types/response';
import * as resp from '../../../domain/types/response';
import { validateQueueName } from '../protocol';
import type { TcpConnectionData } from '../types/tcpServer';
import type { TcpConnectionRegistry } from './connections';
import { validateEventTypes } from './eventFanout';
import { handleJobStreamSubscription } from './jobStreamSubscriptions';

type EventCommand = Extract<Command, { cmd: 'SubscribeEvents' | 'UnsubscribeEvents' }>;
type TransportSubscriptionCommand = Extract<
  Command,
  { cmd: 'SubscribeEvents' | 'UnsubscribeEvents' | 'SubscribeJobStream' | 'UnsubscribeJobStream' }
>;

export function isTransportSubscriptionCommand(cmd: Command): cmd is TransportSubscriptionCommand {
  return (
    cmd.cmd === 'SubscribeEvents' ||
    cmd.cmd === 'UnsubscribeEvents' ||
    cmd.cmd === 'SubscribeJobStream' ||
    cmd.cmd === 'UnsubscribeJobStream'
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
  return handleEventSubscription(command, socket, registry);
}

export function handleEventSubscription(
  command: EventCommand,
  socket: Socket<TcpConnectionData>,
  registry: TcpConnectionRegistry
): Response {
  const { ctx } = socket.data;
  const reqId = typeof command.reqId === 'string' ? command.reqId : undefined;
  if (ctx.authTokens.size > 0 && !ctx.authenticated) {
    return resp.error('Not authenticated', reqId);
  }

  if (command.cmd === 'UnsubscribeEvents') {
    registry.unsubscribeEvents(socket);
    return resp.ok(undefined, reqId);
  }

  const validationError = validateQueueName(command.queue);
  if (validationError) return resp.error(validationError, reqId);
  const eventTypesError = validateEventTypes(command.eventTypes);
  if (eventTypesError) return resp.error(eventTypesError, reqId);
  registry.subscribeEvents(socket, command.queue, command.eventTypes);
  return resp.ok(undefined, reqId);
}
