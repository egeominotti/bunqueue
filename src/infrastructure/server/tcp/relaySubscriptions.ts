/** Per-connection TCP RelaySubscribe / RelayUnsubscribe live inbox stream manager. */

import type { Socket } from 'bun';
import { validateRelayId } from '../../../domain/relay/topicMatcher';
import type * as Relay from '../../../domain/types/relay';
import type { Response } from '../../../domain/types/response';
import * as resp from '../../../domain/types/response';
import { encodeFramedMessagePack } from '../../../shared/msgpack';
import type { TcpConnectionData } from '../types/tcpServer';
import type { TcpConnectionRegistry } from './connections';
import {
  detachAllRelaySubscriptions,
  detachOneRelaySub,
  getOrCreateRelaySocketMap,
  MAX_RELAY_SUBS_PER_CONNECTION,
  relayErrorResponse,
  relayKey,
  setConnTracked,
  socketAddress,
  validateRelaySubscribeParams,
  type ActiveRelaySub,
  type RelayStreamCmd,
  type TrackedRelayConn,
} from './relaySubscriptionState';

export {
  detachAllRelaySubscriptions,
  getRelayNodeConnections,
  relayErrorResponse,
} from './relaySubscriptionState';

function writeFrame(
  socket: Socket<TcpConnectionData>,
  registry: TcpConnectionRegistry,
  payload: Record<string, unknown>
): boolean {
  if (socket.data.abortController.signal.aborted) return false;
  if (registry.connections.get(socket.data.state.clientId) !== socket) return false;
  try {
    socket.data.writeQueue.write(socket, encodeFramedMessagePack(payload));
    return !registry.dropForWriteOverflow(socket);
  } catch {
    return false;
  }
}

export async function handleRelaySubscription(
  command: RelayStreamCmd,
  socket: Socket<TcpConnectionData>,
  registry: TcpConnectionRegistry,
  onPostWrite?: (fn: () => void) => void
): Promise<Response> {
  const { ctx } = socket.data;
  const reqId = typeof command.reqId === 'string' ? command.reqId : undefined;
  if (ctx.authTokens.size > 0 && !ctx.authenticated) return resp.error('Not authenticated', reqId);

  if (command.cmd === 'RelayUnsubscribe') {
    if (command.namespace !== undefined && command.nodeId !== undefined) {
      try {
        validateRelayId(command.namespace, 'namespace');
        validateRelayId(command.nodeId, 'nodeId');
      } catch (err) {
        return relayErrorResponse(err, reqId);
      }
      detachOneRelaySub(socket, relayKey(command.namespace, command.nodeId));
    } else detachAllRelaySubscriptions(socket);
    return resp.ok(undefined, reqId);
  }

  const parsed = validateRelaySubscribeParams(command, reqId);
  if ('ok' in parsed) return parsed;
  const signal = socket.data.abortController.signal;
  if (signal.aborted || registry.connections.get(socket.data.state.clientId) !== socket) {
    return resp.error('Connection closed', reqId);
  }

  const { namespace, nodeId } = command;
  const key = relayKey(namespace, nodeId);
  const subs = getOrCreateRelaySocketMap(socket);
  detachOneRelaySub(socket, key);
  if (subs.size >= MAX_RELAY_SUBS_PER_CONNECTION) {
    return resp.error(
      `Too many active relay subscriptions (max ${MAX_RELAY_SUBS_PER_CONNECTION})`,
      reqId
    );
  }

  const now = Date.now();
  const conn: TrackedRelayConn = {
    socket,
    address: socketAddress(socket),
    openedAt: now,
    lastActivityAt: now,
  };
  const active: ActiveRelaySub = {
    manager: ctx.queueManager,
    key,
    conn,
    unsubscribe: () => undefined,
    detached: false,
  };
  subs.set(key, active);
  setConnTracked(ctx.queueManager, key, conn, true);

  let ready = false;
  let lastSentSeq = parsed.afterSeq;
  const pendingEvents: Relay.RelayLocalMessageEvent[] = [];
  let pendingLag: Relay.RelayLagInfo | null = null;

  const emitMessage = (ev: Relay.RelayLocalMessageEvent): void => {
    if (active.detached || ev.seq <= lastSentSeq) return;
    lastSentSeq = ev.seq;
    conn.lastActivityAt = Date.now();
    if (!writeFrame(socket, registry, { type: 'relayMessage', ...ev })) {
      detachOneRelaySub(socket, key, active);
    }
  };
  const emitLag = (info: Relay.RelayLagInfo): void => {
    if (active.detached) return;
    conn.lastActivityAt = Date.now();
    if (!writeFrame(socket, registry, { type: 'relayLag', namespace, nodeId, ...info })) {
      detachOneRelaySub(socket, key, active);
    }
  };

  try {
    const stream = await ctx.queueManager.relaySubscribeNodeStream(
      namespace,
      nodeId,
      parsed.afterSeq,
      (ev) => {
        if (!active.detached) ready ? emitMessage(ev) : pendingEvents.push(ev);
      },
      {
        lagThreshold: parsed.threshold,
        onLag: (info) => {
          if (!active.detached) ready ? emitLag(info) : (pendingLag = info);
        },
        onNodeRemoved: () => detachOneRelaySub(socket, key, active),
      }
    );
    if (active.detached || signal.aborted || subs.get(key) !== active) {
      stream.unsubscribe();
      detachOneRelaySub(socket, key, active);
      return resp.error('Connection closed', reqId);
    }
    active.unsubscribe = stream.unsubscribe;

    const flushInitial = (): void => {
      if (active.detached || signal.aborted || subs.get(key) !== active) return;
      ready = true;
      const { backlog, dropped, initialEntries } = stream;
      const lagging = backlog >= parsed.threshold || dropped > 0;
      for (const e of initialEntries) {
        const message = { topic: e.topic, data: e.data, mid: e.mid, ts: e.ts, retained: false };
        emitMessage({
          namespace,
          nodeId,
          seq: e.seq,
          endpointIds: e.endpointIds,
          message,
          backlog,
          dropped,
          lagging,
        });
      }
      if (lagging) emitLag({ backlog, dropped, threshold: parsed.threshold });
      for (const ev of pendingEvents) emitMessage(ev);
      pendingEvents.length = 0;
      if (pendingLag) {
        emitLag(pendingLag);
        pendingLag = null;
      }
    };
    if (onPostWrite) onPostWrite(flushInitial);
    else queueMicrotask(flushInitial);
    return resp.data({ subscribed: true, namespace, nodeId }, reqId);
  } catch (err) {
    detachOneRelaySub(socket, key, active);
    return relayErrorResponse(err, reqId);
  }
}
