/** Connection tracking, validation, and identity-safe detach helpers for TCP Relay streams. */

import type { Socket } from 'bun';
import type { QueueManager } from '../../../application/queueManager';
import { validateRelayId } from '../../../domain/relay/topicMatcher';
import type { Command } from '../../../domain/types/command';
import { DEFAULT_RELAY_INBOX_MAX_LENGTH, RelayError } from '../../../domain/types/relay';
import type * as Relay from '../../../domain/types/relay';
import type { ErrorResponse, Response } from '../../../domain/types/response';
import * as resp from '../../../domain/types/response';
import { sanitizeServerError } from '../errors';
import type { TcpConnectionData } from '../types/tcpServer';

export type RelayStreamCmd = Extract<Command, { cmd: 'RelaySubscribe' | 'RelayUnsubscribe' }>;
export const MAX_RELAY_SUBS_PER_CONNECTION = 64;

export interface TrackedRelayConn {
  readonly socket: Socket<TcpConnectionData>;
  readonly address: string;
  readonly openedAt: number;
  lastActivityAt: number;
}

export interface ActiveRelaySub {
  readonly manager: QueueManager;
  readonly key: string;
  readonly conn: TrackedRelayConn;
  unsubscribe: () => void;
  detached: boolean;
}

const socketRelaySubs = new WeakMap<Socket<TcpConnectionData>, Map<string, ActiveRelaySub>>();
const activeConnsByManager = new WeakMap<QueueManager, Map<string, Set<TrackedRelayConn>>>();

export const relayKey = (ns: string, id: string): string => `${ns}\0${id}`;

export function relayErrorResponse(err: unknown, reqId?: string): Response {
  if (!(err instanceof RelayError)) return resp.error(sanitizeServerError(err), reqId);
  const res: ErrorResponse & { readonly relayErrorCode: Relay.RelayErrorCode } = {
    ok: false,
    error: err.message,
    relayErrorCode: err.code,
    ...(reqId !== undefined && { reqId }),
  };
  return res;
}

export function socketAddress(socket: Socket<TcpConnectionData>): string {
  const remote = typeof socket.remoteAddress === 'string' ? socket.remoteAddress : '';
  if (!remote) return 'local';
  const port = (socket as unknown as { remotePort?: unknown }).remotePort;
  return typeof port === 'number' && Number.isFinite(port) && port > 0
    ? `${remote}:${port}`
    : remote;
}

export function setConnTracked(
  mgr: QueueManager,
  key: string,
  conn: TrackedRelayConn,
  add: boolean
): void {
  let byKey = activeConnsByManager.get(mgr);
  if (add) {
    if (!byKey) activeConnsByManager.set(mgr, (byKey = new Map()));
    let set = byKey.get(key);
    if (!set) byKey.set(key, (set = new Set()));
    set.add(conn);
    return;
  }
  const set = byKey?.get(key);
  if (!set) return;
  set.delete(conn);
  if (set.size === 0) byKey!.delete(key);
}

export function getRelayNodeConnections(
  manager: QueueManager,
  namespace: string,
  nodeId: string
): Relay.RelayNodeConnection[] {
  validateRelayId(namespace, 'namespace');
  validateRelayId(nodeId, 'nodeId');
  const byKey = activeConnsByManager.get(manager);
  const key = relayKey(namespace, nodeId);
  const set = byKey?.get(key);
  if (!set || set.size === 0) return [];
  const now = Date.now();
  const out: Relay.RelayNodeConnection[] = [];
  for (const c of [...set]) {
    if (c.socket.data.abortController.signal.aborted) {
      set.delete(c);
      continue;
    }
    out.push({
      address: c.address,
      age: Math.max(0, Math.floor((now - c.openedAt) / 1000)),
      idle: Math.max(0, Math.floor((now - c.lastActivityAt) / 1000)),
    });
  }
  if (set.size === 0) byKey?.delete(key);
  return out;
}

export function detachSub(sub: ActiveRelaySub): void {
  if (sub.detached) return;
  sub.detached = true;
  setConnTracked(sub.manager, sub.key, sub.conn, false);
  try {
    sub.unsubscribe();
  } catch {}
}

export function detachAllRelaySubscriptions(socket: Socket<TcpConnectionData>): void {
  const subs = socketRelaySubs.get(socket);
  if (!subs) return;
  for (const sub of [...subs.values()]) detachSub(sub);
  subs.clear();
}

export function detachOneRelaySub(
  socket: Socket<TcpConnectionData>,
  key: string,
  expected?: ActiveRelaySub
): void {
  const subs = socketRelaySubs.get(socket);
  const existing = subs?.get(key);
  if (!existing || (expected && existing !== expected)) {
    if (expected) detachSub(expected);
    return;
  }
  subs!.delete(key);
  detachSub(existing);
}

export function getOrCreateRelaySocketMap(
  socket: Socket<TcpConnectionData>
): Map<string, ActiveRelaySub> {
  let subs = socketRelaySubs.get(socket);
  if (!subs) {
    socketRelaySubs.set(socket, (subs = new Map()));
    const cleanup = () => detachAllRelaySubscriptions(socket);
    if (socket.data.abortController.signal.aborted) cleanup();
    else socket.data.abortController.signal.addEventListener('abort', cleanup, { once: true });
  }
  return subs;
}

export function validateRelaySubscribeParams(
  cmd: Extract<RelayStreamCmd, { cmd: 'RelaySubscribe' }>,
  reqId?: string
): { afterSeq: number; threshold: number } | Response {
  try {
    validateRelayId(cmd.namespace, 'namespace');
    validateRelayId(cmd.nodeId, 'nodeId');
  } catch (err) {
    return relayErrorResponse(err, reqId);
  }
  const afterSeq = cmd.afterSeq ?? 0;
  if (typeof afterSeq !== 'number' || !Number.isSafeInteger(afterSeq) || afterSeq < 0) {
    return resp.error('afterSeq must be a non-negative safe integer', reqId);
  }
  const lag = cmd.lagThreshold;
  if (lag !== undefined && (typeof lag !== 'number' || !Number.isSafeInteger(lag) || lag < 1)) {
    return resp.error('lagThreshold must be a positive safe integer', reqId);
  }
  return {
    afterSeq,
    threshold: lag ?? Math.max(1, Math.floor(DEFAULT_RELAY_INBOX_MAX_LENGTH / 2)),
  };
}
