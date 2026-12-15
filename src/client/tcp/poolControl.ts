/**
 * Primary control-socket binding for TcpConnectionPool.
 *
 * Keeps connection-bound worker lifecycle RPCs (`RegisterWorker`, `Heartbeat`,
 * `UnregisterWorker`) and primary socket connect/disconnect notifications pinned
 * to `clients[0]` so broker `client_id` ownership remains invariant when
 * `poolSize > 1` without expanding the public `TcpConnectionPool` surface.
 */

import type { TcpClient } from '../tcpClient';
import type { TcpConnection } from '../worker/types/transport';
import type { SendOptions } from './types';

interface PrimaryControlBinding {
  readonly getPrimary: () => TcpClient | null;
  readonly isClosed: () => boolean;
}

const primaryControls = new WeakMap<object, PrimaryControlBinding>();

/** Register the primary control socket binding for a TcpConnectionPool instance. */
export function registerPrimaryControl(
  pool: object,
  getPrimary: () => TcpClient | null,
  isClosed: () => boolean
): void {
  primaryControls.set(pool, { getPrimary, isClosed });
}

/**
 * Send a worker lifecycle command over the pool's primary socket (`clients[0]`).
 * Falls back to `tcp.send()` for non-pool transports.
 */
export function sendOnPrimaryConnection(
  tcp: TcpConnection,
  command: Record<string, unknown>,
  options?: SendOptions
): Promise<Record<string, unknown>> {
  const binding = primaryControls.get(tcp);
  if (!binding) return tcp.send(command, options);
  if (binding.isClosed()) {
    return Promise.reject(new Error('Connection pool is closed'));
  }
  const primary = binding.getPrimary();
  if (!primary) {
    return Promise.reject(new Error('Connection pool is closed'));
  }
  return primary.send(command, options);
}

/**
 * Subscribe exclusively to connect/disconnect transitions of the pool's primary
 * control socket (`clients[0]`) so warming or bouncing data sockets (`clients[1..N]`)
 * never disturbs worker registration ownership.
 */
export function subscribePrimaryLifecycle(
  pool: object,
  handlers: { onConnected: () => void; onDisconnected?: () => void }
): () => void {
  const primary = primaryControls.get(pool)?.getPrimary();
  if (!primary) return () => {};
  primary.on('connected', handlers.onConnected);
  if (handlers.onDisconnected) primary.on('disconnected', handlers.onDisconnected);
  return () => {
    primary.off('connected', handlers.onConnected);
    if (handlers.onDisconnected) primary.off('disconnected', handlers.onDisconnected);
  };
}
