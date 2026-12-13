/**
 * Shared TCP Client Instances
 * One shared client per distinct set of connection options (`getConnectionKey`), so
 * callers with different targets, credentials, TLS, timeouts or reconnect settings
 * never receive each other's connection.
 */

import type { ConnectionOptions } from './types';
import { TcpClient } from './client';
import { getConnectionKey } from './poolKey';

interface SharedClientEntry {
  client: TcpClient;
  refCount: number;
}

/** Shared clients keyed by `getConnectionKey` */
const sharedClients = new Map<string, SharedClientEntry>();
const sharedClientKeys = new WeakMap<TcpClient, string>();

/** Get shared TCP client for the given connection target */
export function getSharedTcpClient(options?: Partial<ConnectionOptions>): TcpClient {
  // Validates first, and covers every option: a caller only ever receives a client
  // built from options equal to its own.
  const key = getConnectionKey('TcpClient', options);
  const existing = sharedClients.get(key);
  if (existing && existing.client.getState() !== 'closed') {
    existing.refCount++;
    return existing.client;
  }
  if (existing) {
    sharedClients.delete(key);
  }
  const client = new TcpClient(options);
  // Prevent uncaught EventEmitter 'error' crashes when callers only await commands.
  client.on('error', () => {});
  sharedClients.set(key, { client, refCount: 1 });
  sharedClientKeys.set(client, key);
  return client;
}

/** Release one reference to a shared client, closing it when the last holder releases. */
export function releaseSharedTcpClient(client: TcpClient): void {
  const key = sharedClientKeys.get(client);
  if (!key) return;
  const entry = sharedClients.get(key);
  if (!entry || entry.client !== client || entry.refCount <= 0) return;
  entry.refCount--;
  if (entry.refCount === 0) {
    sharedClients.delete(key);
    client.close();
  }
}

/** Close all shared clients */
export function closeSharedTcpClient(): void {
  for (const entry of sharedClients.values()) {
    entry.refCount = 0;
    entry.client.close();
  }
  sharedClients.clear();
}
