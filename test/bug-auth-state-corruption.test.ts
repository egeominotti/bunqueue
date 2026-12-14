/**
 * Bug reproduction: TcpClient connected state not reset on auth failure
 *
 * When authentication fails in doConnect(), the client sets connected=true
 * BEFORE calling authenticate(). If auth throws, connected remains true
 * and subsequent connect() calls return immediately (if (this.connected) return).
 *
 * File: src/client/tcp/client.ts
 */

import { describe, it, expect, afterEach } from 'bun:test';
import { QueueManager } from '../src/application/queueManager';
import { createTcpServer, type TcpServer } from '../src/infrastructure/server/tcp';
import { TcpClient } from '../src/client/tcp/client';

let qm: QueueManager | null = null;
let server: TcpServer | null = null;

afterEach(() => {
  if (server) {
    server.stop();
    server = null;
  }
  if (qm) {
    qm.shutdown();
    qm = null;
  }
});

function startAuthServer(): number {
  qm = new QueueManager();
  server = createTcpServer(qm, {
    hostname: '127.0.0.1',
    port: 0,
    authTokens: ['valid-secret-token'],
  });
  return server.server.port;
}

describe('Bug: TcpClient auth failure leaves connected=true', () => {
  it('should set connected=false when authentication fails', async () => {
    const port = startAuthServer();

    const client = new TcpClient({
      host: '127.0.0.1',
      port,
      token: 'wrong-token',
      autoReconnect: false,
      connectTimeout: 2000,
      commandTimeout: 2000,
      pingInterval: 0,
    });

    try {
      let connectError: Error | null = null;
      try {
        await client.connect();
      } catch (err) {
        connectError = err as Error;
      }

      expect(connectError).not.toBeNull();
      expect(connectError!.message).toContain('Authentication failed');

      expect(client.isConnected()).toBe(false);
      expect(client.getState()).toBe('disconnected');
    } finally {
      client.close();
    }
  });

  it('should allow reconnection after auth failure', async () => {
    const port = startAuthServer();

    const client = new TcpClient({
      host: '127.0.0.1',
      port,
      token: 'wrong-token',
      autoReconnect: false,
      connectTimeout: 2000,
      commandTimeout: 2000,
      pingInterval: 0,
    });

    try {
      try {
        await client.connect();
      } catch {
        // expected
      }

      let secondError: Error | null = null;
      try {
        await client.connect();
      } catch (err) {
        secondError = err as Error;
      }

      expect(secondError).not.toBeNull();
      expect(secondError!.message).toContain('Authentication failed');
    } finally {
      client.close();
    }
  });
});
