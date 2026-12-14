import { describe, expect, test } from 'bun:test';
import { createServer } from 'node:net';
import { mkdtempSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { once } from 'node:events';
import { QueueManager } from '../src/application/queueManager';
import { decodeMessagePack as unpack, encodeMessagePack as pack } from '../src/shared/msgpack';
import { FrameParser } from '../src/infrastructure/server/protocol/frameParser';
import { createTcpServer } from '../src/infrastructure/server/tcp';
import { createConnection as nativeConnection } from '../src/client/tcp/transport';
import {
  createConnection,
  tlsRequiresVerification,
} from '../sdk/typescript/src/canonical-transport/transport';
import { RealTcpFaultProxy, frameMessagePack } from './support/real-tcp-fault-proxy';

describe('portable canonical TCP transport', () => {
  test.each([
    ['native', nativeConnection],
    ['portable', createConnection],
  ] as const)(
    '%s preserves correlated errors and unsolicited events through coalesced wire frames',
    async (_name, connect) => {
      const qm = new QueueManager();
      const server = createTcpServer(qm, { hostname: '127.0.0.1', port: 0 });
      const proxy = new RealTcpFaultProxy({
        upstreamPort: server.server.port,
        onResponse: (payload) => ({
          rawBytes: Buffer.concat([
            frameMessagePack({ ok: false, reqId: payload.reqId, error: 'denied' }),
            frameMessagePack({
              type: 'event',
              event: { eventType: 'waiting', queue: 'q', jobId: '1', timestamp: 1 },
            }),
          ]),
        }),
      });
      const frames: Record<string, unknown>[] = [];
      let resolveFrames!: () => void;
      const received = new Promise<void>((resolve) => {
        resolveFrames = resolve;
      });
      let connection: Awaited<ReturnType<typeof createConnection>> | undefined;
      try {
        connection = await connect({ host: '127.0.0.1', port: proxy.port }, 1000, {
          onData: (frame) => {
            frames.push(unpack(frame));
            if (frames.length === 2) resolveFrames();
          },
          onClose: () => {},
          onError: (error) => {
            throw error;
          },
        });
        connection.socket.write(FrameParser.frame(pack({ cmd: 'Ping', reqId: '7' })));
        await received;
        expect(frames[0]).toEqual({ ok: false, reqId: '7', error: 'denied' });
        expect(frames[1].type).toBe('event');
        expect(proxy.commands.map((c) => c.cmd)).toEqual(['Ping']);
      } finally {
        connection?.socket.end();
        proxy.stop();
        server.stop();
        qm.shutdown();
      }
    }
  );

  test('TLS verifies by default and requires explicit opt out', () => {
    expect(tlsRequiresVerification(undefined)).toBe(false);
    expect(tlsRequiresVerification(true)).toBe(true);
    expect(tlsRequiresVerification({})).toBe(true);
    expect(tlsRequiresVerification({ rejectUnauthorized: false })).toBe(false);
  });

  // A connection that never opened only fails the attempt. Reporting it as a
  // close would run the client's lost-connection path and reject every queued
  // command instead of letting the canonical reconnect loop retry.
  test.each([
    ['native', nativeConnection],
    ['portable', createConnection],
  ] as const)('%s fails a refused connection without reporting a close', async (_name, connect) => {
    const server = createServer();
    server.listen(0, '127.0.0.1');
    await once(server, 'listening');
    const port = (server.address() as { port: number }).port;
    server.close();
    await once(server, 'close');
    const events: string[] = [];
    await expect(
      connect({ host: '127.0.0.1', port }, 1000, {
        onData: () => {},
        onClose: () => events.push('close'),
        onError: (error) => events.push(`error:${error.message}`),
      })
    ).rejects.toThrow(`Failed to connect to 127.0.0.1:${port}`);
    // Node emits the socket close on a later tick; give it ample time to surface.
    await Bun.sleep(100);
    expect(events).toEqual([]);
  });

  // Bun opens the TCP socket before TLS verification fails, so its close is
  // reported; the portable transport must report exactly one close as well.
  test.each([
    ['native', nativeConnection],
    ['portable', createConnection],
  ] as const)(
    '%s reports one close when TLS verification fails after TCP opened',
    async (_name, connect) => {
      const directory = mkdtempSync(join(tmpdir(), 'bq-transport-tls-'));
      const cert = join(directory, 'cert.pem');
      const key = join(directory, 'key.pem');
      const generated = Bun.spawnSync([
        'openssl',
        'req',
        '-x509',
        '-newkey',
        'rsa:2048',
        '-keyout',
        key,
        '-out',
        cert,
        '-days',
        '1',
        '-nodes',
        '-subj',
        '/CN=localhost',
      ]);
      if (generated.exitCode !== 0) throw new Error(generated.stderr.toString());
      const qm = new QueueManager();
      const server = createTcpServer(qm, {
        hostname: '127.0.0.1',
        port: 0,
        tls: { certFile: cert, keyFile: key },
      });
      const port = server.server.port;
      const events: string[] = [];
      let reportClose!: () => void;
      const reported = new Promise<void>((resolve) => {
        reportClose = resolve;
      });
      try {
        // The self-signed certificate is not trusted by default.
        await expect(
          connect({ host: '127.0.0.1', port, tls: true }, 2000, {
            onData: () => {},
            onClose: () => {
              events.push('close');
              reportClose();
            },
            onError: (error) => events.push(`error:${error.message}`),
          })
        ).rejects.toThrow('127.0.0.1');
        // Bun closes after a graceful end(); wait for it, then for any duplicate.
        await Promise.race([reported, Bun.sleep(5000)]);
        await Bun.sleep(50);
        expect(events).toEqual(['close']);
      } finally {
        server.stop();
        qm.shutdown();
        rmSync(directory, { recursive: true, force: true });
      }
    }
  );

  test('rejects oversized frames and closes the peer connection', async () => {
    const qm = new QueueManager();
    const server = createTcpServer(qm, { hostname: '127.0.0.1', port: 0 });
    const header = Buffer.alloc(4);
    header.writeUInt32BE(64 * 1024 * 1024 + 1);
    const proxy = new RealTcpFaultProxy({
      upstreamPort: server.server.port,
      onResponse: () => ({ rawBytes: header }),
    });
    let error: Error | undefined;
    let resolveClosed!: () => void;
    const closed = new Promise<void>((resolve) => {
      resolveClosed = resolve;
    });
    let connection: Awaited<ReturnType<typeof createConnection>> | undefined;
    try {
      connection = await createConnection({ host: '127.0.0.1', port: proxy.port }, 1000, {
        onData: () => {
          throw new Error('Oversized frame was accepted');
        },
        onClose: resolveClosed,
        onError: (reason) => {
          error = reason;
        },
      });
      connection.socket.write(FrameParser.frame(pack({ cmd: 'Ping', reqId: 'ov1' })));
      await closed;
      expect(error?.message).toBe('Frame too large: 67108865 bytes exceeds maximum 67108864');
    } finally {
      connection?.socket.end();
      proxy.stop();
      server.stop();
      qm.shutdown();
    }
  });
});
