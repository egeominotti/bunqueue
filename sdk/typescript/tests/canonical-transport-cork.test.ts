/**
 * Focused RED -> GREEN regressions for portable canonical-transport corking,
 * sync write()+end() flushing, writableLength=NaN safety, and uncork error handling.
 */

import { describe, expect, test } from 'bun:test';
import { once } from 'node:events';
import { createServer, Socket as NodeSocket } from 'node:net';
import { createConnection } from '../src/canonical-transport/transport.js';

describe('canonical-transport corking, end() flush, writableLength=NaN, and uncork errors', () => {
  test('sync write() + end() flushes all corked bytes to peer before closing', async () => {
    const received: Buffer[] = [];
    let resolvePeerEnd!: () => void;
    const peerEnded = new Promise<void>((resolve) => {
      resolvePeerEnd = resolve;
    });
    const sockets = new Set<NodeSocket>();
    const server = createServer((sock) => {
      sockets.add(sock);
      sock.on('close', () => sockets.delete(sock));
      sock.pause();
      sock.on('data', (chunk) => received.push(Buffer.from(chunk)));
      sock.on('end', () => resolvePeerEnd());
      // Delay reading slightly so any premature destroy/RST drops unread corked data.
      setTimeout(() => {
        if (!sock.destroyed) sock.resume();
      }, 15);
    });
    server.listen(0, '127.0.0.1');
    await once(server, 'listening');
    const port = (server.address() as { port: number }).port;

    const payloadA = Buffer.from('hello-corked-frame-1|');
    const payloadB = Buffer.from('hello-corked-frame-2!');
    const expected = Buffer.concat([payloadA, payloadB]);

    try {
      const conn = await createConnection({ host: '127.0.0.1', port }, 2000, {
        onData: () => {},
        onError: () => {},
        onClose: () => {},
      });
      // Synchronously write while corked, then immediately call end() before microtask flush.
      conn.socket.write(payloadA);
      conn.socket.write(payloadB);
      conn.socket.end();

      await Promise.race([
        peerEnded,
        new Promise<void>((_res, rej) =>
          setTimeout(() => rej(new Error('peer did not receive FIN/bytes in time')), 1500)
        ),
      ]);
      expect(Buffer.concat(received).toString('utf8')).toBe(expected.toString('utf8'));
    } finally {
      for (const s of sockets) s.destroy();
      server.close();
      await once(server, 'close');
    }
  });

  test('writableLength = NaN falls back safely without bypassing overflow limit or wedging cork', async () => {
    const received: Buffer[] = [];
    const sockets = new Set<NodeSocket>();
    let resolveSmall!: () => void;
    const gotSmall = new Promise<void>((resolve) => {
      resolveSmall = resolve;
    });
    const server = createServer((sock) => {
      sockets.add(sock);
      sock.on('close', () => sockets.delete(sock));
      sock.on('data', (chunk) => {
        received.push(Buffer.from(chunk));
        if (Buffer.concat(received).length >= 5) resolveSmall();
      });
    });
    server.listen(0, '127.0.0.1');
    await once(server, 'listening');
    const port = (server.address() as { port: number }).port;

    const origSetNoDelay = NodeSocket.prototype.setNoDelay;
    let capturedSocket: NodeSocket | undefined;
    NodeSocket.prototype.setNoDelay = function (this: NodeSocket, noDelay?: boolean) {
      if (!capturedSocket) capturedSocket = this;
      return origSetNoDelay.call(this, noDelay);
    };

    const errors: Error[] = [];
    let resolveClosed!: () => void;
    const closed = new Promise<void>((resolve) => {
      resolveClosed = resolve;
    });
    try {
      const conn = await createConnection({ host: '127.0.0.1', port }, 2000, {
        onData: () => {},
        onError: (err) => errors.push(err),
        onClose: () => resolveClosed(),
      });
      expect(capturedSocket).toBeDefined();
      Object.defineProperty(capturedSocket!, 'writableLength', {
        value: Number.NaN,
        configurable: true,
      });

      conn.socket.write(Buffer.from('hello'));
      await gotSmall;
      expect(Buffer.concat(received).toString('utf8')).toBe('hello');

      // Overflow guard must still trigger even when writableLength is NaN.
      conn.socket.write(new Uint8Array(64 * 1024 * 1024 + 1024));
      await Promise.race([
        closed,
        new Promise<void>((_res, rej) =>
          setTimeout(() => rej(new Error('overflow check bypassed when writableLength=NaN')), 500)
        ),
      ]);
      expect(errors[0]?.message).toMatch(/write queue overflow/i);
    } finally {
      NodeSocket.prototype.setNoDelay = origSetNoDelay;
      for (const s of sockets) s.destroy();
      server.close();
      await once(server, 'close');
    }
  });

  test('uncorkNow surfaces non-benign uncork() errors on an open socket and closes it', async () => {
    const sockets = new Set<NodeSocket>();
    const server = createServer((sock) => {
      sockets.add(sock);
      sock.on('close', () => sockets.delete(sock));
      sock.resume();
    });
    server.listen(0, '127.0.0.1');
    await once(server, 'listening');
    const port = (server.address() as { port: number }).port;

    const origUncork = NodeSocket.prototype.uncork;
    let throwOnUncork = false;
    NodeSocket.prototype.uncork = function (this: NodeSocket) {
      if (throwOnUncork) throw new Error('boom-uncork');
      return origUncork.call(this);
    };

    const errors: Error[] = [];
    let resolveClosed!: () => void;
    const closed = new Promise<void>((resolve) => {
      resolveClosed = resolve;
    });
    try {
      const conn = await createConnection({ host: '127.0.0.1', port }, 2000, {
        onData: () => {},
        onError: (err) => errors.push(err),
        onClose: () => resolveClosed(),
      });
      throwOnUncork = true;
      conn.socket.write(Buffer.from('trigger-cork'));
      await Promise.race([
        closed,
        new Promise<void>((_res, rej) =>
          setTimeout(() => rej(new Error('socket did not close after uncork failure')), 1000)
        ),
      ]);
      expect(errors.map((e) => e.message)).toContain('boom-uncork');

      // Closed-socket uncork errors during teardown must not surface spurious onError events.
      const closedErrors: Error[] = [];
      let resolveTeardownClosed!: () => void;
      const teardownClosed = new Promise<void>((resolve) => {
        resolveTeardownClosed = resolve;
      });
      throwOnUncork = false;
      const conn2 = await createConnection({ host: '127.0.0.1', port }, 2000, {
        onData: () => {},
        onError: (err) => closedErrors.push(err),
        onClose: () => resolveTeardownClosed(),
      });
      NodeSocket.prototype.uncork = function (this: NodeSocket) {
        this.destroy();
        throw new Error('benign-after-destroy');
      };
      conn2.socket.write(Buffer.from('trigger-teardown'));
      await teardownClosed;
      expect(closedErrors).toEqual([]);
    } finally {
      throwOnUncork = false;
      NodeSocket.prototype.uncork = origUncork;
      for (const s of sockets) s.destroy();
      server.close();
      await once(server, 'close');
    }
  });
});
