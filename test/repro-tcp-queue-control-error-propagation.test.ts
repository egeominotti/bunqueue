/**
 * Regression test for silent TCP error swallowing on Queue async control methods
 * (`pauseAsync`, `resumeAsync`, `drainAsync`, `obliterateAsync`, `isPausedAsync`,
 * `waitUntilReady`).
 *
 * Uncovered during the 24h Proxmox multi-VM soak when `Pause` hit
 * `{ ok: false, error: 'PostgreSQL operation queue is saturated' }` and
 * `queue.pauseAsync()` resolved silently without pausing the queue.
 */
import { describe, expect, test } from 'bun:test';
import { createServer, type Socket } from 'node:net';
import { FrameParser } from '../src/infrastructure/server/protocol';
import { decodeMessagePack, encodeMessagePack } from '../src/shared/msgpack';
import { Queue } from '../src/client/queue';

const SATURATED = 'PostgreSQL operation queue is saturated';

async function startScriptedBroker(
  respond: (cmd: Record<string, unknown>) => Record<string, unknown> | null
) {
  const sockets = new Set<Socket>();
  const server = createServer((socket) => {
    sockets.add(socket);
    const parser = new FrameParser();
    socket.on('data', (chunk: Buffer) => {
      for (const frame of parser.addData(chunk)) {
        const cmd = decodeMessagePack<Record<string, unknown>>(frame);
        const reply = respond(cmd);
        if (reply && !socket.destroyed) {
          socket.write(FrameParser.frame(encodeMessagePack({ ...reply, reqId: cmd.reqId })));
        }
      }
    });
    socket.on('close', () => sockets.delete(socket));
    socket.on('error', () => sockets.delete(socket));
  });
  await new Promise<void>((resolve) => server.listen(0, '127.0.0.1', resolve));
  const address = server.address();
  const port = typeof address === 'object' && address ? address.port : 0;
  return {
    port,
    async close() {
      for (const s of sockets) s.destroy();
      await new Promise<void>((resolve) => server.close(() => resolve()));
    },
  };
}

describe('TCP Queue async control error propagation', () => {
  test('throws on { ok: false, error } across pauseAsync, resumeAsync, drainAsync, obliterateAsync, isPausedAsync, and waitUntilReady', async () => {
    let failControl = true;
    const broker = await startScriptedBroker((cmd) => {
      if (cmd.cmd === 'Hello') return { ok: true, protocolVersion: 2 };
      if (failControl) {
        if (cmd.cmd === 'Ping') return { ok: false, error: 'Not authenticated' };
        return { ok: false, error: SATURATED };
      }
      switch (cmd.cmd) {
        case 'Drain':
          return { ok: true, count: 7 };
        case 'IsPaused':
          return { ok: true, paused: true };
        default:
          return { ok: true };
      }
    });

    const queue = new Queue('ctrl-err-prop', {
      embedded: false,
      connection: { host: '127.0.0.1', port: broker.port, poolSize: 1, pingInterval: 0 },
    });

    try {
      await expect(queue.pauseAsync()).rejects.toThrow(SATURATED);
      await expect(queue.resumeAsync()).rejects.toThrow(SATURATED);
      await expect(queue.drainAsync()).rejects.toThrow(SATURATED);
      await expect(queue.obliterateAsync()).rejects.toThrow(SATURATED);
      await expect(queue.isPausedAsync()).rejects.toThrow(SATURATED);
      await expect(queue.waitUntilReady()).rejects.toThrow('Not authenticated');

      failControl = false;
      await expect(queue.pauseAsync()).resolves.toBeUndefined();
      await expect(queue.resumeAsync()).resolves.toBeUndefined();
      await expect(queue.drainAsync()).resolves.toBe(7);
      await expect(queue.obliterateAsync()).resolves.toBeUndefined();
      await expect(queue.isPausedAsync()).resolves.toBe(true);
      await expect(queue.waitUntilReady()).resolves.toBeUndefined();
    } finally {
      queue.close();
      await broker.close();
    }
  });
});
