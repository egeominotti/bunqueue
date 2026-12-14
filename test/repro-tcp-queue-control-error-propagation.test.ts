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
import { QueueManager } from '../src/application/queueManager';
import { createTcpServer } from '../src/infrastructure/server/tcp';
import { Queue } from '../src/client/queue';
import { RealTcpFaultProxy } from './support/real-tcp-fault-proxy';

const SATURATED = 'PostgreSQL operation queue is saturated';

describe('TCP Queue async control error propagation', () => {
  test('throws on { ok: false, error } across pauseAsync, resumeAsync, drainAsync, obliterateAsync, isPausedAsync, and waitUntilReady', async () => {
    let failControl = true;
    const qm = new QueueManager();
    const server = createTcpServer(qm, { port: 0, hostname: '127.0.0.1' });
    const proxy = new RealTcpFaultProxy({
      upstreamPort: server.server.port,
      onRequest: (cmd) => {
        if (!failControl) return 'forward';
        if (cmd === 'Ping') return { reply: { ok: false, error: 'Not authenticated' } };
        if (
          cmd === 'Pause' ||
          cmd === 'Resume' ||
          cmd === 'Drain' ||
          cmd === 'Obliterate' ||
          cmd === 'IsPaused'
        ) {
          return { reply: { ok: false, error: SATURATED } };
        }
        return 'forward';
      },
    });

    const queue = new Queue('ctrl-err-prop', {
      embedded: false,
      connection: { host: '127.0.0.1', port: proxy.port, poolSize: 1, pingInterval: 0 },
    });

    try {
      for (let i = 0; i < 7; i++) {
        await qm.push('ctrl-err-prop', { data: { i } });
      }

      await expect(queue.pauseAsync()).rejects.toThrow(SATURATED);
      await expect(queue.resumeAsync()).rejects.toThrow(SATURATED);
      await expect(queue.drainAsync()).rejects.toThrow(SATURATED);
      await expect(queue.obliterateAsync()).rejects.toThrow(SATURATED);
      await expect(queue.isPausedAsync()).rejects.toThrow(SATURATED);
      await expect(queue.waitUntilReady()).rejects.toThrow('Not authenticated');

      failControl = false;
      await expect(queue.pauseAsync()).resolves.toBeUndefined();
      await expect(queue.isPausedAsync()).resolves.toBe(true);
      await expect(queue.resumeAsync()).resolves.toBeUndefined();
      await expect(queue.isPausedAsync()).resolves.toBe(false);
      await expect(queue.drainAsync()).resolves.toBe(7);
      await expect(queue.obliterateAsync()).resolves.toBeUndefined();
      await expect(queue.waitUntilReady()).resolves.toBeUndefined();
    } finally {
      queue.close();
      proxy.stop();
      server.stop();
      qm.shutdown();
    }
  });
});
