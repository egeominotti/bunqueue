/**
 * Repro: a broker under shard contention longer than `LOCK_TIMEOUT_MS` answers a PULL
 * or PULLB with `{ ok: false, error: 'Write lock acquisition timed out' }` (or the read
 * or plain lock variant). `sanitizeServerError` does not redact it, so the Worker
 * classified it as a permanent refusal and emitted `error` even without a listener,
 * which ends the process. Before refusals were classified, the same reply was a
 * harmless empty poll. A lock timeout passes with time: it must be retried with the
 * pull backoff and reported only to an attached `error` listener.
 */
import { afterEach, describe, expect, test } from 'bun:test';
import { QueueManager } from '../src/application/queueManager';
import { Queue, Worker } from '../src/client';
import { PullRefusedError, isTransientRefusal } from '../src/client/worker/workerPull';
import { createTcpServer } from '../src/infrastructure/server/tcp';
import { waitUntil } from './docs-guide-support';
import { RealTcpFaultProxy } from './support/real-tcp-fault-proxy';

const LOCK_TIMEOUTS = [
  'Lock acquisition timed out',
  'Read lock acquisition timed out',
  'Write lock acquisition timed out',
];

const cleanups: Array<() => Promise<void> | void> = [];

afterEach(async () => {
  while (cleanups.length > 0) {
    await cleanups.pop()?.();
  }
});

function startProxiedTcpBroker(refusals: number, message: string) {
  const manager = new QueueManager();
  const server = createTcpServer(manager, { hostname: '127.0.0.1', port: 0 });
  let pulls = 0;
  const proxy = new RealTcpFaultProxy({
    upstreamPort: server.server.port,
    onRequest: (cmd) => {
      if ((cmd === 'PULL' || cmd === 'PULLB') && ++pulls <= refusals) {
        return { reply: { ok: false, error: message } };
      }
      return 'forward';
    },
  });
  cleanups.push(() => {
    proxy.stop();
    server.stop();
    manager.shutdown();
  });
  return {
    serverPort: server.server.port,
    proxyPort: proxy.port,
    pullCount: () => pulls,
  };
}

describe('a lock-timeout pull refusal is transient', () => {
  test.each(LOCK_TIMEOUTS)('the %p refusal is classified as transient', (message) => {
    const response = { ok: false, error: message };
    expect(isTransientRefusal(response)).toBe(true);
    expect(new PullRefusedError('PULLB', response).transient).toBe(true);
  });

  test.each(LOCK_TIMEOUTS)(
    'a Worker without an error listener survives %p refusals and completes the job [tcp]',
    async (message) => {
      const broker = startProxiedTcpBroker(2, message);
      const queueName = `lock-timeout-${crypto.randomUUID()}`;
      const queue = new Queue(queueName, {
        embedded: false,
        connection: { host: '127.0.0.1', port: broker.serverPort, poolSize: 1 },
        autoBatch: { enabled: false },
      });
      cleanups.push(() => queue.disconnect());

      const worker = new Worker(queueName, async () => 'done', {
        embedded: false,
        connection: { host: '127.0.0.1', port: broker.proxyPort, poolSize: 1 },
        autorun: false,
        heartbeatInterval: 0,
        skipStalledCheck: true,
      });
      cleanups.push(() => worker.close(true));

      let completed = 0;
      let unhandledRejections = 0;
      const onUnhandled = () => {
        unhandledRejections++;
      };
      process.on('unhandledRejection', onUnhandled);
      cleanups.push(() => {
        process.off('unhandledRejection', onUnhandled);
      });
      worker.on('completed', () => completed++);

      await queue.add('job', {});
      worker.run();
      await waitUntil(() => completed === 1, 'the job to complete after the refusals', 3_000);

      expect(broker.pullCount()).toBeGreaterThanOrEqual(3);
      expect(unhandledRejections).toBe(0);
    }
  );
});
