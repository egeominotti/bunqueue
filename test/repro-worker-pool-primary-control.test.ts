/**
 * Regression for Worker and SandboxedWorker TcpConnectionPool control-socket pinning:
 * - Verifies that RegisterWorker, Heartbeat, and UnregisterWorker stay pinned to the
 *   primary control socket (clients[0]) even when poolSize > 1 and all pooled sockets
 *   warm up under concurrent traffic.
 * - Verifies that warming sockets 1..N does NOT trigger duplicate RegisterWorker RPCs
 *   or mutate worker.clientId on the broker.
 */

import { afterEach, describe, expect, test } from 'bun:test';
import { mkdtempSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { QueueManager } from '../src/application/queueManager';
import { Queue, SandboxedWorker, Worker } from '../src/client';
import { createTcpServer } from '../src/infrastructure/server/tcp';
import { RealTcpFaultProxy } from './support/real-tcp-fault-proxy';

const tempDirs: string[] = [];

async function waitUntil(
  check: () => Promise<boolean> | boolean,
  label: string,
  timeoutMs = 10_000
): Promise<void> {
  const deadline = Date.now() + timeoutMs;
  while (Date.now() < deadline) {
    if (await check()) return;
    await Bun.sleep(20);
  }
  throw new Error(`Timed out waiting for: ${label}`);
}

afterEach(() => {
  while (tempDirs.length > 0) {
    rmSync(tempDirs.pop()!, { recursive: true, force: true });
  }
});

describe('Worker & SandboxedWorker TcpConnectionPool primary control socket', () => {
  test('Worker with poolSize=4 keeps worker.clientId pinned across pool warmup and heartbeats', async () => {
    const qm = new QueueManager();
    const srv = createTcpServer(qm, { hostname: '127.0.0.1', port: 0 });
    const conn = { host: '127.0.0.1', port: srv.server.port, poolSize: 4 };

    const queue = new Queue<{ n: number }>('tcp-ctrl-worker', {
      embedded: false,
      connection: conn,
      autoBatch: { enabled: false },
    });
    const errors: Error[] = [];
    let completed = 0;
    const worker = new Worker<{ n: number }, number>(
      queue.name,
      async (job) => {
        await Bun.sleep(20);
        return job.data.n;
      },
      {
        embedded: false,
        connection: conn,
        concurrency: 4,
        heartbeatInterval: 60,
      }
    );
    worker.on('error', (err) => errors.push(err));
    worker.on('completed', () => {
      completed++;
    });

    try {
      let initialClientId: string | undefined;
      await waitUntil(() => {
        const w = qm.workerManager.get(worker.id);
        if (w?.clientId) {
          initialClientId = w.clientId;
          return true;
        }
        return false;
      }, 'worker registered');

      // Drive concurrent load so all 4 pool sockets warm up and emit 'connected'
      await Promise.all(Array.from({ length: 8 }, (_, idx) => queue.add('work', { n: idx })));
      await waitUntil(() => completed === 8, 'all 8 jobs completed');
      await waitUntil(() => (worker.getHealth()?.connectedCount ?? 0) === 4, 'all 4 sockets open');

      const seenClientIds = new Set<string | null | undefined>([initialClientId]);
      const seenLastSeen = new Set<number>();
      for (let i = 0; i < 4; i++) {
        await Bun.sleep(75);
        const w = qm.workerManager.get(worker.id);
        expect(w).toBeDefined();
        seenClientIds.add(w!.clientId);
        seenLastSeen.add(w!.lastSeen);
      }

      // Warming sockets 1..3 must NOT re-register the worker on a different clientId!
      expect(seenClientIds.size).toBe(1);
      expect(seenLastSeen.size).toBeGreaterThanOrEqual(2);
      expect(errors).toEqual([]);

      await worker.close();
      expect(qm.workerManager.get(worker.id)).toBeUndefined();
      expect(errors).toEqual([]);
    } finally {
      await worker.close(true);
      await queue.disconnect();
      srv.stop();
      qm.shutdown();
    }
  }, 20_000);

  test('SandboxedWorker with poolSize=4 keeps worker.clientId pinned across pool warmup', async () => {
    const qm = new QueueManager();
    const srv = createTcpServer(qm, { hostname: '127.0.0.1', port: 0 });
    const conn = { host: '127.0.0.1', port: srv.server.port, poolSize: 4 };

    const dir = mkdtempSync(join(tmpdir(), 'bq-tcp-ctrl-sw-'));
    tempDirs.push(dir);
    const procPath = join(dir, 'proc.ts');
    writeFileSync(
      procPath,
      `export default async (job: { data: { n: number } }) => {
        await Bun.sleep(20);
        return job.data.n;
      };`,
      'utf8'
    );

    const queue = new Queue<{ n: number }>('tcp-ctrl-sw', {
      embedded: false,
      connection: conn,
      autoBatch: { enabled: false },
    });
    const worker = new SandboxedWorker(queue.name, {
      name: 'tcp-ctrl-sw-worker',
      processor: procPath,
      connection: conn,
      concurrency: 2,
      lockRenewTime: 60,
    });
    const errors: Error[] = [];
    let completed = 0;
    worker.on('error', (err) => errors.push(err));
    worker.on('completed', () => {
      completed++;
    });

    try {
      await worker.start();
      let registeredId = '';
      let initialClientId: string | undefined;
      await waitUntil(() => {
        const w = qm.workerManager.list().find((entry) => entry.name === 'tcp-ctrl-sw-worker');
        if (w?.clientId) {
          registeredId = w.id;
          initialClientId = w.clientId;
          return true;
        }
        return false;
      }, 'sandboxed worker registered');

      await Promise.all(Array.from({ length: 6 }, (_, idx) => queue.add('work', { n: idx })));
      await waitUntil(() => completed === 6, 'all 6 sandboxed jobs completed');

      const seenClientIds = new Set<string | null | undefined>([initialClientId]);
      for (let i = 0; i < 4; i++) {
        await Bun.sleep(75);
        const w = qm.workerManager.get(registeredId);
        expect(w).toBeDefined();
        seenClientIds.add(w!.clientId);
      }

      expect(seenClientIds.size).toBe(1);
      expect(errors).toEqual([]);

      await worker.stop();
      expect(qm.workerManager.get(registeredId)).toBeUndefined();
    } finally {
      await worker.stop(true);
      await queue.disconnect();
      srv.stop();
      qm.shutdown();
    }
  }, 20_000);

  test('default autorun Worker sends exactly 1 RegisterWorker across initial connect and pool warmup', async () => {
    const qm = new QueueManager();
    const srv = createTcpServer(qm, { hostname: '127.0.0.1', port: 0 });
    const proxy = new RealTcpFaultProxy({ upstreamPort: srv.server.port });
    const conn = { host: '127.0.0.1', port: proxy.port, poolSize: 4 };

    const queue = new Queue<{ n: number }>('tcp-ctrl-once', {
      embedded: false,
      connection: { host: '127.0.0.1', port: srv.server.port },
      autoBatch: { enabled: false },
    });
    const errors: Error[] = [];
    let completed = 0;
    // Default autorun: true invokes run() -> registerWithServer() inside WorkerState constructor
    const worker = new Worker<{ n: number }, number>(
      queue.name,
      async (job) => {
        await Bun.sleep(15);
        return job.data.n;
      },
      {
        embedded: false,
        connection: conn,
        concurrency: 4,
        heartbeatInterval: 80,
      }
    );
    worker.on('error', (err) => errors.push(err));
    worker.on('completed', () => {
      completed++;
    });

    try {
      await waitUntil(() => qm.workerManager.get(worker.id) !== undefined, 'worker registered');
      await Promise.all(Array.from({ length: 8 }, (_, idx) => queue.add('work', { n: idx })));
      await waitUntil(() => completed === 8, 'all 8 jobs completed');
      await waitUntil(() => (worker.getHealth()?.connectedCount ?? 0) === 4, 'all 4 sockets open');
      await Bun.sleep(120);

      const registerCommands = proxy.commands.filter((entry) => entry.cmd === 'RegisterWorker');
      expect(registerCommands).toHaveLength(1);
      expect(errors).toEqual([]);
    } finally {
      await worker.close(true);
      await queue.disconnect();
      proxy.stop();
      srv.stop();
      qm.shutdown();
    }
  }, 20_000);

  test('default autorun Worker preserves generation fence if primary socket drops during initial RegisterWorker', async () => {
    const qm = new QueueManager();
    const srv = createTcpServer(qm, { hostname: '127.0.0.1', port: 0 });
    let droppedFirstRegister = false;
    const proxy = new RealTcpFaultProxy({
      upstreamPort: srv.server.port,
      onRequest: (cmd) => {
        if (cmd === 'RegisterWorker' && !droppedFirstRegister) {
          droppedFirstRegister = true;
          return 'drop';
        }
        return 'forward';
      },
    });
    const conn = {
      host: '127.0.0.1',
      port: proxy.port,
      poolSize: 2,
      reconnectDelay: 40,
      maxReconnectDelay: 150,
    };

    const registerErrors: Error[] = [];
    const worker = new Worker('tcp-ctrl-drop-init', async (job) => job.data, {
      embedded: false,
      connection: conn,
      concurrency: 2,
      heartbeatInterval: 80,
    });
    worker.on('error', (err) => {
      if ((err as Error & { context?: string }).context === 'worker-register') {
        registerErrors.push(err);
      }
    });

    try {
      await waitUntil(
        () => droppedFirstRegister && qm.workerManager.get(worker.id) !== undefined,
        'worker recovered after dropped initial RegisterWorker'
      );
      await Bun.sleep(150);
      expect(registerErrors.map((e) => e.message)).toEqual([]);
      const registerCommands = proxy.commands.filter((entry) => entry.cmd === 'RegisterWorker');
      expect(registerCommands).toHaveLength(2);
    } finally {
      await worker.close(true);
      proxy.stop();
      srv.stop();
      qm.shutdown();
    }
  }, 20_000);
});
