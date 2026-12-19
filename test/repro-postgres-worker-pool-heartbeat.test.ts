/**
 * PostgreSQL HA regression for Worker and SandboxedWorker TcpConnectionPool
 * control-socket ownership:
 * - RegisterWorker stores the registering TCP socket's client_id in bunqueue_workers.
 * - Heartbeat and UnregisterWorker enforce client_id ownership in PostgreSQL.
 * - With poolSize > 1, round-robin dispatch on TcpConnectionPool sends Heartbeat /
 *   UnregisterWorker over non-owning sockets, triggering 'Worker not found' errors
 *   on Worker and infinite re-registration churn on SandboxedWorker.
 */

import { afterAll, describe, expect, test } from 'bun:test';
import { SQL } from 'bun';
import { mkdtempSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { PostgresQueueManager } from '../src/application/postgresQueueManager';
import { Queue, SandboxedWorker, Worker } from '../src/client';
import { createTcpServer } from '../src/infrastructure/server/tcp';
import { cleanupPostgresNamespace } from './support/postgres-event-race';

const postgresUrl = Bun.env.BUNQUEUE_TEST_POSTGRES_URL;
const namespaces: string[] = [];
const tempDirs: string[] = [];

function nextNamespace(label: string): string {
  const ns = `test-pg-wp-hb-${label}-${Date.now()}-${crypto.randomUUID().slice(0, 8)}`;
  namespaces.push(ns);
  return ns;
}

async function waitUntil(
  check: () => Promise<boolean> | boolean,
  label: string,
  timeoutMs = 15_000
): Promise<void> {
  const deadline = Date.now() + timeoutMs;
  while (Date.now() < deadline) {
    if (await check()) return;
    await Bun.sleep(25);
  }
  throw new Error(`Timed out waiting for: ${label}`);
}

afterAll(async () => {
  while (tempDirs.length > 0) {
    rmSync(tempDirs.pop()!, { recursive: true, force: true });
  }
  if (!postgresUrl) return;
  for (const ns of namespaces) {
    await cleanupPostgresNamespace(postgresUrl, ns);
  }
});

describe.skipIf(!postgresUrl)(
  'PostgreSQL Worker & SandboxedWorker TcpConnectionPool ownership',
  () => {
    test('Worker with poolSize > 1 sends all heartbeats and UnregisterWorker on the owning control socket', async () => {
      const ns = nextNamespace('worker');
      const broker = new PostgresQueueManager({
        postgres: {
          url: postgresUrl!,
          namespace: ns,
          brokerId: 'pg-wp-hb-broker',
          poolSize: 4,
          leaseDurationMs: 30_000,
          pollIntervalMs: 50,
        },
      });
      const sql = new SQL(postgresUrl!, { max: 2 });
      await broker.waitUntilReady();
      const srv = createTcpServer(broker, { hostname: '127.0.0.1', port: 0 });
      const conn = { host: '127.0.0.1', port: srv.server.port, poolSize: 4 };

      const queue = new Queue<{ idx: number }>('pg-wp-hb', {
        embedded: false,
        connection: conn,
        autoBatch: { enabled: false },
      });
      const errors: Error[] = [];
      let completed = 0;
      const worker = new Worker<{ idx: number }, number>(
        queue.name,
        async (job) => {
          await Bun.sleep(30);
          return job.data.idx * 2;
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
        // Wait for initial registration in PostgreSQL bunqueue_workers
        await waitUntil(async () => {
          const rows = await sql<Array<{ id: string }>>`
          SELECT id FROM bunqueue_workers WHERE namespace = ${ns} AND id = ${worker.id}
        `;
          return rows.length === 1;
        }, 'worker registered in PostgreSQL');

        // Warm all 4 pooled TCP sockets with concurrent jobs
        await Promise.all([
          queue.add('j', { idx: 1 }),
          queue.add('j', { idx: 2 }),
          queue.add('j', { idx: 3 }),
          queue.add('j', { idx: 4 }),
        ]);
        await waitUntil(() => completed === 4, 'all 4 concurrent jobs completed');

        // Observe multiple heartbeat intervals and assert client_id stays pinned while last_seen advances
        const clientIds = new Set<string | null>();
        const lastSeens = new Set<number>();
        for (let i = 0; i < 6; i++) {
          await Bun.sleep(95);
          const rows = await sql<Array<{ client_id: string | null; last_seen: string | number }>>`
          SELECT client_id, last_seen FROM bunqueue_workers
          WHERE namespace = ${ns} AND id = ${worker.id}
        `;
          expect(rows).toHaveLength(1);
          clientIds.add(rows[0].client_id);
          lastSeens.add(Number(rows[0].last_seen));
        }

        expect(errors.map((e) => e.message)).toEqual([]);
        expect(clientIds.size).toBe(1);
        expect(lastSeens.size).toBeGreaterThanOrEqual(3);

        // Graceful close unregisters the worker cleanly on the owning socket
        await worker.close();
        expect(errors.map((e) => e.message)).toEqual([]);
        const afterClose = await sql<Array<{ id: string }>>`
        SELECT id FROM bunqueue_workers WHERE namespace = ${ns} AND id = ${worker.id}
      `;
        expect([...afterClose]).toEqual([]);
      } finally {
        await worker.close(true);
        await queue.disconnect();
        srv.stop();
        await Promise.allSettled([broker.shutdownPostgres(), sql.close({ timeout: 5 })]);
      }
    }, 30_000);

    test('SandboxedWorker with poolSize > 1 keeps a pinned control client_id with zero re-registration churn', async () => {
      const ns = nextNamespace('sandboxed');
      const broker = new PostgresQueueManager({
        postgres: {
          url: postgresUrl!,
          namespace: ns,
          brokerId: 'pg-sw-hb-broker',
          poolSize: 4,
          leaseDurationMs: 30_000,
          pollIntervalMs: 50,
        },
      });
      const sql = new SQL(postgresUrl!, { max: 2 });
      await broker.waitUntilReady();
      const srv = createTcpServer(broker, { hostname: '127.0.0.1', port: 0 });
      const conn = { host: '127.0.0.1', port: srv.server.port, poolSize: 4 };

      const dir = mkdtempSync(join(tmpdir(), 'bq-pg-sw-hb-'));
      tempDirs.push(dir);
      const procPath = join(dir, 'proc.ts');
      writeFileSync(
        procPath,
        `export default async (job: { data: { n: number } }) => {
        await Bun.sleep(25);
        return job.data.n + 1;
      };`,
        'utf8'
      );

      const queue = new Queue<{ n: number }>('pg-sw-hb', {
        embedded: false,
        connection: conn,
        autoBatch: { enabled: false },
      });
      const worker = new SandboxedWorker(queue.name, {
        name: 'pg-sw-hb-worker',
        processor: procPath,
        connection: conn,
        concurrency: 2,
        lockRenewTime: 80,
      });
      const errors: Error[] = [];
      let completed = 0;
      worker.on('error', (err) => errors.push(err));
      worker.on('completed', () => {
        completed++;
      });

      try {
        await worker.start();
        await waitUntil(async () => {
          const rows = await sql<Array<{ id: string }>>`
          SELECT id FROM bunqueue_workers WHERE namespace = ${ns}
        `;
          return rows.length === 1;
        }, 'sandboxed worker registered in PostgreSQL');

        await Promise.all([
          queue.add('s', { n: 1 }),
          queue.add('s', { n: 2 }),
          queue.add('s', { n: 3 }),
          queue.add('s', { n: 4 }),
        ]);
        await waitUntil(() => completed === 4, 'sandboxed jobs completed');

        const clientIds = new Set<string | null>();
        const lastSeens = new Set<number>();
        for (let i = 0; i < 6; i++) {
          await Bun.sleep(95);
          const rows = await sql<Array<{ client_id: string | null; last_seen: string | number }>>`
          SELECT client_id, last_seen FROM bunqueue_workers WHERE namespace = ${ns}
        `;
          expect(rows).toHaveLength(1);
          clientIds.add(rows[0].client_id);
          lastSeens.add(Number(rows[0].last_seen));
        }

        expect(errors.map((e) => e.message)).toEqual([]);
        // If heartbeats hit non-owning sockets, SandboxedRegistration re-registers on other sockets -> clientIds.size > 1
        expect(clientIds.size).toBe(1);
        expect(lastSeens.size).toBeGreaterThanOrEqual(3);

        await worker.stop();
        const afterStop = await sql<Array<{ id: string }>>`
        SELECT id FROM bunqueue_workers WHERE namespace = ${ns}
      `;
        expect([...afterStop]).toEqual([]);
      } finally {
        await worker.stop(true);
        await queue.disconnect();
        srv.stop();
        await Promise.allSettled([broker.shutdownPostgres(), sql.close({ timeout: 5 })]);
      }
    }, 30_000);

    test('Worker with poolSize > 1 re-registers cleanly on primary socket after broker TCP restart', async () => {
      const ns = nextNamespace('reconnect');
      const broker = new PostgresQueueManager({
        postgres: {
          url: postgresUrl!,
          namespace: ns,
          brokerId: 'pg-wp-reconn-broker',
          poolSize: 4,
          leaseDurationMs: 30_000,
          pollIntervalMs: 50,
        },
      });
      const sql = new SQL(postgresUrl!, { max: 2 });
      await broker.waitUntilReady();
      let srv = createTcpServer(broker, { hostname: '127.0.0.1', port: 0 });
      const port = srv.server.port;
      const conn = {
        host: '127.0.0.1',
        port,
        poolSize: 4,
        reconnectDelay: 50,
        maxReconnectDelay: 200,
      };

      const queue = new Queue<{ phase: number }>('pg-wp-reconn', {
        embedded: false,
        connection: conn,
        autoBatch: { enabled: false },
      });
      const workerNotFoundErrors: string[] = [];
      let completed = 0;
      const worker = new Worker<{ phase: number }, number>(
        queue.name,
        async (job) => job.data.phase,
        {
          embedded: false,
          connection: conn,
          concurrency: 4,
          heartbeatInterval: 80,
        }
      );
      worker.on('error', (err) => {
        if (err.message.includes('Worker not found')) workerNotFoundErrors.push(err.message);
      });
      worker.on('completed', () => {
        completed++;
      });

      try {
        let initialClientId: string | null = null;
        await waitUntil(async () => {
          const rows = await sql<Array<{ client_id: string | null }>>`
          SELECT client_id FROM bunqueue_workers WHERE namespace = ${ns} AND id = ${worker.id}
        `;
          if (rows.length === 1 && rows[0].client_id) {
            initialClientId = rows[0].client_id;
            return true;
          }
          return false;
        }, 'initial worker registration');

        await queue.add('p1', { phase: 1 });
        await waitUntil(() => completed === 1, 'phase 1 job completed');

        // Restart TCP listener on the same port -> primary socket disconnects and reconnects
        srv.stop();
        await Bun.sleep(80);
        srv = createTcpServer(broker, { hostname: '127.0.0.1', port });

        let reconnectedClientId: string | null = null;
        await waitUntil(async () => {
          const rows = await sql<Array<{ client_id: string | null }>>`
          SELECT client_id FROM bunqueue_workers WHERE namespace = ${ns} AND id = ${worker.id}
        `;
          if (rows.length === 1 && rows[0].client_id && rows[0].client_id !== initialClientId) {
            reconnectedClientId = rows[0].client_id;
            return true;
          }
          return false;
        }, 'worker re-registered after reconnect');

        const seenAfterReconnect = new Set<number>();
        for (let i = 0; i < 4; i++) {
          await Bun.sleep(95);
          const rows = await sql<Array<{ client_id: string | null; last_seen: string | number }>>`
          SELECT client_id, last_seen FROM bunqueue_workers
          WHERE namespace = ${ns} AND id = ${worker.id}
        `;
          expect(rows).toHaveLength(1);
          expect(rows[0].client_id).toBe(reconnectedClientId);
          seenAfterReconnect.add(Number(rows[0].last_seen));
        }

        expect(seenAfterReconnect.size).toBeGreaterThanOrEqual(2);
        expect(workerNotFoundErrors).toEqual([]);

        await queue.add('p2', { phase: 2 });
        await waitUntil(() => completed === 2, 'phase 2 job completed');

        await worker.close();
        expect(workerNotFoundErrors).toEqual([]);
      } finally {
        await worker.close(true);
        await queue.disconnect();
        srv.stop();
        await Promise.allSettled([broker.shutdownPostgres(), sql.close({ timeout: 5 })]);
      }
    }, 30_000);
  }
);
