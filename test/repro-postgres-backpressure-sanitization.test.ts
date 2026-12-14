/**
 * Regression test: preserve intentional PostgreSQL operation-gate backpressure
 * and shutdown errors across real PostgresQueueManager, TCP, and HTTP handlers
 * while redacting raw PostgreSQL/driver/SQL infrastructure errors.
 */

import { describe, expect, test } from 'bun:test';
import { PostgresQueueManager } from '../src/application/postgresQueueManager';
import { createHttpServer } from '../src/infrastructure/server/http';
import { FrameParser } from '../src/infrastructure/server/protocol';
import { createTcpServer } from '../src/infrastructure/server/tcp';
import { decodeMessagePack, encodeFramedMessagePack } from '../src/shared/msgpack';
import {
  cleanupPostgresNamespace,
  deferred,
  postgresManagerStore,
} from './support/postgres-event-race';
import { createPgError, wrapRealPgWithFaultProxy } from './support/real-pg-fault-proxy';

const postgresUrl = Bun.env.BUNQUEUE_TEST_POSTGRES_URL ?? Bun.env.POSTGRES_URL;

interface WireResponse {
  ok: boolean;
  error?: string;
}

class TcpTestClient {
  private socket!: Awaited<ReturnType<typeof Bun.connect>>;
  private readonly parser = new FrameParser();
  private pending: Array<{
    resolve: (res: WireResponse) => void;
    reject: (err: Error) => void;
  }> = [];

  private constructor() {}

  static async connect(port: number): Promise<TcpTestClient> {
    const client = new TcpTestClient();
    client.socket = await Bun.connect({
      hostname: '127.0.0.1',
      port,
      socket: {
        data(_socket, chunk) {
          for (const frame of client.parser.addData(chunk)) {
            const waiter = client.pending.shift();
            if (waiter) waiter.resolve(decodeMessagePack<WireResponse>(frame));
          }
        },
        error(_socket, err) {
          while (client.pending.length > 0) client.pending.shift()!.reject(err);
        },
        close() {
          const err = new Error('TCP socket closed before response');
          while (client.pending.length > 0) client.pending.shift()!.reject(err);
        },
      },
    });
    return client;
  }

  send(command: Record<string, unknown>): Promise<WireResponse> {
    return new Promise((resolve, reject) => {
      this.pending.push({ resolve, reject });
      this.socket.write(encodeFramedMessagePack(command));
    });
  }

  close(): void {
    this.socket.end();
  }
}

describe('PostgreSQL operation-gate error sanitization over live TCP and HTTP', () => {
  test.skipIf(!postgresUrl)(
    'real TCP and HTTP servers surface saturation and shutdown errors while redacting raw PG errors',
    async () => {
      const namespace = `repro-pg-bp-${Date.now()}-${crypto.randomUUID()}`;
      const manager = new PostgresQueueManager({
        postgres: {
          url: postgresUrl!,
          namespace,
          brokerId: 'repro-pg-bp',
          pollIntervalMs: 50,
          maxConcurrentOperations: 1,
          maxQueuedOperations: 0,
        },
      });
      const tcpServer = createTcpServer(manager, { port: 0, hostname: '127.0.0.1' });
      const httpServer = createHttpServer(manager, { port: 0, hostname: '127.0.0.1' });
      const tcpClient = await TcpTestClient.connect(tcpServer.server.port);
      const baseUrl = `http://127.0.0.1:${httpServer.server.port}`;

      const store = postgresManagerStore(manager);
      const origSql = store.context.sql;

      try {
        await manager.waitUntilReady();

        const blockerEntered = deferred<void>();
        const releaseBlocker = deferred<void>();
        let holdBlocker = true;
        let injectRawPgFailure = false;

        const { sql: faultSql } = wrapRealPgWithFaultProxy(origSql, {
          onQuery: (sqlText) => {
            if (
              holdBlocker &&
              sqlText.includes('FROM bunqueue_jobs') &&
              sqlText.includes('GROUP BY state') &&
              sqlText.includes('AND queue =')
            ) {
              holdBlocker = false;
              blockerEntered.resolve();
              return { beforeWait: releaseBlocker.promise };
            }
            if (injectRawPgFailure && sqlText.includes('bunqueue_metric_buckets')) {
              return {
                throwError: createPgError(
                  'PostgreSQL operation queue is saturated at 10.0.0.5:5432 relation jobs',
                  '53300',
                  '53300'
                ),
              };
            }
            return 'forward';
          },
        });
        (store.context as { sql: typeof origSql }).sql = faultSql;

        // 1. Occupy the single concurrent PG operation slot with a real durable query
        const inflight = manager.getQueueJobCountsDurable('q-blocker');
        await blockerEntered.promise;

        try {
          const pushResp = await tcpClient.send({
            cmd: 'PUSHB',
            queue: 'q-sat',
            jobs: [{ data: { a: 1 } }],
          });
          expect(pushResp).toMatchObject({
            ok: false,
            error: 'PostgreSQL operation queue is saturated',
          });

          const metricsResp = await tcpClient.send({
            cmd: 'Metrics',
            queue: 'q-sat',
            type: 'completed',
          });
          expect(metricsResp).toMatchObject({
            ok: false,
            error: 'PostgreSQL operation queue is saturated',
          });

          const httpResp = await fetch(`${baseUrl}/queues/q-sat/jobs`, {
            method: 'POST',
            headers: { 'Content-Type': 'application/json' },
            body: JSON.stringify({ data: { a: 1 } }),
          });
          expect(httpResp.status).toBe(400);
          expect(await httpResp.json()).toMatchObject({
            ok: false,
            error: 'PostgreSQL operation queue is saturated',
          });
        } finally {
          releaseBlocker.resolve();
        }
        await inflight;

        // 2. Raw PostgreSQL SQLSTATE/host failure is still redacted to 'Internal server error'
        injectRawPgFailure = true;
        const redactedResp = await tcpClient.send({
          cmd: 'Metrics',
          queue: 'q-sat',
          type: 'completed',
        });
        injectRawPgFailure = false;
        expect(redactedResp).toMatchObject({
          ok: false,
          error: 'Internal server error',
        });

        // 3. Restore SQL, shut down PostgresQueueManager, and verify shutdown wire error
        (store.context as { sql: typeof origSql }).sql = origSql;
        await manager.shutdownPostgres();

        const shutdownTcpResp = await tcpClient.send({
          cmd: 'Metrics',
          queue: 'q-sat',
          type: 'completed',
        });
        expect(shutdownTcpResp).toMatchObject({
          ok: false,
          error: 'PostgreSQL queue manager is shutting down',
        });

        const shutdownHttpResp = await fetch(`${baseUrl}/queues/q-sat/jobs`, {
          method: 'POST',
          headers: { 'Content-Type': 'application/json' },
          body: JSON.stringify({ data: { a: 2 } }),
        });
        expect(shutdownHttpResp.status).toBe(400);
        expect(await shutdownHttpResp.json()).toMatchObject({
          ok: false,
          error: 'PostgreSQL queue manager is shutting down',
        });
      } finally {
        (store.context as { sql: typeof origSql }).sql = origSql;
        tcpClient.close();
        tcpServer.stop();
        httpServer.stop();
        await manager.shutdownPostgres();
        await cleanupPostgresNamespace(postgresUrl!, namespace);
      }
    }
  );
});
