import { expect, test } from 'bun:test';
import net from 'node:net';
import { PostgresQueueManager } from '../src/application/postgresQueueManager';
import { readinessEndpoint } from '../src/infrastructure/server/httpEndpoints';
import { cleanupPostgresNamespace, eventually } from './support/postgres-event-race';

const postgresUrl = Bun.env.BUNQUEUE_TEST_POSTGRES_URL;

interface TcpBlackholeProxy {
  readonly port: number;
  setBlackhole(enabled: boolean): void;
  healAndDropStuckSockets(): void;
  close(): Promise<void>;
}

async function createTcpBlackholeProxy(
  targetHost: string,
  targetPort: number
): Promise<TcpBlackholeProxy> {
  let blackhole = false;
  const activeSockets = new Set<net.Socket>();

  const server = net.createServer((client) => {
    activeSockets.add(client);
    const upstream = net.connect({ host: targetHost, port: targetPort });
    activeSockets.add(upstream);

    client.on('data', (chunk) => {
      if (!blackhole && !upstream.destroyed) upstream.write(chunk);
    });
    upstream.on('data', (chunk) => {
      if (!blackhole && !client.destroyed) client.write(chunk);
    });

    const cleanup = () => {
      activeSockets.delete(client);
      activeSockets.delete(upstream);
      if (!client.destroyed) client.destroy();
      if (!upstream.destroyed) upstream.destroy();
    };

    client.on('error', cleanup);
    upstream.on('error', cleanup);
    client.on('close', cleanup);
    upstream.on('close', cleanup);
  });

  await new Promise<void>((resolve, reject) => {
    server.once('error', reject);
    server.listen(0, '127.0.0.1', () => resolve());
  });

  const address = server.address();
  if (!address || typeof address === 'string') {
    throw new Error('Expected TCP address for blackhole proxy');
  }

  return {
    port: address.port,
    setBlackhole(enabled: boolean) {
      blackhole = enabled;
    },
    healAndDropStuckSockets() {
      blackhole = false;
      for (const sock of [...activeSockets]) sock.destroy();
      activeSockets.clear();
    },
    async close() {
      blackhole = false;
      for (const sock of [...activeSockets]) sock.destroy();
      activeSockets.clear();
      await new Promise<void>((resolve) => server.close(() => resolve()));
    },
  };
}

test.skipIf(!postgresUrl)(
  'GET /ready flips to 503 during a silent TCP packet-drop partition and recovers to 200 after heal',
  async () => {
    const parsed = new URL(postgresUrl!);
    const targetHost = parsed.hostname || '127.0.0.1';
    const targetPort = Number(parsed.port || '5432');
    const proxy = await createTcpBlackholeProxy(targetHost, targetPort);

    const proxiedUrl = new URL(postgresUrl!);
    proxiedUrl.hostname = '127.0.0.1';
    proxiedUrl.port = String(proxy.port);

    const namespace = `test-partition-ready-${Date.now()}-${crypto.randomUUID()}`;
    const manager = new PostgresQueueManager({
      postgres: {
        url: proxiedUrl.toString(),
        namespace,
        brokerId: `partition-ready-${crypto.randomUUID().slice(0, 8)}`,
        poolSize: 4,
        leaseDurationMs: 1_500,
        pollIntervalMs: 50,
        statementTimeoutMs: 1_500,
        lockTimeoutMs: 1_500,
      },
    });

    try {
      await manager.waitUntilReady();
      expect(readinessEndpoint(manager).status).toBe(200);
      expect(manager.getStorageStatus().error).toBeNull();

      // Silently blackhole all packets on existing TCP sockets (simulates iptables -j DROP).
      proxy.setBlackhole(true);

      const flippedUnhealthy = await eventually(
        () => readinessEndpoint(manager).status === 503,
        4_000
      );
      expect(flippedUnhealthy).toBe(true);

      const degraded = readinessEndpoint(manager);
      expect(degraded.status).toBe(503);
      const degradedBody = (await degraded.json()) as {
        ok: boolean;
        ready: boolean;
        storage?: { error: string | null; since: number | null };
      };
      expect(degradedBody.ok).toBe(false);
      expect(degradedBody.ready).toBe(false);
      expect(degradedBody.storage?.error).toBeTruthy();
      expect(degradedBody.storage?.since).toBeNumber();

      // Heal partition and reset dead sockets; /ready must self-heal to 200 OK.
      proxy.healAndDropStuckSockets();

      const recovered = await eventually(() => readinessEndpoint(manager).status === 200, 5_000);
      expect(recovered).toBe(true);
      expect(manager.getStorageStatus().error).toBeNull();

      let pushedId: string | null = null;
      const pushRecovered = await eventually(async () => {
        try {
          const pushed = await manager.push('partition-heal-q', { data: { recovered: true } });
          pushedId = String(pushed.id);
          return true;
        } catch {
          return false;
        }
      }, 3_000);
      expect(pushRecovered).toBe(true);
      expect(pushedId).toBeTruthy();
    } finally {
      proxy.healAndDropStuckSockets();
      await Promise.allSettled([manager.shutdownPostgres()]);
      await proxy.close();
      await cleanupPostgresNamespace(postgresUrl!, namespace);
    }
  },
  15_000
);
