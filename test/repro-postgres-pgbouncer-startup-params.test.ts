/**
 * Regression test for Proxmox Phase 2 P2 finding:
 * Default PgBouncer / AWS RDS Proxy / Supabase Pooler reject PostgreSQL startup packets
 * carrying `statement_timeout`, `lock_timeout`, or `idle_in_transaction_session_timeout`
 * with SQLSTATE `08P01` ("unsupported startup parameter: statement_timeout").
 * Both `PostgresQueueStoreRuntime` and `PostgresWorkflowStore` must automatically fall
 * back to pooler-compatible startup parameters (`application_name` only) instead of
 * crashing at startup.
 */

import { afterEach, describe, expect, test } from 'bun:test';
import net from 'node:net';
import { PostgresQueueManager } from '../src/application/postgresQueueManager';
import { resolveWorkflowPostgresOptions } from '../src/client/workflow/postgresConfig';
import { WorkflowPgPoolManager } from '../src/client/workflow/postgresConnection';
import { PostgresWorkflowStore } from '../src/client/workflow/postgresStore';
import { cleanupPostgresNamespace } from './support/postgres-event-race';

const postgresUrl = Bun.env.BUNQUEUE_TEST_POSTGRES_URL;

/** Build a PostgreSQL wire ErrorResponse ('E') matching PgBouncer 08P01 startup rejection. */
function buildPgBouncerUnsupportedParamError(paramName: string): Buffer {
  const fields = Buffer.concat([
    Buffer.from('SFATAL\0'),
    Buffer.from('VFATAL\0'),
    Buffer.from('C08P01\0'),
    Buffer.from(`Munsupported startup parameter: ${paramName}\0`),
    Buffer.from('\0'),
  ]);
  const out = Buffer.alloc(1 + 4 + fields.length);
  out[0] = 0x45; // 'E'
  out.writeInt32BE(4 + fields.length, 1);
  fields.copy(out, 5);
  return out;
}

/** Parse startup parameter keys from a PostgreSQL v3 StartupMessage payload. */
function parseStartupParamKeys(buf: Buffer): string[] {
  if (buf.length < 8) return [];
  const len = buf.readInt32BE(0);
  const proto = buf.readInt32BE(4);
  if (proto !== 196608 || len > buf.length) return [];
  const body = buf.subarray(8, len).toString('utf8').split('\0');
  const keys: string[] = [];
  for (let i = 0; i + 1 < body.length; i += 2) {
    if (body[i]) keys.push(body[i]!);
  }
  return keys;
}

const DISALLOWED_PGBOUNCER_STARTUP_PARAMS = new Set([
  'statement_timeout',
  'lock_timeout',
  'idle_in_transaction_session_timeout',
]);

interface PgBouncerSimProxy {
  readonly port: number;
  readonly rejectedStartupCount: () => number;
  readonly acceptedStartupParams: string[][];
  close(): Promise<void>;
}

interface PgBouncerProxyOptions {
  readonly target?: { host: string; port: number };
  readonly acceptedErrors?: ReadonlyArray<{ readonly sqlState: string; readonly message: string }>;
}

function buildPgErrorPacket(sqlState: string, message: string): Buffer {
  const fields = Buffer.concat([
    Buffer.from('SFATAL\0'),
    Buffer.from('VFATAL\0'),
    Buffer.from(`C${sqlState}\0`),
    Buffer.from(`M${message}\0`),
    Buffer.from('\0'),
  ]);
  const out = Buffer.alloc(1 + 4 + fields.length);
  out[0] = 0x45;
  out.writeInt32BE(4 + fields.length, 1);
  fields.copy(out, 5);
  return out;
}

/**
 * Local TCP proxy that enforces default PgBouncer startup parameter rejection (`08P01`),
 * and forwards accepted connections transparently to `targetHost:targetPort` (when set)
 * or sends an immediate probe error sequence when no real PG backend is configured.
 */
async function startPgBouncerStartupProxy(
  targetOrOpts?: { host: string; port: number } | PgBouncerProxyOptions
): Promise<PgBouncerSimProxy> {
  const opts: PgBouncerProxyOptions =
    targetOrOpts && 'host' in targetOrOpts ? { target: targetOrOpts } : (targetOrOpts ?? {});
  const target = opts.target;
  const acceptedErrors = opts.acceptedErrors;
  let rejectedCount = 0;
  let acceptedErrorIdx = 0;
  const acceptedStartupParams: string[][] = [];
  const sockets = new Set<net.Socket>();

  const server = net.createServer((client) => {
    sockets.add(client);
    let startupHandled = false;
    let buf = Buffer.alloc(0);
    let upstream: net.Socket | null = null;

    const cleanup = () => {
      sockets.delete(client);
      if (upstream) sockets.delete(upstream);
      if (!client.destroyed) client.destroy();
      if (upstream && !upstream.destroyed) upstream.destroy();
    };
    client.on('error', cleanup);
    client.on('close', cleanup);

    client.on('data', (chunk) => {
      const data = typeof chunk === 'string' ? Buffer.from(chunk) : chunk;
      if (startupHandled) {
        if (upstream && !upstream.destroyed) upstream.write(data);
        return;
      }
      buf = Buffer.concat([buf, data]);
      if (buf.length < 8) return;
      const msgLen = buf.readInt32BE(0);
      if (buf.length < msgLen) return;
      const code = buf.readInt32BE(4);
      // Handle SSLRequest (80877103) by replying 'N' (no SSL) and waiting for StartupMessage
      if (msgLen === 8 && code === 80877103) {
        buf = buf.subarray(8);
        client.write(Buffer.from('N'));
        return;
      }
      startupHandled = true;
      const keys = parseStartupParamKeys(buf);
      const badParam = keys.find((k) => DISALLOWED_PGBOUNCER_STARTUP_PARAMS.has(k));
      if (badParam) {
        rejectedCount++;
        client.write(buildPgBouncerUnsupportedParamError(badParam));
        client.end();
        return;
      }
      acceptedStartupParams.push(keys);
      if (!target) {
        // Without a real PG target, reply with configured probe error so caller proves fallback + retry ran
        const nextErr = acceptedErrors?.[Math.min(acceptedErrorIdx, acceptedErrors.length - 1)] ?? {
          sqlState: '28P01',
          message: 'pooler_fallback_reached',
        };
        acceptedErrorIdx++;
        client.write(buildPgErrorPacket(nextErr.sqlState, nextErr.message));
        client.end();
        return;
      }
      upstream = net.connect({ host: target.host, port: target.port });
      sockets.add(upstream);
      upstream.on('data', (uChunk) => {
        if (!client.destroyed) client.write(uChunk);
      });
      upstream.on('error', cleanup);
      upstream.on('close', cleanup);
      upstream.write(buf);
      buf = Buffer.alloc(0);
    });
  });

  await new Promise<void>((resolve, reject) => {
    server.once('error', reject);
    server.listen(0, '127.0.0.1', () => resolve());
  });
  const addr = server.address();
  if (!addr || typeof addr === 'string') throw new Error('Expected TCP port');

  return {
    port: addr.port,
    rejectedStartupCount: () => rejectedCount,
    acceptedStartupParams,
    async close() {
      for (const s of [...sockets]) s.destroy();
      sockets.clear();
      await new Promise<void>((resolve) => server.close(() => resolve()));
    },
  };
}

const proxies: PgBouncerSimProxy[] = [];
afterEach(async () => {
  for (const p of proxies.splice(0)) await p.close();
});

describe('PgBouncer / pooler startup parameter fallback (Proxmox P2)', () => {
  test('PostgresQueueManager retries with pooler-safe startup params after 08P01 unsupported startup parameter', async () => {
    const proxy = await startPgBouncerStartupProxy();
    proxies.push(proxy);
    const manager = new PostgresQueueManager({
      postgres: {
        url: `postgres://bunqueue:pass@127.0.0.1:${proxy.port}/bunqueue`,
        namespace: `pgb-unit-${crypto.randomUUID()}`,
        brokerId: `pgb-unit-${crypto.randomUUID().slice(0, 8)}`,
        poolSize: 2,
      },
    });

    try {
      await expect(manager.waitUntilReady()).rejects.toThrow(/pooler_fallback_reached/);
      expect(proxy.rejectedStartupCount()).toBeGreaterThanOrEqual(1);
      expect(proxy.acceptedStartupParams.length).toBeGreaterThanOrEqual(1);
      for (const keys of proxy.acceptedStartupParams) {
        expect(keys).not.toContain('statement_timeout');
        expect(keys).not.toContain('lock_timeout');
        expect(keys).not.toContain('idle_in_transaction_session_timeout');
      }
    } finally {
      await Promise.allSettled([manager.shutdownPostgres()]);
    }
  });

  test('PostgresWorkflowStore retries with pooler-safe startup params after 08P01 unsupported startup parameter', async () => {
    const proxy = await startPgBouncerStartupProxy();
    proxies.push(proxy);
    const store = new PostgresWorkflowStore({
      url: `postgres://bunqueue:pass@127.0.0.1:${proxy.port}/bunqueue`,
      namespace: `pgb-wf-unit-${crypto.randomUUID()}`,
      poolSize: 2,
      waitSweepIntervalMs: 0,
      recoverySweepIntervalMs: 0,
    });

    try {
      await expect(store.ensureReady(false)).rejects.toThrow(/pooler_fallback_reached/);
      expect(proxy.rejectedStartupCount()).toBeGreaterThanOrEqual(1);
      expect(proxy.acceptedStartupParams.length).toBeGreaterThanOrEqual(1);
      for (const keys of proxy.acceptedStartupParams) {
        expect(keys).not.toContain('statement_timeout');
        expect(keys).not.toContain('lock_timeout');
        expect(keys).not.toContain('idle_in_transaction_session_timeout');
      }
    } finally {
      await Promise.allSettled([store.close()]);
    }
  });

  test('PostgresWorkflowStore survives 08P01 followed by retryable 57P03 across failover backoff without reusing a closed pool', async () => {
    const proxy = await startPgBouncerStartupProxy({
      acceptedErrors: [
        { sqlState: '57P03', message: 'the database system is starting up' },
        { sqlState: '57P03', message: 'the database system is starting up' },
        { sqlState: '28P01', message: 'pooler_fallback_retry_reached' },
      ],
    });
    proxies.push(proxy);
    const store = new PostgresWorkflowStore({
      url: `postgres://bunqueue:pass@127.0.0.1:${proxy.port}/bunqueue`,
      namespace: `pgb-wf-retry-${crypto.randomUUID()}`,
      poolSize: 1,
      waitSweepIntervalMs: 0,
      recoverySweepIntervalMs: 0,
    });

    try {
      await expect(store.ensureReady(true)).rejects.toThrow(/pooler_fallback_retry_reached/);
      expect(proxy.rejectedStartupCount()).toBe(1);
      expect(proxy.acceptedStartupParams.length).toBe(3);
      for (const keys of proxy.acceptedStartupParams) {
        expect(keys).not.toContain('statement_timeout');
        expect(keys).not.toContain('lock_timeout');
        expect(keys).not.toContain('idle_in_transaction_session_timeout');
      }
    } finally {
      await Promise.allSettled([store.close()]);
    }
  });

  test('PostgresWorkflowStore serializes concurrent ping() + ensureReady() and handles close() during cold fallback cleanly', async () => {
    const proxy = await startPgBouncerStartupProxy({
      acceptedErrors: [
        { sqlState: '57P03', message: 'the database system is starting up' },
        { sqlState: '28P01', message: 'pooler_fallback_concurrent_reached' },
      ],
    });
    proxies.push(proxy);
    const store = new PostgresWorkflowStore({
      url: `postgres://bunqueue:pass@127.0.0.1:${proxy.port}/bunqueue`,
      namespace: `pgb-wf-conc-${crypto.randomUUID()}`,
      poolSize: 1,
      waitSweepIntervalMs: 0,
      recoverySweepIntervalMs: 0,
    });

    try {
      const [pingRes, readyRes] = await Promise.allSettled([store.ping(), store.ensureReady(true)]);
      expect(pingRes.status).toBe('rejected');
      expect(readyRes.status).toBe('rejected');
      if (readyRes.status === 'rejected') {
        expect(String(readyRes.reason)).toMatch(/pooler_fallback_concurrent_reached/);
      }
      // At most the initial concurrent pair hits 08P01 before swap; fallback pool never sends timeouts
      expect(proxy.rejectedStartupCount()).toBeLessThanOrEqual(2);
      expect(proxy.acceptedStartupParams.length).toBeGreaterThanOrEqual(2);
      for (const keys of proxy.acceptedStartupParams) {
        expect(keys).not.toContain('statement_timeout');
      }
    } finally {
      await store.close();
    }

    await expect(store.ensureReady(true)).rejects.toThrow(/closed/i);
  });

  test('WorkflowPgPoolManager recovers sibling caller aborted by prev.close() during concurrent 08P01 swap and clears fallbackPromise', async () => {
    const proxy = await startPgBouncerStartupProxy();
    proxies.push(proxy);
    const config = resolveWorkflowPostgresOptions({
      url: `postgres://bunqueue:pass@127.0.0.1:${proxy.port}/bunqueue`,
      namespace: `pgb-wf-sibling-${crypto.randomUUID()}`,
      poolSize: 1,
      waitSweepIntervalMs: 0,
      recoverySweepIntervalMs: 0,
    });
    const manager = new WorkflowPgPoolManager(config);
    const initialPool = manager.sql;
    let releaseSibling: (() => void) | null = null;
    const origClose = initialPool.close.bind(initialPool);
    (initialPool as unknown as { close: typeof initialPool.close }).close = async (opts) => {
      releaseSibling?.();
      return origClose(opts);
    };

    let initCallsOnInitial = 0;
    let initCallsOnFallback = 0;
    const initSchema = async (pool: typeof initialPool) => {
      if (pool === initialPool) {
        initCallsOnInitial++;
        if (initCallsOnInitial === 1) {
          // Sibling caller is mid-handshake on initialPool when caller 2 closes it
          await new Promise<void>((resolve) => {
            releaseSibling = resolve;
          });
          const closedErr = new Error('Connection closed') as Error & { code: string };
          closedErr.code = 'ERR_POSTGRES_CONNECTION_CLOSED';
          throw closedErr;
        }
        throw new Error('unsupported startup parameter: statement_timeout');
      }
      initCallsOnFallback++;
    };

    try {
      const sibling = manager.ensureSchema(initSchema);
      const swapper = manager.ensureSchema(initSchema);
      await Promise.all([sibling, swapper]);
      expect(initCallsOnInitial).toBe(2);
      expect(initCallsOnFallback).toBe(2);
      expect((manager as unknown as { fallbackPromise: unknown }).fallbackPromise).toBeNull();
    } finally {
      await manager.close();
    }
  });

  test.skipIf(!postgresUrl)(
    'real PostgreSQL behind PgBouncer-strict startup proxy initializes and processes jobs + workflows cleanly',
    async () => {
      const parsed = new URL(postgresUrl!);
      const proxy = await startPgBouncerStartupProxy({
        host: parsed.hostname || '127.0.0.1',
        port: Number(parsed.port || '5432'),
      });
      proxies.push(proxy);

      const proxiedUrl = new URL(postgresUrl!);
      proxiedUrl.hostname = '127.0.0.1';
      proxiedUrl.port = String(proxy.port);

      const ns = `test-pgb-real-${Date.now()}-${crypto.randomUUID()}`;
      const manager = new PostgresQueueManager({
        postgres: {
          url: proxiedUrl.toString(),
          namespace: ns,
          brokerId: `pgb-real-${crypto.randomUUID().slice(0, 8)}`,
          poolSize: 4,
        },
      });
      const wfStore = new PostgresWorkflowStore({
        url: proxiedUrl.toString(),
        namespace: ns,
        poolSize: 2,
        waitSweepIntervalMs: 0,
        recoverySweepIntervalMs: 0,
      });

      try {
        await manager.waitUntilReady();
        const pushed = await manager.push('pgb-q', { data: { ok: true } });
        const pulled = await manager.pullWithLock('pgb-q', 'pgb-worker', 5_000);
        expect(pulled.job?.id).toBe(pushed.id);
        await manager.ack(pushed.id, { done: true }, pulled.token ?? undefined);

        await wfStore.ensureReady();
        await wfStore.ping();
        expect(proxy.rejectedStartupCount()).toBeGreaterThanOrEqual(2);
      } finally {
        await Promise.allSettled([manager.shutdownPostgres(), wfStore.close()]);
        await cleanupPostgresNamespace(postgresUrl!, ns);
      }
    },
    20_000
  );
});
