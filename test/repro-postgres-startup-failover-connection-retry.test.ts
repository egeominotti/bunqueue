/**
 * Regression test for Proxmox Soak v3 ("Jepsen Apocalypse") Bug #5:
 * When a PostgreSQL broker restarts concurrently with a live PostgreSQL Primary SIGKILL
 * failover, transient connection/failover failures (`ERR_POSTGRES_CONNECTION_CLOSED`,
 * `ERR_POSTGRES_CONNECTION_REFUSED`, `ERR_POSTGRES_CONNECTION_FAILED`, `57P03`, `25006`,
 * `08006`, etc.) during startup (`connect`, `schema-init`, `cron-warmup`, `broker-register`,
 * `runPostgresStartupMaintenance`, `events.start`, `loadManagerSnapshot`,
 * `finalizeLifetimeMetrics`) crashed the broker on boot with
 * `[Server] Failed to initialize storage {"error":"Connection closed"}`.
 */
import { afterEach, describe, expect, test } from 'bun:test';
import net from 'node:net';
import { SQL } from 'bun';
import { PostgresQueueManager } from '../src/application/postgresQueueManager';
import {
  PostgresBrokerIdentityInUseError,
  PostgresBrokerSessionFencedError,
} from '../src/infrastructure/persistence/postgres/brokerSessions';
import {
  connectPostgresWithPoolerFallback,
  createPostgresConnection,
} from '../src/infrastructure/persistence/postgres/connection';
import type { PostgresContext } from '../src/infrastructure/persistence/postgres/context';
import { PostgresFlowFailureMaintenance } from '../src/infrastructure/persistence/postgres/flowFailureMaintenance';
import { PostgresQueueStoreRuntime } from '../src/infrastructure/persistence/postgres/runtime';
import { resolvePostgresRuntimeConfig } from '../src/infrastructure/persistence/postgres/runtimeConfig';
import { runPostgresStartupMaintenance } from '../src/infrastructure/persistence/postgres/runtimeMaintenance';
import { initializePostgresSchema } from '../src/infrastructure/persistence/postgres/schemaInitialization';
import {
  isRetryablePostgresStartupConnectionError,
  POSTGRES_STARTUP_CONNECTION_ATTEMPTS,
  POSTGRES_STARTUP_RETRY_MAX_ELAPSED_MS,
  resolvePostgresStartupRetryBudgetMs,
  runPostgresStartupWithRetry,
} from '../src/infrastructure/persistence/postgres/startupRetry';
import {
  isRetryablePostgresTransactionError,
  POSTGRES_OPERATION_ABORTED_ERROR,
} from '../src/infrastructure/persistence/postgres/transactionRetry';
import { cleanupPostgresNamespace, postgresManagerStore } from './support/postgres-event-race';
import { createPgError, wrapRealPgWithFaultProxy } from './support/real-pg-fault-proxy';

const postgresUrl = Bun.env.BUNQUEUE_TEST_POSTGRES_URL;
const cleanups: Array<() => Promise<unknown>> = [];

afterEach(async () => {
  for (const cleanup of cleanups.splice(0).reverse()) {
    await Promise.allSettled([cleanup()]);
  }
});

function pgError(
  message: string,
  fields: { code?: string; errno?: string; sqlState?: string; cause?: unknown }
): Error & { code?: string; errno?: string; sqlState?: string; cause?: unknown } {
  const err = new Error(message) as Error & {
    code?: string;
    errno?: string;
    sqlState?: string;
    cause?: unknown;
  };
  if (fields.code !== undefined) err.code = fields.code;
  if (fields.errno !== undefined) err.errno = fields.errno;
  if (fields.sqlState !== undefined) err.sqlState = fields.sqlState;
  if (fields.cause !== undefined) err.cause = fields.cause;
  return err;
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

type ProxyAction =
  | { kind: 'drop' }
  | { kind: 'error'; sqlState: string; message: string }
  | { kind: 'forward'; host: string; port: number };

const DISALLOWED_POOLER_STARTUP_PARAMS = new Set([
  'statement_timeout',
  'lock_timeout',
  'idle_in_transaction_session_timeout',
]);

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

async function startFailoverProxy(
  script: readonly ProxyAction[],
  options?: { readonly rejectStartupParams?: boolean; readonly port?: number }
) {
  const sockets = new Set<net.Socket>();
  let connectionCount = 0;
  let scriptIndex = 0;
  let rejectedStartupCount = 0;
  const acceptedStartupParams: string[][] = [];

  const server = net.createServer((client) => {
    sockets.add(client);
    connectionCount++;
    let handled = false;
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
      if (handled) {
        if (upstream && !upstream.destroyed) upstream.write(data);
        return;
      }
      buf = Buffer.concat([buf, data]);
      if (buf.length < 8) return;
      const msgLen = buf.readInt32BE(0);
      if (buf.length < msgLen) return;
      const proto = buf.readInt32BE(4);
      if (msgLen === 8 && proto === 80877103) {
        buf = buf.subarray(8);
        client.write(Buffer.from('N'));
        return;
      }
      handled = true;
      const keys = parseStartupParamKeys(buf);
      if (options?.rejectStartupParams) {
        const badParam = keys.find((k) => DISALLOWED_POOLER_STARTUP_PARAMS.has(k));
        if (badParam) {
          rejectedStartupCount++;
          client.write(buildPgErrorPacket('08P01', `unsupported startup parameter: ${badParam}`));
          client.end();
          return;
        }
      }
      acceptedStartupParams.push(keys);
      const action = script[Math.min(scriptIndex, script.length - 1)]!;
      scriptIndex++;
      if (action.kind === 'drop') {
        client.destroy();
        return;
      }
      if (action.kind === 'error') {
        client.write(buildPgErrorPacket(action.sqlState, action.message));
        client.end();
        return;
      }
      upstream = net.connect({ host: action.host, port: action.port });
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
    server.listen(options?.port ?? 0, '127.0.0.1', () => resolve());
  });
  const addr = server.address();
  if (!addr || typeof addr === 'string') throw new Error('Expected TCP port');

  return {
    port: addr.port,
    connectionCount: () => connectionCount,
    rejectedStartupCount: () => rejectedStartupCount,
    acceptedStartupParams,
    async close() {
      for (const s of [...sockets]) s.destroy();
      sockets.clear();
      await new Promise<void>((resolve) => server.close(() => resolve()));
    },
  };
}

function proxiedPgUrl(baseUrl: string, proxyPort: number): string {
  const url = new URL(baseUrl);
  url.hostname = '127.0.0.1';
  url.port = String(proxyPort);
  return url.toString();
}

describe('PostgreSQL startup failover connection retry (Soak v3 Bug #5)', () => {
  test('runtime rides out PgBouncer 08P01 fallback + 57P03 + 25006 and real wire ECONNREFUSED before stopping on 28P01', async () => {
    // 1. Reject startup timeout params like PgBouncer, then repeat each transient phase across
    // Bun.SQL's pool slots (poolSize = 2) so every error class surfaces to JS startup retry.
    const proxy = await startFailoverProxy(
      [
        { kind: 'error', sqlState: '57P03', message: 'the database system is starting up' },
        { kind: 'error', sqlState: '57P03', message: 'the database system is starting up' },
        { kind: 'error', sqlState: '25006', message: 'cannot execute in a read-only transaction' },
        { kind: 'error', sqlState: '25006', message: 'cannot execute in a read-only transaction' },
        { kind: 'error', sqlState: '28P01', message: 'failover_retry_reached_terminal_auth' },
      ],
      { rejectStartupParams: true }
    );
    cleanups.push(() => proxy.close());

    const runtime = new PostgresQueueStoreRuntime({
      url: `postgres://bunqueue:pass@127.0.0.1:${proxy.port}/bunqueue`,
      namespace: `repro-wire-${crypto.randomUUID().slice(0, 8)}`,
      brokerId: `wire-${crypto.randomUUID().slice(0, 8)}`,
      poolSize: 2,
      statementTimeoutMs: 10_000,
    });
    cleanups.push(() => runtime.close());

    await expect(runtime.initialize()).rejects.toThrow(/failover_retry_reached_terminal_auth/);
    expect(proxy.connectionCount()).toBeGreaterThanOrEqual(5);
    expect(proxy.rejectedStartupCount()).toBeGreaterThanOrEqual(1);
    expect(runtime.context.poolerFallback).toBe(true);
    for (const keys of proxy.acceptedStartupParams) {
      expect(keys).not.toContain('statement_timeout');
    }

    // 2. Real wire-level TCP connection refusal (ECONNREFUSED / ERR_POSTGRES_CONNECTION_REFUSED)
    // triggers runPostgresStartupWithRetry and recovers once the listener binds mid-backoff.
    const probe = net.createServer();
    await new Promise<void>((resolve, reject) => {
      probe.once('error', reject);
      probe.listen(0, '127.0.0.1', () => resolve());
    });
    const probeAddr = probe.address();
    if (!probeAddr || typeof probeAddr === 'string') throw new Error('Expected TCP port');
    const refusedPort = probeAddr.port;
    await new Promise<void>((resolve) => probe.close(() => resolve()));

    const refuseRuntime = new PostgresQueueStoreRuntime({
      url: `postgres://bunqueue:pass@127.0.0.1:${refusedPort}/bunqueue`,
      namespace: `repro-refuse-${crypto.randomUUID().slice(0, 8)}`,
      brokerId: `refuse-${crypto.randomUUID().slice(0, 8)}`,
      poolSize: 2,
      statementTimeoutMs: 10_000,
    });
    cleanups.push(() => refuseRuntime.close());

    let reboundProxy: Awaited<ReturnType<typeof startFailoverProxy>> | null = null;
    const initAfterRefuse = refuseRuntime.initialize().then(
      () => null,
      (error: unknown) => error
    );
    await Bun.sleep(120);
    reboundProxy = await startFailoverProxy(
      [{ kind: 'error', sqlState: '28P01', message: 'recovered_after_wire_econnrefused' }],
      { port: refusedPort }
    );
    cleanups.push(() => reboundProxy!.close());

    const refuseErr = await initAfterRefuse;
    expect(refuseErr).toBeInstanceOf(Error);
    expect((refuseErr as Error).message).toMatch(/recovered_after_wire_econnrefused/);
    expect(reboundProxy.connectionCount()).toBeGreaterThanOrEqual(1);
  });

  test('close() before initialize(), transaction classifier disjointness, and clean mid-retry close() on wire proxy', async () => {
    // 1. Calling close() before initialize() resolves cleanly without poisoning health.
    const uninitRuntime = new PostgresQueueStoreRuntime({
      url: 'postgres://bunqueue:unused@127.0.0.1:1/never',
      namespace: `repro-uninit-${crypto.randomUUID().slice(0, 8)}`,
      brokerId: `uninit-${crypto.randomUUID().slice(0, 8)}`,
      poolSize: 2,
      statementTimeoutMs: 15_000,
      pollIntervalMs: 60_000,
    });
    await expect(uninitRuntime.close()).resolves.toBeUndefined();
    expect(uninitRuntime.health().ok).toBe(true);
    await expect(uninitRuntime.close()).resolves.toBeUndefined();

    // 2. Normal non-idempotent transaction classifier stays strictly rollback-certain.
    expect(isRetryablePostgresTransactionError({ code: 'ERR_POSTGRES_CONNECTION_CLOSED' })).toBe(
      false
    );
    expect(isRetryablePostgresTransactionError({ code: 'ERR_POSTGRES_CONNECTION_REFUSED' })).toBe(
      false
    );
    expect(isRetryablePostgresTransactionError({ errno: '57P03' })).toBe(false);
    expect(isRetryablePostgresTransactionError({ errno: '25006' })).toBe(false);

    // 3. Calling runtime.close() during real wire startup retry sleep aborts initialize() cleanly.
    const retryProxy = await startFailoverProxy([
      { kind: 'error', sqlState: '57P03', message: 'the database system is starting up' },
    ]);
    cleanups.push(() => retryProxy.close());

    const abortRuntime = new PostgresQueueStoreRuntime({
      url: `postgres://bunqueue:pass@127.0.0.1:${retryProxy.port}/bunqueue`,
      namespace: `repro-abort-retry-${crypto.randomUUID().slice(0, 8)}`,
      brokerId: `abort-retry-${crypto.randomUUID().slice(0, 8)}`,
      poolSize: 2,
      statementTimeoutMs: 15_000,
      pollIntervalMs: 60_000,
    });
    const initRejection = abortRuntime.initialize().then(
      () => null,
      (error: unknown) => error
    );
    await Bun.sleep(50);
    const closeStart = performance.now();
    await expect(abortRuntime.close()).resolves.toBeUndefined();
    const closeElapsedMs = performance.now() - closeStart;
    const initErr = await initRejection;
    expect(initErr).toBeInstanceOf(Error);
    expect((initErr as Error).message).toBe(POSTGRES_OPERATION_ABORTED_ERROR);
    expect(abortRuntime.health().ok).toBe(true);
    expect(retryProxy.connectionCount()).toBeGreaterThanOrEqual(1);
    expect(closeElapsedMs).toBeLessThan(500);
  });

  test('isRetryablePostgresStartupConnectionError matrix, disjointness, and budget bounds', () => {
    const retryableCodes = [
      'ERR_POSTGRES_CONNECTION_CLOSED',
      'ERR_POSTGRES_CONNECTION_REFUSED',
      'ERR_POSTGRES_CONNECTION_FAILED',
      'ERR_POSTGRES_CONNECTION_TIMEOUT',
      'ERR_POSTGRES_IDLE_TIMEOUT',
      'ERR_POSTGRES_LIFETIME_TIMEOUT',
      'ECONNREFUSED',
      'ECONNRESET',
      'ETIMEDOUT',
      'EPIPE',
    ] as const;
    for (const code of retryableCodes) {
      expect(isRetryablePostgresStartupConnectionError(pgError('net', { code }))).toBe(true);
      expect(isRetryablePostgresStartupConnectionError(pgError('net', { errno: code }))).toBe(true);
      expect(isRetryablePostgresTransactionError(pgError('net', { code }))).toBe(false);
    }

    const retryableSqlStates = [
      '08000',
      '08001',
      '08003',
      '08004',
      '08006',
      '25006',
      '57P01',
      '57P02',
      '57P03',
    ] as const;
    for (const state of retryableSqlStates) {
      expect(isRetryablePostgresStartupConnectionError(pgError('pg', { errno: state }))).toBe(true);
      expect(isRetryablePostgresStartupConnectionError(pgError('pg', { sqlState: state }))).toBe(
        true
      );
      expect(isRetryablePostgresStartupConnectionError(pgError('pg', { code: state }))).toBe(true);
      expect(isRetryablePostgresTransactionError(pgError('pg', { errno: state }))).toBe(false);
    }

    // PgBouncer 08P01 backend-down messages are retryable; unsupported startup parameter is NOT.
    for (const msg of [
      'pgbouncer cannot connect to server',
      'server conn crashed',
      'server closed the connection unexpectedly',
    ]) {
      expect(
        isRetryablePostgresStartupConnectionError(
          pgError(msg, { code: 'ERR_POSTGRES_SERVER_ERROR', errno: '08P01' })
        )
      ).toBe(true);
      expect(isRetryablePostgresStartupConnectionError(new Error(msg))).toBe(false);
    }
    expect(
      isRetryablePostgresStartupConnectionError(
        pgError('unsupported startup parameter: statement_timeout', {
          code: 'ERR_POSTGRES_SERVER_ERROR',
          errno: '08P01',
        })
      )
    ).toBe(false);

    // Strictly disjoint from transaction retry SQLSTATEs (40001 / 40P01 / 55P03).
    for (const txState of ['40001', '40P01', '55P03'] as const) {
      const err = pgError('tx contention', { errno: txState });
      expect(isRetryablePostgresTransactionError(err)).toBe(true);
      expect(isRetryablePostgresStartupConnectionError(err)).toBe(false);
    }

    // Non-retryable domain, auth, schema, and uncoded errors always return false.
    const nonRetryable: unknown[] = [
      new PostgresBrokerIdentityInUseError('b1'),
      new PostgresBrokerSessionFencedError('b1'),
      pgError('auth failed', { errno: '28P01' }),
      pgError('invalid auth', { errno: '28000' }),
      pgError('missing db', { errno: '3D000' }),
      pgError('insufficient privilege', { errno: '42501' }),
      pgError('undefined table', { errno: '42P01' }),
      pgError('unique violation', { errno: '23505' }),
      pgError('statement timeout', { errno: '57014' }),
      new Error('PostgreSQL schema version 99 is incompatible with supported version 1'),
      new Error('Connection closed'),
      null,
      undefined,
      'ERR_POSTGRES_CONNECTION_CLOSED',
      42,
    ];
    for (const err of nonRetryable) {
      expect(isRetryablePostgresStartupConnectionError(err)).toBe(false);
    }

    // Nested cause depth <= 4 matches; depth > 4 and cyclic causes terminate and return false.
    const leaf = pgError('Connection closed', { code: 'ERR_POSTGRES_CONNECTION_CLOSED' });
    const wrapDepth = (target: unknown, hops: number): Error => {
      let current: unknown = target;
      for (let i = 0; i < hops; i++) current = pgError(`wrap-${i}`, { cause: current });
      return current as Error;
    };
    expect(isRetryablePostgresStartupConnectionError(wrapDepth(leaf, 1))).toBe(true);
    expect(isRetryablePostgresStartupConnectionError(wrapDepth(leaf, 4))).toBe(true);
    expect(isRetryablePostgresStartupConnectionError(wrapDepth(leaf, 5))).toBe(false);

    const selfCycle = pgError('self', {});
    selfCycle.cause = selfCycle;
    expect(isRetryablePostgresStartupConnectionError(selfCycle)).toBe(false);

    const cycleA = pgError('a', {});
    const cycleB = pgError('b', { cause: cycleA });
    cycleA.cause = cycleB;
    expect(isRetryablePostgresStartupConnectionError(cycleA)).toBe(false);

    // Budget clamping + fallback for non-finite statementTimeoutMs.
    expect(POSTGRES_STARTUP_CONNECTION_ATTEMPTS).toBe(8);
    expect(POSTGRES_STARTUP_RETRY_MAX_ELAPSED_MS).toBe(15_000);
    expect(resolvePostgresStartupRetryBudgetMs({ statementTimeoutMs: 30_000 })).toBe(15_000);
    expect(resolvePostgresStartupRetryBudgetMs({ statementTimeoutMs: 6_000 })).toBe(6_000);
    expect(resolvePostgresStartupRetryBudgetMs({ statementTimeoutMs: -10 })).toBe(0);
    expect(resolvePostgresStartupRetryBudgetMs({ statementTimeoutMs: Number.NaN })).toBe(15_000);
    expect(
      resolvePostgresStartupRetryBudgetMs({ statementTimeoutMs: Number.POSITIVE_INFINITY })
    ).toBe(15_000);
  });

  test.skipIf(!postgresUrl)(
    'runtime.initialize() survives transient failover errors across every startup phase including cron-reconcile',
    async () => {
      const namespace = `repro-pg-phases-${Date.now()}-${crypto.randomUUID()}`;
      const brokerId = `broker-${crypto.randomUUID().slice(0, 8)}`;
      const setupSql = new SQL(postgresUrl!, { max: 1 });
      cleanups.push(() => cleanupPostgresNamespace(postgresUrl!, namespace));
      cleanups.push(() => setupSql.close({ timeout: 5 }));

      // Ensure schema exists first so proxied schema-init runs catalog checks cleanly.
      await initializePostgresSchema({
        sql: setupSql,
        config: resolvePostgresRuntimeConfig({ url: postgresUrl!, namespace, brokerId: 'setup' }),
      });

      const parsed = new URL(postgresUrl!);
      const host = parsed.hostname || '127.0.0.1';
      const port = Number(parsed.port || '5432');
      // Drop the first two wire connections (poolSize = 2) so real connect() retries on failover.
      const proxy = await startFailoverProxy([
        { kind: 'drop' },
        { kind: 'drop' },
        { kind: 'forward', host, port },
      ]);
      cleanups.push(() => proxy.close());

      const runtime = new PostgresQueueStoreRuntime({
        url: proxiedPgUrl(postgresUrl!, proxy.port),
        namespace,
        brokerId,
        poolSize: 2,
        statementTimeoutMs: 15_000,
        pollIntervalMs: 60_000,
      });
      const origSql = runtime.context.sql;
      cleanups.push(async () => {
        runtime.context.sql = origSql;
        await runtime.close();
      });

      const counts = {
        schemaBegin: 0,
        cronWarmup: 0,
        registerNow: 0,
        registerBegin: 0,
        cronReconcile: 0,
        eventsStart: 0,
      };
      let stage: 'schema' | 'warmup' | 'register' | 'cronReconcile' | 'maintenance' | 'events' =
        'schema';

      const { sql: faultSql } = wrapRealPgWithFaultProxy(origSql, {
        onQuery: (q) => {
          if (stage === 'warmup' && q.includes('FROM bunqueue_crons')) {
            counts.cronWarmup++;
            if (counts.cronWarmup === 1) {
              return {
                throwError: createPgError('Failed to connect', 'ERR_POSTGRES_CONNECTION_REFUSED'),
              };
            }
            stage = 'register';
            return 'forward';
          }
          if (stage === 'register' && q.includes('clock_timestamp') && counts.registerBegin === 0) {
            counts.registerNow++;
            if (counts.registerNow === 1) {
              return {
                throwError: createPgError('Connection closed', 'ERR_POSTGRES_CONNECTION_CLOSED'),
              };
            }
            return 'forward';
          }
          if (q.includes('latest_event_id')) {
            stage = 'events';
            counts.eventsStart++;
            if (counts.eventsStart === 1) {
              return {
                throwError: createPgError('Connection closed', 'ERR_POSTGRES_CONNECTION_CLOSED'),
              };
            }
            return 'forward';
          }
          return 'forward';
        },
        onBegin: () => {
          if (stage === 'schema') {
            counts.schemaBegin++;
            if (counts.schemaBegin === 1) {
              return {
                throwError: createPgError('Connection closed', 'ERR_POSTGRES_CONNECTION_CLOSED'),
              };
            }
            stage = 'warmup';
            return 'forward';
          }
          if (stage === 'register') {
            counts.registerBegin++;
            if (counts.registerBegin === 1) {
              return {
                throwError: createPgError(
                  'cannot execute in a read-only transaction',
                  'ERR_POSTGRES_SERVER_ERROR',
                  '25006'
                ),
              };
            }
            stage = 'cronReconcile';
            return 'forward';
          }
          if (stage === 'cronReconcile') {
            counts.cronReconcile++;
            if (counts.cronReconcile === 1) {
              return {
                throwError: createPgError(
                  'the database system is starting up',
                  'ERR_POSTGRES_SERVER_ERROR',
                  '57P03'
                ),
              };
            }
            stage = 'maintenance';
            return 'forward';
          }
          if (stage === 'maintenance') {
            return {
              throwError: createPgError(
                'the database system is starting up',
                'ERR_POSTGRES_SERVER_ERROR',
                '57P03'
              ),
            };
          }
          return 'forward';
        },
      });
      runtime.context.sql = faultSql;

      await expect(runtime.initialize()).resolves.toBeUndefined();
      runtime.context.sql = origSql;
      expect(runtime.health().ok).toBe(true);
      expect(proxy.connectionCount()).toBeGreaterThanOrEqual(3);
      expect(counts).toEqual({
        schemaBegin: 2,
        cronWarmup: 2,
        registerNow: 2,
        registerBegin: 2,
        cronReconcile: 2,
        eventsStart: 2,
      });

      const [brokerRow] = await setupSql<Array<{ broker_id: string }>>`
        SELECT broker_id FROM bunqueue_brokers
        WHERE namespace = ${namespace} AND broker_id = ${brokerId}
      `;
      expect(brokerRow?.broker_id).toBe(brokerId);
    }
  );

  test.skipIf(!postgresUrl)(
    'duplicate active brokerId fails immediately on real PG and startup maintenance honors fatal errors and abort signals',
    async () => {
      const namespace = `repro-pg-dup-maint-${Date.now()}-${crypto.randomUUID()}`;
      const sharedBrokerId = `dup-broker-${crypto.randomUUID().slice(0, 8)}`;
      cleanups.push(() => cleanupPostgresNamespace(postgresUrl!, namespace));

      // 1. Duplicate active brokerId fails on attempt 1 against real bunqueue_brokers and surfaces from close().
      const activeRuntime = new PostgresQueueStoreRuntime({
        url: postgresUrl!,
        namespace,
        brokerId: sharedBrokerId,
        poolSize: 2,
        statementTimeoutMs: 15_000,
        pollIntervalMs: 60_000,
      });
      cleanups.push(() => activeRuntime.close());
      await activeRuntime.initialize();

      const dupRuntime = new PostgresQueueStoreRuntime({
        url: postgresUrl!,
        namespace,
        brokerId: sharedBrokerId,
        poolSize: 2,
        statementTimeoutMs: 15_000,
        pollIntervalMs: 60_000,
      });
      const dupOrigSql = dupRuntime.context.sql;
      let dupBrokerQueries = 0;
      const { sql: dupFaultSql } = wrapRealPgWithFaultProxy(dupOrigSql, {
        onQuery: (q) => {
          if (q.includes('FROM bunqueue_brokers')) dupBrokerQueries++;
          return 'forward';
        },
      });
      dupRuntime.context.sql = dupFaultSql;
      cleanups.push(async () => {
        dupRuntime.context.sql = dupOrigSql;
        await dupRuntime.close().catch(() => undefined);
      });

      await expect(dupRuntime.initialize()).rejects.toBeInstanceOf(
        PostgresBrokerIdentityInUseError
      );
      expect(dupBrokerQueries).toBe(1);
      await expect(dupRuntime.close()).rejects.toBeInstanceOf(PostgresBrokerIdentityInUseError);

      // 2. Non-retryable fatal error in runPostgresStartupMaintenance throws immediately,
      // and a pre-aborted signal halts with zero queries.
      const realSql = new SQL(postgresUrl!, { max: 2 });
      cleanups.push(() => realSql.close({ timeout: 5 }));
      const baseConfig = resolvePostgresRuntimeConfig({
        url: postgresUrl!,
        namespace,
        brokerId: `maint-${crypto.randomUUID().slice(0, 8)}`,
        statementTimeoutMs: 15_000,
      });

      const { sql: fatalSql } = wrapRealPgWithFaultProxy(realSql, {
        onBegin: () => ({ throwError: new Error('fatal database corruption') }),
      });
      const fatalCtx: PostgresContext = { sql: fatalSql, config: baseConfig };
      await expect(
        runPostgresStartupMaintenance(
          fatalCtx,
          new PostgresFlowFailureMaintenance(fatalCtx, async () => undefined)
        )
      ).rejects.toThrow('fatal database corruption');

      let abortBegins = 0;
      const { sql: abortSql, queries: abortQueries } = wrapRealPgWithFaultProxy(realSql, {
        onBegin: () => {
          abortBegins++;
          return 'forward';
        },
      });
      const abortCtx: PostgresContext = { sql: abortSql, config: baseConfig };
      const aborted = new AbortController();
      aborted.abort();
      await expect(
        runPostgresStartupMaintenance(
          abortCtx,
          new PostgresFlowFailureMaintenance(abortCtx, async () => undefined),
          { signal: aborted.signal }
        )
      ).rejects.toThrow(POSTGRES_OPERATION_ABORTED_ERROR);
      expect(abortBegins).toBe(0);
      expect(abortQueries).toHaveLength(0);
    }
  );

  test.skipIf(!postgresUrl)(
    'runPostgresStartupWithRetry backoff/budget/abort and connectPostgresWithPoolerFallback timeout replay on real PG',
    async () => {
      const namespace = `repro-pg-retry-pooler-${Date.now()}-${crypto.randomUUID()}`;
      const config = resolvePostgresRuntimeConfig({
        url: postgresUrl!,
        namespace,
        brokerId: `pooler-${crypto.randomUUID().slice(0, 8)}`,
        poolSize: 2,
        statementTimeoutMs: 15_000,
        lockTimeoutMs: 5_000,
        idleTransactionTimeoutMs: 30_000,
      });
      const realSql = createPostgresConnection(config, { includeSessionTimeouts: false, max: 1 });
      cleanups.push(() => realSql.close({ timeout: 5 }));

      const { sql: proxiedSql, queries } = wrapRealPgWithFaultProxy(realSql);
      const ctx: PostgresContext = { sql: proxiedSql, config, poolerFallback: true };

      // 1. runPostgresStartupWithRetry honors maxAttempts, backoff ranges, budget, and abort signal.
      const delays: number[] = [];
      let attempts = 0;
      await expect(
        runPostgresStartupWithRetry(
          ctx,
          'unit-step',
          async () => {
            attempts++;
            throw createPgError('Connection closed', 'ERR_POSTGRES_CONNECTION_CLOSED');
          },
          {
            maxAttempts: 4,
            maxElapsedMs: 15_000,
            sleepFn: async (ms) => {
              delays.push(ms);
            },
          }
        )
      ).rejects.toThrow('Connection closed');
      expect(attempts).toBe(4);
      expect(delays.length).toBe(3);
      expect(delays[0]).toBeGreaterThanOrEqual(200);
      expect(delays[0]).toBeLessThanOrEqual(250);
      expect(delays[1]).toBeGreaterThanOrEqual(400);
      expect(delays[1]).toBeLessThanOrEqual(500);
      expect(delays[2]).toBeGreaterThanOrEqual(800);
      expect(delays[2]).toBeLessThanOrEqual(1_000);

      let budgetCalls = 0;
      await expect(
        runPostgresStartupWithRetry(
          ctx,
          'budget-step',
          async () => {
            budgetCalls++;
            throw createPgError('Connection closed', 'ERR_POSTGRES_CONNECTION_CLOSED');
          },
          { maxElapsedMs: 100 }
        )
      ).rejects.toThrow('Connection closed');
      expect(budgetCalls).toBe(1);

      const controller = new AbortController();
      controller.abort();
      await expect(
        runPostgresStartupWithRetry(ctx, 'aborted-step', async () => 'never', {
          signal: controller.signal,
        })
      ).rejects.toThrow(POSTGRES_OPERATION_ABORTED_ERROR);

      // 2. Retry after poolerFallback=true still applies session timeouts best-effort on real connect.
      await connectPostgresWithPoolerFallback(ctx);
      expect(queries.some((q) => q.includes('SET statement_timeout = 15000'))).toBe(true);
    }
  );

  test.skipIf(!postgresUrl)(
    'PostgresQueueManager.waitUntilReady() rides out ERR_POSTGRES_CONNECTION_CLOSED in loadManagerSnapshot + finalizeLifetimeMetrics and shutdownPostgres() aborts promptly',
    async () => {
      // 1. Seed real lifetime metrics (2 completed, 1 failed), then boot manager with transient
      //    ERR_POSTGRES_CONNECTION_CLOSED faults on loadManagerSnapshot and finalizeLifetimeMetrics.
      const ns1 = `repro-mgr-snap-${Date.now()}-${crypto.randomUUID()}`;
      cleanups.push(() => cleanupPostgresNamespace(postgresUrl!, ns1));
      const seedMgr = new PostgresQueueManager({
        postgres: {
          url: postgresUrl!,
          namespace: ns1,
          brokerId: `seed-${crypto.randomUUID().slice(0, 8)}`,
          poolSize: 2,
          pollIntervalMs: 60_000,
        },
      });
      await seedMgr.waitUntilReady();
      for (let i = 0; i < 2; i++) {
        const j = await seedMgr.push('metrics-q', { data: { i } });
        const claimed = await seedMgr.pullWithLock('metrics-q', 'seed-w', 0, 30_000);
        await seedMgr.ack(j.id, { ok: true }, claimed.token!);
      }
      const failJob = await seedMgr.push('metrics-q', { data: { fail: true }, maxAttempts: 1 });
      const failClaim = await seedMgr.pullWithLock('metrics-q', 'seed-w', 0, 30_000);
      await seedMgr.fail(failJob.id, 'seed-fail', failClaim.token!);
      await seedMgr.shutdownPostgres();

      const manager = new PostgresQueueManager({
        postgres: {
          url: postgresUrl!,
          namespace: ns1,
          brokerId: `mgr-${crypto.randomUUID().slice(0, 8)}`,
          poolSize: 2,
          statementTimeoutMs: 15_000,
          pollIntervalMs: 60_000,
        },
      });
      const store = postgresManagerStore(manager);
      const origSql = store.context.sql;
      cleanups.push(async () => {
        store.context.sql = origSql;
        await manager.shutdownPostgres();
      });

      let snapshotAttempts = 0;
      let metricTotalsReads = 0;
      let finalizeAttempts = 0;
      const { sql: faultSql } = wrapRealPgWithFaultProxy(origSql, {
        onQuery: (q) => {
          if (q.includes('ranked_completed')) {
            snapshotAttempts++;
            if (snapshotAttempts === 1) {
              return {
                throwError: createPgError('Connection closed', 'ERR_POSTGRES_CONNECTION_CLOSED'),
              };
            }
            return 'forward';
          }
          if (q.includes('FROM bunqueue_metric_totals')) {
            metricTotalsReads++;
            // Read #1 belongs to loadManagerSnapshot attempt 2; reads #2 & #3 belong to finalizeLifetimeMetrics.
            if (metricTotalsReads >= 2) {
              finalizeAttempts++;
              if (finalizeAttempts === 1) {
                return {
                  throwError: createPgError('Connection closed', 'ERR_POSTGRES_CONNECTION_CLOSED'),
                };
              }
            }
            return 'forward';
          }
          return 'forward';
        },
      });
      store.context.sql = faultSql;

      await expect(manager.waitUntilReady()).resolves.toBeUndefined();
      store.context.sql = origSql;
      expect(snapshotAttempts).toBe(2);
      expect(finalizeAttempts).toBe(2);
      const metrics = (
        manager as unknown as {
          metrics: { totalCompleted: { value: bigint }; totalFailed: { value: bigint } };
        }
      ).metrics;
      expect(metrics.totalCompleted.value).toBe(2n);
      expect(metrics.totalFailed.value).toBe(1n);

      // 2. shutdownPostgres() aborts mid-retry during loadManagerSnapshot() promptly (< 500ms).
      const ns2 = `repro-mgr-abort-${Date.now()}-${crypto.randomUUID()}`;
      cleanups.push(() => cleanupPostgresNamespace(postgresUrl!, ns2));
      const abortMgr = new PostgresQueueManager({
        postgres: {
          url: postgresUrl!,
          namespace: ns2,
          brokerId: `mgr-abort-${crypto.randomUUID().slice(0, 8)}`,
          poolSize: 2,
          statementTimeoutMs: 15_000,
          pollIntervalMs: 60_000,
        },
      });
      const abortStore = postgresManagerStore(abortMgr);
      const abortOrigSql = abortStore.context.sql;
      let abortSnapshotAttempts = 0;
      const snapshotStarted = Promise.withResolvers<void>();
      const { sql: abortFaultSql } = wrapRealPgWithFaultProxy(abortOrigSql, {
        onQuery: (q) => {
          if (q.includes('ranked_completed')) {
            abortSnapshotAttempts++;
            snapshotStarted.resolve();
            return {
              throwError: createPgError('Connection closed', 'ERR_POSTGRES_CONNECTION_CLOSED'),
            };
          }
          return 'forward';
        },
      });
      abortStore.context.sql = abortFaultSql;

      const readyRejection = abortMgr.waitUntilReady().then(
        () => null,
        (error: unknown) => error
      );
      await snapshotStarted.promise;
      await Bun.sleep(20);
      const shutdownStart = performance.now();
      await expect(abortMgr.shutdownPostgres()).resolves.toBeUndefined();
      const shutdownElapsedMs = performance.now() - shutdownStart;
      const readyErr = await readyRejection;
      expect(readyErr).toBeInstanceOf(Error);
      expect((readyErr as Error).message).toBe(POSTGRES_OPERATION_ABORTED_ERROR);
      expect(abortSnapshotAttempts).toBeGreaterThanOrEqual(1);
      expect(shutdownElapsedMs).toBeLessThan(500);

      // 3. Single shared startup budget spans runtime.initialize() and loadManagerSnapshot()
      // (does not reset to a second full statementTimeoutMs budget in state.ts).
      const ns3 = `repro-mgr-budget-${Date.now()}-${crypto.randomUUID()}`;
      cleanups.push(() => cleanupPostgresNamespace(postgresUrl!, ns3));
      const budgetMgr = new PostgresQueueManager({
        postgres: {
          url: postgresUrl!,
          namespace: ns3,
          brokerId: `mgr-budget-${crypto.randomUUID().slice(0, 8)}`,
          poolSize: 2,
          statementTimeoutMs: 650,
          pollIntervalMs: 60_000,
        },
      });
      const budgetStore = postgresManagerStore(budgetMgr);
      const budgetOrigSql = budgetStore.context.sql;
      let delayedWarmup = false;
      let budgetSnapshotAttempts = 0;
      const { sql: budgetFaultSql } = wrapRealPgWithFaultProxy(budgetOrigSql, {
        onQuery: (q) => {
          // Consume 480ms of the shared 650ms budget during runtime.initialize() so < 200ms
          // remains when loadManagerSnapshot fails: it must NOT get a fresh 650ms budget.
          if (!delayedWarmup && q.includes('FROM bunqueue_crons')) {
            delayedWarmup = true;
            return { beforeWait: Bun.sleep(480) };
          }
          if (q.includes('ranked_completed')) {
            budgetSnapshotAttempts++;
            return {
              throwError: createPgError(
                'snapshot_budget_exhausted',
                'ERR_POSTGRES_CONNECTION_CLOSED'
              ),
            };
          }
          return 'forward';
        },
      });
      budgetStore.context.sql = budgetFaultSql;

      const budgetStart = performance.now();
      await expect(budgetMgr.waitUntilReady()).rejects.toThrow('snapshot_budget_exhausted');
      const budgetElapsedMs = performance.now() - budgetStart;
      expect(delayedWarmup).toBe(true);
      expect(budgetSnapshotAttempts).toBe(1);
      expect(budgetElapsedMs).toBeLessThan(1_200);
      budgetStore.context.sql = budgetOrigSql;
      // Real non-abort startup failure still propagates once (not a duplicate AggregateError).
      await expect(budgetMgr.shutdownPostgres()).rejects.toThrow('snapshot_budget_exhausted');

      // 4. shutdownPostgres() aborting mid-initializeOnce() (during wire connect retry backoff)
      // resolves cleanly, rejects waitUntilReady() with abort, and leaves store.health().ok === true.
      const failoverProxy = await startFailoverProxy([
        { kind: 'error', sqlState: '57P03', message: 'the database system is starting up' },
      ]);
      cleanups.push(() => failoverProxy.close());

      const connectAbortMgr = new PostgresQueueManager({
        postgres: {
          url: `postgres://bunqueue:unused@127.0.0.1:${failoverProxy.port}/never`,
          namespace: `repro-mgr-conn-abort-${crypto.randomUUID().slice(0, 8)}`,
          brokerId: `mgr-conn-abort-${crypto.randomUUID().slice(0, 8)}`,
          poolSize: 2,
          statementTimeoutMs: 15_000,
          pollIntervalMs: 60_000,
        },
      });
      const connAbortStore = postgresManagerStore(connectAbortMgr);
      const connAbortReady = connectAbortMgr.waitUntilReady().then(
        () => null,
        (error: unknown) => error
      );
      await Bun.sleep(40);
      const connAbortStart = performance.now();
      await expect(connectAbortMgr.shutdownPostgres()).resolves.toBeUndefined();
      const connAbortElapsedMs = performance.now() - connAbortStart;
      const connAbortErr = await connAbortReady;
      expect(connAbortErr).toBeInstanceOf(Error);
      expect((connAbortErr as Error).message).toBe(POSTGRES_OPERATION_ABORTED_ERROR);
      expect(connAbortStore.health().ok).toBe(true);
      expect(connAbortElapsedMs).toBeLessThan(500);

      // 5. Admitted healthy hydration (loadManagerSnapshot already running when shutdownPostgres()
      // is called) completes finalizeLifetimeMetrics() cleanly so waitUntilReady() & shutdown resolve,
      // and runtime keeps its runPeriodicSweeps() hook intact for K8s readiness recovery tests.
      const ns5 = `repro-mgr-hydrate-${Date.now()}-${crypto.randomUUID()}`;
      cleanups.push(() => cleanupPostgresNamespace(postgresUrl!, ns5));
      const hydrationMgr = new PostgresQueueManager({
        postgres: {
          url: postgresUrl!,
          namespace: ns5,
          brokerId: `mgr-hydrate-${crypto.randomUUID().slice(0, 8)}`,
          poolSize: 2,
          statementTimeoutMs: 15_000,
          pollIntervalMs: 60_000,
        },
      });
      const hydrationStore = postgresManagerStore(hydrationMgr);
      expect(
        typeof (hydrationStore as unknown as { runPeriodicSweeps?: unknown }).runPeriodicSweeps
      ).toBe('function');
      const hydrationOrigSql = hydrationStore.context.sql;
      const hydrateEntered = Promise.withResolvers<void>();
      const hydrateGate = Promise.withResolvers<void>();
      let heldHydration = false;
      const { sql: hydrateFaultSql } = wrapRealPgWithFaultProxy(hydrationOrigSql, {
        onQuery: (q) => {
          if (!heldHydration && q.includes('ranked_completed')) {
            heldHydration = true;
            hydrateEntered.resolve();
            return { beforeWait: hydrateGate.promise };
          }
          return 'forward';
        },
      });
      hydrationStore.context.sql = hydrateFaultSql;
      cleanups.push(async () => {
        hydrateGate.resolve();
        hydrationStore.context.sql = hydrationOrigSql;
        await hydrationMgr.shutdownPostgres().catch(() => undefined);
      });

      await hydrateEntered.promise;
      const hydrationShutdown = hydrationMgr.shutdownPostgres();
      await Promise.resolve();
      hydrateGate.resolve();
      await expect(hydrationMgr.waitUntilReady()).resolves.toBeUndefined();
      await expect(hydrationShutdown).resolves.toBeUndefined();
    }
  );

  test.skipIf(!postgresUrl)(
    'real PostgreSQL: booting PostgresQueueManager recovers after proxy drops first two connections during failover',
    async () => {
      const parsed = new URL(postgresUrl!);
      const host = parsed.hostname || '127.0.0.1';
      const port = Number(parsed.port || '5432');
      const proxy = await startFailoverProxy([
        { kind: 'drop' },
        { kind: 'error', sqlState: '57P03', message: 'the database system is starting up' },
        { kind: 'forward', host, port },
      ]);
      cleanups.push(() => proxy.close());

      const namespace = `repro-pg-startup-failover-${Date.now()}-${crypto.randomUUID().slice(0, 8)}`;
      const manager = new PostgresQueueManager({
        postgres: {
          url: proxiedPgUrl(postgresUrl!, proxy.port),
          namespace,
          brokerId: `boot-failover-${crypto.randomUUID().slice(0, 8)}`,
          poolSize: 2,
        },
      });
      cleanups.push(() => cleanupPostgresNamespace(postgresUrl!, namespace));
      cleanups.push(() => manager.shutdownPostgres());

      await expect(manager.waitUntilReady()).resolves.toBeUndefined();
      expect(proxy.connectionCount()).toBeGreaterThanOrEqual(3);
      const job = await manager.push('failover-boot-q', { data: { recovered: true } });
      const pulled = await manager.pullWithLock('failover-boot-q', 'w1', 5_000);
      expect(pulled.job?.id).toBe(job.id);
      await manager.ack(job.id, { ok: true }, pulled.token ?? undefined);
    }
  );
});
