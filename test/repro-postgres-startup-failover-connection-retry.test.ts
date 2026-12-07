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
import type { SQL } from 'bun';
import { PostgresQueueManager } from '../src/application/postgresQueueManager';
import type { PostgresStartupEventBuffer } from '../src/application/postgres-queue-manager/startupEventBuffer';
import {
  PostgresBrokerIdentityInUseError,
  PostgresBrokerSessionFencedError,
} from '../src/infrastructure/persistence/postgres/brokerSessions';
import { connectPostgresWithPoolerFallback } from '../src/infrastructure/persistence/postgres/connection';
import type { PostgresContext } from '../src/infrastructure/persistence/postgres/context';
import { PostgresFlowFailureMaintenance } from '../src/infrastructure/persistence/postgres/flowFailureMaintenance';
import { PostgresQueueStoreRuntime } from '../src/infrastructure/persistence/postgres/runtime';
import { runPostgresStartupMaintenance } from '../src/infrastructure/persistence/postgres/runtimeMaintenance';
import {
  isRetryablePostgresStartupConnectionError,
  POSTGRES_STARTUP_CONNECTION_ATTEMPTS,
  POSTGRES_STARTUP_RETRY_MAX_ELAPSED_MS,
  resolvePostgresStartupRetryBudgetMs,
  runPostgresStartupWithRetry,
} from '../src/infrastructure/persistence/postgres/startupRetry';
import type { PostgresQueueStore } from '../src/infrastructure/persistence/postgres/store';
import {
  isRetryablePostgresTransactionError,
  POSTGRES_OPERATION_ABORTED_ERROR,
} from '../src/infrastructure/persistence/postgres/transactionRetry';
import type { ResolvedPostgresStorageConfig } from '../src/infrastructure/persistence/postgres/types';
import { cleanupPostgresNamespace } from './support/postgres-event-race';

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

function makeRuntimeWithFakeSql(handlers: {
  onConnect: () => Promise<void>;
  onQuery: (sqlText: string) => Promise<unknown[]>;
  onBegin: (txFn: (tx: unknown) => Promise<unknown>) => Promise<unknown>;
  onListen: () => Promise<{ unlisten: () => Promise<void> }>;
  statementTimeoutMs?: number;
}) {
  const runtime = new PostgresQueueStoreRuntime({
    url: 'postgres://bunqueue:unused@127.0.0.1:1/never',
    namespace: `repro-pg-failover-${crypto.randomUUID().slice(0, 8)}`,
    brokerId: `broker-${crypto.randomUUID().slice(0, 8)}`,
    poolSize: 1,
    statementTimeoutMs: handlers.statementTimeoutMs ?? 15_000,
    pollIntervalMs: 60_000,
  });
  const origSql = runtime.context.sql;
  cleanups.push(() => origSql.close({ timeout: 1 }));

  const fakeSql = Object.assign(
    async (strings: TemplateStringsArray, ..._values: unknown[]) =>
      await handlers.onQuery(strings.join('?')),
    {
      connect: handlers.onConnect,
      begin: handlers.onBegin,
      listen: handlers.onListen,
      unsafe: () => ({ simple: async () => undefined }),
      array: (vals: unknown[]) => vals,
      close: async () => undefined,
    }
  );
  runtime.context.sql = fakeSql as unknown as SQL;
  return runtime;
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

  test('runtime.initialize() survives transient ERR_POSTGRES_CONNECTION_CLOSED across every startup phase including cron-reconcile', async () => {
    const counts = {
      connect: 0,
      schemaBegin: 0,
      cronWarmup: 0,
      registerNow: 0,
      registerBegin: 0,
      cronReconcile: 0,
      eventsListen: 0,
    };

    let stage: 'schema' | 'register' | 'cronReconcile' | 'maintenance' = 'schema';
    const runtime = makeRuntimeWithFakeSql({
      onConnect: async () => {
        counts.connect++;
        if (counts.connect === 1) {
          throw pgError('Connection closed', { code: 'ERR_POSTGRES_CONNECTION_CLOSED' });
        }
      },
      onQuery: async (q) => {
        if (q.includes('FROM bunqueue_crons')) {
          counts.cronWarmup++;
          if (counts.cronWarmup === 1) {
            throw pgError('Failed to connect', { code: 'ERR_POSTGRES_CONNECTION_REFUSED' });
          }
          stage = 'register';
          return [];
        }
        if (q.includes('clock_timestamp')) {
          counts.registerNow++;
          if (counts.registerNow === 1) {
            throw pgError('Connection closed', { code: 'ERR_POSTGRES_CONNECTION_CLOSED' });
          }
          return [{ now: Date.now() }];
        }
        if (q.includes('latest_event_id')) return [{ commit_seq: null, latest_event_id: null }];
        return [];
      },
      onBegin: async (_txFn) => {
        if (stage === 'schema') {
          counts.schemaBegin++;
          if (counts.schemaBegin === 1) {
            throw pgError('Connection closed', { code: 'ERR_POSTGRES_CONNECTION_CLOSED' });
          }
          return undefined;
        }
        if (stage === 'register') {
          counts.registerBegin++;
          if (counts.registerBegin === 1) {
            throw pgError('cannot execute in a read-only transaction', {
              code: 'ERR_POSTGRES_SERVER_ERROR',
              errno: '25006',
            });
          }
          stage = 'cronReconcile';
          return [{ broker_id: 'broker' }];
        }
        if (stage === 'cronReconcile') {
          counts.cronReconcile++;
          if (counts.cronReconcile === 1) {
            throw pgError('the database system is starting up', {
              code: 'ERR_POSTGRES_SERVER_ERROR',
              errno: '57P03',
            });
          }
          stage = 'maintenance';
          return undefined;
        }
        // Remaining periodic startup maintenance transactions fail with transient 57P03 and defer.
        throw pgError('the database system is starting up', {
          code: 'ERR_POSTGRES_SERVER_ERROR',
          errno: '57P03',
        });
      },
      onListen: async () => {
        counts.eventsListen++;
        if (counts.eventsListen === 1) {
          throw pgError('Connection closed', { code: 'ERR_POSTGRES_CONNECTION_CLOSED' });
        }
        return { unlisten: async () => undefined };
      },
    });
    cleanups.push(() => runtime.close());

    await expect(runtime.initialize()).resolves.toBeUndefined();
    expect(runtime.health().ok).toBe(true);
    // registerNow runs 3 times: attempt 1 fails in databaseNow, attempt 2 passes databaseNow
    // then fails in registerBegin (25006), and attempt 3 re-reads clock_timestamp and succeeds.
    expect(counts).toEqual({
      connect: 2,
      schemaBegin: 2,
      cronWarmup: 2,
      registerNow: 3,
      registerBegin: 2,
      cronReconcile: 2,
      eventsListen: 2,
    });
  });

  test('close() before initialize(), duplicate brokerId, startup maintenance abort/deferral, and clean mid-retry close()', async () => {
    // 0. Calling close() before initialize() resolves cleanly without poisoning health.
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

    // 1. Duplicate active brokerId fails immediately on attempt 1 and still surfaces from close().
    let dupQueries = 0;
    const dupRuntime = makeRuntimeWithFakeSql({
      onConnect: async () => undefined,
      onQuery: async (q) => {
        if (q.includes('clock_timestamp')) return [{ now: Date.now() }];
        if (q.includes('FROM bunqueue_brokers')) {
          dupQueries++;
          return [{ broker_id: 'dup', session_id: 'other-live-session', heartbeat_at: Date.now() }];
        }
        return [];
      },
      onBegin: async () => undefined,
      onListen: async () => ({ unlisten: async () => undefined }),
    });
    cleanups.push(() => dupRuntime.close());
    await expect(dupRuntime.initialize()).rejects.toBeInstanceOf(PostgresBrokerIdentityInUseError);
    expect(dupQueries).toBe(1);
    await expect(dupRuntime.close()).rejects.toBeInstanceOf(PostgresBrokerIdentityInUseError);

    // 2. Non-retryable fatal error in runPostgresStartupMaintenance still throws immediately,
    // 55P03 contention on cron-reconcile defers without retry, and an aborted signal halts immediately.
    const fatalCtx: PostgresContext = {
      sql: Object.assign(async () => [], {
        begin: async () => {
          throw new Error('fatal database corruption');
        },
      }) as unknown as SQL,
      config: {
        url: 'postgres://unused',
        namespace: 'fatal-ns',
        brokerId: 'fatal-b',
        brokerSessionId: 's1',
        statementTimeoutMs: 15_000,
      } as ResolvedPostgresStorageConfig,
    };
    const flowFailures = new PostgresFlowFailureMaintenance(fatalCtx, async () => undefined);
    await expect(runPostgresStartupMaintenance(fatalCtx, flowFailures)).rejects.toThrow(
      'fatal database corruption'
    );

    let maintenanceQueries = 0;
    const abortMaintCtx: PostgresContext = {
      sql: Object.assign(
        async () => {
          maintenanceQueries++;
          return [];
        },
        {
          begin: async () => {
            maintenanceQueries++;
            return undefined;
          },
        }
      ) as unknown as SQL,
      config: fatalCtx.config,
    };
    const aborted = new AbortController();
    aborted.abort();
    await expect(
      runPostgresStartupMaintenance(
        abortMaintCtx,
        new PostgresFlowFailureMaintenance(abortMaintCtx, async () => undefined),
        { signal: aborted.signal }
      )
    ).rejects.toThrow(POSTGRES_OPERATION_ABORTED_ERROR);
    expect(maintenanceQueries).toBe(0);

    // 3. Normal non-idempotent transaction classifier stays strictly rollback-certain.
    expect(isRetryablePostgresTransactionError({ code: 'ERR_POSTGRES_CONNECTION_CLOSED' })).toBe(
      false
    );
    expect(isRetryablePostgresTransactionError({ code: 'ERR_POSTGRES_CONNECTION_REFUSED' })).toBe(
      false
    );
    expect(isRetryablePostgresTransactionError({ errno: '57P03' })).toBe(false);
    expect(isRetryablePostgresTransactionError({ errno: '25006' })).toBe(false);

    // 4. Calling runtime.close() during startup retry sleep aborts initialize() cleanly and resolves close().
    let connectAttempts = 0;
    const abortRuntime = makeRuntimeWithFakeSql({
      onConnect: async () => {
        connectAttempts++;
        throw pgError('Connection closed', { code: 'ERR_POSTGRES_CONNECTION_CLOSED' });
      },
      onQuery: async () => [],
      onBegin: async () => undefined,
      onListen: async () => ({ unlisten: async () => undefined }),
      statementTimeoutMs: 15_000,
    });
    const initPromise = abortRuntime.initialize();
    const initRejection = initPromise.then(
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
    expect(connectAttempts).toBeGreaterThanOrEqual(1);
    expect(closeElapsedMs).toBeLessThan(500);
  });

  test('isRetryablePostgresStartupConnectionError matrix, disjointness, budget bounds, and pooler timeout replay', async () => {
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

    // runPostgresStartupWithRetry honors maxAttempts, maxElapsedMs, and abort signal.
    const dummyCtx: PostgresContext = {
      sql: {} as SQL,
      config: {
        url: 'postgres://unused',
        namespace: 'unit-ns',
        brokerId: 'unit-b',
        brokerSessionId: 's1',
        statementTimeoutMs: 15_000,
        lockTimeoutMs: 5_000,
        idleTransactionTimeoutMs: 30_000,
      } as ResolvedPostgresStorageConfig,
    };
    const delays: number[] = [];
    let attempts = 0;
    await expect(
      runPostgresStartupWithRetry(
        dummyCtx,
        'unit-step',
        async () => {
          attempts++;
          throw pgError('Connection closed', { code: 'ERR_POSTGRES_CONNECTION_CLOSED' });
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

    // Already-exhausted elapsed budget throws without sleeping.
    let budgetCalls = 0;
    await expect(
      runPostgresStartupWithRetry(
        dummyCtx,
        'budget-step',
        async () => {
          budgetCalls++;
          throw pgError('Connection closed', { code: 'ERR_POSTGRES_CONNECTION_CLOSED' });
        },
        { maxElapsedMs: 100 }
      )
    ).rejects.toThrow('Connection closed');
    expect(budgetCalls).toBe(1);

    // AbortController rejects immediately with POSTGRES_OPERATION_ABORTED_ERROR.
    const controller = new AbortController();
    controller.abort();
    await expect(
      runPostgresStartupWithRetry(dummyCtx, 'aborted-step', async () => 'never', {
        signal: controller.signal,
      })
    ).rejects.toThrow(POSTGRES_OPERATION_ABORTED_ERROR);

    // Retry after poolerFallback=true still applies session timeouts best-effort on connect.
    const unsafeCalls: string[] = [];
    const poolerCtx: PostgresContext = {
      ...dummyCtx,
      poolerFallback: true,
      sql: {
        connect: async () => undefined,
        unsafe: async (query: string) => {
          unsafeCalls.push(query);
          return [];
        },
      } as unknown as SQL,
    };
    await connectPostgresWithPoolerFallback(poolerCtx);
    expect(unsafeCalls.length).toBe(1);
    expect(unsafeCalls[0]).toContain('SET statement_timeout = 15000');
  });

  test('PostgresQueueManager.waitUntilReady() rides out ERR_POSTGRES_CONNECTION_CLOSED in loadManagerSnapshot + finalizeLifetimeMetrics and shutdownPostgres() aborts promptly', async () => {
    // 1. Proxy returns transient 57P03 on attempt 1 so origSql.connect() fails fast and
    //    retries onto fakeSql installed synchronously after construction.
    const failoverProxy = await startFailoverProxy([
      { kind: 'error', sqlState: '57P03', message: 'the database system is starting up' },
    ]);
    cleanups.push(() => failoverProxy.close());

    const manager = new PostgresQueueManager({
      postgres: {
        url: `postgres://bunqueue:unused@127.0.0.1:${failoverProxy.port}/never`,
        namespace: `repro-mgr-${crypto.randomUUID().slice(0, 8)}`,
        brokerId: `mgr-${crypto.randomUUID().slice(0, 8)}`,
        poolSize: 2,
        statementTimeoutMs: 15_000,
        pollIntervalMs: 60_000,
      },
    });
    const internals = manager as unknown as {
      postgresStore: PostgresQueueStore;
      snapshotEventBuffer: PostgresStartupEventBuffer | null;
      metrics: { totalCompleted: { value: bigint }; totalFailed: { value: bigint } };
    };
    const store = internals.postgresStore;
    const origSql = store.context.sql;
    cleanups.push(() => origSql.close({ timeout: 1 }));
    cleanups.push(() => manager.shutdownPostgres());

    const makeManagerFakeSql = (brokerId: string) => {
      let sawRegisterNow = false;
      let registered = false;
      let cronReconciled = false;
      let listening = false;
      return Object.assign(
        async (strings: TemplateStringsArray) => {
          const q = strings.join('?');
          if (q.includes('clock_timestamp')) {
            sawRegisterNow = true;
            return [{ now: Date.now() }];
          }
          if (q.includes('latest_event_id')) return [{ commit_seq: null, latest_event_id: null }];
          return [];
        },
        {
          connect: async () => undefined,
          begin: async () => {
            if (!sawRegisterNow || listening) return undefined;
            if (!registered) {
              registered = true;
              return [{ broker_id: brokerId }];
            }
            if (!cronReconciled) {
              cronReconciled = true;
              return undefined;
            }
            throw pgError('the database system is starting up', {
              code: 'ERR_POSTGRES_SERVER_ERROR',
              errno: '57P03',
            });
          },
          listen: async () => {
            listening = true;
            return { unlisten: async () => undefined };
          },
          unsafe: () => ({ simple: async () => undefined }),
          array: (vals: unknown[]) => vals,
          close: async () => undefined,
        }
      );
    };
    store.context.sql = makeManagerFakeSql(store.config.brokerId) as unknown as SQL;

    let bufferResetCount = 0;
    const buf = internals.snapshotEventBuffer!;
    const origReset = buf.reset.bind(buf);
    buf.reset = () => {
      bufferResetCount++;
      origReset();
    };

    let snapshotAttempts = 0;
    store.loadManagerSnapshot = async () => {
      snapshotAttempts++;
      if (snapshotAttempts === 1) {
        throw pgError('Connection closed', { code: 'ERR_POSTGRES_CONNECTION_CLOSED' });
      }
      return {
        rows: [],
        results: [],
        crons: [],
        states: [],
        lifetimeMetrics: {
          totalCompleted: 7n,
          totalFailed: 2n,
          queues: [],
          baselineEventId: 12,
          baselineCommitSeq: 12,
        },
        completedCountsByQueue: new Map(),
      };
    };

    let finalizeAttempts = 0;
    store.finalizeLifetimeMetrics = async (apply) => {
      finalizeAttempts++;
      if (finalizeAttempts === 1) {
        throw pgError('Connection closed', { code: 'ERR_POSTGRES_CONNECTION_CLOSED' });
      }
      apply({
        totalCompleted: 7n,
        totalFailed: 2n,
        queues: [],
        baselineEventId: 12,
        baselineCommitSeq: 12,
      });
    };

    await expect(manager.waitUntilReady()).resolves.toBeUndefined();
    expect(snapshotAttempts).toBe(2);
    expect(bufferResetCount).toBe(2);
    expect(finalizeAttempts).toBe(2);
    expect(internals.metrics.totalCompleted.value).toBe(7n);
    expect(internals.metrics.totalFailed.value).toBe(2n);

    // 2. shutdownPostgres() aborts mid-retry during loadManagerSnapshot() promptly (< 500ms).
    const abortMgr = new PostgresQueueManager({
      postgres: {
        url: `postgres://bunqueue:unused@127.0.0.1:${failoverProxy.port}/never`,
        namespace: `repro-mgr-abort-${crypto.randomUUID().slice(0, 8)}`,
        brokerId: `mgr-abort-${crypto.randomUUID().slice(0, 8)}`,
        poolSize: 2,
        statementTimeoutMs: 15_000,
        pollIntervalMs: 60_000,
      },
    });
    const abortStore = (abortMgr as unknown as { postgresStore: PostgresQueueStore }).postgresStore;
    const abortOrigSql = abortStore.context.sql;
    cleanups.push(() => abortOrigSql.close({ timeout: 1 }));
    abortStore.context.sql = makeManagerFakeSql(abortStore.config.brokerId) as unknown as SQL;

    let abortSnapshotAttempts = 0;
    let markSnapshotStarted: (() => void) | null = null;
    const snapshotStarted = new Promise<void>((resolve) => {
      markSnapshotStarted = resolve;
    });
    abortStore.loadManagerSnapshot = async () => {
      abortSnapshotAttempts++;
      markSnapshotStarted?.();
      throw pgError('Connection closed', { code: 'ERR_POSTGRES_CONNECTION_CLOSED' });
    };

    const readyRejection = abortMgr.waitUntilReady().then(
      () => null,
      (error: unknown) => error
    );
    await snapshotStarted;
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
    const budgetMgr = new PostgresQueueManager({
      postgres: {
        url: `postgres://bunqueue:unused@127.0.0.1:${failoverProxy.port}/never`,
        namespace: `repro-mgr-budget-${crypto.randomUUID().slice(0, 8)}`,
        brokerId: `mgr-budget-${crypto.randomUUID().slice(0, 8)}`,
        poolSize: 2,
        statementTimeoutMs: 650,
        pollIntervalMs: 60_000,
      },
    });
    const budgetStore = (budgetMgr as unknown as { postgresStore: PostgresQueueStore })
      .postgresStore;
    const budgetOrigSql = budgetStore.context.sql;
    cleanups.push(() => budgetOrigSql.close({ timeout: 1 }));
    let budgetConnectRetries = 0;
    const budgetFakeSql = makeManagerFakeSql(budgetStore.config.brokerId);
    budgetFakeSql.connect = async () => {
      budgetConnectRetries++;
      // Spend 300ms on top of the 200-250ms first retry backoff so <150ms remains of the
      // shared 650ms budget: loadManagerSnapshot() must NOT get a fresh 650ms budget.
      await Bun.sleep(300);
    };
    budgetStore.context.sql = budgetFakeSql as unknown as SQL;
    let budgetSnapshotAttempts = 0;
    budgetStore.loadManagerSnapshot = async () => {
      budgetSnapshotAttempts++;
      throw pgError('snapshot_budget_exhausted', { code: 'ERR_POSTGRES_CONNECTION_CLOSED' });
    };
    const budgetStart = performance.now();
    await expect(budgetMgr.waitUntilReady()).rejects.toThrow('snapshot_budget_exhausted');
    const budgetElapsedMs = performance.now() - budgetStart;
    expect(budgetConnectRetries).toBe(1);
    expect(budgetSnapshotAttempts).toBe(1);
    expect(budgetElapsedMs).toBeLessThan(1_200);
    // Real non-abort startup failure still propagates once (not a duplicate AggregateError).
    await expect(budgetMgr.shutdownPostgres()).rejects.toThrow('snapshot_budget_exhausted');

    // 4. shutdownPostgres() aborting mid-initializeOnce() (during connect retry backoff)
    // resolves cleanly, rejects waitUntilReady() with abort, and leaves store.health().ok === true.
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
    const connAbortStore = (connectAbortMgr as unknown as { postgresStore: PostgresQueueStore })
      .postgresStore;
    const connAbortOrigSql = connAbortStore.context.sql;
    cleanups.push(() => connAbortOrigSql.close({ timeout: 1 }));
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
    const hydrationMgr = new PostgresQueueManager({
      postgres: {
        url: `postgres://bunqueue:unused@127.0.0.1:${failoverProxy.port}/never`,
        namespace: `repro-mgr-hydrate-${crypto.randomUUID().slice(0, 8)}`,
        brokerId: `mgr-hydrate-${crypto.randomUUID().slice(0, 8)}`,
        poolSize: 2,
        statementTimeoutMs: 15_000,
        pollIntervalMs: 60_000,
      },
    });
    const hydrationStore = (hydrationMgr as unknown as { postgresStore: PostgresQueueStore })
      .postgresStore;
    expect(
      typeof (hydrationStore as unknown as { runPeriodicSweeps?: unknown }).runPeriodicSweeps
    ).toBe('function');
    const hydrationOrigSql = hydrationStore.context.sql;
    cleanups.push(() => hydrationOrigSql.close({ timeout: 1 }));
    hydrationStore.context.sql = makeManagerFakeSql(
      hydrationStore.config.brokerId
    ) as unknown as SQL;

    const hydrateEntered = Promise.withResolvers<void>();
    const hydrateGate = Promise.withResolvers<void>();
    hydrationStore.loadManagerSnapshot = async () => {
      hydrateEntered.resolve();
      await hydrateGate.promise;
      return {
        rows: [],
        results: [],
        crons: [],
        states: [],
        lifetimeMetrics: {
          totalCompleted: 0n,
          totalFailed: 0n,
          queues: [],
          baselineEventId: 0,
          baselineCommitSeq: 0,
        },
        completedCountsByQueue: new Map(),
      };
    };
    hydrationStore.finalizeLifetimeMetrics = async (apply) => {
      apply({
        totalCompleted: 0n,
        totalFailed: 0n,
        queues: [],
        baselineEventId: 0,
        baselineCommitSeq: 0,
      });
    };

    await hydrateEntered.promise;
    const hydrationShutdown = hydrationMgr.shutdownPostgres();
    await Promise.resolve();
    hydrateGate.resolve();
    await expect(hydrationMgr.waitUntilReady()).resolves.toBeUndefined();
    await expect(hydrationShutdown).resolves.toBeUndefined();
  });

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

      const proxiedUrl = new URL(postgresUrl!);
      proxiedUrl.hostname = '127.0.0.1';
      proxiedUrl.port = String(proxy.port);

      const namespace = `repro-pg-startup-failover-${Date.now()}-${crypto.randomUUID().slice(0, 8)}`;
      const manager = new PostgresQueueManager({
        postgres: {
          url: proxiedUrl.toString(),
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
