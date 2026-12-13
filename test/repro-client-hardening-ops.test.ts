/**
 * Wave 8B RED -> GREEN regressions: Queue, Worker, and ACK correctness & error propagation.
 * - Item #2: Worker Heartbeat (`execution.ts`) & JobHeartbeat/JobHeartbeatB (`workerHeartbeat.ts`)
 * - Item #3: Resolved/clamped `this.opts.batchSize` passed to `AckBatcher` (`state.ts`)
 * - Item #4: Broker `{ ok: false }` error propagation across Queue, Worker, and Job proxies
 * - Item #5: `ackOutcome.ts` rejects with `ConnectionClosedError` when `!embedded && !tcp`
 * - Item #6a/6b: `buildPushPayload`/`buildBulkWireJob` repeat date normalization & `PUSHB` ids validation
 * - Item #7: `Worker.getNextJob()` forwards `this.opts.group` in embedded and TCP modes
 * - Item #14a: Broker-scoped DLQ and stall config caches (`dlq.ts`, `stall.ts`, `control.ts`)
 */

import { EventEmitter } from 'node:events';
import { afterEach, describe, expect, test } from 'bun:test';
import { ConnectionClosedError, Queue, Worker, shutdownManager } from '../src/client';
import { getDeduplicationJobId, removeDeduplicationKey } from '../src/client/queue/deduplication';
import * as dlqOps from '../src/client/queue/dlq';
import {
  computeDependencies,
  computeSimpleDependencies,
} from '../src/client/queue/job-proxy/dependencies';
import { createJobProxy, createSimpleJob } from '../src/client/queue/jobProxy';
import { moveJobToWait, moveJobToWaitingChildren } from '../src/client/queue/jobMove';
import { addBulk } from '../src/client/queue/operations/add/bulk';
import { buildBulkWireJob, buildPushPayload } from '../src/client/queue/operations/add/payload';
import * as countOps from '../src/client/queue/operations/counts';
import * as mgmtOps from '../src/client/queue/operations/management';
import { getJobsAsync } from '../src/client/queue/operations/query';
import * as rateLimitOps from '../src/client/queue/rateLimit';
import * as schedulerOps from '../src/client/queue/scheduler';
import * as stallOps from '../src/client/queue/stall';
import { getWorkers } from '../src/client/queue/workers';
import { closeAllSharedPools, TcpConnectionPool } from '../src/client/tcpPool';
import { AckBatcher } from '../src/client/worker/ackBatcher';
import { executeAckBatchRequest, sendSingleAckWithRetry } from '../src/client/worker/ackOutcome';
import { createGetDependenciesHandler } from '../src/client/worker/handlers/dependencies';
import {
  createMoveToWaitHandler,
  createMoveToWaitingChildrenHandler,
} from '../src/client/worker/handlers/mutations';
import { createGetStateHandler } from '../src/client/worker/handlers/queries';
import { sendHeartbeat, type HeartbeatDeps } from '../src/client/worker/workerHeartbeat';
import type { Job as InternalJob } from '../src/domain/types/job';
import { FrameParser } from '../src/infrastructure/server/protocol';
import { decodeMessagePack as unpack, encodeMessagePack as pack } from '../src/shared/msgpack';
import type { Socket, TCPSocketListener } from 'bun';

const cleanups: Array<() => void | Promise<void>> = [];

function track(fn: () => void | Promise<void>): void {
  cleanups.push(fn);
}

afterEach(async () => {
  while (cleanups.length > 0) {
    await cleanups.pop()?.();
  }
  closeAllSharedPools();
  shutdownManager();
});

async function waitFor(condition: () => boolean, timeoutMs = 4_000): Promise<void> {
  const deadline = Date.now() + timeoutMs;
  while (!condition()) {
    if (Date.now() > deadline) throw new Error('Timed out waiting for condition');
    await Bun.sleep(5);
  }
}

interface CustomBroker {
  readonly port: number;
  readonly commands: Array<Record<string, unknown>>;
  stop(): void;
}

function startCustomBroker(
  responder: (cmd: Record<string, unknown>) => Record<string, unknown>
): CustomBroker {
  const commands: Array<Record<string, unknown>> = [];
  const server: TCPSocketListener<{ parser: FrameParser }> = Bun.listen({
    hostname: '127.0.0.1',
    port: 0,
    socket: {
      open(socket: Socket<{ parser: FrameParser }>) {
        socket.data = { parser: new FrameParser() };
      },
      data(socket: Socket<{ parser: FrameParser }>, data) {
        for (const frame of socket.data.parser.addData(new Uint8Array(data))) {
          const payload = unpack(frame) as Record<string, unknown>;
          commands.push(payload);
          const reply = responder(payload);
          socket.write(FrameParser.frame(pack({ reqId: payload.reqId, ...reply })));
        }
      },
    },
  });
  const broker: CustomBroker = {
    port: server.port,
    commands,
    stop: () => server.stop(true),
  };
  track(() => broker.stop());
  return broker;
}

function mockTcp(
  handler: (
    cmd: Record<string, unknown>
  ) => Record<string, unknown> | Promise<Record<string, unknown>>
): TcpConnectionPool {
  return {
    send: async (cmd: Record<string, unknown>) => await handler(cmd),
  } as unknown as TcpConnectionPool;
}

describe('Item #2: Worker Heartbeat and JobHeartbeat ok !== true handling', () => {
  test('startWorkerHeartbeat emits worker-heartbeat error when broker replies { ok: false }', async () => {
    const broker = startCustomBroker((cmd) => {
      if (cmd.cmd === 'Heartbeat') return { ok: false, error: 'Worker not found' };
      if (cmd.cmd === 'PULL' || cmd.cmd === 'PULLB') return { ok: true, job: null, jobs: [] };
      return { ok: true };
    });

    const worker = new Worker('hb-reject-q', async () => 'ok', {
      embedded: false,
      heartbeatInterval: 25,
      skipStalledCheck: true,
      connection: { host: '127.0.0.1', port: broker.port, pingInterval: 0 },
    });
    track(() => worker.close(true));

    const errors: Array<Error & { context?: string }> = [];
    worker.on('error', (err: Error & { context?: string }) => errors.push(err));

    await waitFor(() => errors.some((e) => e.context === 'worker-heartbeat'));
    const hbErr = errors.find((e) => e.context === 'worker-heartbeat');
    expect(hbErr?.message).toBe('Worker not found');
  });

  test('workerHeartbeat treats missing ok (ok !== true) on JobHeartbeat, JobHeartbeatB, and probe as errors', async () => {
    const emitter = new EventEmitter();
    const errors: Array<Error & { context?: string }> = [];
    const renewed: unknown[] = [];
    emitter.on('error', (err: Error & { context?: string }) => errors.push(err));
    emitter.on('locksRenewed', (payload) => renewed.push(payload));

    // Single JobHeartbeat returning malformed `{}` (no ok: true)
    await sendHeartbeat({
      pulledJobIds: new Set(['j1']),
      jobTokens: new Map([['j1', 't1']]),
      tcp: { send: async () => ({}) },
      useLocks: true,
      emitter,
    } as HeartbeatDeps);
    expect(errors.length).toBe(1);
    expect(errors[0].context).toBe('heartbeat');
    expect(errors[0].message).toContain('JobHeartbeat failed');
    expect(renewed).toEqual([]);

    // Batch JobHeartbeatB returning malformed `{}` (no ok: true)
    await sendHeartbeat({
      pulledJobIds: new Set(['j1', 'j2']),
      jobTokens: new Map([
        ['j1', 't1'],
        ['j2', 't2'],
      ]),
      tcp: { send: async () => ({}) },
      useLocks: true,
      emitter,
    } as HeartbeatDeps);
    expect(errors.length).toBe(2);
    expect(errors[1].message).toContain('JobHeartbeatB failed');

    // Legacy fallback probe returning malformed `{}` (no ok: true)
    await sendHeartbeat({
      pulledJobIds: new Set(['j1', 'j2']),
      jobTokens: new Map([
        ['j1', 't1'],
        ['j2', 't2'],
      ]),
      tcp: {
        send: async (cmd) => (cmd.cmd === 'JobHeartbeatB' ? { ok: true, data: { count: 1 } } : {}),
      },
      useLocks: true,
      emitter,
    } as HeartbeatDeps);
    expect(errors.length).toBe(3);
    expect(errors[2].message).toContain('JobHeartbeat failed');
  });
});

describe('Item #3: AckBatcher receives resolved, clamped this.opts.batchSize', () => {
  test('clamps Infinity and >1000, rounds fractions, and respects native batch.size', async () => {
    const cases: Array<[string, Record<string, unknown>, number]> = [
      ['>1000 clamped', { batchSize: 5_000 }, 1_000],
      ['Infinity clamped', { batchSize: Infinity }, 1_000],
      ['fraction rounded', { batchSize: 2.5 }, 3],
      ['native batch size', { batch: { size: 42 } }, 42],
    ];

    for (const [label, extraOpts, expected] of cases) {
      const worker = new Worker(`batch-size-${label}`, async () => 'ok', {
        embedded: true,
        autorun: false,
        ...extraOpts,
      });
      track(() => worker.close(true));
      const internal = worker as unknown as { ackBatcher: { config: { batchSize: number } } };
      expect(internal.ackBatcher.config.batchSize).toBe(expected);
    }
  });
});

describe('Item #4: Silent { ok: false } swallowing & TypeError fixes across Queue/Worker/Job', () => {
  const authDenied = () => ({ ok: false, error: 'Authentication required' });
  const bareFailure = () => ({ ok: false });

  test('Worker.waitUntilReady throws when Ping returns { ok: false }', async () => {
    const broker = startCustomBroker((cmd) =>
      cmd.cmd === 'Ping' ? { ok: false, error: 'Authentication required' } : { ok: true }
    );
    const worker = new Worker('ready-err-q', async () => 'ok', {
      embedded: false,
      autorun: false,
      skipStalledCheck: true,
      connection: { host: '127.0.0.1', port: broker.port, pingInterval: 0 },
    });
    track(() => worker.close(true));

    await expect(worker.waitUntilReady()).rejects.toThrow('Authentication required');
  });

  test('deduplication operations throw broker error instead of TypeError on { ok: false }', async () => {
    const ctx = { name: 'q', embedded: false, tcp: mockTcp(authDenied) };
    await expect(getDeduplicationJobId(ctx, 'k1')).rejects.toThrow('Authentication required');
    await expect(removeDeduplicationKey(ctx, 'k1')).rejects.toThrow('Authentication required');
  });

  test('rateLimit operations throw broker error instead of TypeError or silent success', async () => {
    const ctx = { name: 'q', embedded: false, tcp: mockTcp(authDenied) };
    await expect(rateLimitOps.getGlobalConcurrency(ctx)).rejects.toThrow('Authentication required');
    await expect(rateLimitOps.getGlobalRateLimit(ctx)).rejects.toThrow('Authentication required');
    await expect(rateLimitOps.getRateLimitTtl(ctx)).rejects.toThrow('Authentication required');
    await expect(rateLimitOps.isMaxed(ctx)).rejects.toThrow('Authentication required');
    await expect(rateLimitOps.setGlobalConcurrencyAsync(ctx, 5)).rejects.toThrow(
      'Authentication required'
    );
    await expect(rateLimitOps.removeGlobalConcurrencyAsync(ctx)).rejects.toThrow(
      'Authentication required'
    );
    await expect(rateLimitOps.setGlobalRateLimitAsync(ctx, 10, 1000)).rejects.toThrow(
      'Authentication required'
    );
    await expect(rateLimitOps.removeGlobalRateLimitAsync(ctx)).rejects.toThrow(
      'Authentication required'
    );
    await expect(rateLimitOps.rateLimit(ctx, 5000)).rejects.toThrow('Authentication required');
  });

  test('DLQ async operations throw on { ok: false } and setDlqConfigAsync preserves cache on error', async () => {
    const tcp = mockTcp(authDenied);
    const ctx = {
      name: 'dlq-err-q',
      embedded: false,
      tcp,
      getJobState: async () => 'failed' as const,
      removeAsync: async () => {},
      retryJob: async () => {},
      getChildrenValues: async () => ({}),
    };

    await expect(dlqOps.setDlqConfigAsync(ctx, { maxEntries: 777 })).rejects.toThrow(
      'Authentication required'
    );
    expect(dlqOps.getDlqConfig(ctx)).toEqual({});

    await expect(dlqOps.getDlqConfigAsync(ctx)).rejects.toThrow('Authentication required');
    await expect(dlqOps.getDlqAsync(ctx)).rejects.toThrow('Authentication required');
    await expect(dlqOps.getDlqJobsAsync(ctx)).rejects.toThrow('Authentication required');
    await expect(dlqOps.getDlqStatsAsync(ctx)).rejects.toThrow('Authentication required');
    await expect(dlqOps.retryDlqAsync(ctx)).rejects.toThrow('Authentication required');
    await expect(dlqOps.retryDlqByFilterAsync(ctx, { reason: 'unknown' })).rejects.toThrow(
      'Authentication required'
    );
    await expect(dlqOps.purgeDlqAsync(ctx)).rejects.toThrow('Authentication required');
    await expect(dlqOps.retryCompletedAsync(ctx)).rejects.toThrow('Authentication required');
  });

  test('stall async operations throw on { ok: false } and setStallConfigAsync preserves cache on error', async () => {
    const tcp = mockTcp(authDenied);
    const ctx = { name: 'stall-err-q', embedded: false, tcp };

    await expect(stallOps.setStallConfigAsync(ctx, { maxStalls: 99 })).rejects.toThrow(
      'Authentication required'
    );
    expect(stallOps.getStallConfig(ctx).maxStalls).toBe(3);

    await expect(stallOps.getStallConfigAsync(ctx)).rejects.toThrow('Authentication required');
  });

  test('counts, queryTcpPages (page 1 & page 2), management, and workers throw on { ok: false }', async () => {
    const ctx = {
      name: 'ops-err-q',
      embedded: false,
      tcp: mockTcp(authDenied),
      getJobState: async () => 'waiting' as const,
      removeAsync: async () => {},
      retryJob: async () => {},
      getChildrenValues: async () => ({}),
    };

    await expect(countOps.getJobCountsAsync(ctx)).rejects.toThrow('Authentication required');
    await expect(countOps.countAsync(ctx)).rejects.toThrow('Authentication required');
    await expect(countOps.getCountsPerPriorityAsync(ctx)).rejects.toThrow(
      'Authentication required'
    );
    await expect(getJobsAsync(ctx)).rejects.toThrow('Authentication required');

    // Page 2 failure during end: -1 pagination must also reject instead of returning []
    let pageCalls = 0;
    const pagedCtx = {
      ...ctx,
      tcp: mockTcp(() => {
        pageCalls++;
        if (pageCalls === 1) {
          return {
            ok: true,
            jobs: Array.from({ length: 1000 }, (_, i) => ({
              id: `j-${i}`,
              data: { name: 't' },
              createdAt: 1,
            })),
          };
        }
        return { ok: false, error: 'Database offline' };
      }),
    };
    await expect(getJobsAsync(pagedCtx, { end: -1 })).rejects.toThrow('Database offline');

    await expect(mgmtOps.retryJobs(ctx, { state: 'failed' })).rejects.toThrow(
      'Authentication required'
    );
    await expect(mgmtOps.retryJobs(ctx, { state: 'completed' })).rejects.toThrow(
      'Authentication required'
    );
    await expect(mgmtOps.cleanAsync(ctx, 0, 10)).rejects.toThrow('Authentication required');
    await expect(mgmtOps.promoteJobs(ctx)).rejects.toThrow('Authentication required');
    await expect(getWorkers(ctx)).rejects.toThrow('Authentication required');
  });

  test('scheduler: removeJobScheduler maps not-found to false, throws on auth/bare error; get* throw; upsert preserves null', async () => {
    const notFoundCtx = {
      name: 'sched-q',
      embedded: false,
      tcp: mockTcp(() => ({ ok: false, error: 'Cron job not found' })),
    };
    expect(await schedulerOps.removeJobScheduler(notFoundCtx, 'missing')).toBe(false);

    const authCtx = { name: 'sched-q', embedded: false, tcp: mockTcp(authDenied) };
    await expect(schedulerOps.removeJobScheduler(authCtx, 's1')).rejects.toThrow(
      'Authentication required'
    );
    await expect(schedulerOps.getJobScheduler(authCtx, 's1')).rejects.toThrow(
      'Authentication required'
    );
    await expect(schedulerOps.getJobSchedulers(authCtx)).rejects.toThrow('Authentication required');

    const bareCtx = { name: 'sched-q', embedded: false, tcp: mockTcp(bareFailure) };
    await expect(schedulerOps.removeJobScheduler(bareCtx, 's1')).rejects.toThrow(
      'CronDelete failed'
    );
    // Preserve intentional 2.9.10 compat invariant on upsertJobScheduler:
    expect(await schedulerOps.upsertJobScheduler(authCtx, 's1', { every: 5_000 })).toBeNull();
  });

  test('manual.extendJobLocks throws on { ok: false }', async () => {
    const broker = startCustomBroker((cmd) =>
      cmd.cmd === 'ExtendLocks' ? { ok: false, error: 'Authentication required' } : { ok: true }
    );
    const worker = new Worker('ext-locks-err', null, {
      embedded: false,
      autorun: false,
      skipStalledCheck: true,
      connection: { host: '127.0.0.1', port: broker.port, pingInterval: 0 },
    });
    track(() => worker.close(true));

    await expect(worker.extendJobLocks(['j1'], ['tok1'], 5_000)).rejects.toThrow(
      'Authentication required'
    );
  });

  test('worker createGetStateHandler checks response.ok and maps processing/dlq states', async () => {
    const authHandler = createGetStateHandler(false, mockTcp(authDenied));
    await expect(authHandler('j1')).rejects.toThrow('Authentication required');

    const notFoundHandler = createGetStateHandler(
      false,
      mockTcp(() => ({ ok: false, error: 'Job not found' }))
    );
    expect(await notFoundHandler('j1')).toBe('unknown');

    const processingHandler = createGetStateHandler(
      false,
      mockTcp(() => ({ ok: true, state: 'processing' }))
    );
    expect(await processingHandler('j1')).toBe('active');

    const dlqHandler = createGetStateHandler(
      false,
      mockTcp(() => ({ ok: true, state: 'dlq' }))
    );
    expect(await dlqHandler('j1')).toBe('failed');
  });

  test('job-proxy/tcp, job-proxy/simple, jobMove, and worker mutations throw on auth or bare { ok: false } while preserving not-active/not-found', async () => {
    const mkProxy = (tcp: TcpConnectionPool) =>
      createJobProxy(
        'j1',
        'task',
        {},
        {
          queueName: 'q',
          tcp,
          getJobState: async () => 'active',
          removeAsync: async () => {},
          retryJob: async () => {},
          getChildrenValues: async () => ({}),
        }
      );
    const mkSimple = (tcp: TcpConnectionPool) =>
      createSimpleJob('j1', 'task', {}, 1, {
        queueName: 'q',
        embedded: false,
        tcp,
        getJobState: async () => 'active',
        removeAsync: async () => {},
        retryJob: async () => {},
        getChildrenValues: async () => ({}),
      });
    const mkMoveCtx = (tcp: TcpConnectionPool) => ({
      name: 'q',
      embedded: false,
      tcp,
      getJobState: async () => 'active' as const,
      getJobDependencies: async () => ({ processed: {}, unprocessed: [] }),
    });

    for (const [label, responder, expected] of [
      ['auth error', authDenied, 'Authentication required'],
      ['bare ok:false', bareFailure, /failed/i],
    ] as const) {
      const tcp = mockTcp(responder);
      await expect(mkProxy(tcp).moveToWait(), `tcp.moveToWait ${label}`).rejects.toThrow(expected);
      await expect(
        mkProxy(tcp).moveToWaitingChildren(),
        `tcp.moveToWaitingChildren ${label}`
      ).rejects.toThrow(expected);
      await expect(mkSimple(tcp).moveToWait(), `simple.moveToWait ${label}`).rejects.toThrow(
        expected
      );
      await expect(
        mkSimple(tcp).moveToWaitingChildren(),
        `simple.moveToWaitingChildren ${label}`
      ).rejects.toThrow(expected);
      await expect(moveJobToWait(mkMoveCtx(tcp), 'j1'), `jobMove.wait ${label}`).rejects.toThrow(
        expected
      );
      await expect(
        moveJobToWaitingChildren(mkMoveCtx(tcp), 'j1'),
        `jobMove.wc ${label}`
      ).rejects.toThrow(expected);
      await expect(
        createMoveToWaitHandler(false, tcp)('j1'),
        `worker.wait ${label}`
      ).rejects.toThrow(expected);
      await expect(
        createMoveToWaitingChildrenHandler(false, tcp)('j1'),
        `worker.wc ${label}`
      ).rejects.toThrow(expected);
    }

    // Preserve explicit non-error false contracts
    const notActiveTcp = mockTcp((cmd) =>
      cmd.cmd === 'MoveToWaitingChildren'
        ? { ok: false, error: 'Job is not active' }
        : { ok: false, error: "Cannot move job from state 'completed' to waiting" }
    );
    expect(await mkProxy(notActiveTcp).moveToWait()).toBe(false);
    expect(await mkProxy(notActiveTcp).moveToWaitingChildren()).toBe(false);
    expect(await moveJobToWait(mkMoveCtx(notActiveTcp), 'j1')).toBe(false);
    expect(await moveJobToWaitingChildren(mkMoveCtx(notActiveTcp), 'j1')).toBe(false);

    // Real broker JOB_NOT_DELAYED_ERROR ('Job not found or not delayed') resolves false
    const notDelayedTcp = mockTcp(() => ({ ok: false, error: 'Job not found or not delayed' }));
    expect(await mkProxy(notDelayedTcp).moveToWait()).toBe(false);
    expect(await mkSimple(notDelayedTcp).moveToWait()).toBe(false);
    expect(await moveJobToWait(mkMoveCtx(notDelayedTcp), 'j1')).toBe(false);
    expect(await createMoveToWaitHandler(false, notDelayedTcp)('j1')).toBe(false);
  });

  test('job-proxy and worker dependency helpers throw on auth or bare { ok: false }', async () => {
    const authTcp = mockTcp(authDenied);
    await expect(computeDependencies('p1', 'q', authTcp)).rejects.toThrow(
      'Authentication required'
    );
    await expect(computeSimpleDependencies('p1', 'q', false, authTcp)).rejects.toThrow(
      'Authentication required'
    );

    const stateFailTcp = mockTcp((cmd) => {
      if (cmd.cmd === 'GetJob') return { ok: true, job: { childrenIds: ['c1'] } };
      return { ok: false, error: 'Authentication required' };
    });
    await expect(computeDependencies('p1', 'q', stateFailTcp)).rejects.toThrow(
      'Authentication required'
    );
    await expect(computeSimpleDependencies('p1', 'q', false, stateFailTcp)).rejects.toThrow(
      'Authentication required'
    );

    const resultFailTcp = mockTcp((cmd) => {
      if (cmd.cmd === 'GetJob') return { ok: true, job: { childrenIds: ['c1'] } };
      if (cmd.cmd === 'GetState') return { ok: true, state: 'completed' };
      return { ok: false };
    });
    await expect(computeDependencies('p1', 'q', resultFailTcp)).rejects.toThrow('GetResult failed');
    await expect(computeSimpleDependencies('p1', 'q', false, resultFailTcp)).rejects.toThrow(
      'GetResult failed'
    );

    const workerDepHandler = createGetDependenciesHandler(false, stateFailTcp, {
      queue: 'q',
      childrenIds: ['c1'],
    } as unknown as InternalJob);
    await expect(workerDepHandler('p1')).rejects.toThrow('Authentication required');

    // Explicit Job not found on GetJob still resolves empty
    const notFoundTcp = mockTcp(() => ({ ok: false, error: 'Job not found' }));
    expect(await computeDependencies('missing', 'q', notFoundTcp)).toEqual({
      processed: {},
      unprocessed: [],
    });
  });
});

describe('Item #5: ackOutcome rejects when !embedded && !tcp', () => {
  test('executeAckBatchRequest rejects with ConnectionClosedError when tcp is null', async () => {
    const pending = [{ id: 'j1', result: 'ok', resolve: () => {}, reject: () => {} }];
    await expect(executeAckBatchRequest(pending, false, null)).rejects.toBeInstanceOf(
      ConnectionClosedError
    );
  });

  test('sendSingleAckWithRetry rejects ack with ConnectionClosedError when getTcp() returns null', async () => {
    const outcomes: Array<{ kind: 'resolve' | 'reject'; value: unknown }> = [];
    const fatal = await sendSingleAckWithRetry(
      {
        id: 'j1',
        result: 'ok',
        resolve: (value) => {
          outcomes.push({ kind: 'resolve', value });
        },
        reject: (err) => {
          outcomes.push({ kind: 'reject', value: err });
        },
      },
      {
        embedded: false,
        getTcp: () => null,
        maxRetries: 2,
        baseDelay: 5,
        maxRetryDelayMs: 20,
        isStopped: () => false,
        sleepRetry: async () => {},
      }
    );
    expect(fatal).toBeInstanceOf(ConnectionClosedError);
    expect(outcomes).toHaveLength(1);
    expect(outcomes[0].kind).toBe('reject');
    expect(outcomes[0].value).toBeInstanceOf(ConnectionClosedError);
  });

  test('AckBatcher rejects buffered ACK immediately when tcp is unset in TCP mode', async () => {
    const batcher = new AckBatcher({
      batchSize: 10,
      interval: 5_000,
      embedded: false,
      maxRetries: 3,
      retryDelayMs: 10,
    });
    const ackPromise = batcher.queue('j1', 'ok');
    await batcher.flush();
    await expect(ackPromise).rejects.toBeInstanceOf(ConnectionClosedError);
  });
});

describe('Items #6a & #6b: repeat date normalization and PUSHB ids validation', () => {
  test('#6a: buildPushPayload and buildBulkWireJob normalize Date and ISO startDate/endDate to epoch ms', () => {
    const start = new Date('2026-06-01T12:00:00.000Z');
    const endIso = '2026-06-02T12:00:00.000Z';
    const repeat = { every: 60_000, startDate: start, endDate: endIso };

    const push = buildPushPayload('q', 'job', { x: 1 }, { repeat });
    expect(push.repeat).toMatchObject({
      every: 60_000,
      startDate: start.getTime(),
      endDate: Date.parse(endIso),
    });

    const bulkItem = buildBulkWireJob('job', { x: 1 }, { repeat });
    expect(bulkItem.repeat).toMatchObject({
      every: 60_000,
      startDate: start.getTime(),
      endDate: Date.parse(endIso),
    });
  });

  test('#6b: addBulk throws protocol error when PUSHB response.ids is missing or length-mismatched', async () => {
    const jobs = [
      { name: 'a', data: { n: 1 } },
      { name: 'b', data: { n: 2 } },
    ];
    const makeCtx = (reply: Record<string, unknown>) =>
      ({
        name: 'bulk-q',
        embedded: false,
        tcp: mockTcp(() => reply),
        opts: {},
        getJobState: async () => 'waiting' as const,
        removeAsync: async () => {},
        retryJob: async () => {},
        getChildrenValues: async () => ({}),
      }) as unknown as Parameters<typeof addBulk>[0];

    await expect(addBulk(makeCtx({ ok: true }), jobs)).rejects.toThrow(/PUSHB|ids/i);
    await expect(addBulk(makeCtx({ ok: true, ids: ['only-1'] }), jobs)).rejects.toThrow(
      /PUSHB|ids/i
    );
    await expect(addBulk(makeCtx({ ok: true, ids: ['1', '2', '3'] }), jobs)).rejects.toThrow(
      /PUSHB|ids/i
    );
    await expect(addBulk(makeCtx({ ok: true, ids: 'bad' }), jobs)).rejects.toThrow(/PUSHB|ids/i);
  });
});

describe('Item #7: Worker.getNextJob forwards this.opts.group in embedded and TCP modes', () => {
  test('embedded mode (useLocks true and false) enforces group concurrency and affinity options', async () => {
    for (const useLocks of [true, false]) {
      const qName = `manual-group-emb-${String(useLocks)}`;
      const queue = new Queue(qName, { embedded: true });
      track(() => queue.close());
      await queue.obliterateAsync();

      const j1 = await queue.add('g1-first', { n: 1 }, { group: { id: 'tenant-a' } });
      await queue.add('g1-second', { n: 2 }, { group: { id: 'tenant-a' } });

      const worker = new Worker(qName, null, {
        embedded: true,
        autorun: false,
        useLocks,
        group: { concurrency: 1 },
      });
      track(() => worker.close(true));

      const first = await worker.getNextJob();
      expect(String(first?.id)).toBe(j1.id);
      // With group.concurrency: 1 forwarded, the second job in the same group must be held back
      const second = await worker.getNextJob();
      expect(second).toBeUndefined();
    }
  });

  test('TCP mode forwards group option in PULL command', async () => {
    const broker = startCustomBroker((cmd) =>
      cmd.cmd === 'PULL' ? { ok: true, job: null } : { ok: true }
    );
    const worker = new Worker('manual-group-tcp', null, {
      embedded: false,
      autorun: false,
      skipStalledCheck: true,
      group: { concurrency: 2, limit: { max: 5, duration: 1_000 } },
      connection: { host: '127.0.0.1', port: broker.port, pingInterval: 0 },
    });
    track(() => worker.close(true));

    await worker.getNextJob();
    const pull = broker.commands.find((c) => c.cmd === 'PULL');
    expect(pull?.group).toEqual({ concurrency: 2, limit: { max: 5, duration: 1_000 } });
  });
});

describe('Item #14a: Broker-scoped DLQ and stall config caches', () => {
  test('same queue name on two distinct TCP brokers does not share DLQ or stall config cache', async () => {
    const brokerA = startCustomBroker(() => ({ ok: true }));
    const brokerB = startCustomBroker(() => ({ ok: true }));

    const queueA = new Queue('shared-orders', {
      embedded: false,
      connection: { host: '127.0.0.1', port: brokerA.port, pingInterval: 0 },
    });
    const queueB = new Queue('shared-orders', {
      embedded: false,
      connection: { host: '127.0.0.1', port: brokerB.port, pingInterval: 0 },
    });
    track(() => queueA.disconnect());
    track(() => queueB.disconnect());

    await queueA.setDlqConfigAsync({ maxEntries: 111, autoRetry: true });
    await queueA.setStallConfigAsync({ maxStalls: 7, stallInterval: 12_345 });

    expect(queueA.getDlqConfig()).toMatchObject({ maxEntries: 111, autoRetry: true });
    expect(queueB.getDlqConfig()).toEqual({});

    expect(queueA.getStallConfig()).toMatchObject({ maxStalls: 7, stallInterval: 12_345 });
    expect(queueB.getStallConfig().maxStalls).toBe(3);

    // Obliterating broker A must NOT evict broker B's cached config
    await queueB.setDlqConfigAsync({ maxEntries: 222 });
    await queueB.setStallConfigAsync({ maxStalls: 9 });
    await queueA.obliterateAsync();

    expect(queueA.getDlqConfig()).toEqual({});
    expect(queueB.getDlqConfig()).toMatchObject({ maxEntries: 222 });
    expect(queueB.getStallConfig().maxStalls).toBe(9);
  });
});
