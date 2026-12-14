/**
 * Wave 8B RED -> GREEN regressions: Queue, Worker, and ACK correctness & error propagation.
 * - Item #2: Worker Heartbeat (`execution.ts`) & JobHeartbeat/JobHeartbeatB (`workerHeartbeat.ts`)
 * - Item #3: Resolved/clamped `this.opts.batchSize` passed to `AckBatcher` (`state.ts`)
 * - Item #4: Broker `{ ok: false }` error propagation across Queue, Worker, and Job proxies
 * - Item #5: `ackOutcome.ts` rejects with `ConnectionClosedError` when `!embedded && !tcp`
 * - Item #6a/6b: `buildPushPayload`/`buildBulkWireJob` repeat date normalization & `PUSHB` ids validation
 * - Item #7: `Worker.getNextJob()` forwards `this.opts.group` in embedded and TCP modes
 * - Item #14a: Broker-scoped DLQ and stall config caches (`dlq.ts`, `stall.ts`, `control.ts`)
 *
 * Zero-mock implementation: every TCP path runs against REAL QueueManager + REAL createTcpServer
 * + REAL TcpConnectionPool (using RealTcpFaultProxy solely for wire-level fault injection).
 */

import { EventEmitter } from 'node:events';
import { afterEach, describe, expect, test } from 'bun:test';
import { QueueManager } from '../src/application/queueManager';
import { ConnectionClosedError, FlowProducer, Queue, Worker, shutdownManager } from '../src/client';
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
import { createTcpServer, type TcpServer } from '../src/infrastructure/server/tcp';
import { RealTcpFaultProxy, type ProxyAction } from './support/real-tcp-fault-proxy';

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

interface RealBrokerFixture {
  qm: QueueManager;
  server: TcpServer;
  proxy: RealTcpFaultProxy;
  pool: TcpConnectionPool;
  port: number;
}

function startBrokerFixture(
  opts: {
    authTokens?: string[];
    onRequest?: (cmd: string, payload: Record<string, unknown>) => ProxyAction;
  } = {}
): RealBrokerFixture {
  const qm = new QueueManager();
  const server = createTcpServer(qm, {
    hostname: '127.0.0.1',
    port: 0,
    ...(opts.authTokens ? { authTokens: opts.authTokens } : {}),
  });
  const proxy = new RealTcpFaultProxy({
    upstreamPort: server.server.port,
    onRequest: opts.onRequest ? (cmd, payload) => opts.onRequest!(cmd, payload) : undefined,
  });
  const pool = new TcpConnectionPool({
    host: '127.0.0.1',
    port: proxy.port,
    poolSize: 1,
    pingInterval: 0,
  });
  track(() => {
    pool.close();
    proxy.stop();
    server.stop();
    qm.shutdown();
  });
  return { qm, server, proxy, pool, port: proxy.port };
}

describe('Item #2: Worker Heartbeat and JobHeartbeat ok !== true handling', () => {
  test('startWorkerHeartbeat emits worker-heartbeat error when broker replies { ok: false }', async () => {
    const broker = startBrokerFixture({
      onRequest: (cmd) =>
        cmd === 'Heartbeat' ? { reply: { ok: false, error: 'Worker not found' } } : 'forward',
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

    let mode: 'empty' | 'probe-empty' = 'empty';
    const broker = startBrokerFixture({
      onRequest: (cmd) => {
        if (mode === 'empty' && (cmd === 'JobHeartbeat' || cmd === 'JobHeartbeatB')) {
          return { reply: {} };
        }
        if (mode === 'probe-empty') {
          if (cmd === 'JobHeartbeatB') return { reply: { ok: true, data: { count: 1 } } };
          if (cmd === 'JobHeartbeat') return { reply: {} };
        }
        return 'forward';
      },
    });

    // Single JobHeartbeat returning malformed `{}` (no ok: true)
    await sendHeartbeat({
      pulledJobIds: new Set(['j1']),
      jobTokens: new Map([['j1', 't1']]),
      tcp: broker.pool,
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
      tcp: broker.pool,
      useLocks: true,
      emitter,
    } as HeartbeatDeps);
    expect(errors.length).toBe(2);
    expect(errors[1].message).toContain('JobHeartbeatB failed');

    // Legacy fallback probe returning malformed `{}` (no ok: true)
    mode = 'probe-empty';
    await sendHeartbeat({
      pulledJobIds: new Set(['j1', 'j2']),
      jobTokens: new Map([
        ['j1', 't1'],
        ['j2', 't2'],
      ]),
      tcp: broker.pool,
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
  function startAuthDeniedBroker(): RealBrokerFixture {
    // Real server with authTokens rejects unauthenticated commands with 'Not authenticated'
    return startBrokerFixture({ authTokens: ['required-secret'] });
  }

  function startBareFailureBroker(): RealBrokerFixture {
    return startBrokerFixture({
      onRequest: () => ({ reply: { ok: false } }),
    });
  }

  test('Worker.waitUntilReady throws when Ping returns { ok: false }', async () => {
    const broker = startAuthDeniedBroker();
    const worker = new Worker('ready-err-q', async () => 'ok', {
      embedded: false,
      autorun: false,
      skipStalledCheck: true,
      connection: { host: '127.0.0.1', port: broker.port, pingInterval: 0 },
    });
    track(() => worker.close(true));

    await expect(worker.waitUntilReady()).rejects.toThrow('Not authenticated');
  });

  test('deduplication operations throw broker error instead of TypeError on { ok: false }', async () => {
    const broker = startAuthDeniedBroker();
    const ctx = { name: 'q', embedded: false, tcp: broker.pool };
    await expect(getDeduplicationJobId(ctx, 'k1')).rejects.toThrow('Not authenticated');
    await expect(removeDeduplicationKey(ctx, 'k1')).rejects.toThrow('Not authenticated');
  });

  test('rateLimit operations throw broker error instead of TypeError or silent success', async () => {
    const broker = startAuthDeniedBroker();
    const ctx = { name: 'q', embedded: false, tcp: broker.pool };
    await expect(rateLimitOps.getGlobalConcurrency(ctx)).rejects.toThrow('Not authenticated');
    await expect(rateLimitOps.getGlobalRateLimit(ctx)).rejects.toThrow('Not authenticated');
    await expect(rateLimitOps.getRateLimitTtl(ctx)).rejects.toThrow('Not authenticated');
    await expect(rateLimitOps.isMaxed(ctx)).rejects.toThrow('Not authenticated');
    await expect(rateLimitOps.setGlobalConcurrencyAsync(ctx, 5)).rejects.toThrow(
      'Not authenticated'
    );
    await expect(rateLimitOps.removeGlobalConcurrencyAsync(ctx)).rejects.toThrow(
      'Not authenticated'
    );
    await expect(rateLimitOps.setGlobalRateLimitAsync(ctx, 10, 1000)).rejects.toThrow(
      'Not authenticated'
    );
    await expect(rateLimitOps.removeGlobalRateLimitAsync(ctx)).rejects.toThrow('Not authenticated');
    await expect(rateLimitOps.rateLimit(ctx, 5000)).rejects.toThrow('Not authenticated');
  });

  test('DLQ async operations throw on { ok: false } and setDlqConfigAsync preserves cache on error', async () => {
    const broker = startAuthDeniedBroker();
    const queue = new Queue('dlq-err-q', {
      embedded: false,
      connection: { host: '127.0.0.1', port: broker.port, poolSize: 1, pingInterval: 0 },
    });
    track(() => queue.close());
    const ctx = {
      name: 'dlq-err-q',
      embedded: false,
      tcp: broker.pool,
      getJobState: (id: string) => queue.getJobState(id),
      removeAsync: (id: string) => queue.removeAsync(id),
      retryJob: (id: string) => queue.retryJob(id),
      getChildrenValues: (id: string) => queue.getChildrenValues(id),
    };

    await expect(dlqOps.setDlqConfigAsync(ctx, { maxEntries: 777 })).rejects.toThrow(
      'Not authenticated'
    );
    expect(dlqOps.getDlqConfig(ctx)).toEqual({});

    await expect(dlqOps.getDlqConfigAsync(ctx)).rejects.toThrow('Not authenticated');
    await expect(dlqOps.getDlqAsync(ctx)).rejects.toThrow('Not authenticated');
    await expect(dlqOps.getDlqJobsAsync(ctx)).rejects.toThrow('Not authenticated');
    await expect(dlqOps.getDlqStatsAsync(ctx)).rejects.toThrow('Not authenticated');
    await expect(dlqOps.retryDlqAsync(ctx)).rejects.toThrow('Not authenticated');
    await expect(dlqOps.retryDlqByFilterAsync(ctx, { reason: 'unknown' })).rejects.toThrow(
      'Not authenticated'
    );
    await expect(dlqOps.purgeDlqAsync(ctx)).rejects.toThrow('Not authenticated');
    await expect(dlqOps.retryCompletedAsync(ctx)).rejects.toThrow('Not authenticated');
  });

  test('stall async operations throw on { ok: false } and setStallConfigAsync preserves cache on error', async () => {
    const broker = startAuthDeniedBroker();
    const ctx = { name: 'stall-err-q', embedded: false, tcp: broker.pool };

    await expect(stallOps.setStallConfigAsync(ctx, { maxStalls: 99 })).rejects.toThrow(
      'Not authenticated'
    );
    expect(stallOps.getStallConfig(ctx).maxStalls).toBe(3);

    await expect(stallOps.getStallConfigAsync(ctx)).rejects.toThrow('Not authenticated');
  });

  test('counts, queryTcpPages (page 1 & page 2), management, and workers throw on { ok: false }', async () => {
    const authBroker = startAuthDeniedBroker();
    const queue = new Queue('ops-err-q', {
      embedded: false,
      connection: { host: '127.0.0.1', port: authBroker.port, poolSize: 1, pingInterval: 0 },
    });
    track(() => queue.close());
    const ctx = {
      name: 'ops-err-q',
      embedded: false,
      tcp: authBroker.pool,
      getJobState: (id: string) => queue.getJobState(id),
      removeAsync: (id: string) => queue.removeAsync(id),
      retryJob: (id: string) => queue.retryJob(id),
      getChildrenValues: (id: string) => queue.getChildrenValues(id),
    };

    await expect(countOps.getJobCountsAsync(ctx)).rejects.toThrow('Not authenticated');
    await expect(countOps.countAsync(ctx)).rejects.toThrow('Not authenticated');
    await expect(countOps.getCountsPerPriorityAsync(ctx)).rejects.toThrow('Not authenticated');
    await expect(getJobsAsync(ctx)).rejects.toThrow('Not authenticated');

    // Page 2 failure during end: -1 pagination must also reject instead of returning []
    let pageCalls = 0;
    const compactPage1 = Array.from({ length: 1_000 }, (_, i) => ({
      id: `j${i}`,
      createdAt: 1,
    }));
    const pagedBroker = startBrokerFixture({
      onRequest: (cmd) => {
        if (cmd === 'GetJobs') {
          pageCalls++;
          if (pageCalls === 1) return { reply: { ok: true, jobs: compactPage1 } };
          return { reply: { ok: false, error: 'Database offline' } };
        }
        return 'forward';
      },
    });
    const pagedQueue = new Queue('ops-paged-q', {
      embedded: false,
      connection: { host: '127.0.0.1', port: pagedBroker.port, poolSize: 1, pingInterval: 0 },
    });
    track(() => pagedQueue.close());
    await expect(pagedQueue.getJobsAsync({ end: -1 })).rejects.toThrow('Database offline');

    await expect(mgmtOps.retryJobs(ctx, { state: 'failed' })).rejects.toThrow('Not authenticated');
    await expect(mgmtOps.retryJobs(ctx, { state: 'completed' })).rejects.toThrow(
      'Not authenticated'
    );
    await expect(mgmtOps.cleanAsync(ctx, 0, 10)).rejects.toThrow('Not authenticated');
    await expect(mgmtOps.promoteJobs(ctx)).rejects.toThrow('Not authenticated');
    await expect(getWorkers(ctx)).rejects.toThrow('Not authenticated');
  });

  test('scheduler: removeJobScheduler maps not-found to false, throws on auth/bare error; get* throw; upsert preserves null', async () => {
    // Real broker returns 'Cron job not found' for a missing scheduler
    const openBroker = startBrokerFixture();
    const openCtx = { name: 'sched-q', embedded: false, tcp: openBroker.pool };
    expect(await schedulerOps.removeJobScheduler(openCtx, 'missing')).toBe(false);

    const authBroker = startAuthDeniedBroker();
    const authCtx = { name: 'sched-q', embedded: false, tcp: authBroker.pool };
    await expect(schedulerOps.removeJobScheduler(authCtx, 's1')).rejects.toThrow(
      'Not authenticated'
    );
    await expect(schedulerOps.getJobScheduler(authCtx, 's1')).rejects.toThrow('Not authenticated');
    await expect(schedulerOps.getJobSchedulers(authCtx)).rejects.toThrow('Not authenticated');

    const bareBroker = startBareFailureBroker();
    const bareCtx = { name: 'sched-q', embedded: false, tcp: bareBroker.pool };
    await expect(schedulerOps.removeJobScheduler(bareCtx, 's1')).rejects.toThrow(
      'CronDelete failed'
    );
    // Preserve intentional 2.9.10 compat invariant on upsertJobScheduler:
    expect(await schedulerOps.upsertJobScheduler(authCtx, 's1', { every: 5_000 })).toBeNull();
  });

  test('manual.extendJobLocks throws on { ok: false }', async () => {
    const broker = startAuthDeniedBroker();
    const worker = new Worker('ext-locks-err', null, {
      embedded: false,
      autorun: false,
      skipStalledCheck: true,
      connection: { host: '127.0.0.1', port: broker.port, pingInterval: 0 },
    });
    track(() => worker.close(true));

    await expect(worker.extendJobLocks(['j1'], ['tok1'], 5_000)).rejects.toThrow(
      'Not authenticated'
    );
  });

  test('worker createGetStateHandler checks response.ok and maps processing/dlq states', async () => {
    const authBroker = startAuthDeniedBroker();
    const authHandler = createGetStateHandler(false, authBroker.pool);
    await expect(authHandler('j1')).rejects.toThrow('Not authenticated');

    const notFoundBroker = startBrokerFixture({
      onRequest: (cmd) =>
        cmd === 'GetState' ? { reply: { ok: false, error: 'Job not found' } } : 'forward',
    });
    expect(await createGetStateHandler(false, notFoundBroker.pool)('j1')).toBe('unknown');

    const realBroker = startBrokerFixture();
    const activeJob = await realBroker.qm.push('state-map-q', { data: { s: 'active' } });
    await realBroker.qm.pull('state-map-q');
    const failedJob = await realBroker.qm.push('state-map-q', {
      data: { s: 'failed' },
      maxAttempts: 1,
    });
    await realBroker.qm.pull('state-map-q');
    await realBroker.qm.fail(failedJob.id, 'boom');

    const realHandler = createGetStateHandler(false, realBroker.pool);
    expect(await realHandler(String(activeJob.id))).toBe('active');
    expect(await realHandler(String(failedJob.id))).toBe('failed');
  });

  test('job-proxy/tcp, job-proxy/simple, jobMove, and worker mutations throw on auth or bare { ok: false } while preserving not-active/not-found', async () => {
    const mkContexts = (broker: RealBrokerFixture) => {
      const queue = new Queue('q', {
        embedded: false,
        connection: { host: '127.0.0.1', port: broker.port, poolSize: 1, pingInterval: 0 },
      });
      track(() => queue.close());
      const tcp = broker.pool;
      const proxyJob = (id: string) =>
        createJobProxy(
          id,
          'task',
          {},
          {
            queueName: 'q',
            tcp,
            getJobState: (jid) => queue.getJobState(jid),
            removeAsync: (jid) => queue.removeAsync(jid),
            retryJob: (jid) => queue.retryJob(jid),
            getChildrenValues: (jid) => queue.getChildrenValues(jid),
          }
        );
      const simpleJob = (id: string) =>
        createSimpleJob(id, 'task', {}, 1, {
          queueName: 'q',
          embedded: false,
          tcp,
          getJobState: (jid) => queue.getJobState(jid),
          removeAsync: (jid) => queue.removeAsync(jid),
          retryJob: (jid) => queue.retryJob(jid),
          getChildrenValues: (jid) => queue.getChildrenValues(jid),
        });
      const moveCtx = {
        name: 'q',
        embedded: false,
        tcp,
        getJobState: (jid: string) => queue.getJobState(jid),
        getJobDependencies: (jid: string) => queue.getJobDependencies(jid),
      };
      return { tcp, proxyJob, simpleJob, moveCtx };
    };

    for (const [label, broker, expected] of [
      ['auth error', startAuthDeniedBroker(), 'Not authenticated'],
      ['bare ok:false', startBareFailureBroker(), /failed/i],
    ] as const) {
      const { tcp, proxyJob, simpleJob, moveCtx } = mkContexts(broker);
      await expect(proxyJob('j1').moveToWait(), `tcp.moveToWait ${label}`).rejects.toThrow(
        expected
      );
      await expect(
        proxyJob('j1').moveToWaitingChildren(),
        `tcp.moveToWaitingChildren ${label}`
      ).rejects.toThrow(expected);
      await expect(simpleJob('j1').moveToWait(), `simple.moveToWait ${label}`).rejects.toThrow(
        expected
      );
      await expect(
        simpleJob('j1').moveToWaitingChildren(),
        `simple.moveToWaitingChildren ${label}`
      ).rejects.toThrow(expected);
      await expect(moveJobToWait(moveCtx, 'j1'), `jobMove.wait ${label}`).rejects.toThrow(expected);
      await expect(moveJobToWaitingChildren(moveCtx, 'j1'), `jobMove.wc ${label}`).rejects.toThrow(
        expected
      );
      await expect(
        createMoveToWaitHandler(false, tcp)('j1'),
        `worker.wait ${label}`
      ).rejects.toThrow(expected);
      await expect(
        createMoveToWaitingChildrenHandler(false, tcp)('j1'),
        `worker.wc ${label}`
      ).rejects.toThrow(expected);
    }

    // Real completed job on real broker preserves explicit non-error false contracts
    const realBroker = startBrokerFixture();
    const completed = await realBroker.qm.push('q', { data: { done: true } });
    await realBroker.qm.pull('q');
    await realBroker.qm.ack(completed.id, 'ok');
    const cid = String(completed.id);
    const { proxyJob, moveCtx } = mkContexts(realBroker);

    expect(await proxyJob(cid).moveToWait()).toBe(false);
    expect(await proxyJob(cid).moveToWaitingChildren()).toBe(false);
    expect(await moveJobToWait(moveCtx, cid)).toBe(false);
    expect(await moveJobToWaitingChildren(moveCtx, cid)).toBe(false);

    // Wire-injected JOB_NOT_DELAYED_ERROR ('Job not found or not delayed') resolves false
    const notDelayedBroker = startBrokerFixture({
      onRequest: (cmd) =>
        cmd === 'MoveToWait'
          ? { reply: { ok: false, error: 'Job not found or not delayed' } }
          : 'forward',
    });
    const nd = mkContexts(notDelayedBroker);
    expect(await nd.proxyJob('j1').moveToWait()).toBe(false);
    expect(await nd.simpleJob('j1').moveToWait()).toBe(false);
    expect(await moveJobToWait(nd.moveCtx, 'j1')).toBe(false);
    expect(await createMoveToWaitHandler(false, nd.tcp)('j1')).toBe(false);
  });

  test('job-proxy and worker dependency helpers throw on auth or bare { ok: false }', async () => {
    const authBroker = startAuthDeniedBroker();
    await expect(computeDependencies('p1', 'q', authBroker.pool)).rejects.toThrow(
      'Not authenticated'
    );
    await expect(computeSimpleDependencies('p1', 'q', false, authBroker.pool)).rejects.toThrow(
      'Not authenticated'
    );

    // Real parent + child flow on real broker; proxy injects auth error on GetState
    let failGetState = false;
    let failGetResult = false;
    const flowBroker = startBrokerFixture({
      onRequest: (cmd) => {
        if (failGetState && cmd === 'GetState') {
          return { reply: { ok: false, error: 'Not authenticated' } };
        }
        if (failGetResult && cmd === 'GetResult') {
          return { reply: { ok: false } };
        }
        return 'forward';
      },
    });
    const producer = new FlowProducer({
      embedded: false,
      connection: { host: '127.0.0.1', port: flowBroker.port, poolSize: 1, pingInterval: 0 },
    });
    track(() => producer.close());
    const flow = await producer.add({
      name: 'parent',
      queueName: 'q',
      data: {},
      children: [{ name: 'child', queueName: 'q', data: {} }],
    });
    const parentId = flow.job.id;
    const childId = flow.children![0]!.job.id;
    const parentInternal = (await flowBroker.qm.getJob(flow.job.id as never))!;

    failGetState = true;
    await expect(computeDependencies(parentId, 'q', flowBroker.pool)).rejects.toThrow(
      'Not authenticated'
    );
    await expect(computeSimpleDependencies(parentId, 'q', false, flowBroker.pool)).rejects.toThrow(
      'Not authenticated'
    );

    const workerDepHandler = createGetDependenciesHandler(false, flowBroker.pool, parentInternal);
    await expect(workerDepHandler(parentId)).rejects.toThrow('Not authenticated');

    // Complete real child, then inject bare { ok: false } on GetResult
    failGetState = false;
    const pulledChild = await flowBroker.qm.pull('q');
    expect(String(pulledChild?.id)).toBe(childId);
    await flowBroker.qm.ack(pulledChild!.id, { answer: 1 });

    failGetResult = true;
    await expect(computeDependencies(parentId, 'q', flowBroker.pool)).rejects.toThrow(
      'GetResult failed'
    );
    await expect(computeSimpleDependencies(parentId, 'q', false, flowBroker.pool)).rejects.toThrow(
      'GetResult failed'
    );

    // Real missing parent on real broker resolves empty
    failGetResult = false;
    expect(await computeDependencies('missing', 'q', flowBroker.pool)).toEqual({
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
    let reply: Record<string, unknown> = { ok: true };
    const broker = startBrokerFixture({
      onRequest: (cmd) => (cmd === 'PUSHB' ? { reply } : 'forward'),
    });
    const queue = new Queue('bulk-q', {
      embedded: false,
      connection: { host: '127.0.0.1', port: broker.port, poolSize: 1, pingInterval: 0 },
    });
    track(() => queue.close());
    const ctx = {
      name: 'bulk-q',
      embedded: false,
      tcp: broker.pool,
      opts: {},
      getJobState: (id: string) => queue.getJobState(id),
      removeAsync: (id: string) => queue.removeAsync(id),
      retryJob: (id: string) => queue.retryJob(id),
      getChildrenValues: (id: string) => queue.getChildrenValues(id),
    } as unknown as Parameters<typeof addBulk>[0];

    for (const badReply of [
      { ok: true },
      { ok: true, ids: ['only-1'] },
      { ok: true, ids: ['1', '2', '3'] },
      { ok: true, ids: 'bad' },
    ]) {
      reply = badReply;
      await expect(addBulk(ctx, jobs)).rejects.toThrow(/PUSHB|ids/i);
    }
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
    const broker = startBrokerFixture();
    const worker = new Worker('manual-group-tcp', null, {
      embedded: false,
      autorun: false,
      skipStalledCheck: true,
      group: { concurrency: 2, limit: { max: 5, duration: 1_000 } },
      connection: { host: '127.0.0.1', port: broker.port, pingInterval: 0 },
    });
    track(() => worker.close(true));

    await worker.getNextJob();
    const pull = broker.proxy.commands.find((c) => c.cmd === 'PULL')?.payload;
    expect(pull?.group).toEqual({ concurrency: 2, limit: { max: 5, duration: 1_000 } });
  });
});

describe('Item #14a: Broker-scoped DLQ and stall config caches', () => {
  test('same queue name on two distinct TCP brokers does not share DLQ or stall config cache', async () => {
    const qmA = new QueueManager();
    const serverA = createTcpServer(qmA, { hostname: '127.0.0.1', port: 0 });
    const qmB = new QueueManager();
    const serverB = createTcpServer(qmB, { hostname: '127.0.0.1', port: 0 });
    track(() => {
      serverA.stop();
      qmA.shutdown();
      serverB.stop();
      qmB.shutdown();
    });

    const queueA = new Queue('shared-orders', {
      embedded: false,
      connection: { host: '127.0.0.1', port: serverA.server.port, pingInterval: 0 },
    });
    const queueB = new Queue('shared-orders', {
      embedded: false,
      connection: { host: '127.0.0.1', port: serverB.server.port, pingInterval: 0 },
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
