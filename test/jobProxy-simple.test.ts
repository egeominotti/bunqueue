/**
 * Tests for src/client/queue/jobProxy.ts: createSimpleJob (embedded/read-only mode)
 * and edge cases shared with createJobProxy (TCP mode, test/jobProxy.test.ts).
 */
import { afterEach, describe, expect, test } from 'bun:test';
import { QueueManager } from '../src/application/queueManager';
import { FlowProducer, Queue, closeAllSharedPools, shutdownManager } from '../src/client';
import { getSharedManager } from '../src/client/manager';
import { createJobProxy, createSimpleJob } from '../src/client/queue/jobProxy';
import type { JobProxyContext, SimpleJobContext } from '../src/client/queue/types/job';
import { TcpConnectionPool } from '../src/client/tcpPool';
import { jobId } from '../src/domain/types/job';
import { createTcpServer, type TcpServer } from '../src/infrastructure/server/tcp';

const cleanups: Array<() => void | Promise<void>> = [];

function createDetachedContext(queueName = 'test-queue'): {
  queue: Queue<Record<string, unknown>>;
  ctx: SimpleJobContext;
} {
  const queue = new Queue<Record<string, unknown>>(queueName, { embedded: true });
  cleanups.push(() => queue.close());
  const ctx: SimpleJobContext = {
    queueName,
    getJobState: (id) => queue.getJobState(id),
    removeAsync: (id) => queue.removeAsync(id),
    retryJob: (id) => queue.retryJob(id),
    getChildrenValues: (id) => queue.getChildrenValues(id),
  };
  return { queue, ctx };
}

function createTcpProxyContext(queueName = 'test-queue'): {
  qm: QueueManager;
  server: TcpServer;
  pool: TcpConnectionPool;
  queue: Queue<Record<string, unknown>>;
  ctx: JobProxyContext;
} {
  const qm = new QueueManager();
  const server = createTcpServer(qm, { hostname: '127.0.0.1', port: 0 });
  const connection = {
    host: '127.0.0.1',
    port: server.server.port,
    poolSize: 1,
    pingInterval: 0,
  };
  const pool = new TcpConnectionPool(connection);
  const queue = new Queue<Record<string, unknown>>(queueName, {
    embedded: false,
    connection,
    autoBatch: { enabled: false },
  });
  cleanups.push(async () => {
    await queue.close();
    pool.close();
    server.stop();
    qm.shutdown();
  });
  const ctx: JobProxyContext = {
    queueName,
    tcp: pool,
    getJobState: (id) => queue.getJobState(id),
    removeAsync: (id) => queue.removeAsync(id),
    retryJob: (id) => queue.retryJob(id),
    getChildrenValues: (id) => queue.getChildrenValues(id),
  };
  return { qm, server, pool, queue, ctx };
}

afterEach(async () => {
  while (cleanups.length > 0) {
    await cleanups.pop()!();
  }
  closeAllSharedPools();
  shutdownManager();
});

describe('createSimpleJob', () => {
  test('sets core properties with explicit timestamp and defaults', () => {
    const { ctx } = createDetachedContext('emails');
    const job = createSimpleJob('s1', 'send', { to: 'a@b.com' }, 1700000000000, ctx);
    expect(job.id).toBe('s1');
    expect(job.name).toBe('send');
    expect(job.data).toEqual({ to: 'a@b.com' });
    expect(job.queueName).toBe('emails');
    expect(job.timestamp).toBe(1700000000000);
    expect(job.attemptsMade).toBe(0);
    expect(job.progress).toBe(0);
    expect(job.delay).toBe(0);
    expect(job.stalledCounter).toBe(0);
    expect(job.priority).toBe(0);
    expect(job.stacktrace).toBeNull();
    expect(job.opts).toEqual({});
    expect(job.attemptsStarted).toBe(0);
  });

  test('all mutation methods are no-ops when detached', async () => {
    const { ctx } = createDetachedContext();
    const job = createSimpleJob('s1', 'test', {}, 0, ctx);
    await expect(job.updateProgress(50)).resolves.toBeUndefined();
    await expect(job.log('hello')).resolves.toBeUndefined();
    await expect(job.updateData({ x: 1 })).resolves.toBeUndefined();
    await expect(job.promote()).resolves.toBeUndefined();
    await expect(job.changeDelay(5000)).resolves.toBeUndefined();
    await expect(job.changePriority({ priority: 5 })).resolves.toBeUndefined();
    expect(await job.extendLock('tok', 30000)).toBe(0);
    await expect(job.clearLogs()).resolves.toBeUndefined();
  });

  test('all move methods behave correctly without execution context', async () => {
    const { ctx } = createDetachedContext();
    const job = createSimpleJob('s1', 'test', {}, 0, ctx);
    expect(await job.moveToCompleted({ ok: true })).toBeNull();
    await expect(job.moveToFailed(new Error('x'))).resolves.toBeUndefined();
    expect(await job.moveToWait()).toBe(false);
    await expect(job.moveToDelayed(Date.now())).resolves.toBeUndefined();
    expect(await job.moveToWaitingChildren()).toBe(false);
    await expect(job.waitUntilFinished(null)).rejects.toThrow(/waitUntilFinished: no connection/);
  });

  test('state check methods delegate to context', async () => {
    const { queue, ctx } = createDetachedContext('simple-state-q');
    const added = await queue.add('test', { v: 1 });
    const pulled = await getSharedManager().pull('simple-state-q');
    expect(String(pulled?.id)).toBe(added.id);
    await getSharedManager().ack(pulled!.id, 'done');

    const job = createSimpleJob(added.id, 'test', {}, 0, ctx);
    expect(await job.getState()).toBe('completed');
    expect(await job.isCompleted()).toBe(true);
    expect(await job.isWaiting()).toBe(false);
    expect(await job.isActive()).toBe(false);
    expect(await job.isDelayed()).toBe(false);
    expect(await job.isFailed()).toBe(false);
    expect(await job.isWaitingChildren()).toBe(false);
  });

  test('context delegation: remove, retry, getChildrenValues', async () => {
    const { queue, ctx } = createDetachedContext('simple-delegate-q');
    const producer = new FlowProducer({ embedded: true });
    cleanups.push(() => producer.close());

    const toRemove = await queue.add('remove-me', { n: 1 });
    await createSimpleJob(toRemove.id, 'remove-me', {}, 0, ctx).remove();
    expect(await queue.getJobState(toRemove.id)).toBe('unknown');

    const toRetry = await queue.add('retry-me', { n: 2 }, { attempts: 1 });
    const pulled = await getSharedManager().pull('simple-delegate-q');
    expect(String(pulled?.id)).toBe(toRetry.id);
    await getSharedManager().fail(pulled!.id, 'boom');
    expect(await queue.getJobState(toRetry.id)).toBe('failed');
    await createSimpleJob(toRetry.id, 'retry-me', {}, 0, ctx).retry();
    expect(await queue.getJobState(toRetry.id)).toBe('waiting');

    const flow = await producer.add({
      name: 'parent',
      queueName: 'simple-delegate-q',
      data: {},
      children: [{ name: 'child', queueName: 'simple-child-q', data: {} }],
    });
    const childId = flow.children![0]!.job.id;
    const pulledChild = await getSharedManager().pull('simple-child-q');
    expect(String(pulledChild?.id)).toBe(childId);
    await getSharedManager().ack(jobId(childId), 'done');

    const parentJob = createSimpleJob(flow.job.id, 'parent', {}, 0, ctx);
    expect(await parentJob.getChildrenValues()).toEqual({
      [`simple-child-q:${childId}`]: 'done',
    });
  });

  test('serialization: toJSON and asJSON', () => {
    const { ctx } = createDetachedContext('billing');
    const job = createSimpleJob('s1', 'invoice', { amt: 100 }, 1700000000000, ctx);
    const json = job.toJSON();
    expect(json.id).toBe('s1');
    expect(json.name).toBe('invoice');
    expect(json.data).toEqual({ amt: 100 });
    expect(json.timestamp).toBe(1700000000000);
    expect(json.queueQualifiedName).toBe('bull:billing');
    const raw = job.asJSON();
    expect(raw.data).toBe(JSON.stringify({ amt: 100 }));
    expect(raw.timestamp).toBe('1700000000000');
    expect(raw.opts).toBe('{}');
    expect(raw.progress).toBe('0');
    expect(raw.delay).toBe('0');
    expect(raw.attemptsMade).toBe('0');
    expect(raw.stacktrace).toBeNull();
  });

  test('detached dependency, child, discard, and dedup methods are safe', async () => {
    const { ctx } = createDetachedContext();
    const job = createSimpleJob('s1', 'test', {}, 0, ctx);
    expect(() => job.discard()).not.toThrow();
    expect(await job.getDependencies()).toEqual({ processed: {}, unprocessed: [] });
    expect(await job.getDependenciesCount()).toEqual({ processed: 0, unprocessed: 0 });
    expect(await job.getFailedChildrenValues()).toEqual({});
    expect(await job.removeChildDependency()).toBe(false);
    expect(await job.removeDeduplicationKey()).toBe(false);
    await expect(job.removeUnprocessedChildren()).resolves.toBeUndefined();
  });
});

describe('edge cases', () => {
  test('query proxies reflect lifecycle metadata in properties and serialization', () => {
    const { ctx } = createTcpProxyContext('metadata');
    const { ctx: simpleCtx } = createDetachedContext('metadata');
    const meta = {
      attemptsMade: 2,
      attemptsStarted: 2,
      progress: 45,
      stalledCounter: 1,
      processedOn: 1_700_000_000_100,
      finishedOn: 1_700_000_000_200,
    };
    const jobs = [
      createJobProxy('tcp-meta', 'task', {}, ctx, meta),
      createSimpleJob('simple-meta', 'task', {}, 1_700_000_000_000, {
        ...simpleCtx,
        meta,
      }),
    ];

    for (const job of jobs) {
      expect(job.attemptsMade).toBe(2);
      expect(job.attemptsStarted).toBe(2);
      expect(job.progress).toBe(45);
      expect(job.stalledCounter).toBe(1);
      expect(job.processedOn).toBe(1_700_000_000_100);
      expect(job.finishedOn).toBe(1_700_000_000_200);
      expect(job.toJSON()).toMatchObject({
        attemptsMade: 2,
        progress: 45,
        processedOn: 1_700_000_000_100,
        finishedOn: 1_700_000_000_200,
      });
      expect(job.asJSON()).toMatchObject({
        attemptsMade: '2',
        progress: '45',
        processedOn: '1700000000100',
        finishedOn: '1700000000200',
      });
    }
  });

  test('null data, undefined fields, nested data, empty id, zero timestamp', () => {
    const { ctx } = createTcpProxyContext();
    const nullJob = createJobProxy('e1', 'test', null, ctx);
    expect(nullJob.data).toBeNull();
    expect(nullJob.toJSON().data).toBeNull();
    expect(nullJob.asJSON().data).toBe('null');

    const { ctx: sCtx } = createDetachedContext();
    expect(createSimpleJob('e2', 'test', { a: undefined, b: 1 }, 0, sCtx).data).toEqual({
      a: undefined,
      b: 1,
    });

    const data = { nested: { deep: { array: [1, 2, 3] } } };
    expect(JSON.parse(createJobProxy('e3', 'test', data, ctx).asJSON().data)).toEqual(data);

    expect(createJobProxy('', 'test', {}, ctx).toJSON().id).toBe('');
    const sJob = createSimpleJob('e4', 'test', {}, 0, sCtx);
    expect(sJob.timestamp).toBe(0);
    expect(sJob.asJSON().timestamp).toBe('0');
  });
});
