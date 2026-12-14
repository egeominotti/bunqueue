/**
 * Tests for src/client/queue/jobProxy.ts: createJobProxy (TCP mode).
 * createSimpleJob (embedded/read-only mode) and edge cases: test/jobProxy-simple.test.ts.
 */
import { afterEach, describe, expect, test } from 'bun:test';
import { QueueManager } from '../src/application/queueManager';
import { FlowProducer, Queue, closeAllSharedPools } from '../src/client';
import { createJobProxy } from '../src/client/queue/jobProxy';
import type { JobProxyContext } from '../src/client/queue/types/job';
import { TcpConnectionPool } from '../src/client/tcpPool';
import { jobId } from '../src/domain/types/job';
import { createTcpServer, type TcpServer } from '../src/infrastructure/server/tcp';
import { RealTcpFaultProxy } from './support/real-tcp-fault-proxy';

interface TcpFixture {
  qm: QueueManager;
  server: TcpServer;
  proxy: RealTcpFaultProxy;
  pool: TcpConnectionPool;
  queue: Queue<Record<string, unknown>>;
  ctx: JobProxyContext;
  close(): Promise<void>;
}

const fixtures: TcpFixture[] = [];

function startFixture(queueName = 'test-queue'): TcpFixture {
  const qm = new QueueManager();
  const server = createTcpServer(qm, { hostname: '127.0.0.1', port: 0 });
  const proxy = new RealTcpFaultProxy({ upstreamPort: server.server.port });
  const connection = { host: '127.0.0.1', port: proxy.port, poolSize: 1, pingInterval: 0 };
  const pool = new TcpConnectionPool(connection);
  const queue = new Queue<Record<string, unknown>>(queueName, {
    embedded: false,
    connection,
    autoBatch: { enabled: false },
  });
  const ctx: JobProxyContext = {
    queueName,
    tcp: pool,
    getJobState: (id) => queue.getJobState(id),
    removeAsync: (id) => queue.removeAsync(id),
    retryJob: (id) => queue.retryJob(id),
    getChildrenValues: (id) => queue.getChildrenValues(id),
  };
  const fixture: TcpFixture = {
    qm,
    server,
    proxy,
    pool,
    queue,
    ctx,
    async close() {
      await queue.close();
      pool.close();
      proxy.stop();
      server.stop();
      qm.shutdown();
    },
  };
  fixtures.push(fixture);
  return fixture;
}

afterEach(async () => {
  while (fixtures.length > 0) {
    await fixtures.pop()!.close();
  }
  closeAllSharedPools();
});

describe('createJobProxy', () => {
  test('sets core properties and BullMQ defaults', () => {
    const before = Date.now();
    const { ctx } = startFixture('emails');
    const job = createJobProxy('job-1', 'send-email', { to: 'a@b.com' }, ctx);
    expect(job.id).toBe('job-1');
    expect(job.name).toBe('send-email');
    expect(job.data).toEqual({ to: 'a@b.com' });
    expect(job.queueName).toBe('emails');
    expect(job.timestamp).toBeGreaterThanOrEqual(before);
    expect(job.attemptsMade).toBe(0);
    expect(job.progress).toBe(0);
    expect(job.delay).toBe(0);
    expect(job.processedOn).toBeUndefined();
    expect(job.finishedOn).toBeUndefined();
    expect(job.stacktrace).toBeNull();
    expect(job.stalledCounter).toBe(0);
    expect(job.priority).toBe(0);
    expect(job.parentKey).toBeUndefined();
    expect(job.opts).toEqual({});
    expect(job.token).toBeUndefined();
    expect(job.processedBy).toBeUndefined();
    expect(job.deduplicationId).toBeUndefined();
    expect(job.repeatJobKey).toBeUndefined();
    expect(job.attemptsStarted).toBe(0);
  });

  test('TCP mutation methods send correct commands and mutate real broker state', async () => {
    const { qm, proxy, ctx } = startFixture('mut-q');
    // Active job for Progress, AddLog, Update, ClearLogs
    const activeInternal = await qm.push('mut-q', { data: { old: true } });
    await qm.pull('mut-q');
    const activeId = String(activeInternal.id);

    // Delayed job for Promote, ChangeDelay, ChangePriority
    const delayedInternal = await qm.push('mut-q', { data: { delayed: true }, delay: 60_000 });
    const delayedId = String(delayedInternal.id);

    proxy.commands.length = 0;

    const activeJob = createJobProxy<{ old?: boolean; updated?: boolean }>(
      activeId,
      'task',
      { old: true },
      ctx
    );
    await activeJob.updateProgress(75, 'msg');
    expect(proxy.commands[0]?.payload).toMatchObject({
      cmd: 'Progress',
      id: activeId,
      progress: 75,
      message: 'msg',
    });
    expect(qm.getProgress(activeInternal.id)?.progress).toBe(75);

    await activeJob.log('step 1');
    expect(proxy.commands[1]?.payload).toMatchObject({
      cmd: 'AddLog',
      id: activeId,
      message: 'step 1',
    });
    expect(qm.getLogs(activeInternal.id).map((entry) => entry.message)).toEqual(['step 1']);

    await activeJob.updateData({ updated: true });
    expect(proxy.commands[2]?.payload).toMatchObject({
      cmd: 'Update',
      id: activeId,
      data: { updated: true },
    });
    expect((await qm.getJob(activeInternal.id))?.data).toEqual({ updated: true });

    await activeJob.clearLogs();
    expect(proxy.commands[3]?.payload).toMatchObject({ cmd: 'ClearLogs', id: activeId });
    expect(qm.getLogs(activeInternal.id)).toEqual([]);

    const delayedJob = createJobProxy(delayedId, 'task', { delayed: true }, ctx);
    await delayedJob.changeDelay(5000);
    expect(proxy.commands[4]?.payload).toMatchObject({
      cmd: 'ChangeDelay',
      id: delayedId,
      delay: 5000,
    });

    await delayedJob.promote();
    expect(proxy.commands[5]?.payload).toMatchObject({ cmd: 'Promote', id: delayedId });
    expect(await qm.getJobState(delayedInternal.id)).toBe('waiting');

    await delayedJob.changePriority({ priority: 10 });
    expect(proxy.commands[6]?.payload).toMatchObject({
      cmd: 'ChangePriority',
      id: delayedId,
      priority: 10,
    });
    expect((await qm.getJob(delayedInternal.id))?.priority).toBe(10);
  });

  test('extendLock returns duration on success, 0 on failure', async () => {
    const { qm, ctx } = startFixture('lock-q');
    const pushed = await qm.push('lock-q', { data: { n: 1 } });
    const pulled = await qm.pullWithLock('lock-q', 'worker-1', 0);
    expect(pulled.job?.id).toBe(pushed.id);
    expect(pulled.token).toBeTruthy();

    const job = createJobProxy(String(pushed.id), 'task', {}, ctx);
    expect(await job.extendLock(pulled.token!, 30_000)).toBe(30_000);
    expect(await job.extendLock('wrong-token', 30_000)).toBe(0);
  });

  test('move methods send correct commands and return expected values', async () => {
    const { qm, proxy, ctx } = startFixture('move-q');

    const jComplete = await qm.push('move-q', { data: { step: 'complete' } });
    await qm.pull('move-q');
    const jFail = await qm.push('move-q', { data: { step: 'fail' }, maxAttempts: 1 });
    await qm.pull('move-q');
    const jWait = await qm.push('move-q', { data: { step: 'wait' } });
    await qm.pull('move-q');
    const jDelay = await qm.push('move-q', { data: { step: 'delay' } });
    await qm.pull('move-q');
    const jChildren = await qm.push('move-q', { data: { step: 'wc' } });
    await qm.pull('move-q');
    const jPending = await qm.push('move-q', { data: { step: 'pending' } });

    proxy.commands.length = 0;

    const completeProxy = createJobProxy(String(jComplete.id), 'task', {}, ctx);
    expect(await completeProxy.moveToCompleted({ success: true })).toBeNull();
    expect(proxy.commands[0]?.payload).toMatchObject({
      cmd: 'ACK',
      id: String(jComplete.id),
      result: { success: true },
    });
    expect(await qm.getJobState(jComplete.id)).toBe('completed');

    const failProxy = createJobProxy(String(jFail.id), 'task', {}, ctx);
    await failProxy.moveToFailed(new Error('boom'));
    expect(proxy.commands[1]?.payload.cmd).toBe('FAIL');
    expect(proxy.commands[1]?.payload.id).toBe(String(jFail.id));
    expect(proxy.commands[1]?.payload.error).toBe('boom');
    expect(Array.isArray(proxy.commands[1]?.payload.stack)).toBe(true);
    expect(await qm.getJobState(jFail.id)).toBe('failed');

    const waitProxy = createJobProxy(String(jWait.id), 'task', {}, ctx);
    expect(await waitProxy.moveToWait()).toBe(true);
    expect(proxy.commands[2]?.payload).toMatchObject({
      cmd: 'MoveToWait',
      id: String(jWait.id),
    });
    expect(await qm.getJobState(jWait.id)).toBe('waiting');

    const delayProxy = createJobProxy(String(jDelay.id), 'task', {}, ctx);
    const ts = Date.now() + 5000;
    await delayProxy.moveToDelayed(ts);
    expect(proxy.commands[3]?.payload.cmd).toBe('MoveToDelayed');
    expect(proxy.commands[3]?.payload.id).toBe(String(jDelay.id));
    expect(proxy.commands[3]?.payload.delay as number).toBeGreaterThan(4000);
    expect(proxy.commands[3]?.payload.delay as number).toBeLessThanOrEqual(5000);
    expect(await qm.getJobState(jDelay.id)).toBe('delayed');

    const wcProxy = createJobProxy(String(jChildren.id), 'task', {}, ctx);
    expect(await wcProxy.moveToWaitingChildren()).toBe(true);
    expect(proxy.commands[4]?.payload).toMatchObject({
      cmd: 'MoveToWaitingChildren',
      id: String(jChildren.id),
    });
    expect(await qm.getJobState(jChildren.id)).toBe('waiting-children');

    const pendingProxy = createJobProxy(String(jPending.id), 'task', {}, ctx);
    await expect(pendingProxy.waitUntilFinished(null, 100)).rejects.toThrow(
      /waitUntilFinished timed out after 100ms/
    );
  });

  test('state check methods delegate correctly for all states', async () => {
    const { qm, ctx } = startFixture('state-q');

    const waitingJob = await qm.push('state-q', { data: { s: 'waiting' } });
    const delayedJob = await qm.push('state-q', { data: { s: 'delayed' }, delay: 60_000 });
    const activeJob = await qm.push('state-q', { data: { s: 'active' } });
    const completedJob = await qm.push('state-q', { data: { s: 'completed' } });
    const failedJob = await qm.push('state-q', { data: { s: 'failed' }, maxAttempts: 1 });
    const wcJob = await qm.push('state-q', { data: { s: 'wc' } });

    // Pull specific jobs into processing/terminal states in FIFO order:
    // waitingJob stays waiting if we push it after, so pull activeJob/completedJob/failedJob/wcJob
    await qm.pull('state-q'); // waitingJob pulled -> push a fresh waitingJob below
    await qm.ack(waitingJob.id, 'unused');
    await qm.pull('state-q'); // activeJob stays active
    await qm.pull('state-q'); // completedJob
    await qm.ack(completedJob.id, 'ok');
    await qm.pull('state-q'); // failedJob
    await qm.fail(failedJob.id, 'err');
    await qm.pull('state-q'); // wcJob
    await qm.moveToWaitingChildren(wcJob.id);
    const freshWaiting = await qm.push('state-q', { data: { s: 'waiting' } });

    const cases = [
      { id: String(freshWaiting.id), state: 'waiting' as const },
      { id: String(activeJob.id), state: 'active' as const },
      { id: String(delayedJob.id), state: 'delayed' as const },
      { id: String(completedJob.id), state: 'completed' as const },
      { id: String(failedJob.id), state: 'failed' as const },
      { id: String(wcJob.id), state: 'waiting-children' as const },
    ];

    for (const { id, state } of cases) {
      const job = createJobProxy(id, 'task', {}, ctx);
      expect(await job.getState()).toBe(state);
      expect(await job.isWaiting()).toBe(state === 'waiting');
      expect(await job.isActive()).toBe(state === 'active');
      expect(await job.isDelayed()).toBe(state === 'delayed');
      expect(await job.isCompleted()).toBe(state === 'completed');
      expect(await job.isFailed()).toBe(state === 'failed');
      expect(await job.isWaitingChildren()).toBe(state === 'waiting-children');
    }
  });

  test('context delegation: remove, retry, getChildrenValues', async () => {
    const { qm, proxy, ctx } = startFixture('delegate-q');
    const producer = new FlowProducer({
      embedded: false,
      connection: { host: '127.0.0.1', port: proxy.port, poolSize: 1, pingInterval: 0 },
    });
    try {
      const toRemove = await qm.push('delegate-q', { data: { r: 1 } });
      await createJobProxy(String(toRemove.id), 'task', {}, ctx).remove();
      expect(await qm.getJobState(toRemove.id)).toBe('unknown');

      const toRetry = await qm.push('delegate-q', { data: { r: 2 }, maxAttempts: 1 });
      await qm.pull('delegate-q');
      await qm.fail(toRetry.id, 'fail-once');
      expect(await qm.getJobState(toRetry.id)).toBe('failed');
      await createJobProxy(String(toRetry.id), 'task', {}, ctx).retry();
      expect(await qm.getJobState(toRetry.id)).toBe('waiting');

      const flow = await producer.add({
        name: 'parent',
        queueName: 'delegate-q',
        data: {},
        children: [{ name: 'child', queueName: 'delegate-child-q', data: {} }],
      });
      const childId = flow.children![0]!.job.id;
      const pulledChild = await qm.pull('delegate-child-q');
      expect(String(pulledChild?.id)).toBe(childId);
      await qm.ack(jobId(childId), 42);

      const parentProxy = createJobProxy(flow.job.id, 'parent', {}, ctx);
      expect(await parentProxy.getChildrenValues()).toEqual({
        [`delegate-child-q:${childId}`]: 42,
      });
    } finally {
      await producer.close();
    }
  });

  test('serialization: toJSON and asJSON', () => {
    const { ctx } = startFixture('my-queue');
    const job = createJobProxy('j1', 'send', { to: 'a@b.com' }, ctx);
    const json = job.toJSON();
    expect(json.id).toBe('j1');
    expect(json.name).toBe('send');
    expect(json.data).toEqual({ to: 'a@b.com' });
    expect(json.opts).toEqual({});
    expect(json.progress).toBe(0);
    expect(json.delay).toBe(0);
    expect(json.attemptsMade).toBe(0);
    expect(json.stacktrace).toBeNull();
    expect(json.queueQualifiedName).toBe('bull:my-queue');
    const raw = job.asJSON();
    expect(raw.id).toBe('j1');
    expect(raw.data).toBe(JSON.stringify({ to: 'a@b.com' }));
    expect(raw.opts).toBe('{}');
    expect(raw.progress).toBe('0');
    expect(raw.delay).toBe('0');
    expect(raw.attemptsMade).toBe('0');
    expect(raw.stacktrace).toBeNull();
    expect(typeof raw.timestamp).toBe('string');
  });

  test('dependency, child, discard, and dedup methods dispatch', async () => {
    const { qm, proxy, ctx } = startFixture('dep-q');
    const producer = new FlowProducer({
      embedded: false,
      connection: { host: '127.0.0.1', port: proxy.port, poolSize: 1, pingInterval: 0 },
    });
    try {
      const pushed = await qm.push('dep-q', {
        data: { k: 1 },
        uniqueKey: 'dedup-key-1',
      });
      const job = createJobProxy(String(pushed.id), 'task', {}, ctx);

      expect(await job.getDependencies()).toEqual({ processed: {}, unprocessed: [] });
      expect(await job.getDependenciesCount()).toEqual({ processed: 0, unprocessed: 0 });
      expect(await job.getFailedChildrenValues()).toEqual({});
      expect(await job.getIgnoredChildrenFailures()).toEqual({});
      await expect(job.removeChildDependency()).rejects.toThrow(/has no parent/);
      expect(await job.removeDeduplicationKey()).toBe(true);
      await expect(job.removeUnprocessedChildren()).resolves.toBeUndefined();
      expect(() => job.discard()).not.toThrow();

      // Real parent-child flow: removeChildDependency returns true on an actual child
      const flow = await producer.add({
        name: 'parent',
        queueName: 'dep-q',
        data: {},
        children: [{ name: 'child', queueName: 'dep-q', data: {} }],
      });
      const childJob = createJobProxy(flow.children![0]!.job.id, 'child', {}, ctx);
      expect(await childJob.removeChildDependency()).toBe(true);
      await Bun.sleep(20);
    } finally {
      await producer.close();
    }
  });
});
