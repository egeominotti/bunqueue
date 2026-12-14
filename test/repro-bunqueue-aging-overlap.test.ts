/**
 * Repro: priority aging started a tick on every interval even while the previous one
 * was still waiting on its job query or a priority update. With queries slower than the
 * interval (a short interval over a slow link), ticks piled up: each re-read the same
 * jobs and boosted them again, so a job gained several boosts per interval. At most one
 * tick may be in flight; a firing that finds one running is dropped, and dropped
 * firings must not burst once it settles. Driven on a real TCP broker + real Queue
 * through RealTcpFaultProxy with deterministic virtual time (test/shared-timers-support.ts).
 */
import { afterEach, expect, test } from 'bun:test';
import { QueueManager } from '../src/application/queueManager';
import { PriorityAger } from '../src/client/bunqueue/aging';
import { Queue } from '../src/client/queue/queue';
import { jobId } from '../src/domain/types/job';
import { createTcpServer } from '../src/infrastructure/server/tcp';
import { installFakeTimers, restoreTimers } from './shared-timers-support';
import { RealTcpFaultProxy, type ProxyAction } from './support/real-tcp-fault-proxy';

const realSetTimeout = globalThis.setTimeout;
const realNow = performance.now.bind(performance);
const realDateNow = Date.now.bind(Date);
const INTERVAL = 1_000;

const cleanups: Array<() => Promise<void> | void> = [];

afterEach(async () => {
  restoreTimers();
  while (cleanups.length > 0) await cleanups.pop()!();
});

async function until(
  check: () => boolean | Promise<boolean>,
  label: string,
  timeoutMs = 3_000
): Promise<void> {
  const deadline = realNow() + timeoutMs;
  while (!(await check())) {
    if (realNow() > deadline) throw new Error(`timed out waiting for ${label}`);
    await new Promise((resolve) => realSetTimeout(resolve, 2));
  }
}

async function realPause(ms: number): Promise<void> {
  await new Promise((resolve) => realSetTimeout(resolve, ms));
}

async function setupAgingRig(
  queueName: string,
  onRequest: (cmd: string, payload: Record<string, unknown>) => ProxyAction
) {
  const manager = new QueueManager();
  cleanups.push(() => manager.shutdown());
  const server = createTcpServer(manager, { hostname: '127.0.0.1', port: 0 });
  cleanups.push(() => server.stop());
  const proxy = new RealTcpFaultProxy({
    upstreamPort: server.server.port,
    onRequest: (cmd, payload) => onRequest(cmd, payload),
  });
  cleanups.push(() => proxy.stop());
  const queue = new Queue(queueName, {
    embedded: false,
    connection: {
      host: '127.0.0.1',
      port: proxy.port,
      poolSize: 1,
      pingInterval: 0,
      commandTimeout: Infinity,
    },
  });
  cleanups.push(() => queue.close());
  // Warm up TCP connection before installing fake timers.
  await queue.getWaitingAsync(0, 1);
  return { manager, queue, proxy };
}

test('a tick slower than the interval keeps the next ticks from starting, without a burst after', async () => {
  let warmup = true;
  let waitingQueries = 0;
  const { queue } = await setupAgingRig('aging-overlap-slow-query', (cmd, payload) => {
    if (!warmup && cmd === 'GetJobs' && payload.state === 'waiting') {
      waitingQueries++;
      if (waitingQueries === 1) return { delayMs: 3 * INTERVAL + 500 };
    }
    return 'forward';
  });
  warmup = false;

  const wall = realDateNow();
  const fake = installFakeTimers();
  fake.clock.wall = wall;
  const ager = new PriorityAger({ interval: INTERVAL }, queue);
  cleanups.push(() => ager.destroy());
  ager.start();

  fake.advance(INTERVAL);
  await until(() => waitingQueries === 1, 'first waiting query');

  fake.advance(3 * INTERVAL); // three firings while the first tick waits on its query
  await realPause(15);
  expect(waitingQueries).toBe(1);

  fake.advance(500); // release the delayed GetJobs query so tick 1 settles between two firings
  await realPause(25);
  fake.advance(499);
  await realPause(15);
  expect(waitingQueries).toBe(1); // dropped firings are not replayed

  fake.advance(1); // next firing on the interval starts tick 2
  await until(() => waitingQueries === 2, 'second waiting query on next interval');
});

test('a job is boosted once while its priority update is slower than the interval', async () => {
  let warmup = true;
  let waitingQueries = 0;
  let updates = 0;
  const { manager, queue } = await setupAgingRig('aging-overlap-slow-update', (cmd, payload) => {
    if (!warmup && cmd === 'GetJobs' && payload.state === 'waiting') {
      waitingQueries++;
    }
    if (!warmup && cmd === 'ChangePriority') {
      updates++;
      if (updates === 1) return { delayMs: 3 * INTERVAL + 500 };
    }
    return 'forward';
  });
  const job = await queue.add('old', {}, { priority: 1 });
  warmup = false;

  const wall = realDateNow();
  const fake = installFakeTimers();
  fake.clock.wall = wall;
  const ager = new PriorityAger({ interval: INTERVAL, minAge: 0 }, queue);
  cleanups.push(() => ager.destroy());
  ager.start();

  fake.advance(INTERVAL);
  await until(() => updates === 1, 'first ChangePriority request');
  expect(waitingQueries).toBe(1);

  for (let firing = 0; firing < 3; firing++) {
    fake.advance(INTERVAL);
    await realPause(10);
  }
  expect(updates).toBe(1); // one boost for the job, not one per firing
  expect(waitingQueries).toBe(1);

  fake.advance(500); // release the delayed ChangePriority
  await until(
    async () => (await manager.getJob(jobId(job.id)))?.priority === 2,
    'first priority boost to apply on broker'
  );
  await realPause(15);

  fake.advance(INTERVAL);
  await until(() => updates === 2, 'second ChangePriority request');
  await until(
    async () => (await manager.getJob(jobId(job.id)))?.priority === 3,
    'second priority boost to apply on broker'
  );
  expect(waitingQueries).toBe(2);
});

test('after destroy() and start(), a stale tick still in flight makes no change and blocks overlap', async () => {
  let warmup = true;
  let waitingQueries = 0;
  let updates = 0;
  const { manager, queue } = await setupAgingRig('aging-overlap-stale-tick', (cmd, payload) => {
    if (!warmup && cmd === 'GetJobs' && payload.state === 'waiting') {
      waitingQueries++;
      if (waitingQueries === 1) return { delayMs: INTERVAL + 500 };
    }
    if (!warmup && cmd === 'ChangePriority') {
      updates++;
    }
    return 'forward';
  });
  const job = await queue.add('old', {}, { priority: 1 });
  warmup = false;

  const wall = realDateNow();
  const fake = installFakeTimers();
  fake.clock.wall = wall;
  const ager = new PriorityAger({ interval: INTERVAL, minAge: 0 }, queue);
  cleanups.push(() => ager.destroy());
  ager.start();

  fake.advance(INTERVAL);
  await until(() => waitingQueries === 1, 'stale tick waiting query');

  ager.destroy();
  ager.start();
  fake.advance(INTERVAL); // stale tick has not settled: no second tick yet
  await realPause(15);
  expect(waitingQueries).toBe(1);

  fake.advance(500); // release the stale tick query; it returns without boosting anything
  await realPause(25);
  expect(updates).toBe(0);
  expect((await manager.getJob(jobId(job.id)))?.priority).toBe(1);

  fake.advance(500); // next firing on the restarted interval starts a fresh tick
  await until(() => waitingQueries === 2, 'fresh tick waiting query');
  await until(
    async () => (await manager.getJob(jobId(job.id)))?.priority === 2,
    'fresh tick priority boost'
  );
  expect(updates).toBe(1);
});
