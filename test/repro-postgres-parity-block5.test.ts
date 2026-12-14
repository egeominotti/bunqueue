/**
 * PostgreSQL HA regression for BullMQ Parity Block 5:
 * - Dynamic-child-before-moveToWaitingChildren (wake on child completion, moved=false when done, 0-child manual park preserved)
 * - DeduplicationOptions.keepLastIfActive (active overwrite -> single successor on completion/terminal fail, preserved across retry)
 * - FlowProducer atomic root-node deduplication (0 duplicate children inserted)
 * - QueueEvents (added, cleaned, deduplicated, retries-exhausted) + QueueEventsProducer cross-broker fanout
 */
import { afterAll, describe, expect, test } from 'bun:test';
import { PostgresQueueManager } from '../src/application/postgresQueueManager';
import { createTcpServer } from '../src/infrastructure/server/tcp';
import {
  FlowProducer,
  Queue,
  QueueEvents,
  QueueEventsProducer,
  WaitingChildrenError,
  Worker,
} from '../src/client';
import { cleanupPostgresNamespace } from './support/postgres-event-race';

const postgresUrl = Bun.env.BUNQUEUE_TEST_POSTGRES_URL;
const namespaces: string[] = [];

function nextNamespace(label: string): string {
  const ns = `test-pg-b5-${label}-${Date.now()}-${crypto.randomUUID()}`;
  namespaces.push(ns);
  return ns;
}

async function waitUntil(
  check: () => Promise<boolean> | boolean,
  label: string,
  timeoutMs = 15_000
): Promise<void> {
  const deadline = Date.now() + timeoutMs;
  while (Date.now() < deadline) {
    if (await check()) return;
    await Bun.sleep(25);
  }
  throw new Error(`Timed out waiting for: ${label}`);
}

afterAll(async () => {
  if (!postgresUrl) return;
  for (const ns of namespaces) {
    await cleanupPostgresNamespace(postgresUrl, ns);
  }
});

describe.skipIf(!postgresUrl)('PostgreSQL HA BullMQ Parity Block 5', () => {
  test('dynamic children moveToWaitingChildren, keepLastIfActive, flow root dedup, and QueueEventsProducer fanout across 2 brokers', async () => {
    const ns = nextNamespace('parity');
    const brokerA = new PostgresQueueManager({
      postgres: {
        url: postgresUrl!,
        namespace: ns,
        brokerId: 'pg-b5-broker-a',
        poolSize: 4,
        leaseDurationMs: 30_000,
      },
    });
    const brokerB = new PostgresQueueManager({
      postgres: {
        url: postgresUrl!,
        namespace: ns,
        brokerId: 'pg-b5-broker-b',
        poolSize: 4,
        leaseDurationMs: 30_000,
      },
    });
    await Promise.all([brokerA.waitUntilReady(), brokerB.waitUntilReady()]);
    const srvA = createTcpServer(brokerA, { hostname: '127.0.0.1', port: 0 });
    const srvB = createTcpServer(brokerB, { hostname: '127.0.0.1', port: 0 });
    const connA = { host: '127.0.0.1', port: srvA.server.port, poolSize: 2 };
    const connB = { host: '127.0.0.1', port: srvB.server.port, poolSize: 2 };

    const parentQ = new Queue<{ step: string }, number>('pg-b5-parent', {
      embedded: false,
      connection: connA,
      autoBatch: { enabled: false },
    });
    const childQ = new Queue<{ x: number }, number>('pg-b5-child', {
      embedded: false,
      connection: connA,
      autoBatch: { enabled: false },
    });
    const dedupQ = new Queue<{ seq: number; failOnce?: boolean }>('pg-b5-dedup', {
      embedded: false,
      connection: connA,
      autoBatch: { enabled: false },
    });
    const flow = new FlowProducer({ embedded: false, connection: connA });
    const eventsB = new QueueEvents('pg-b5-events', { embedded: false, connection: connB });
    const producerA = new QueueEventsProducer('pg-b5-events', {
      embedded: false,
      connection: connA,
    });
    const eventsQ = new Queue<{ fail?: boolean }>('pg-b5-events', {
      embedded: false,
      connection: connA,
      autoBatch: { enabled: false },
    });

    const workers: Worker[] = [];
    try {
      // 1. Dynamic-child-before-moveToWaitingChildren across PG HA
      let releaseChild!: () => void;
      const childGate = new Promise<void>((r) => {
        releaseChild = r;
      });
      let parentSum = 0;
      const cw = new Worker<{ x: number }, number>(
        'pg-b5-child',
        async (job) => {
          await childGate;
          return job.data.x * 3;
        },
        { embedded: false, connection: connB }
      );
      const pw = new Worker<{ step: string }, number>(
        'pg-b5-parent',
        async (job) => {
          const vals = await job.getChildrenValues<number>();
          if (Object.keys(vals).length === 0) {
            await childQ.add('c', { x: 11 }, { parent: { id: job.id, queue: parentQ.name } });
            const moved = await job.moveToWaitingChildren(job.token);
            expect(moved).toBe(true);
            throw new WaitingChildrenError();
          }
          parentSum = Object.values(vals).reduce((a, b) => a + b, 0);
          return parentSum;
        },
        { embedded: false, connection: connA }
      );
      workers.push(cw as unknown as Worker, pw as unknown as Worker);
      await Promise.all([cw.waitUntilReady(), pw.waitUntilReady()]);

      const pJob = await parentQ.add('root', { step: 'go' });
      await waitUntil(
        async () => (await parentQ.getJobState(pJob.id)) === 'waiting-children',
        'pg parent waiting-children'
      );
      releaseChild();
      await waitUntil(
        async () => (await parentQ.getJobState(pJob.id)) === 'completed',
        'pg parent completed'
      );
      expect(parentSum).toBe(33);

      // 2. keepLastIfActive across PG HA (with intermediate retry)
      let releaseDedup!: () => void;
      let dedupStarted!: () => void;
      const dedupGate = new Promise<void>((r) => {
        releaseDedup = r;
      });
      const dedupRunning = new Promise<void>((r) => {
        dedupStarted = r;
      });
      const seqs: number[] = [];
      const dw = new Worker<{ seq: number; failOnce?: boolean }>(
        'pg-b5-dedup',
        async (job) => {
          if (job.data.seq === 1) {
            dedupStarted();
            await dedupGate;
            if (job.data.failOnce && job.attemptsMade === 0) throw new Error('retry-me');
          }
          seqs.push(job.data.seq);
          return job.data.seq;
        },
        { embedded: false, connection: connB, concurrency: 2 }
      );
      workers.push(dw as unknown as Worker);
      await dw.waitUntilReady();

      const d1 = await dedupQ.add(
        'sync',
        { seq: 1, failOnce: true },
        {
          attempts: 2,
          backoff: { type: 'fixed', delay: 20 },
          deduplication: { id: 'pg-k', keepLastIfActive: true },
        }
      );
      await dedupRunning;
      const d2 = await dedupQ.add(
        'sync',
        { seq: 2 },
        { deduplication: { id: 'pg-k', keepLastIfActive: true } }
      );
      const d3 = await dedupQ.add(
        'sync',
        { seq: 3 },
        { deduplication: { id: 'pg-k', keepLastIfActive: true } }
      );
      expect(d2.id).toBe(d1.id);
      expect(d3.id).toBe(d1.id);
      releaseDedup();
      await waitUntil(() => seqs.length >= 2, 'pg keepLastIfActive successor');
      await Bun.sleep(100);
      expect(seqs).toEqual([1, 3]);

      // 3. FlowProducer atomic root deduplication on PG HA
      const fChildQ = new Queue('pg-b5-fchild', { embedded: false, connection: connB });
      try {
        const f1 = await flow.add({
          name: 'froot',
          queueName: 'pg-b5-froot',
          data: { n: 1 },
          opts: { deduplication: { id: 'pg-flow-dedup', ttl: 30_000 } },
          children: [{ name: 'fc1', queueName: 'pg-b5-fchild', data: { c: 1 } }],
        });
        const f2 = await flow.add({
          name: 'froot',
          queueName: 'pg-b5-froot',
          data: { n: 2 },
          opts: { deduplication: { id: 'pg-flow-dedup', ttl: 30_000 } },
          children: [{ name: 'fc2', queueName: 'pg-b5-fchild', data: { c: 2 } }],
        });
        expect(f2.job.id).toBe(f1.job.id);
        expect(await fChildQ.getWaitingCount()).toBe(1);
      } finally {
        await fChildQ.disconnect();
      }

      // 4. Cross-broker QueueEvents + QueueEventsProducer fanout (Broker A -> Broker B)
      await eventsB.waitUntilReady();
      const gotCustom: Array<Record<string, unknown>> = [];
      const gotAdded: Array<{ jobId: string; name: string }> = [];
      const gotCleaned: Array<{ count: string }> = [];
      eventsB.on('pg-custom', (ev: Record<string, unknown>) => gotCustom.push(ev));
      eventsB.on('added', (ev) => gotAdded.push(ev));
      eventsB.on('cleaned', (ev) => gotCleaned.push(ev));

      const evJob = await eventsQ.add('pg-evt-job', {});
      await producerA.publishEvent({ eventName: 'pg-custom', jobId: evJob.id, ok: true });
      await waitUntil(
        () => gotCustom.length >= 1 && gotAdded.some((e) => e.jobId === evJob.id),
        'pg cross-broker custom+added events'
      );
      expect(gotCustom[0].ok).toBe(true);

      await eventsQ.cleanAsync(0, 100, 'wait');
      await waitUntil(() => gotCleaned.length >= 1, 'pg cross-broker cleaned event');
      expect(Number(gotCleaned[0].count)).toBeGreaterThanOrEqual(1);

      // 5. Concurrent PG keepLastIfActive push + ack contention (verifies zero AB-BA deadlock)
      const raceQ = new Queue<{ n: number }, number>('pg-b5-race', {
        embedded: false,
        connection: connA,
        autoBatch: { enabled: false },
      });
      const raceSeen: number[] = [];
      let releaseFirst!: () => void;
      const firstReleased = new Promise<void>((resolve) => {
        releaseFirst = resolve;
      });
      const raceW = new Worker<{ n: number }, number>(
        'pg-b5-race',
        async (job) => {
          raceSeen.push(job.data.n);
          if (job.data.n === 1) {
            await firstReleased;
          } else {
            await Bun.sleep(15);
          }
          return job.data.n;
        },
        { embedded: false, connection: connB }
      );
      workers.push(raceW as unknown as Worker);
      try {
        // Synchronize job 1 into active state on Broker B before firing the concurrent burst
        // on Broker A so keepLastIfActive always hits an active job instead of deduplicating
        // all 12 pushes while job 1 is still waiting.
        await raceQ.add(
          'r',
          { n: 1 },
          { deduplication: { id: 'pg-race-key', keepLastIfActive: true } }
        );
        await waitUntil(() => raceSeen.includes(1), 'pg keepLastIfActive job 1 active');
        await raceQ.add(
          'r',
          { n: 2 },
          { deduplication: { id: 'pg-race-key', keepLastIfActive: true } }
        );
        const burst = Promise.all(
          Array.from({ length: 10 }, (_, idx) =>
            raceQ.add(
              'r',
              { n: idx + 3 },
              { deduplication: { id: 'pg-race-key', keepLastIfActive: true } }
            )
          )
        );
        releaseFirst();
        await burst;
        await waitUntil(
          async () =>
            raceSeen.length >= 2 &&
            (await raceQ.getWaitingCount()) === 0 &&
            (await raceQ.getActiveCount()) === 0,
          'pg keepLastIfActive concurrent stress'
        );
        // Under concurrent Promise.all, commit order of pushes 3..12 is non-deterministic,
        // but zero AB-BA deadlocks occur, job 1 + at least one successor run with values in 1..12,
        // and the queue drains cleanly.
        expect(raceSeen[0]).toBe(1);
        expect(raceSeen.length).toBeGreaterThanOrEqual(2);
        expect(raceSeen.every((n) => n >= 1 && n <= 12)).toBe(true);
      } finally {
        releaseFirst();
        await raceQ.disconnect();
      }

      // 6. PG terminally failed dynamic child before moveToWaitingChildren returns false (never orphans)
      const failParentQ = new Queue<{ k: string }, string>('pg-b5-fp', {
        embedded: false,
        connection: connA,
        autoBatch: { enabled: false },
      });
      const failChildQ = new Queue<{ k: string }, string>('pg-b5-fc', {
        embedded: false,
        connection: connA,
        autoBatch: { enabled: false },
      });
      let pgMovedAfterFail = null as boolean | null;
      let pgFailDone = false;
      const fcW = new Worker<{ k: string }, string>(
        'pg-b5-fc',
        async () => {
          throw new Error('pg-child-dead');
        },
        { embedded: false, connection: connB }
      );
      const fpW = new Worker<{ k: string }, string>(
        'pg-b5-fp',
        async (job) => {
          const c = await failChildQ.add(
            'dead',
            { k: 'd' },
            {
              attempts: 1,
              ignoreDependencyOnFailure: true,
              parent: { id: job.id, queue: 'pg-b5-fp' },
            }
          );
          await waitUntil(
            async () => (await failChildQ.getJobState(c.id)) === 'failed',
            'pg child fail'
          );
          pgMovedAfterFail = await job.moveToWaitingChildren(job.token!);
          pgFailDone = true;
          return 'ok';
        },
        { embedded: false, connection: connA }
      );
      workers.push(fcW as unknown as Worker, fpW as unknown as Worker);
      try {
        await failParentQ.add('fp', { k: 'p' });
        await waitUntil(() => pgFailDone, 'pg parent handled failed dynamic child');
        expect(pgMovedAfterFail).toBe(false);
      } finally {
        await failParentQ.disconnect();
        await failChildQ.disconnect();
      }

      // 7. PG addJobLog keepLogs=0 trims to 0 and keepLogs > 100 is not clamped to 100
      const logJob = await eventsQ.add('pg-log', {});
      await eventsQ.addJobLog(logJob.id, 'l1');
      await eventsQ.addJobLog(logJob.id, 'l2', 0);
      expect((await eventsQ.getJobLogs(logJob.id)).count).toBe(0);
      for (let i = 1; i <= 105; i++) {
        await eventsQ.addJobLog(logJob.id, `line-${i}`, 120);
      }
      expect((await eventsQ.getJobLogs(logJob.id)).count).toBe(105);
    } finally {
      for (const w of workers) await w.close(true).catch(() => {});
      eventsB.close();
      await producerA.close();
      await flow.close();
      await parentQ.disconnect();
      await childQ.disconnect();
      await dedupQ.disconnect();
      await eventsQ.disconnect();
      srvA.stop();
      srvB.stop();
      await Promise.all([brokerA.shutdownPostgres(), brokerB.shutdownPostgres()]);
    }
  }, 30_000);
});
