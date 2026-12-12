/**
 * Act 4: Full BullMQ parity (FIFO groups, dynamic active-parent children,
 * custom backoffStrategy with jitter=0, KeepJobs { count: 3 }, class Job,
 * manual mode getNextJob/extendJobLocks/processJobManually, and Simple Mode).
 */
import { join } from 'node:path';
import {
  Bunqueue,
  Job,
  Queue,
  QueuePro,
  shutdownManager,
  Worker,
  WorkerPro,
} from '../../src/client';
import { assert, type OmegaContext, reservePortPair, spawnBroker, waitFor } from './harness';

export async function runAct4BullmqParity(ctx: OmegaContext): Promise<Record<string, unknown>> {
  const dbPath = join(ctx.workDir, 'act4-parity.sqlite');
  const { tcpPort, httpPort } = reservePortPair();
  const token = 'omega-act4-secret';
  const broker = await spawnBroker(
    {
      DATA_PATH: dbPath,
      HOST: '127.0.0.1',
      TCP_PORT: String(tcpPort),
      HTTP_PORT: String(httpPort),
      AUTH_TOKENS: token,
    },
    httpPort,
    ctx.failures
  );
  const conn = { host: '127.0.0.1', port: tcpPort, token, poolSize: 4 };

  const qPro = new QueuePro<{ tenant: string; seq: number }>('omega-fifo', {
    embedded: false,
    connection: conn,
  });
  const qPar = new Queue<{ role: string }>('omega-parity', { embedded: false, connection: conn });
  const qChild = new Queue<{ v: number }>('omega-dyn-child', { embedded: false, connection: conn });
  const qRet = new Queue<{ n: number }>('omega-ret', { embedded: false, connection: conn });
  const qMan = new Queue<{ x: number }>('omega-manual', { embedded: false, connection: conn });

  let wPro: { close(): Promise<void> } | null = null;
  let wDynChild: Worker<{ v: number }> | null = null;
  let wPar: Worker<{ role: string }> | null = null;
  let wRet: Worker<{ n: number }> | null = null;
  let wMan: Worker<{ x: number }> | null = null;
  let app: Bunqueue<{ v: number }> | null = null;

  try {
    // 4A. FIFO Groups (5 tenants x 15 jobs, strict sequence order)
    for (let seq = 0; seq < 15; seq++) {
      for (let t = 0; t < 5; t++) {
        await qPro.add('g', { tenant: `t-${t}`, seq }, { group: { id: `t-${t}` } });
      }
    }
    const tenantSeq = new Map<string, number[]>();
    let fifoDone = 0;
    wPro = new WorkerPro<{ tenant: string; seq: number }>(
      'omega-fifo',
      async (job) => {
        const arr = tenantSeq.get(job.data.tenant) ?? [];
        arr.push(job.data.seq);
        tenantSeq.set(job.data.tenant, arr);
        await Bun.sleep(2);
        fifoDone++;
        return { ok: 1 };
      },
      { embedded: false, connection: conn, concurrency: 10, group: { concurrency: 1 } }
    );
    await waitFor(() => fifoDone === 75, 10_000, '75 FIFO group jobs', ctx.failures);
    await wPro.close();
    wPro = null;
    for (const [tenant, seqs] of tenantSeq.entries()) {
      assert(seqs.length === 15, `Tenant ${tenant} count ${seqs.length}`, ctx.failures);
      for (let i = 1; i < seqs.length; i++) {
        assert(
          seqs[i] > seqs[i - 1],
          `FIFO order violated for ${tenant}: ${seqs.join(',')}`,
          ctx.failures
        );
      }
    }

    // 4B. Dynamic active-parent children (moveToWaitingChildren)
    let parentChildrenValues: Record<string, unknown> = {};
    let dynParentDone = false;
    wDynChild = new Worker<{ v: number }>(
      'omega-dyn-child',
      async (job) => {
        await Bun.sleep(30);
        return { squared: job.data.v * job.data.v };
      },
      { embedded: false, connection: conn, concurrency: 4 }
    );
    wPar = new Worker<{ role: string }>(
      'omega-parity',
      async (job) => {
        if (job.data.role === 'dyn-parent') {
          const vals = await job.getChildrenValues();
          if (Object.keys(vals).length < 2) {
            await qChild.add('dc1', { v: 6 }, { parent: { id: job.id, queue: 'omega-parity' } });
            await qChild.add('dc2', { v: 7 }, { parent: { id: job.id, queue: 'omega-parity' } });
            assert(
              typeof job.token === 'string' && job.token.length > 0,
              'Active parent missing lock token',
              ctx.failures
            );
            const moved = await job.moveToWaitingChildren(job.token);
            if (moved) return;
          }
          parentChildrenValues = await job.getChildrenValues();
          dynParentDone = true;
          return parentChildrenValues;
        }
        return { ok: true };
      },
      { embedded: false, connection: conn, concurrency: 4 }
    );
    await qPar.add('dp', { role: 'dyn-parent' });
    await waitFor(() => dynParentDone, 10_000, 'dynamic active-parent completed', ctx.failures);
    assert(
      Object.keys(parentChildrenValues).length === 2,
      'Expected 2 dynamic child values',
      ctx.failures
    );
    await Promise.all([wPar.close(), wDynChild.close()]);
    wPar = null;
    wDynChild = null;

    // 4C. Custom backoffStrategy + jitter: 0 + KeepJobs { count: 3 } + class Job
    let backoffStrategyCalls = 0;
    const attemptTimes: number[] = [];
    wRet = new Worker<{ n: number }>(
      'omega-ret',
      async (job) => {
        assert(job instanceof Job, 'worker job must be instanceof Job', ctx.failures);
        if (job.data.n === -1) {
          attemptTimes.push(Date.now());
          if (job.attemptsMade < 2) throw new Error('custom-retry');
          return { recovered: true };
        }
        return { n: job.data.n };
      },
      {
        embedded: false,
        connection: conn,
        concurrency: 4,
        removeOnComplete: { count: 3 },
        settings: {
          backoffStrategy: (attemptsMade, type) => {
            backoffStrategyCalls++;
            return type === 'omega-custom' ? 40 * attemptsMade : 50;
          },
        },
      }
    );
    const retryJob = await qRet.add(
      'r',
      { n: -1 },
      { attempts: 3, backoff: { type: 'omega-custom', delay: 40, jitter: 0 } }
    );
    for (let i = 0; i < 8; i++) await qRet.add(`k-${i}`, { n: i });
    await waitFor(
      async () =>
        (await qRet.getJobCountsAsync('completed')).completed === 3 && attemptTimes.length === 3,
      10_000,
      'KeepJobs count=3 & custom backoff',
      ctx.failures
    );
    assert(
      backoffStrategyCalls >= 2,
      `backoffStrategy not invoked: ${backoffStrategyCalls}`,
      ctx.failures
    );
    const d1 = attemptTimes[1] - attemptTimes[0];
    const d2 = attemptTimes[2] - attemptTimes[1];
    assert(
      d1 >= 30 && d2 >= 65,
      `Custom jitter=0 backoff spacing unexpected: d1=${d1}ms d2=${d2}ms`,
      ctx.failures
    );
    const fetched = await Job.fromId(qRet, retryJob.id);
    assert(
      fetched instanceof Job && fetched.id === retryJob.id,
      'Job.fromId must rehydrate retained retryJob as Job',
      ctx.failures
    );
    const countsAfter = await qRet.getJobCountsAsync('completed');
    assert(
      countsAfter.completed === 3,
      `KeepJobs count=3 violated: ${countsAfter.completed}`,
      ctx.failures
    );
    await wRet.close();
    wRet = null;

    // 4D. Manual mode + Simple Mode Bunqueue with middleware
    await qMan.add('m1', { x: 99 });
    let manualResult = 0;
    wMan = new Worker<{ x: number }>(
      'omega-manual',
      async (job) => {
        manualResult = job.data.x * 2;
        return { doubled: manualResult };
      },
      { embedded: false, connection: conn, autorun: false }
    );
    const next = await wMan.getNextJob('manual-tok-1');
    assert(
      next && next.data.x === 99 && typeof next.token === 'string',
      'Manual getNextJob failed',
      ctx.failures
    );
    const extended = await wMan.extendJobLocks([String(next.id)], [next.token], 5000);
    assert(extended === 1, `extendJobLocks expected 1, got ${extended}`, ctx.failures);
    await wMan.processJobManually(next, next.token);
    assert(manualResult === 198, `processJobManually result ${manualResult} != 198`, ctx.failures);
    await wMan.close();
    wMan = null;

    let mwHits = 0;
    let simpleDone = 0;
    app = new Bunqueue<{ v: number }>('omega-simple', {
      embedded: true,
      processor: async (job) => {
        simpleDone++;
        return { v: job.data.v + 1 };
      },
      concurrency: 4,
    });
    app.use(async (_job, nextFn) => {
      mwHits++;
      return nextFn();
    });
    for (let i = 0; i < 20; i++) await app.add('s', { v: i });
    await waitFor(() => simpleDone === 20, 5_000, 'Simple mode 20 jobs', ctx.failures);
    assert(mwHits === 20, `Simple mode middleware hits ${mwHits} != 20`, ctx.failures);
    await app.close();
    app = null;

    return {
      status: 'PASS',
      fifoTenantsStrictlyOrdered: 5,
      fifoJobsTotal: fifoDone,
      dynamicActiveParentChildren: Object.keys(parentChildrenValues).length,
      customBackoffStrategyCalls: backoffStrategyCalls,
      customBackoffDelaysMs: [d1, d2],
      keepJobsCountRetained: countsAfter.completed,
      manualModeVerified: true,
      simpleModeMiddlewareHits: mwHits,
    };
  } finally {
    await Promise.allSettled([
      wPro?.close(),
      wDynChild?.close(),
      wPar?.close(),
      wRet?.close(),
      wMan?.close(),
      app?.close(),
      qPro.disconnect(),
      qPar.disconnect(),
      qChild.disconnect(),
      qRet.disconnect(),
      qMan.disconnect(),
    ]);
    shutdownManager();
    broker.kill('SIGTERM');
    await broker.exited;
  }
}
