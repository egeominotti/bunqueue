/**
 * Act 2: Mid-flight SIGKILL crash + cold SQLite WAL restart + mathematical
 * conservation law (1,000 ledger transactions summing to 499,500), 50 delayed
 * jobs, 15 FlowProducer trees, 10 keepLastIfActive keys, 5 crons, and cold
 * SQLite Workflow resume.
 */
import { join } from 'node:path';
import { FlowProducer, Queue, Worker } from '../../src/client';
import { runAct2WorkflowColdResume, seedAct2Workloads } from './act2-workflow-restart';
import { assert, type OmegaContext, reservePortPair, spawnBroker, waitFor } from './harness';

export async function runAct2CrashRecovery(ctx: OmegaContext): Promise<Record<string, unknown>> {
  const dbPath = join(ctx.workDir, 'act2-crash.sqlite');
  const wfDbPath = join(ctx.workDir, 'act2-wf.sqlite');
  const { tcpPort, httpPort } = reservePortPair();
  const token = 'omega-act2-secret';

  const brokerEnv = {
    DATA_PATH: dbPath,
    HOST: '127.0.0.1',
    TCP_PORT: String(tcpPort),
    HTTP_PORT: String(httpPort),
    AUTH_TOKENS: token,
  };
  let broker = await spawnBroker(brokerEnv, httpPort, ctx.failures);

  const connPre = {
    host: '127.0.0.1',
    port: tcpPort,
    token,
    poolSize: 4,
    commandTimeout: 2000,
    autoReconnect: false,
  };
  const conn = { host: '127.0.0.1', port: tcpPort, token, poolSize: 4 };

  const q = new Queue<{ seq: number; amount: number }>('omega-ledger', {
    embedded: false,
    connection: connPre,
  });
  const qDel = new Queue<{ tag: string }>('omega-delayed', {
    embedded: false,
    connection: connPre,
  });
  const qDedup = new Queue<{ rev: number }>('omega-keep-last', {
    embedded: false,
    connection: connPre,
  });
  const fp = new FlowProducer({ embedded: false, connection: connPre });

  const ledger = new Map<number, number>();
  const dedupSeen = new Map<number, number[]>();
  let w1Count = 0;
  let releaseDedupRev1: () => void = () => {};
  const dedupGate = new Promise<void>((resolve) => {
    releaseDedupRev1 = resolve;
  });

  const w1 = new Worker<{ seq: number; amount: number }>(
    'omega-ledger',
    async (job) => {
      ledger.set(job.data.seq, job.data.amount);
      w1Count++;
      if (w1Count > 250) await Bun.sleep(15);
      return { ok: true };
    },
    {
      embedded: false,
      connection: connPre,
      concurrency: 16,
      lockDuration: 1200,
      heartbeatInterval: 400,
    }
  );
  w1.on('error', () => {});

  const wDedup1 = new Worker<{ rev: number }>(
    'omega-keep-last',
    async (job) => {
      const k = Number(job.name.split('-')[1]);
      assert(Number.isInteger(k), `Unexpected keepLast job name: ${job.name}`, ctx.failures);
      const list = dedupSeen.get(k) ?? [];
      list.push(job.data.rev);
      dedupSeen.set(k, list);
      if (job.data.rev === 1) await dedupGate;
      return { rev: job.data.rev };
    },
    { embedded: false, connection: connPre, concurrency: 10, lockDuration: 2000 }
  );
  wDedup1.on('error', () => {});

  let preCrashProcessed = 0;
  const EXPECTED_SUM = (1000 * 999) / 2;
  try {
    await seedAct2Workloads(q, qDel, fp);
    for (let k = 0; k < 10; k++) {
      await qDedup.add(
        `k-${k}`,
        { rev: 1 },
        { deduplication: { id: `kl-${k}`, keepLastIfActive: true }, durable: true }
      );
    }
    await waitFor(
      () => dedupSeen.size === 10,
      5_000,
      'all 10 rev=1 keepLastIfActive started',
      ctx.failures
    );
    for (let k = 0; k < 10; k++) {
      await qDedup.add(
        `k-${k}`,
        { rev: 2 },
        { deduplication: { id: `kl-${k}`, keepLastIfActive: true }, durable: true }
      );
      await qDedup.add(
        `k-${k}`,
        { rev: 3 },
        { deduplication: { id: `kl-${k}`, keepLastIfActive: true }, durable: true }
      );
    }

    await waitFor(
      () => ledger.size >= 300,
      10_000,
      'at least 300 ledger jobs before SIGKILL',
      ctx.failures
    );
    preCrashProcessed = ledger.size;
    broker.kill('SIGKILL');
    await broker.exited;
  } finally {
    releaseDedupRev1();
    await Promise.allSettled([
      w1.close(true),
      wDedup1.close(true),
      q.disconnect(),
      qDel.disconnect(),
      qDedup.disconnect(),
      fp.close(),
    ]);
  }

  broker = await spawnBroker(brokerEnv, httpPort, ctx.failures);
  const qAfter = new Queue<{ seq: number; amount: number }>('omega-ledger', {
    embedded: false,
    connection: conn,
  });
  const delSeen = new Set<string>();
  const childDone = new Set<string>();
  const parentOrderViolations: number[] = [];
  const parentDone = new Set<number>();

  const w2 = new Worker<{ seq: number; amount: number }>(
    'omega-ledger',
    async (job) => {
      ledger.set(job.data.seq, job.data.amount);
      return { ok: true };
    },
    { embedded: false, connection: conn, concurrency: 16, removeOnComplete: true }
  );
  const wDel = new Worker<{ tag: string }>(
    'omega-delayed',
    async (job) => {
      delSeen.add(job.data.tag);
      return { ok: true };
    },
    { embedded: false, connection: conn, concurrency: 16 }
  );
  const wChild = new Worker<{ tree: number; child: number }>(
    'omega-flow-child',
    async (job) => {
      childDone.add(`${job.data.tree}:${job.data.child}`);
      return { ok: true };
    },
    { embedded: false, connection: conn, concurrency: 16 }
  );
  const wParent = new Worker<{ tree: number }>(
    'omega-flow-parent',
    async (job) => {
      if (!childDone.has(`${job.data.tree}:1`) || !childDone.has(`${job.data.tree}:2`)) {
        parentOrderViolations.push(job.data.tree);
      }
      parentDone.add(job.data.tree);
      return { ok: true };
    },
    { embedded: false, connection: conn, concurrency: 8 }
  );
  const wDedup2 = new Worker<{ rev: number }>(
    'omega-keep-last',
    async (job) => {
      const k = Number(job.name.split('-')[1]);
      const list = dedupSeen.get(k) ?? [];
      list.push(job.data.rev);
      dedupSeen.set(k, list);
      return { rev: job.data.rev };
    },
    { embedded: false, connection: conn, concurrency: 10 }
  );

  try {
    await waitFor(
      () => ledger.size === 1000,
      20_000,
      'all 1000 ledger jobs after SIGKILL',
      ctx.failures
    );
    await waitFor(
      () => delSeen.size === 50,
      15_000,
      'all 50 delayed jobs after SIGKILL',
      ctx.failures
    );
    await waitFor(
      () => parentDone.size === 15,
      15_000,
      'all 15 FlowProducer parents after SIGKILL',
      ctx.failures
    );
    await waitFor(
      () => [...dedupSeen.values()].every((arr) => arr.includes(3)),
      15_000,
      'all 10 keepLastIfActive rev=3 successors after SIGKILL',
      ctx.failures
    );

    let sum = 0;
    for (const v of ledger.values()) sum += v;
    assert(
      sum === EXPECTED_SUM,
      `Ledger conservation failed: got ${sum}, expected ${EXPECTED_SUM}`,
      ctx.failures
    );
    assert(
      parentOrderViolations.length === 0,
      `FlowProducer order violations: ${parentOrderViolations}`,
      ctx.failures
    );
    for (const [k, revs] of dedupSeen.entries()) {
      assert(
        !revs.includes(2),
        `keepLastIfActive ran superseded rev=2 for key ${k}: ${revs}`,
        ctx.failures
      );
      assert(
        revs.includes(3),
        `keepLastIfActive missed latest rev=3 for key ${k}: ${revs}`,
        ctx.failures
      );
    }
    const crons = await qAfter.getJobSchedulers();
    assert(
      crons.length === 5,
      `Expected 5 crons surviving SIGKILL, got ${crons.length}`,
      ctx.failures
    );

    const step1Runs = await runAct2WorkflowColdResume(ctx, wfDbPath, conn);
    return {
      status: 'PASS',
      preCrashProcessed,
      postCrashUniqueLedger: ledger.size,
      ledgerSum: sum,
      expectedSum: EXPECTED_SUM,
      delayedSurvived: delSeen.size,
      flowTreesSurvived: parentDone.size,
      keepLastIfActiveZeroSuperseded: true,
      cronsSurvived: crons.length,
      workflowStep1RunsAcrossColdRestart: step1Runs,
    };
  } finally {
    await Promise.allSettled([
      w2.close(),
      wDel.close(),
      wChild.close(),
      wParent.close(),
      wDedup2.close(),
      qAfter.disconnect(),
    ]);
    broker.kill('SIGTERM');
    await broker.exited;
  }
}
