/**
 * Act 2 companion: verifies SQLite Workflow Engine checkpoint durability across
 * a cold Engine close + reopen on the exact same SQLite WAL database.
 */
import type { FlowProducer, Queue } from '../../src/client';
import { Engine, Workflow } from '../../src/client/workflow';
import { assert, type OmegaContext, waitFor } from './harness';

export async function seedAct2Workloads(
  q: Queue<{ seq: number; amount: number }>,
  qDel: Queue<{ tag: string }>,
  fp: FlowProducer
): Promise<void> {
  for (let b = 0; b < 10; b++) {
    await q.addBulk(
      Array.from({ length: 100 }, (_, i) => {
        const seq = b * 100 + i;
        return {
          name: 'tx',
          data: { seq, amount: seq },
          opts: { durable: true, removeOnComplete: true },
        };
      })
    );
  }
  for (let i = 0; i < 50; i++) {
    await qDel.add('del', { tag: `d-${i}` }, { delay: 800, durable: true, removeOnComplete: true });
  }
  for (let t = 0; t < 15; t++) {
    await fp.add({
      name: `root-${t}`,
      queueName: 'omega-flow-parent',
      data: { tree: t },
      opts: { durable: true },
      children: [
        {
          name: `c1-${t}`,
          queueName: 'omega-flow-child',
          data: { tree: t, child: 1 },
          opts: { durable: true },
        },
        {
          name: `c2-${t}`,
          queueName: 'omega-flow-child',
          data: { tree: t, child: 2 },
          opts: { durable: true },
        },
      ],
    });
  }
  for (let c = 0; c < 5; c++) {
    await q.upsertJobScheduler(
      `omega-cron-${c}`,
      { every: 60_000 },
      { name: 'tick', data: { seq: c, amount: 0 } }
    );
  }
}

export async function runAct2WorkflowColdResume(
  ctx: OmegaContext,
  wfDbPath: string,
  conn: { host: string; port: number; token: string; poolSize: number }
): Promise<number> {
  let step1Runs = 0;
  const wf = new Workflow<{ x: number }>('omega-crash-wf')
    .step('s1', async ({ input }) => {
      step1Runs++;
      return { v: input.x * 2 };
    })
    .waitFor('approve')
    .step('s2', async ({ steps, signals }) => ({
      final: (steps.s1 as { v: number }).v + Number(signals.approve),
    }));

  const eng1 = new Engine({ dataPath: wfDbPath, embedded: false, connection: conn });
  let runId = '';
  try {
    eng1.register(wf);
    const run1 = await eng1.start('omega-crash-wf', { x: 21 });
    runId = run1.id;
    await waitFor(
      () => eng1.getExecution(runId)?.state === 'waiting',
      5_000,
      'workflow waiting for signal',
      ctx.failures
    );
  } finally {
    await eng1.close(true);
  }

  const eng2 = new Engine({ dataPath: wfDbPath, embedded: false, connection: conn });
  try {
    eng2.register(wf);
    await eng2.signal(runId, 'approve', 58);
    await waitFor(
      () => eng2.getExecution(runId)?.state === 'completed',
      5_000,
      'workflow resumed after cold restart',
      ctx.failures
    );
    const finalExec = eng2.getExecution(runId);
    assert(finalExec !== null, 'Workflow execution missing after cold restart', ctx.failures);
    assert(
      (finalExec.steps.s2?.result as { final: number }).final === 100,
      'Workflow result mismatch',
      ctx.failures
    );
    assert(
      step1Runs === 1,
      `Workflow step s1 re-executed across restart (${step1Runs} times)`,
      ctx.failures
    );
  } finally {
    await eng2.close(true);
  }

  return step1Runs;
}
