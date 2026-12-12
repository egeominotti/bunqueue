/**
 * Act 6: Full Workflow DSL (parallel, branch, map, doWhile, sleep, subWorkflow,
 * waitFor+signal), Saga reverse rollback, AgentJournal exact-once side-effect
 * across cold reopen, real MCP Streamable HTTP server, and real CLI commands.
 */
import { join } from 'node:path';
import { AgentJournal, runAgentEffect } from '../../src/agents';
import { shutdownManager } from '../../src/client';
import { Engine, Workflow } from '../../src/client/workflow';
import { runAct6McpAndCli } from './act6-mcp-cli';
import { assert, type OmegaContext, waitFor } from './harness';

export async function runAct6DurableAiAndCli(ctx: OmegaContext): Promise<Record<string, unknown>> {
  const wfDb = join(ctx.workDir, 'act6-wf.sqlite');
  const engine = new Engine({ dataPath: wfDb, embedded: true });
  const compLog: string[] = [];

  try {
    const childWf = new Workflow<{ v: number }>('omega-sub').step('double', async ({ input }) => ({
      doubled: input.v * 2,
    }));

    const mainWf = new Workflow<{ base: number }>('omega-dsl')
      .parallel((w) =>
        w
          .step('p1', async ({ input }) => ({ a: input.base + 1 }))
          .step('p2', async ({ input }) => ({ b: input.base + 2 }))
      )
      .branch(({ steps }) => ((steps.p1 as { a: number }).a > 5 ? 'high' : 'low'))
      .path('high', (w) => w.step('hi', async () => ({ tier: 'HIGH' })))
      .path('low', (w) => w.step('lo', async () => ({ tier: 'LOW' })))
      .map(
        'scaled',
        async ({ steps }) => ((steps.p1 as { a: number }).a + (steps.p2 as { b: number }).b) * 10
      )
      .doWhile(
        ({ steps }) => ((steps.inc as { c: number } | undefined)?.c ?? 0) < 3,
        (w) =>
          w.step('inc', async ({ steps }) => ({
            c: ((steps.inc as { c: number } | undefined)?.c ?? 0) + 1,
          }))
      )
      .sleep('nap', 20)
      .subWorkflow('omega-sub', ({ input }) => ({ v: input.base }))
      .waitFor('go')
      .step('finish', async ({ signals }) => ({ done: signals.go }));

    const sagaWf = new Workflow<{ id: string }>('omega-saga')
      .step('reserve', async () => ({ r: 1 }), {
        compensate: async () => {
          compLog.push('undo-reserve');
        },
      })
      .step('charge', async () => ({ c: 1 }), {
        compensate: async () => {
          compLog.push('undo-charge');
        },
      })
      .step('ship', async () => {
        throw new Error('carrier-down');
      });

    engine.register(childWf);
    engine.register(mainWf);
    engine.register(sagaWf);

    const runDsl = await engine.start('omega-dsl', { base: 10 });
    await waitFor(
      () => engine.getExecution(runDsl.id)?.state === 'waiting',
      5_000,
      'DSL waiting',
      ctx.failures
    );
    await engine.signal(runDsl.id, 'go', 'OK-OMEGA');
    await waitFor(
      () => engine.getExecution(runDsl.id)?.state === 'completed',
      5_000,
      'DSL completed',
      ctx.failures
    );
    const dslExec = engine.getExecution(runDsl.id);
    assert(dslExec !== null, 'DSL execution missing', ctx.failures);
    assert(
      (dslExec.steps.hi?.result as { tier: string })?.tier === 'HIGH',
      'DSL branch mismatch',
      ctx.failures
    );
    assert(
      dslExec.steps.scaled?.result === 230,
      `DSL map expected 230, got ${String(dslExec.steps.scaled?.result)}`,
      ctx.failures
    );
    assert(
      (dslExec.steps['inc:2']?.result as { c: number })?.c === 3,
      'DSL doWhile expected 3 iterations',
      ctx.failures
    );
    const subRes = dslExec.steps['sub:omega-sub']?.result as
      { double?: { doubled: number } } | undefined;
    assert(
      subRes?.double?.doubled === 20,
      `DSL subWorkflow mismatch: ${JSON.stringify(subRes)}`,
      ctx.failures
    );
    assert(
      (dslExec.steps.finish?.result as { done: string })?.done === 'OK-OMEGA',
      'DSL finish mismatch',
      ctx.failures
    );

    const runSaga = await engine.start('omega-saga', { id: 's1' });
    await waitFor(
      () => engine.getExecution(runSaga.id)?.state === 'failed',
      5_000,
      'Saga compensated',
      ctx.failures
    );
    assert(
      compLog.join(',') === 'undo-charge,undo-reserve',
      `Saga reverse compensation order wrong: ${compLog}`,
      ctx.failures
    );
  } finally {
    await engine.close(true);
    shutdownManager();
  }

  const ajPath = join(ctx.workDir, 'act6-agent.sqlite');
  let realSideEffects = 0;
  const run = { executionId: 'agent-exec-1', stepId: 'tool-call-1' };
  const aj1 = new AgentJournal(ajPath);
  try {
    aj1.append(run.executionId, run.stepId, { type: 'session', sessionId: 'sess-omega' });
    aj1.append(run.executionId, run.stepId, { type: 'progress', message: 'calling payment tool' });
    const res1 = await runAgentEffect({
      journal: aj1,
      ...run,
      callId: 'charge-42',
      invoke: async () => {
        realSideEffects++;
        return { chargeId: 'ch_999' };
      },
    });
    assert(res1.chargeId === 'ch_999', 'AgentJournal first effect mismatch', ctx.failures);
  } finally {
    aj1.close();
  }

  const aj2 = new AgentJournal(ajPath);
  try {
    const res2 = await runAgentEffect({
      journal: aj2,
      ...run,
      callId: 'charge-42',
      invoke: async () => {
        realSideEffects++;
        return { chargeId: 'ch_SHOULD_NOT_RUN' };
      },
    });
    assert(res2.chargeId === 'ch_999', 'AgentJournal replay returned wrong value', ctx.failures);
    assert(
      realSideEffects === 1,
      `AgentJournal side effect ran ${realSideEffects} times`,
      ctx.failures
    );
    assert(
      aj2.getSession(run.executionId, run.stepId) === 'sess-omega',
      'AgentJournal session lost',
      ctx.failures
    );
    const replay = aj2.replay(run.executionId);
    assert(
      replay.events.length === 2,
      `AgentJournal replay expected 2 events, got ${replay.events.length}`,
      ctx.failures
    );
  } finally {
    aj2.close();
  }

  const mcpCli = await runAct6McpAndCli(ctx);
  return {
    status: 'PASS',
    workflowDslCompleted: true,
    sagaCompensations: compLog,
    agentJournalExactOnceEffects: realSideEffects,
    mcpHttpJobId: mcpCli.mcpJobId,
    cliPushJobId: mcpCli.cliJobId,
    cliStatsWaiting: mcpCli.cliWaiting,
  };
}
