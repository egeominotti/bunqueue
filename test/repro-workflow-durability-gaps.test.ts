import { afterEach, describe, expect, test } from 'bun:test';
import { mkdtempSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { QueueManager } from '../src/application/queueManager';
import { closeAllSharedPools, Queue } from '../src/client';
import { shutdownManager } from '../src/client/manager';
import { Engine, Workflow } from '../src/client/workflow';
import {
  resetClock,
  setClock,
  simulatedClock,
  type TimerHandle,
} from '../src/client/workflow/clock';
import { clearTimers, scheduleTimeoutCheck } from '../src/client/workflow/waitFor';
import type { Execution } from '../src/client/workflow/types';
import { workflowDefinitionHash } from '../src/client/workflow/workflowDefinition';
import { createTcpServer } from '../src/infrastructure/server/tcp';
import { RealTcpFaultProxy, type ProxyAction } from './support/real-tcp-fault-proxy';
import { waitForWorkflowState } from './workflowTestUtils';

let engine: Engine | undefined;
const cleanups: Array<() => void | Promise<void>> = [];

afterEach(async () => {
  resetClock();
  await engine?.close(true);
  engine = undefined;
  while (cleanups.length > 0) await cleanups.pop()?.();
  shutdownManager();
  closeAllSharedPools();
});

function createTcpFaultHarness(
  onRequest: (cmd: string, payload: Record<string, unknown>) => ProxyAction
) {
  const qm = new QueueManager();
  const server = createTcpServer(qm, { hostname: '127.0.0.1', port: 0 });
  const proxy = new RealTcpFaultProxy({
    upstreamPort: server.server.port,
    onRequest: (cmd, payload) => onRequest(cmd, payload),
  });
  const dir = mkdtempSync(join(tmpdir(), 'bq-wf-durability-'));
  cleanups.push(() => {
    proxy.stop();
    server.stop();
    qm.shutdown();
    rmSync(dir, { recursive: true, force: true });
  });
  return { qm, server, proxy, dataPath: join(dir, 'wf.db') };
}

async function waitUntil(predicate: () => boolean, timeoutMs = 3_000): Promise<void> {
  const deadline = Date.now() + timeoutMs;
  while (Date.now() < deadline) {
    if (predicate()) return;
    await Bun.sleep(5);
  }
  throw new Error(`waitUntil timed out after ${timeoutMs}ms`);
}

describe('workflow durability invariants', () => {
  test('recover completes rollback left between failure persistence and unwind', async () => {
    let compensated = 0;
    const workflow = new Workflow('recover-failed-rollback').step('reserve', () => ({ ok: true }), {
      retry: 1,
      compensate: () => {
        compensated++;
      },
    });

    engine = new Engine({ embedded: true });
    engine.register(workflow);
    const execution: Execution = {
      id: 'failed-before-unwind',
      workflowName: workflow.name,
      state: 'failed',
      input: {},
      steps: {
        reserve: {
          status: 'completed',
          compensatable: true,
          attempts: 1,
        },
      },
      currentNodeIndex: 0,
      signals: {},
      failureReason: 'process died before compensation',
      createdAt: 1,
      updatedAt: 1,
    };
    internals(engine).store.save(execution);

    const recovered = await engine.recover();

    expect(recovered.compensating).toBe(1);
    expect(compensated).toBe(1);
    expect(engine.getExecution(execution.id)?.rollbackStatus).toBe('completed');
  });

  test('a failed initial enqueue leaves no execution the caller cannot address', async () => {
    const workflow = new Workflow('atomic-start').step('only', () => ({ ok: true }), {
      retry: 1,
    });
    const harness = createTcpFaultHarness((cmd) =>
      cmd === 'PUSH' ? { reply: { ok: false, error: 'queue unavailable' } } : 'forward'
    );
    engine = new Engine({
      embedded: false,
      connection: { host: '127.0.0.1', port: harness.proxy.port },
      dataPath: harness.dataPath,
      queueName: `__wf:atomic-start:${Bun.randomUUIDv7()}`,
    });
    engine.register(workflow);

    await expect(engine.start(workflow.name, {})).rejects.toThrow('queue unavailable');

    expect(engine.listExecutions(workflow.name)).toEqual([]);
  });

  test('a failed child enqueue leaves no orphaned child execution', async () => {
    const child = new Workflow('atomic-child').step('only', () => ({ ok: true }), { retry: 1 });
    const parent = new Workflow('atomic-parent').subWorkflow(child.name, () => ({}));
    const harness = createTcpFaultHarness((cmd, payload) => {
      if (cmd === 'PUSH') {
        const data = payload.data as { workflowName?: string } | undefined;
        if (data?.workflowName === child.name) {
          return { reply: { ok: false, error: 'child queue unavailable' } };
        }
      }
      return 'forward';
    });
    engine = new Engine({
      embedded: false,
      connection: { host: '127.0.0.1', port: harness.proxy.port },
      dataPath: harness.dataPath,
      queueName: `__wf:atomic-child:${Bun.randomUUIDv7()}`,
    });
    engine.register(child);
    engine.register(parent);

    const run = await engine.start(parent.name, {});
    expect((await waitForWorkflowState(engine, run.id, 'failed', 5_000))?.state).toBe('failed');

    expect(engine.listExecutions(child.name)).toEqual([]);
  }, 15_000);

  test('recovery adopts a child created before the parent claim was persisted', async () => {
    let duplicateChildCalls = 0;
    const child = new Workflow('adopt-existing-child').step(
      'provision',
      () => {
        duplicateChildCalls++;
        return { resourceId: 'duplicate' };
      },
      { retry: 1 }
    );
    const parent = new Workflow('adopt-existing-parent').subWorkflow(child.name, () => ({}));
    engine = new Engine({ embedded: true });
    engine.register(child);
    engine.register(parent);

    const target = internals(engine);
    target.store.save({
      id: 'parent-before-child-claim',
      workflowName: parent.name,
      state: 'running',
      input: {},
      steps: {},
      currentNodeIndex: 0,
      signals: {},
      createdAt: 1,
      updatedAt: 1,
    });
    target.store.save({
      id: 'child-before-parent-claim',
      workflowName: child.name,
      state: 'completed',
      input: {},
      steps: {
        provision: {
          status: 'completed',
          result: { resourceId: 'original' },
          attempts: 1,
        },
      },
      currentNodeIndex: 1,
      parentExecutionId: 'parent-before-child-claim',
      signals: {},
      createdAt: 2,
      updatedAt: 2,
    });

    await engine.recover();
    expect(
      (await waitForWorkflowState(engine, 'parent-before-child-claim', 'completed', 5_000))?.state
    ).toBe('completed');

    const execution = engine.getExecution('parent-before-child-claim');
    expect(execution?.steps[`sub:${child.name}`]?.childExecutionId).toBe(
      'child-before-parent-claim'
    );
    expect(target.store.list(child.name)).toHaveLength(1);
    expect(duplicateChildCalls).toBe(0);
  }, 15_000);

  test('recovery republishes an adopted running child whose initial enqueue was lost', async () => {
    let childCalls = 0;
    const child = new Workflow('adopt-running-child').step(
      'provision',
      () => {
        childCalls++;
        return { ok: true };
      },
      { retry: 1 }
    );
    const parent = new Workflow('adopt-running-parent').subWorkflow(child.name, () => ({}));
    engine = new Engine({ embedded: true });
    engine.register(child);
    engine.register(parent);
    const target = internals(engine);
    const now = Date.now();
    target.store.save({
      id: 'parent-with-unpublished-child',
      workflowName: parent.name,
      state: 'running',
      input: {},
      steps: {},
      currentNodeIndex: 0,
      signals: {},
      createdAt: now,
      updatedAt: now,
    });
    target.store.save({
      id: 'unpublished-running-child',
      workflowName: child.name,
      state: 'running',
      input: {},
      steps: {},
      currentNodeIndex: 0,
      parentExecutionId: 'parent-with-unpublished-child',
      signals: {},
      createdAt: now + 1,
      updatedAt: now + 1,
    });

    await engine.recover();
    expect(
      (await waitForWorkflowState(engine, 'parent-with-unpublished-child', 'completed', 5_000))
        ?.state
    ).toBe('completed');
    expect(
      engine.getExecution('parent-with-unpublished-child')?.steps[`sub:${child.name}`]
        ?.childExecutionId
    ).toBe('unpublished-running-child');
    expect(childCalls).toBe(1);
    expect(target.store.list(child.name)).toHaveLength(1);
  }, 15_000);

  test('a failed signal enqueue restores a recoverable waiting state', async () => {
    let afterCalls = 0;
    const workflow = new Workflow('atomic-signal')
      .step('before', () => ({ ok: true }), { retry: 1 })
      .waitFor('approval')
      .step(
        'after',
        () => {
          afterCalls++;
          return { ok: true };
        },
        { retry: 1 }
      );
    let rejectPushError: string | null = null;
    const harness = createTcpFaultHarness((cmd) =>
      cmd === 'PUSH' && rejectPushError !== null
        ? { reply: { ok: false, error: rejectPushError } }
        : 'forward'
    );
    engine = new Engine({
      embedded: false,
      connection: { host: '127.0.0.1', port: harness.proxy.port },
      dataPath: harness.dataPath,
      queueName: `__wf:atomic-signal:${Bun.randomUUIDv7()}`,
    });
    engine.register(workflow);
    const run = await engine.start(workflow.name, {});
    expect((await waitForWorkflowState(engine, run.id, 'waiting', 5_000))?.state).toBe('waiting');

    rejectPushError = 'resume enqueue unavailable';
    await expect(engine.signal(run.id, 'approval', { accepted: true })).rejects.toThrow(
      'resume enqueue unavailable'
    );
    rejectPushError = null;

    expect(engine.getExecution(run.id)?.state).toBe('waiting');
    await engine.recover();
    expect((await waitForWorkflowState(engine, run.id, 'completed', 5_000))?.state).toBe(
      'completed'
    );
    expect(afterCalls).toBe(1);
  }, 15_000);

  test('duplicate signals cannot replace the accepted payload', async () => {
    const workflow = new Workflow('signal-first-wins')
      .step(
        'slow',
        async () => {
          await Bun.sleep(100);
          return { ready: true };
        },
        { retry: 1 }
      )
      .waitFor('approval')
      .step('after', (ctx) => ctx.signals.approval, { retry: 1 });
    engine = new Engine({ embedded: true });
    engine.register(workflow);
    const run = await engine.start(workflow.name, {});
    const first = { accepted: true, by: 'admin' };

    await engine.signal(run.id, 'approval', first);
    await expect(
      engine.signal(run.id, 'approval', { accepted: false, by: 'attacker' })
    ).rejects.toThrow(/already received/i);

    expect((await waitForWorkflowState(engine, run.id, 'completed', 5_000))?.state).toBe(
      'completed'
    );
    expect(engine.getExecution(run.id)?.signals.approval).toEqual(first);
  }, 15_000);

  test('registration seals a definition and refuses replacement by name', () => {
    const workflow = new Workflow('stable-definition').step('a', () => 1, { retry: 1 });
    engine = new Engine({ embedded: true });
    engine.register(workflow);

    expect(() =>
      engine?.register(new Workflow('stable-definition').step('b', () => 2, { retry: 1 }))
    ).toThrow(/already registered|definition/i);
    expect(() => workflow.step('late', () => 3, { retry: 1 })).toThrow(/registered|sealed/i);
  });

  test('registration rejects a definition that conflicts with a live persisted run', () => {
    const original = new Workflow('deployment-stability', { revision: '2026-07-a' }).waitFor(
      'approval'
    );
    engine = new Engine({ embedded: true });
    internals(engine).store.save({
      id: 'live-old-definition',
      workflowName: original.name,
      state: 'waiting',
      input: {},
      steps: {},
      currentNodeIndex: 0,
      signals: {},
      definitionHash: workflowDefinitionHash(original),
      createdAt: 1,
      updatedAt: 1,
    });

    const incompatible = new Workflow('deployment-stability', {
      revision: '2026-07-b',
    }).step('different-node', () => true, { retry: 1 });

    expect(() => engine?.register(incompatible)).toThrow(
      /definition.*mismatch|active.*definition/i
    );
    expect(engine.getExecution('live-old-definition')?.state).toBe('waiting');
  });

  test('decision journal and definition identity survive a store round trip', () => {
    engine = new Engine({ embedded: true });
    const execution: Execution = {
      id: 'durable-decision-journal',
      workflowName: 'journal',
      state: 'waiting',
      input: {},
      steps: {},
      currentNodeIndex: 2,
      resolvedSteps: ['approved-path'],
      decisions: {
        'branch:1': 'approved',
        'forEach:item:items': [{ id: 1 }],
      },
      definitionHash: 'sha256:test-definition',
      signals: {},
      createdAt: 1,
      updatedAt: 1,
    };

    internals(engine).store.save(execution);

    expect(engine.getExecution(execution.id)).toMatchObject({
      decisions: execution.decisions,
      definitionHash: execution.definitionHash,
      resolvedSteps: execution.resolvedSteps,
    });
  });

  test('a timeout enqueue failure retains a retry timer', async () => {
    let attempts = 0;
    const harness = createTcpFaultHarness((cmd) => {
      if (cmd === 'PUSH') {
        attempts++;
        if (attempts === 1) {
          return { reply: { ok: false, error: 'temporary queue failure' } };
        }
      }
      return 'forward';
    });
    const queue = new Queue(`__wf:timer-retry:${Bun.randomUUIDv7()}`, {
      embedded: false,
      connection: { host: '127.0.0.1', port: harness.proxy.port },
      defaultJobOptions: { removeOnComplete: true, durable: true },
    });
    const timers = new Map<string, TimerHandle>();
    cleanups.push(() => {
      clearTimers(timers);
      queue.close();
    });

    const sim = simulatedClock(77);
    setClock(sim);

    scheduleTimeoutCheck(
      {
        queue,
        timers,
        assertActive: () => undefined,
        isActive: () => true,
      },
      'timer-retry',
      'timer-workflow',
      0,
      5
    );
    const initialTimer = timers.get('timer-retry');
    expect(initialTimer).toBeDefined();

    sim.advance(5);
    await waitUntil(() => timers.has('timer-retry') && timers.get('timer-retry') !== initialTimer);

    expect(timers.has('timer-retry')).toBe(true);
    expect(attempts).toBe(1);

    sim.advance(5_000);
    await waitUntil(() => !timers.has('timer-retry'));

    expect(attempts).toBe(2);
    expect((await queue.getJobCounts()).waiting).toBe(1);
  });
});

interface WorkflowInternals {
  store: {
    save(execution: Execution): void;
    list(workflowName?: string): Execution[];
  };
}

function internals(value: Engine): WorkflowInternals {
  return value as unknown as WorkflowInternals;
}
