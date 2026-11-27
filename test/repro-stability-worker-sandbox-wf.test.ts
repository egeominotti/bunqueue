/**
 * Wave 4 pure stability regressions — Worker processor/batch limits, SandboxedWorker and Workflow recovery.
 * Covers W4-04, W4-06, W4-07, W4-08, W4-10.
 */

import { describe, test, expect, afterEach } from 'bun:test';
import { EventEmitter } from 'events';
import { mkdtempSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { Queue, Worker, SandboxedWorker, shutdownManager } from '../src/client';
import { processJob } from '../src/client/worker/processor';
import { AckBatcher } from '../src/client/worker/ackBatcher';
import { WorkerRateLimiter } from '../src/client/worker/workerRateLimiter';
import { createJob, generateJobId } from '../src/domain/types/job';
import { Engine, Workflow } from '../src/client/workflow';
import type { QueueOps } from '../src/client/sandboxed/queueOps';

async function waitUntil(
  predicate: () => boolean | Promise<boolean>,
  timeoutMs: number
): Promise<boolean> {
  const deadline = Date.now() + timeoutMs;
  while (Date.now() < deadline) {
    if (await predicate()) return true;
    await Bun.sleep(15);
  }
  return await predicate();
}

describe('Wave 4 Stability: Worker, SandboxedWorker and Workflow recovery', () => {
  const tempDirs: string[] = [];
  const workers: Array<{ close(force?: boolean): Promise<void> }> = [];
  const sandboxedWorkers: SandboxedWorker[] = [];
  const engines: Engine[] = [];

  function makeTempDir(prefix: string): string {
    const dir = mkdtempSync(join(tmpdir(), prefix));
    tempDirs.push(dir);
    return dir;
  }

  afterEach(async () => {
    while (sandboxedWorkers.length > 0) {
      await sandboxedWorkers
        .pop()
        ?.stop(true)
        .catch(() => undefined);
    }
    while (workers.length > 0) {
      await workers
        .pop()
        ?.close(true)
        .catch(() => undefined);
    }
    while (engines.length > 0) {
      await engines
        .pop()
        ?.close(true)
        .catch(() => undefined);
    }
    shutdownManager();
    while (tempDirs.length > 0) rmSync(tempDirs.pop()!, { recursive: true, force: true });
  });

  test('W4-04: processJob does not send FAIL when auto-ACK fails or when a completed listener throws', async () => {
    // Part A: auto-ACK transport failure after processor succeeded
    const sentA: Record<string, unknown>[] = [];
    const tcpA = {
      send: async (cmd: Record<string, unknown>) => {
        sentA.push(cmd);
        if (cmd.cmd === 'ACKB') return { ok: false, error: 'broker busy' };
        return { ok: true };
      },
    };
    const ackBatcherA = new AckBatcher({
      batchSize: 1,
      interval: 10,
      embedded: false,
      maxRetries: 0,
    });
    ackBatcherA.setTcp(tcpA);
    const emitterA = new EventEmitter();
    const errorsA: Array<Error & { context?: string }> = [];
    const failedA: string[] = [];
    const outcomesA: boolean[] = [];
    emitterA.on('error', (err) => errorsA.push(err));
    emitterA.on('failed', (j) => failedA.push(j.id));

    await processJob(createJob(generateJobId(), 'w4-ack-q', { data: { v: 1 } }), {
      name: 'w4-ack-q',
      processor: async () => 'succeeded',
      embedded: false,
      tcp: tcpA,
      ackBatcher: ackBatcherA,
      emitter: emitterA,
      onOutcome: (ok) => outcomesA.push(ok),
    });
    ackBatcherA.stop();

    expect(sentA.some((c) => c.cmd === 'FAIL')).toBe(false);
    expect(failedA).toEqual([]);
    expect(outcomesA).toEqual([]);
    expect(errorsA.length).toBe(1);
    expect(errorsA[0].context).toBe('ack');

    // Part B: throwing 'completed' listener after ACK succeeded
    const sentB: Record<string, unknown>[] = [];
    const tcpB = {
      send: async (cmd: Record<string, unknown>) => {
        sentB.push(cmd);
        return { ok: true };
      },
    };
    const ackBatcherB = new AckBatcher({
      batchSize: 1,
      interval: 10,
      embedded: false,
      maxRetries: 0,
    });
    ackBatcherB.setTcp(tcpB);
    const emitterB = new EventEmitter();
    const errorsB: Array<Error & { context?: string }> = [];
    const failedB: string[] = [];
    const outcomesB: boolean[] = [];
    emitterB.on('error', (err) => errorsB.push(err));
    emitterB.on('failed', (j) => failedB.push(j.id));
    emitterB.on('completed', () => {
      throw new Error('completed-listener-boom');
    });

    await processJob(createJob(generateJobId(), 'w4-done-q', { data: { v: 2 } }), {
      name: 'w4-done-q',
      processor: async () => 'succeeded',
      embedded: false,
      tcp: tcpB,
      ackBatcher: ackBatcherB,
      emitter: emitterB,
      onOutcome: (ok) => outcomesB.push(ok),
    });
    ackBatcherB.stop();

    expect(sentB.some((c) => c.cmd === 'FAIL')).toBe(false);
    expect(failedB).toEqual([]);
    expect(outcomesB).toEqual([true]);
    expect(errorsB.length).toBe(1);
    expect(errorsB[0].context).toBe('completed-listener');

    // Part C: stale ACK with no 'error' listener must not throw or send FAIL
    const sentC: Record<string, unknown>[] = [];
    const tcpC = {
      send: async (cmd: Record<string, unknown>) => {
        sentC.push(cmd);
        if (cmd.cmd === 'ACKB') return { ok: false, error: 'Job not found' };
        return { ok: true };
      },
    };
    const ackBatcherC = new AckBatcher({
      batchSize: 1,
      interval: 10,
      embedded: false,
      maxRetries: 0,
    });
    ackBatcherC.setTcp(tcpC);
    await processJob(createJob(generateJobId(), 'w4-stale-q', { data: { v: 3 } }), {
      name: 'w4-stale-q',
      processor: async () => 'succeeded',
      embedded: false,
      tcp: tcpC,
      ackBatcher: ackBatcherC,
      emitter: new EventEmitter(),
    });
    ackBatcherC.stop();
    expect(sentC.some((c) => c.cmd === 'FAIL')).toBe(false);

    // Part D: multi-job failed ACK batch emits distinct contextual errors (no shared Error mutation)
    const tcpD = {
      send: async (cmd: Record<string, unknown>) =>
        cmd.cmd === 'ACKB' ? { ok: false, error: 'shared-batch-err' } : { ok: true },
    };
    const ackBatcherD = new AckBatcher({
      batchSize: 2,
      interval: 10,
      embedded: false,
      maxRetries: 0,
    });
    ackBatcherD.setTcp(tcpD);
    const emitterD = new EventEmitter();
    const errorsD: Array<Error & { context?: string; jobId?: string }> = [];
    emitterD.on('error', (err) => errorsD.push(err));
    const jD1 = createJob(generateJobId(), 'w4-batch-err-q', { data: { v: 1 } });
    const jD2 = createJob(generateJobId(), 'w4-batch-err-q', { data: { v: 2 } });
    await Promise.all([
      processJob(jD1, {
        name: 'w4-batch-err-q',
        processor: async () => 'ok1',
        embedded: false,
        tcp: tcpD,
        ackBatcher: ackBatcherD,
        emitter: emitterD,
      }),
      processJob(jD2, {
        name: 'w4-batch-err-q',
        processor: async () => 'ok2',
        embedded: false,
        tcp: tcpD,
        ackBatcher: ackBatcherD,
        emitter: emitterD,
      }),
    ]);
    ackBatcherD.stop();
    expect(errorsD.length).toBe(2);
    expect(errorsD[0]).not.toBe(errorsD[1]);
    expect(errorsD.map((e) => e.jobId).sort()).toEqual([String(jD1.id), String(jD2.id)].sort());
  });

  test('W4-06: native Worker batch respects limiter.max without livelock and enforces groupLimiter across batch items', async () => {
    // Part A: batch.size (4) > limiter.max (2) with 3 buffered jobs must not livelock
    const qRate = new Queue<{ idx: number }>('w4-batch-rate', { embedded: true });
    const completedRate: number[] = [];
    await qRate.add('j1', { idx: 1 });

    const wRate = new Worker<{ idx: number }>(
      'w4-batch-rate',
      async (job) => {
        const list = job.getBatch?.() ?? [job];
        for (const member of list) completedRate.push(member.data.idx);
        return 'ok';
      },
      {
        embedded: true,
        concurrency: 1,
        batch: { size: 4, minSize: 2, timeout: 100 },
        limiter: { max: 2, duration: 25 },
      }
    );
    workers.push(wRate);
    // Let worker pull j1 and enter partial-batch fill, then enqueue 2 more jobs -> 3 buffered (> limiter.max=2)
    await Bun.sleep(20);
    await qRate.addBulk([
      { name: 'j2', data: { idx: 2 } },
      { name: 'j3', data: { idx: 3 } },
    ]);

    const rateDone = await waitUntil(() => completedRate.length === 3, 2000);
    expect(rateDone).toBe(true);
    expect(completedRate.sort((a, b) => a - b)).toEqual([1, 2, 3]);

    // Part B: limiter.groupKey max=1 must not dispatch multiple same-group jobs in one native batch
    const qGroup = new Queue<{ tenant: string; idx: number }>('w4-batch-group', { embedded: true });
    await qGroup.addBulk([
      { name: 'g1', data: { tenant: 'acme', idx: 1 } },
      { name: 'g2', data: { tenant: 'acme', idx: 2 } },
      { name: 'g3', data: { tenant: 'acme', idx: 3 } },
    ]);
    let maxAcmeInBatch = 0;
    const completedGroup: number[] = [];
    const wGroup = new Worker<{ tenant: string; idx: number }>(
      'w4-batch-group',
      async (job) => {
        const list = job.getBatch?.() ?? [job];
        const acmeCount = list.filter((member) => member.data.tenant === 'acme').length;
        maxAcmeInBatch = Math.max(maxAcmeInBatch, acmeCount);
        await Bun.sleep(15);
        for (const member of list) completedGroup.push(member.data.idx);
        return 'ok';
      },
      {
        embedded: true,
        concurrency: 1,
        batch: { size: 4, minSize: 1, timeout: 50 },
        limiter: { max: 1, duration: 1000, groupKey: 'tenant' },
      }
    );
    workers.push(wGroup);

    const groupDone = await waitUntil(() => completedGroup.length === 3, 2000);
    expect(groupDone).toBe(true);
    expect(maxAcmeInBatch).toBe(1);

    // Part C: getTimeUntilNextSlot(required) computes wait for multi-slot batches and guards NaN
    const multiLimiter = new WorkerRateLimiter({ max: 4, duration: 500 });
    expect(multiLimiter.tryAcquire(3)).toBe(true);
    expect(multiLimiter.getTimeUntilNextSlot(1)).toBe(0);
    expect(multiLimiter.getTimeUntilNextSlot(Number.NaN)).toBe(0);
    expect(multiLimiter.getTimeUntilNextSlot(2)).toBeGreaterThan(0);
  });

  test("W4-07: SandboxedWorker loads processor files from paths containing apostrophes (')", async () => {
    const dir = makeTempDir("bq-w4-o'neil-");
    const procPath = join(dir, "worker's-proc.ts");
    writeFileSync(
      procPath,
      'export default async (job: { data: { v: number } }) => ({ echoed: job.data.v });\n'
    );

    const queue = new Queue<{ v: number }>('w4-quote-q', { embedded: true });
    const job = await queue.add('quote-job', { v: 42 });

    const sw = new SandboxedWorker('w4-quote-q', {
      processor: procPath,
      concurrency: 1,
      pollInterval: 20,
    });
    sandboxedWorkers.push(sw);

    let result: unknown = null;
    sw.on('completed', (_j, res) => {
      result = res;
    });
    await sw.start();

    const finished = await waitUntil(() => result !== null, 3000);
    expect(finished).toBe(true);
    expect(result).toEqual({ echoed: 42 });
    expect(await queue.getJobState(job.id)).toBe('completed');
  });

  test('W4-08: SandboxedWorker releases a job returned by pull() after stop() starts instead of dispatching it', async () => {
    const dir = makeTempDir('bq-w4-stop-');
    const markerPath = join(dir, 'ran.txt');
    const procPath = join(dir, 'proc.ts');
    writeFileSync(
      procPath,
      `import { writeFileSync } from 'node:fs';
export default async (job: { id: string }) => {
  writeFileSync(${JSON.stringify(markerPath)}, job.id);
  return { ran: true };
};\n`
    );

    const queue = new Queue<{ v: number }>('w4-stop-pull-q', { embedded: true });
    const added = await queue.add('job-during-stop', { v: 1 });

    const sw = new SandboxedWorker('w4-stop-pull-q', {
      processor: procPath,
      concurrency: 1,
      pollInterval: 20,
    });
    sandboxedWorkers.push(sw);

    let pullEntered!: () => void;
    const pullEnteredPromise = new Promise<void>((r) => {
      pullEntered = r;
    });
    let releasePull!: () => void;
    const pullGate = new Promise<void>((r) => {
      releasePull = r;
    });

    const swInternal = sw as unknown as { ops: QueueOps };
    const origOps = swInternal.ops;
    let intercepted = false;
    swInternal.ops = {
      ...origOps,
      pull: async (q, workerId, timeout) => {
        const pulled = await origOps.pull(q, workerId, timeout);
        if (!intercepted && pulled.job) {
          intercepted = true;
          pullEntered();
          await pullGate;
        }
        return pulled;
      },
    };

    await sw.start();
    await pullEnteredPromise;

    const stopPromise = sw.stop();
    await Bun.sleep(20);
    releasePull();
    await stopPromise;

    expect(await Bun.file(markerPath).exists()).toBe(false);
    expect(await queue.getJobState(added.id)).toBe('waiting');

    // Part B: stop() while threadForJob() is waiting on a loading replacement exits promptly and releases job
    const queue2 = new Queue<{ v: number }>('w4-stop-threadforjob-q', { embedded: true });
    const added2 = await queue2.add('job-during-thread-wait', { v: 2 });
    const sw2 = new SandboxedWorker('w4-stop-threadforjob-q', {
      processor: procPath,
      concurrency: 1,
      pollInterval: 20,
    });
    sandboxedWorkers.push(sw2);
    let enteredWait!: () => void;
    const enteredWaitPromise = new Promise<void>((r) => {
      enteredWait = r;
    });
    const sw2Internal = sw2 as unknown as {
      ops: QueueOps;
      workers: Array<{
        worker: { terminate: () => void };
        terminated: boolean;
        loading?: boolean;
        busy: boolean;
        retired: boolean;
      }>;
    };
    const origOps2 = sw2Internal.ops;
    let tripped = false;
    sw2Internal.ops = {
      ...origOps2,
      pull: async (q, workerId, timeout) => {
        const pulled = await origOps2.pull(q, workerId, timeout);
        if (!tripped && pulled.job) {
          tripped = true;
          // Mark preferred thread terminated and add a synthetic loading slot so threadForJob enters wait loop.
          sw2Internal.workers[0].terminated = true;
          sw2Internal.workers[0].retired = true;
          sw2Internal.workers.push({
            worker: { terminate: () => {} },
            terminated: false,
            loading: true,
            busy: false,
            retired: false,
          });
          enteredWait();
        }
        return pulled;
      },
    };
    await sw2.start();
    await enteredWaitPromise;
    await Bun.sleep(20);
    const stopStart = Date.now();
    await sw2.stop(true);
    expect(Date.now() - stopStart).toBeLessThan(1500);
    expect(await queue2.getJobState(added2.id)).toBe('waiting');
  });

  test('W4-10: restarted Workflow parent resumes an owned child crashed mid-compensation instead of timing out', async () => {
    const dataPath = join(makeTempDir('bq-w4-wf-'), 'wf.db');
    let enteredChildCompensate!: () => void;
    const enteredPromise = new Promise<void>((r) => {
      enteredChildCompensate = r;
    });
    let releaseCompensate!: () => void;
    const holdCompensate = new Promise<void>((r) => {
      releaseCompensate = r;
    });
    let compensatedA = 0;

    const makeWorkflows = (holdOnB: boolean) => {
      const child = new Workflow('w4-child')
        .step('reserve-a', async () => ({ a: true }), {
          retry: 1,
          compensate: async () => {
            compensatedA++;
          },
        })
        .step('reserve-b', async () => ({ b: true }), {
          retry: 1,
          compensate: async () => {
            if (holdOnB) {
              enteredChildCompensate();
              await holdCompensate;
            }
          },
        })
        .step(
          'explode',
          async () => {
            throw new Error('child-step-failed');
          },
          { retry: 1 }
        );
      const parent = new Workflow('w4-parent')
        .step('prepare', async () => ({ ready: true }), { retry: 1 })
        .subWorkflow('w4-child', () => ({}), { pollInterval: 20, timeout: 600 });
      return { child, parent };
    };

    const engine1 = new Engine({ dataPath, embedded: true });
    engines.push(engine1);
    const wf1 = makeWorkflows(true);
    engine1.register(wf1.child);
    engine1.register(wf1.parent);

    const run = await engine1.start('w4-parent', { order: 1 });
    await enteredPromise;
    await engine1.close(true);
    releaseCompensate();
    await Bun.sleep(30);
    engines.pop();
    shutdownManager();

    const engine2 = new Engine({ dataPath, embedded: true });
    engines.push(engine2);
    const wf2 = makeWorkflows(false);
    engine2.register(wf2.child);
    engine2.register(wf2.parent);

    // Confirm child is durably parked mid-compensation ('compensating') with reserve-a uncompensated.
    const preParent = engine2.getExecution(run.id);
    expect(preParent?.state).toBe('running');
    const childId = preParent?.steps['sub:w4-child']?.childExecutionId;
    expect(childId).toBeDefined();
    expect(engine2.getExecution(childId!)?.state).toBe('compensating');
    expect(compensatedA).toBe(0);

    await engine2.recover();

    const settled = await waitUntil(() => {
      const p = engine2.getExecution(run.id);
      return p !== null && (p.state === 'failed' || p.state === 'compensation-stuck');
    }, 3000);
    expect(settled).toBe(true);

    const finalParent = engine2.getExecution(run.id)!;
    const finalChild = engine2.getExecution(childId!)!;
    expect(compensatedA).toBe(1);
    expect(finalChild.state).toBe('failed');
    expect(finalChild.rollbackStatus).toBe('completed');
    expect(finalParent.state).toBe('failed');
    expect(finalParent.failureReason).not.toContain('timed out');

    // Also cover an owned child crashed in state 'failed' with rollbackStatus === undefined
    // after a parent pivot (where parent itself does not run unwindSet).
    await engine2.close(true);
    engines.pop();
    shutdownManager();
    let pivotChildCompensated = 0;
    const dataPath2 = join(makeTempDir('bq-w4-wf-pivot-'), 'wf.db');
    const pivotChild = new Workflow('w4-pivot-child')
      .step('charge', async () => ({ ok: true }), {
        retry: 1,
        compensate: async () => {
          pivotChildCompensated++;
        },
      })
      .step(
        'fail-step',
        async () => {
          throw new Error('pivot-child-boom');
        },
        { retry: 1 }
      );
    const pivotParent = new Workflow('w4-pivot-parent')
      .step('commit-order', async () => ({ committed: true }), { retry: 1 })
      .pivot()
      .subWorkflow('w4-pivot-child', () => ({}), { pollInterval: 20, timeout: 600 });

    const engPivot = new Engine({ dataPath: dataPath2, embedded: true });
    engines.push(engPivot);
    engPivot.register(pivotChild);
    engPivot.register(pivotParent);
    const store = (
      engPivot as unknown as {
        store: {
          save: (e: Record<string, unknown>) => void;
        };
      }
    ).store;
    const now = Date.now();
    store.save({
      id: 'wf_pivot_parent_1',
      workflowName: 'w4-pivot-parent',
      state: 'running',
      input: {},
      steps: {
        'commit-order': { status: 'completed', result: { committed: true }, completedAt: now },
        'sub:w4-pivot-child': { status: 'running', childExecutionId: 'wf_pivot_child_1' },
      },
      currentNodeIndex: 2,
      committedAt: 1,
      signals: {},
      createdAt: now,
      updatedAt: now,
    });
    store.save({
      id: 'wf_pivot_child_1',
      workflowName: 'w4-pivot-child',
      parentExecutionId: 'wf_pivot_parent_1',
      state: 'failed',
      failureReason: 'pivot-child-boom',
      input: {},
      steps: {
        charge: {
          status: 'completed',
          compensatable: true,
          result: { ok: true },
          completedAt: now,
        },
        'fail-step': { status: 'failed', error: 'pivot-child-boom', completedAt: now },
      },
      currentNodeIndex: 1,
      signals: {},
      createdAt: now,
      updatedAt: now,
    });
    await engPivot.recover();
    const pivotDone = await waitUntil(
      () => engPivot.getExecution('wf_pivot_parent_1')?.state === 'failed',
      3000
    );
    expect(pivotDone).toBe(true);
    expect(pivotChildCompensated).toBe(1);
    expect(engPivot.getExecution('wf_pivot_child_1')?.rollbackStatus).toBe('completed');

    // Part C: if recoverChildCompensation throws (e.g. unregistered child workflow),
    // adoptExistingChild settles sub:<child> as failed so parent parks in compensation-stuck
    // instead of reporting rollbackStatus === 'completed' over an uncompensated child.
    await engPivot.close(true);
    engines.pop();
    shutdownManager();
    const dataPath3 = join(makeTempDir('bq-w4-wf-unreg-'), 'wf.db');
    const unregParent = new Workflow('w4-unreg-parent')
      .step('p-step', async () => ({ ok: true }), { retry: 1, compensate: async () => {} })
      .subWorkflow('w4-missing-child', () => ({}), { pollInterval: 20, timeout: 600 });
    const engUnreg = new Engine({ dataPath: dataPath3, embedded: true });
    engines.push(engUnreg);
    engUnreg.register(unregParent);
    const unregStore = (
      engUnreg as unknown as { store: { save: (e: Record<string, unknown>) => void } }
    ).store;
    unregStore.save({
      id: 'wf_unreg_parent_1',
      workflowName: 'w4-unreg-parent',
      state: 'running',
      input: {},
      steps: {
        'p-step': {
          status: 'completed',
          compensatable: true,
          result: { ok: true },
          completedAt: now,
        },
        'sub:w4-missing-child': { status: 'running', childExecutionId: 'wf_unreg_child_1' },
      },
      currentNodeIndex: 1,
      signals: {},
      createdAt: now,
      updatedAt: now,
    });
    unregStore.save({
      id: 'wf_unreg_child_1',
      workflowName: 'w4-missing-child',
      parentExecutionId: 'wf_unreg_parent_1',
      state: 'compensating',
      failureReason: 'boom',
      input: {},
      steps: {
        charge: {
          status: 'completed',
          compensatable: true,
          result: { ok: true },
          completedAt: now,
        },
      },
      currentNodeIndex: 1,
      signals: {},
      createdAt: now,
      updatedAt: now,
    });
    await engUnreg.recover();
    const parked = await waitUntil(
      () => engUnreg.getExecution('wf_unreg_parent_1')?.state === 'compensation-stuck',
      3000
    );
    expect(parked).toBe(true);
    const unregFinal = engUnreg.getExecution('wf_unreg_parent_1')!;
    expect(unregFinal.steps['sub:w4-missing-child']?.status).toBe('failed');
    expect(unregFinal.rollbackStatus).toBe('stuck');
  }, 15_000);
});
