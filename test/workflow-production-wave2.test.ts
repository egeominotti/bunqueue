import { afterEach, beforeAll, describe, expect, test } from 'bun:test';
import { mkdtempSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { shutdownManager } from '../src/client/manager';
import { Engine, NonRetryableError, Workflow } from '../src/client/workflow';

let tempDirs: string[] = [];
let engines: Engine[] = [];

function tempDbPath(): string {
  const dir = mkdtempSync(join(tmpdir(), 'bq-wf-wave2-'));
  tempDirs.push(dir);
  return join(dir, 'workflow.db');
}

beforeAll(() => {
  shutdownManager();
});

afterEach(async () => {
  for (const engine of engines.splice(0)) {
    await engine.close(true);
  }
  shutdownManager();
  for (const dir of tempDirs.splice(0)) {
    rmSync(dir, { recursive: true, force: true });
  }
});

describe('Workflow Engine Wave 2 (SQLite): retries, cancel(), and durable sleep()', () => {
  test('NonRetryableError, retryIf, custom backoff, and deterministic inputSchema fail fast', async () => {
    let nonRetryAttempts = 0;
    let retryIfAttempts = 0;
    let schemaAttempts = 0;
    const compensated: string[] = [];

    const nonRetryFlow = new Workflow('non-retry-wf')
      .step('ok', async () => 'done', {
        compensate: async () => {
          compensated.push('ok');
        },
      })
      .step(
        'fail-fast',
        async () => {
          nonRetryAttempts++;
          throw new NonRetryableError('invalid credit card');
        },
        { retry: 5, backoff: { baseMs: 10, maxMs: 20, jitter: false } }
      );

    const retryIfFlow = new Workflow('retry-if-wf').step(
      'selective',
      async () => {
        retryIfAttempts++;
        if (retryIfAttempts === 1) throw new Error('transient network');
        throw new Error('fatal permanent error');
      },
      {
        retry: 5,
        backoff: { baseMs: 10, maxMs: 15, jitter: false },
        retryIf: (err) => !err.message.includes('fatal'),
      }
    );

    const badSchemaFlow = new Workflow('bad-schema-wf').step(
      'parse-me',
      async () => {
        schemaAttempts++;
        return 'never';
      },
      {
        retry: 4,
        backoff: { baseMs: 500, maxMs: 1000, jitter: false },
        inputSchema: {
          parse: () => {
            throw new Error('invalid payload');
          },
        },
      }
    );

    const engine = new Engine({ embedded: true, dataPath: tempDbPath() });
    engines.push(engine);
    engine.register(nonRetryFlow).register(retryIfFlow).register(badSchemaFlow);

    const r1 = await engine.start('non-retry-wf', {});
    const e1 = await engine.waitForCompletion(r1.id, { timeoutMs: 5_000, pollIntervalMs: 20 });
    expect(e1.state).toBe('failed');
    expect(e1.rollbackStatus).toBe('completed');
    expect(nonRetryAttempts).toBe(1);
    expect(compensated).toEqual(['ok']);

    const r2 = await engine.start('retry-if-wf', {});
    const e2 = await engine.waitForCompletion(r2.id, { timeoutMs: 5_000, pollIntervalMs: 20 });
    expect(e2.state).toBe('failed');
    expect(retryIfAttempts).toBe(2);

    const t0 = Date.now();
    const r3 = await engine.start('bad-schema-wf', {});
    const e3 = await engine.waitForCompletion(r3.id, { timeoutMs: 5_000, pollIntervalMs: 20 });
    const elapsedMs = Date.now() - t0;
    expect(e3.state).toBe('failed');
    expect(e3.steps['parse-me']?.attempts).toBe(1);
    expect(schemaAttempts).toBe(0);
    // Must not have slept 3x 500ms backoff for a deterministic schema failure.
    expect(elapsedMs).toBeLessThan(400);
  });

  test('cancel() compensates waiting runs, supports compensate: false, aborts active steps, and is idempotent', async () => {
    const compensated: string[] = [];
    const events: string[] = [];
    let stepAborted = false;
    let enteredLongStep!: () => void;
    const inLongStep = new Promise<void>((r) => {
      enteredLongStep = r;
    });

    const waitFlow = new Workflow('cancel-wait')
      .step('charge', async () => ({ id: 'c1' }), {
        compensate: async () => {
          compensated.push('charge');
        },
      })
      .waitFor('approval');

    const activeFlow = new Workflow('cancel-active')
      .step('reserve', async () => ({ id: 'r1' }), {
        compensate: async () => {
          compensated.push('reserve');
        },
      })
      .step(
        'long-work',
        async (ctx) => {
          enteredLongStep();
          await new Promise<void>((_, reject) => {
            ctx.signal?.addEventListener('abort', () => {
              stepAborted = true;
              reject(new Error('aborted'));
            });
          });
          return 'done';
        },
        { retry: 1, timeout: 10_000 }
      );

    const engine = new Engine({
      embedded: true,
      dataPath: tempDbPath(),
      onEvent: (e) => events.push(e.type),
    });
    engines.push(engine);
    engine.register(waitFlow).register(activeFlow);

    // 1. Cancel waiting run WITH compensation (default)
    const r1 = await engine.start('cancel-wait', {});
    await new Promise<void>((r) => {
      const check = () => {
        if (engine.getExecution(r1.id)?.state === 'waiting') r();
        else setTimeout(check, 15);
      };
      check();
    });
    const c1 = await engine.cancel(r1.id, { reason: 'user aborted' });
    expect(c1.cancelled).toBe(true);
    expect(c1.state).toBe('cancelled');
    const final1 = await engine.waitForCompletion(r1.id, { timeoutMs: 5_000 });
    expect(final1.state).toBe('cancelled');
    expect(final1.rollbackStatus).toBe('completed');
    expect(final1.failureReason).toBe('user aborted');
    expect(compensated).toContain('charge');
    expect(events).toContain('workflow:cancelled');

    // Idempotent second cancel
    const c1Again = await engine.cancel(r1.id);
    expect(c1Again).toEqual({ cancelled: false, state: 'cancelled' });

    // Signal rejected on cancelled run
    await expect(engine.signal(r1.id, 'approval', {})).rejects.toThrow(/cannot receive the signal/);

    // 2. Cancel waiting run with compensate: false
    const compBefore = compensated.length;
    const r2 = await engine.start('cancel-wait', {});
    await new Promise<void>((r) => {
      const check = () => {
        if (engine.getExecution(r2.id)?.state === 'waiting') r();
        else setTimeout(check, 15);
      };
      check();
    });
    const c2 = await engine.cancel(r2.id, { compensate: false, reason: 'skip rollback' });
    expect(c2).toEqual({ cancelled: true, state: 'cancelled' });
    const final2 = engine.getExecution(r2.id)!;
    expect(final2.rollbackStatus).toBe('not-applicable');
    expect(compensated.length).toBe(compBefore);

    // 3. Cancel actively running step aborts ctx.signal immediately
    const r3 = await engine.start('cancel-active', {});
    await inLongStep;
    const c3 = await engine.cancel(r3.id, { reason: 'kill active' });
    expect(c3.cancelled).toBe(true);
    expect(stepAborted).toBe(true);
    const final3 = await engine.waitForCompletion(r3.id, { timeoutMs: 5_000, pollIntervalMs: 20 });
    expect(final3.state).toBe('cancelled');
    expect(final3.rollbackStatus).toBe('completed');
    expect(compensated).toContain('reserve');
  });

  test('durable sleep() and sleepUntil() free worker slots, ignore unrelated signals, and recover cleanly', async () => {
    const dbPath = tempDbPath();
    const order: string[] = [];

    const sleepFlow = new Workflow<{ delay: number }>('sleep-wf')
      .step('before', async () => {
        order.push('before');
        return 'b';
      })
      .sleep('cooldown', 150)
      .step('after', async () => {
        order.push('after');
        return 'a';
      })
      .waitFor('go');

    const fastFlow = new Workflow('fast-wf').step('quick', async () => {
      order.push('fast');
      return 'fast';
    });

    const sleepUntilFlow = new Workflow('sleep-until-wf')
      .sleepUntil('until-gate', () => Date.now() + 120)
      .step('done', async () => 'woke');

    // Concurrency 1 proves sleep() releases the worker slot while waiting!
    const engine = new Engine({ embedded: true, dataPath: dbPath, concurrency: 1 });
    engines.push(engine);
    engine.register(sleepFlow).register(fastFlow).register(sleepUntilFlow);

    const slowRun = await engine.start('sleep-wf', { delay: 150 });
    // Wait until slowRun parks in waiting for cooldown
    await new Promise<void>((r) => {
      const check = () => {
        if (engine.getExecution(slowRun.id)?.state === 'waiting') r();
        else setTimeout(check, 10);
      };
      check();
    });

    // Signal delivered during sleep must be stored WITHOUT prematurely waking sleep.
    await engine.signal(slowRun.id, 'go', { early: true });
    expect(engine.getExecution(slowRun.id)?.state).toBe('waiting');

    // Fast workflow runs immediately while slowRun is sleeping on concurrency: 1!
    const fastRun = await engine.start('fast-wf', {});
    const fastDone = await engine.waitForCompletion(fastRun.id, { timeoutMs: 3_000 });
    expect(fastDone.state).toBe('completed');

    // Slow workflow wakes from sleep, runs 'after', and immediately consumes the stored 'go' signal!
    const slowDone = await engine.waitForCompletion(slowRun.id, {
      timeoutMs: 5_000,
      pollIntervalMs: 20,
    });
    expect(slowDone.state).toBe('completed');
    expect(slowDone.steps.cooldown?.status).toBe('completed');
    expect((slowDone.steps.cooldown?.result as { sleptMs: number }).sleptMs).toBeGreaterThanOrEqual(
      0
    );
    expect(order).toEqual(['before', 'fast', 'after']);

    // sleepUntil works and advances cleanly
    const untilRun = await engine.start('sleep-until-wf', {});
    const untilDone = await engine.waitForCompletion(untilRun.id, {
      timeoutMs: 5_000,
      pollIntervalMs: 20,
    });
    expect(untilDone.state).toBe('completed');
    expect(untilDone.steps.done?.result).toBe('woke');

    // Builder rejects invalid sleep options / inline sleep
    expect(() => new Workflow('bad-sleep').sleep('s', -1)).toThrow(/duration/);
    expect(() =>
      new Workflow('inline-sleep').parallel((p) => p.sleep('s', 100) as unknown as Workflow)
    ).toThrow(/accepts step\(\) nodes only/);
  });

  test('cancelling a child sub-workflow fails parent promptly and cancelling forEach aborts ctx.signal', async () => {
    const dbPath = tempDbPath();
    let loopItemAborted = false;
    let enteredLoop!: () => void;
    const inLoop = new Promise<void>((r) => {
      enteredLoop = r;
    });

    const child = new Workflow('sub-cancel-child').waitFor('never');
    const parent = new Workflow('sub-cancel-parent').subWorkflow('sub-cancel-child', () => ({}), {
      timeout: 30_000,
      pollInterval: 25,
    });

    const loopWf = new Workflow('foreach-cancel-wf').forEach(
      () => ['a', 'b'],
      'work',
      async (ctx) => {
        enteredLoop();
        await new Promise<void>((resolve) => {
          if (ctx.signal?.aborted) {
            loopItemAborted = true;
            resolve();
            return;
          }
          ctx.signal?.addEventListener(
            'abort',
            () => {
              loopItemAborted = true;
              resolve();
            },
            { once: true }
          );
        });
        return 'never';
      },
      { retry: 1 }
    );

    const engine = new Engine({ embedded: true, dataPath: dbPath });
    engines.push(engine);
    engine.register(child).register(parent).register(loopWf);

    // 1. Cancel child sub-workflow -> parent fails immediately instead of waiting 30s
    const pRun = await engine.start('sub-cancel-parent', {});
    let childId: string | undefined;
    for (let i = 0; i < 100; i++) {
      const children = engine.listExecutions('sub-cancel-child', 'waiting');
      if (children.length > 0) {
        childId = children[0]!.id;
        break;
      }
      await Bun.sleep(20);
    }
    expect(childId).toBeDefined();
    await engine.cancel(childId!, { reason: 'operator cancelled child' });
    const pDone = await engine.waitForCompletion(pRun.id, { timeoutMs: 3_000, pollIntervalMs: 20 });
    expect(pDone.state).toBe('failed');
    expect(pDone.failureReason).toMatch(/was cancelled/);

    // 2. Cancel running forEach -> ctx.signal aborts immediately
    const lRun = await engine.start('foreach-cancel-wf', {});
    await inLoop;
    const lCancel = await engine.cancel(lRun.id, { reason: 'stop loop' });
    expect(lCancel.cancelled).toBe(true);
    expect(loopItemAborted).toBe(true);
  });
});
