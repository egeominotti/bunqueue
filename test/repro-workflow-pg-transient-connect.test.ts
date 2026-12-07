/**
 * Regression test for Proxmox Soak v3 Bug #4:
 * Bun's `bun:sql` driver raises `ERR_POSTGRES_CONNECTION_REFUSED` ("Failed to connect")
 * and `ERR_POSTGRES_CONNECTION_FAILED` during live PostgreSQL primary failovers, and
 * `ERR_POSTGRES_IDLE_TIMEOUT` / `ERR_POSTGRES_LIFETIME_TIMEOUT` on pooled socket expiry.
 *
 * Previously these codes were missing from `FAILOVER_ERROR_CODES` and `TRANSIENT_ERROR_CODES`,
 * so a transient `ERR_POSTGRES_CONNECTION_REFUSED` during a parent's sub-workflow poll bypassed
 * `WorkflowStoreTransientError`, falsely marked the sub-workflow step failed, and triggered
 * Saga rollback while the child was still running — permanently parking the parent in
 * `compensation-stuck` even though the child completed moments later.
 */

import { afterEach, beforeAll, describe, expect, test } from 'bun:test';
import { mkdtempSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { Queue, Worker, shutdownManager } from '../src/client';
import { WorkflowExecutor } from '../src/client/workflow/executor';
import {
  isRetryableWorkflowPgFailoverError,
  isTransientWorkflowPgError,
  runWorkflowPgFailoverRetry,
} from '../src/client/workflow/postgresConfig';
import { WorkflowStore } from '../src/client/workflow/store';
import {
  toWorkflowStoreBackend,
  type WorkflowStoreBackend,
} from '../src/client/workflow/storeBackend';
import { isTransientWorkflowEnqueueError } from '../src/client/workflow/storeBackendTypes';
import type { StepJobData } from '../src/client/workflow/types';
import { Workflow } from '../src/client/workflow/workflow';

const tempDirs: string[] = [];

function createTempDbPath(prefix: string): string {
  const dir = mkdtempSync(join(tmpdir(), `bunqueue-repro-wf-conn-${prefix}-`));
  tempDirs.push(dir);
  return join(dir, 'workflow.sqlite');
}

function makeBunPgError(code: string, message: string): Error & { code: string } {
  const err = new Error(message) as Error & { code: string };
  err.name = 'PostgresError';
  err.code = code;
  return err;
}

beforeAll(() => {
  shutdownManager();
});

afterEach(() => {
  shutdownManager();
  for (const dir of tempDirs.splice(0)) {
    rmSync(dir, { recursive: true, force: true });
  }
});

describe('Workflow PostgreSQL & TCP transient connection error classification', () => {
  test('classifies Bun pre-commit connection refusal/handshake failures as failover-retryable and pool timeouts as transient', async () => {
    const refused = makeBunPgError('ERR_POSTGRES_CONNECTION_REFUSED', 'Failed to connect');
    const failed = makeBunPgError('ERR_POSTGRES_CONNECTION_FAILED', 'Connection failed');
    const idleTimeout = makeBunPgError('ERR_POSTGRES_IDLE_TIMEOUT', 'Idle timeout');
    const lifetimeTimeout = makeBunPgError('ERR_POSTGRES_LIFETIME_TIMEOUT', 'Lifetime timeout');
    const wrappedRefused = new Error('query failed', { cause: refused });

    // Pre-commit connection errors are rollback-certain and failover-retryable
    expect(isRetryableWorkflowPgFailoverError(refused)).toBe(true);
    expect(isRetryableWorkflowPgFailoverError(failed)).toBe(true);
    expect(isRetryableWorkflowPgFailoverError(wrappedRefused)).toBe(true);

    // Post-establishment pool timeout errors are transient, NOT rollback-certain failover retries
    expect(isRetryableWorkflowPgFailoverError(idleTimeout)).toBe(false);
    expect(isRetryableWorkflowPgFailoverError(lifetimeTimeout)).toBe(false);

    // All four are transient PostgreSQL errors (must never falsely fail a running workflow)
    expect(isTransientWorkflowPgError(refused)).toBe(true);
    expect(isTransientWorkflowPgError(failed)).toBe(true);
    expect(isTransientWorkflowPgError(idleTimeout)).toBe(true);
    expect(isTransientWorkflowPgError(lifetimeTimeout)).toBe(true);
    expect(isTransientWorkflowPgError(wrappedRefused)).toBe(true);

    // Failover retry rides out ERR_POSTGRES_CONNECTION_REFUSED and ERR_POSTGRES_CONNECTION_FAILED
    let attempts = 0;
    const out = await runWorkflowPgFailoverRetry(
      async () => {
        attempts++;
        if (attempts === 1) throw refused;
        if (attempts === 2) throw failed;
        return 'ok';
      },
      () => false,
      async () => {}
    );
    expect(out).toBe('ok');
    expect(attempts).toBe(3);

    // TCP enqueue transient patterns include Failed to connect / Connection timeout / Connection error
    expect(
      isTransientWorkflowEnqueueError(
        new Error('Failed to connect to 10.30.0.223:6801: ECONNREFUSED')
      )
    ).toBe(true);
    expect(isTransientWorkflowEnqueueError(new Error('Connection timeout'))).toBe(true);
    expect(isTransientWorkflowEnqueueError(new Error('Connection error: reset by peer'))).toBe(
      true
    );
    expect(isTransientWorkflowEnqueueError(new Error('Invalid workflow input'))).toBe(false);
  });

  test('ERR_POSTGRES_CONNECTION_REFUSED during sub-workflow poll does not park parent in compensation-stuck', async () => {
    const dbPath = createTempDbPath('subwf-refused');
    const queueName = `repro-subwf-refused-${crypto.randomUUID()}`;
    const sqliteStore = new WorkflowStore(dbPath);
    const base = toWorkflowStoreBackend(sqliteStore);

    let parentCompensations = 0;
    let injectedRefusals = 0;

    const flakyBackend: WorkflowStoreBackend = {
      isAsync: true,
      ensureReady: () => base.ensureReady(),
      save: (exec) => base.save(exec),
      saveIdempotent: (exec) => base.saveIdempotent(exec),
      findChild: (parentId, name) => base.findChild(parentId, name),
      remove: (id) => base.remove(id),
      update: (exec) => base.update(exec),
      updateIfUnleased: (exec, state, idx) => base.updateIfUnleased(exec, state, idx),
      wakeWaiting: (exec, idx) => base.wakeWaiting(exec, idx),
      recordSignal: (id, ev, payload, shouldResume) =>
        base.recordSignal(id, ev, payload, shouldResume),
      restoreSignalWait: (id, ev, idx) => base.restoreSignalWait(id, ev, idx),
      parkForSignal: (id, ev, opts) => base.parkForSignal(id, ev, opts),
      parkForSleep: (id, opts) => base.parkForSleep(id, opts),
      cancelExecution: (id, reason, willCompensate) =>
        base.cancelExecution(id, reason, willCompensate),
      getStats: (name) => base.getStats(name),
      ping: () => base.ping(),
      expireWait: (failed, ev, idx, opts) => base.expireWait(failed, ev, idx, opts),
      list: (name, state, opts) => base.list(name, state, opts),
      listActive: (name) => base.listActive(name),
      listRecoverable: (opts) => base.listRecoverable(opts),
      cleanup: (maxAgeMs, states) => base.cleanup(maxAgeMs, states),
      archive: (maxAgeMs, states) => base.archive(maxAgeMs, states),
      getArchivedCount: () => base.getArchivedCount(),
      acquireNodeClaim: (id, idx) => base.acquireNodeClaim(id, idx),
      acquireCompensationClaim: (id) => base.acquireCompensationClaim(id),
      close: () => base.close(),
      async get(id: string) {
        const row = await base.get(id);
        if (
          row?.workflowName === 'soak-child' &&
          row.state === 'running' &&
          injectedRefusals === 0
        ) {
          injectedRefusals++;
          throw makeBunPgError('ERR_POSTGRES_CONNECTION_REFUSED', 'Failed to connect');
        }
        return row;
      },
    };

    const queue = new Queue(queueName, {
      embedded: true,
      defaultJobOptions: { removeOnComplete: true },
    });
    const executor = new WorkflowExecutor(flakyBackend, queue);
    const worker = new Worker(
      queueName,
      async (job) => await executor.processStep(job.data as unknown as StepJobData),
      { embedded: true, concurrency: 4 }
    );

    try {
      const childWf = new Workflow<{ val: number }>('soak-child').step('double', async (ctx) => {
        await Bun.sleep(150);
        return { doubled: ctx.input.val * 2 };
      });
      const parentWf = new Workflow<{ val: number }>('soak-subworkflow')
        .step('before', async (ctx) => ({ val: ctx.input.val }), {
          compensate: async () => {
            parentCompensations++;
          },
        })
        .subWorkflow('soak-child', (ctx) => ({ val: ctx.input.val }), {
          pollInterval: 25,
          timeout: 10_000,
        })
        .step('after', async (ctx) => ({
          final:
            (ctx.steps['sub:soak-child'] as { double: { doubled: number } }).double.doubled + 1,
        }));

      executor.register(childWf);
      executor.register(parentWf);

      const handle = await executor.start('soak-subworkflow', { val: 21 });
      const finalExec = await executor.waitForCompletion(handle.id, { timeoutMs: 10_000 });

      expect(injectedRefusals).toBe(1);
      expect(parentCompensations).toBe(0);
      expect(finalExec.state).toBe('completed');
      expect(finalExec.rollbackStatus).toBeUndefined();
      expect(finalExec.steps.after?.result).toEqual({ final: 43 });
    } finally {
      executor.close(true);
      await worker.close(true);
      await queue.close();
      sqliteStore.close();
    }
  }, 15_000);

  test('TCP Failed to connect during sub-workflow child enqueue retries cleanly without failing parent', async () => {
    const dbPath = createTempDbPath('tcp-connect-fail');
    const queueName = `repro-tcp-connect-${crypto.randomUUID()}`;
    const store = new WorkflowStore(dbPath);
    const queue = new Queue(queueName, {
      embedded: true,
      defaultJobOptions: { removeOnComplete: true },
    });

    let compensations = 0;
    let injectedConnectErrors = 0;
    const originalAdd = queue.add.bind(queue);
    (queue as unknown as { add: typeof queue.add }).add = ((
      name: string,
      data: unknown,
      opts?: unknown
    ) => {
      const payload = data as StepJobData | undefined;
      if (payload?.workflowName === 'child-connect-wf' && injectedConnectErrors === 0) {
        injectedConnectErrors++;
        return Promise.reject(
          new Error('Failed to connect to 10.30.0.223:6801: Connection refused')
        );
      }
      return originalAdd(name, data, opts as never);
    }) as typeof queue.add;

    const executor = new WorkflowExecutor(store, queue);
    const worker = new Worker(
      queueName,
      async (job) => await executor.processStep(job.data as unknown as StepJobData),
      { embedded: true, concurrency: 2 }
    );

    try {
      const childWf = new Workflow<{ n: number }>('child-connect-wf').step('work', async (ctx) => ({
        v: ctx.input.n * 3,
      }));
      const parentWf = new Workflow<{ n: number }>('connect-retry-saga')
        .step('first', async (ctx) => ({ v: ctx.input.n }), {
          compensate: async () => {
            compensations++;
          },
        })
        .subWorkflow('child-connect-wf', (ctx) => ({ n: ctx.input.n }), {
          pollInterval: 25,
          timeout: 10_000,
        })
        .step('second', async (ctx) => ({
          v: (ctx.steps['sub:child-connect-wf'] as { work: { v: number } }).work.v + 1,
        }));
      executor.register(childWf);
      executor.register(parentWf);

      const handle = await executor.start('connect-retry-saga', { n: 5 });
      const finalExec = await executor.waitForCompletion(handle.id, { timeoutMs: 10_000 });

      expect(injectedConnectErrors).toBe(1);
      expect(compensations).toBe(0);
      expect(finalExec.state).toBe('completed');
      expect(finalExec.steps.second?.result).toEqual({ v: 16 });
    } finally {
      executor.close(true);
      await worker.close(true);
      await queue.close();
      store.close();
    }
  }, 15_000);
});
