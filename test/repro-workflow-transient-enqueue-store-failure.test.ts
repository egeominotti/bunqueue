/**
 * Regression test for Proxmox D5B:
 * WorkflowExecutor must NOT mark a healthy execution `failed` or trigger spurious Saga
 * rollback when post-advance `enqueueWorkflowStep` or an internal store write fails with
 * a transient broker/PostgreSQL crash error. User step errors must still fail and roll back.
 */

import { afterEach, beforeAll, describe, expect, test } from 'bun:test';
import { mkdtempSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { Queue, Worker, shutdownManager } from '../src/client';
import { Workflow } from '../src/client/workflow/workflow';
import { WorkflowExecutor } from '../src/client/workflow/executor';
import { WorkflowStore } from '../src/client/workflow/store';
import {
  toWorkflowStoreBackend,
  type NodeClaimOutcome,
  type WorkflowStoreBackend,
} from '../src/client/workflow/storeBackend';
import type { Execution, StepJobData } from '../src/client/workflow/types';

const tempDirs: string[] = [];

function createTempDbPath(prefix: string): string {
  const dir = mkdtempSync(join(tmpdir(), `bunqueue-repro-wf-${prefix}-`));
  tempDirs.push(dir);
  return join(dir, 'workflow.sqlite');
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

describe('Workflow transient enqueue and store crash durability (Proxmox D5B)', () => {
  test('post-advance enqueue failure does not mark workflow failed or trigger spurious Saga rollback', async () => {
    const dbPath = createTempDbPath('enqueue-err');
    const queueName = `repro-wf-enqueue-${crypto.randomUUID()}`;
    const store = new WorkflowStore(dbPath);
    const queue = new Queue(queueName, {
      embedded: true,
      defaultJobOptions: { removeOnComplete: true },
    });

    let compensations = 0;
    let injectedFailures = 0;
    const originalAdd = queue.add.bind(queue);
    (queue as unknown as { add: typeof queue.add }).add = ((
      name: string,
      data: unknown,
      opts?: unknown
    ) => {
      const payload = data as StepJobData | undefined;
      if (payload?.nodeIndex === 1 && injectedFailures === 0) {
        injectedFailures++;
        return Promise.reject(new Error('Internal server error'));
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
      const wf = new Workflow<{ amount: number }>('order-saga')
        .step('charge', async (ctx) => ({ charged: ctx.input.amount }), {
          compensate: async () => {
            compensations++;
          },
        })
        .step('fulfill', async (ctx) => ({
          done: true,
          total: (ctx.steps.charge as { charged: number }).charged + 1,
        }));
      executor.register(wf);

      const handle = await executor.start('order-saga', { amount: 42 });
      const finalExec = await executor.waitForCompletion(handle.id, { timeoutMs: 10_000 });

      expect(injectedFailures).toBe(1);
      expect(compensations).toBe(0);
      expect(finalExec.state).toBe('completed');
      expect(finalExec.failureReason).toBeUndefined();
      expect(finalExec.rollbackStatus).toBeUndefined();
      expect(finalExec.steps.charge?.status).toBe('completed');
      expect(finalExec.steps.fulfill?.result).toEqual({ done: true, total: 43 });
    } finally {
      executor.close(true);
      await worker.close(true);
      await queue.close();
      store.close();
    }
  }, 15_000);

  test('transient PostgreSQL disconnect during internal lease.update does not fail workflow or run Saga rollback', async () => {
    const dbPath = createTempDbPath('store-disconnect');
    const queueName = `repro-wf-store-${crypto.randomUUID()}`;
    const sqliteStore = new WorkflowStore(dbPath);
    const baseBackend = toWorkflowStoreBackend(sqliteStore);

    let injectedStoreDisconnects = 0;
    const flakyBackend: WorkflowStoreBackend = {
      isAsync: true,
      ensureReady: () => baseBackend.ensureReady(),
      save: (exec) => baseBackend.save(exec),
      saveIdempotent: (exec) => baseBackend.saveIdempotent(exec),
      get: (id) => baseBackend.get(id),
      findChild: (parentId, name) => baseBackend.findChild(parentId, name),
      remove: (id) => baseBackend.remove(id),
      update: (exec) => baseBackend.update(exec),
      updateIfUnleased: (exec, state, idx) => baseBackend.updateIfUnleased(exec, state, idx),
      wakeWaiting: (exec, idx) => baseBackend.wakeWaiting(exec, idx),
      recordSignal: (id, ev, payload, shouldResume) =>
        baseBackend.recordSignal(id, ev, payload, shouldResume),
      restoreSignalWait: (id, ev, idx) => baseBackend.restoreSignalWait(id, ev, idx),
      parkForSignal: (id, ev, opts) => baseBackend.parkForSignal(id, ev, opts),
      parkForSleep: (id, opts) => baseBackend.parkForSleep(id, opts),
      cancelExecution: (id, reason, willCompensate) =>
        baseBackend.cancelExecution(id, reason, willCompensate),
      getStats: (name) => baseBackend.getStats(name),
      ping: () => baseBackend.ping(),
      expireWait: (failed, ev, idx, opts) => baseBackend.expireWait(failed, ev, idx, opts),
      list: (name, state, opts) => baseBackend.list(name, state, opts),
      listActive: (name) => baseBackend.listActive(name),
      listRecoverable: (opts) => baseBackend.listRecoverable(opts),
      cleanup: (maxAgeMs, states) => baseBackend.cleanup(maxAgeMs, states),
      archive: (maxAgeMs, states) => baseBackend.archive(maxAgeMs, states),
      getArchivedCount: () => baseBackend.getArchivedCount(),
      acquireCompensationClaim: (id) => baseBackend.acquireCompensationClaim(id),
      close: () => baseBackend.close(),
      async acquireNodeClaim(executionId: string, nodeIndex: number): Promise<NodeClaimOutcome> {
        const claim = await baseBackend.acquireNodeClaim(executionId, nodeIndex);
        if (claim.kind !== 'acquired') return claim;
        return {
          kind: 'acquired',
          exec: claim.exec,
          lease: {
            ...claim.lease,
            async update(exec: Execution): Promise<void> {
              if (nodeIndex === 1 && injectedStoreDisconnects === 0) {
                injectedStoreDisconnects++;
                const err = new Error('Connection closed') as Error & { code: string };
                err.code = 'ERR_POSTGRES_CONNECTION_CLOSED';
                throw err;
              }
              await claim.lease.update(exec);
            },
          },
        };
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
      { embedded: true, concurrency: 2 }
    );

    let compensations = 0;
    try {
      const wf = new Workflow<{ n: number }>('store-crash-saga')
        .step('reserve', async (ctx) => ({ reserved: ctx.input.n }), {
          compensate: async () => {
            compensations++;
          },
        })
        .step('ship', async (ctx) => ({
          shipped: (ctx.steps.reserve as { reserved: number }).reserved * 2,
        }));
      executor.register(wf);

      const handle = await executor.start('store-crash-saga', { n: 21 });
      const finalExec = await executor.waitForCompletion(handle.id, { timeoutMs: 10_000 });

      expect(injectedStoreDisconnects).toBe(1);
      expect(compensations).toBe(0);
      expect(finalExec.state).toBe('completed');
      expect(finalExec.failureReason).toBeUndefined();
      expect(finalExec.steps.ship?.result).toEqual({ shipped: 42 });
    } finally {
      executor.close(true);
      await worker.close(true);
      await queue.close();
      sqliteStore.close();
    }
  }, 15_000);

  test('control: user step throwing a PostgreSQL-like error still fails workflow and executes Saga rollback', async () => {
    const dbPath = createTempDbPath('user-pg-err');
    const queueName = `repro-wf-user-err-${crypto.randomUUID()}`;
    const store = new WorkflowStore(dbPath);
    const queue = new Queue(queueName, {
      embedded: true,
      defaultJobOptions: { removeOnComplete: true },
    });
    const executor = new WorkflowExecutor(store, queue);
    const worker = new Worker(
      queueName,
      async (job) => await executor.processStep(job.data as unknown as StepJobData),
      { embedded: true, concurrency: 2 }
    );

    let compensations = 0;
    try {
      const wf = new Workflow('user-db-error-saga')
        .step('debit', async () => ({ debited: true }), {
          compensate: async () => {
            compensations++;
          },
        })
        .step(
          'external-db-call',
          async () => {
            const err = new Error('Connection closed') as Error & { code: string };
            err.code = 'ERR_POSTGRES_CONNECTION_CLOSED';
            throw err;
          },
          { retry: 1 }
        );
      executor.register(wf);

      const handle = await executor.start('user-db-error-saga', {});
      const finalExec = await executor.waitForCompletion(handle.id, { timeoutMs: 10_000 });

      expect(finalExec.state).toBe('failed');
      expect(finalExec.rollbackStatus).toBe('completed');
      expect(compensations).toBe(1);
    } finally {
      executor.close(true);
      await worker.close(true);
      await queue.close();
      store.close();
    }
  }, 15_000);

  test('transient PG disconnect during subWorkflow child start does not fail parent or trigger Saga rollback', async () => {
    const dbPath = createTempDbPath('subwf-start');
    const queueName = `repro-wf-subwf-${crypto.randomUUID()}`;
    const sqliteStore = new WorkflowStore(dbPath);
    const baseBackend = toWorkflowStoreBackend(sqliteStore);

    let injectedSubStartDisconnects = 0;
    const flakyBackend: WorkflowStoreBackend = {
      isAsync: true,
      ensureReady: () => baseBackend.ensureReady(),
      async save(exec) {
        if (exec.workflowName === 'child-wf' && injectedSubStartDisconnects === 0) {
          injectedSubStartDisconnects++;
          const err = new Error('Connection closed') as Error & { code: string };
          err.code = 'ERR_POSTGRES_CONNECTION_CLOSED';
          throw err;
        }
        return baseBackend.save(exec);
      },
      saveIdempotent: (exec) => baseBackend.saveIdempotent(exec),
      get: (id) => baseBackend.get(id),
      findChild: (parentId, name) => baseBackend.findChild(parentId, name),
      remove: (id) => baseBackend.remove(id),
      update: (exec) => baseBackend.update(exec),
      updateIfUnleased: (exec, state, idx) => baseBackend.updateIfUnleased(exec, state, idx),
      wakeWaiting: (exec, idx) => baseBackend.wakeWaiting(exec, idx),
      recordSignal: (id, ev, payload, shouldResume) =>
        baseBackend.recordSignal(id, ev, payload, shouldResume),
      restoreSignalWait: (id, ev, idx) => baseBackend.restoreSignalWait(id, ev, idx),
      parkForSignal: (id, ev, opts) => baseBackend.parkForSignal(id, ev, opts),
      parkForSleep: (id, opts) => baseBackend.parkForSleep(id, opts),
      cancelExecution: (id, reason, willCompensate) =>
        baseBackend.cancelExecution(id, reason, willCompensate),
      getStats: (name) => baseBackend.getStats(name),
      ping: () => baseBackend.ping(),
      expireWait: (failed, ev, idx, opts) => baseBackend.expireWait(failed, ev, idx, opts),
      list: (name, state, opts) => baseBackend.list(name, state, opts),
      listActive: (name) => baseBackend.listActive(name),
      listRecoverable: (opts) => baseBackend.listRecoverable(opts),
      cleanup: (maxAgeMs, states) => baseBackend.cleanup(maxAgeMs, states),
      archive: (maxAgeMs, states) => baseBackend.archive(maxAgeMs, states),
      getArchivedCount: () => baseBackend.getArchivedCount(),
      acquireNodeClaim: (id, idx) => baseBackend.acquireNodeClaim(id, idx),
      acquireCompensationClaim: (id) => baseBackend.acquireCompensationClaim(id),
      close: () => baseBackend.close(),
    };

    const queue = new Queue(queueName, {
      embedded: true,
      defaultJobOptions: { removeOnComplete: true },
    });
    const executor = new WorkflowExecutor(flakyBackend, queue);
    const worker = new Worker(
      queueName,
      async (job) => await executor.processStep(job.data as unknown as StepJobData),
      { embedded: true, concurrency: 2 }
    );

    let compensations = 0;
    try {
      const child = new Workflow<{ v: number }>('child-wf').step('double', async (ctx) => ({
        out: ctx.input.v * 2,
      }));
      const parent = new Workflow<{ v: number }>('parent-wf')
        .step('reserve', async (ctx) => ({ reserved: ctx.input.v }), {
          compensate: async () => {
            compensations++;
          },
        })
        .subWorkflow('child-wf', (ctx) => ({ v: ctx.input.v }));
      executor.register(child);
      executor.register(parent);

      const handle = await executor.start('parent-wf', { v: 21 });
      const finalExec = await executor.waitForCompletion(handle.id, { timeoutMs: 10_000 });

      expect(injectedSubStartDisconnects).toBe(1);
      expect(compensations).toBe(0);
      expect(finalExec.state).toBe('completed');
      expect(finalExec.steps['sub:child-wf']?.status).toBe('completed');
    } finally {
      executor.close(true);
      await worker.close(true);
      await queue.close();
      sqliteStore.close();
    }
  }, 15_000);

  test('transient broker enqueue error during subWorkflow child start does not fail parent; unregistered child still fails', async () => {
    const dbPath = createTempDbPath('subwf-enqueue');
    const queueName = `repro-wf-subwf-enq-${crypto.randomUUID()}`;
    const store = new WorkflowStore(dbPath);
    const queue = new Queue(queueName, {
      embedded: true,
      defaultJobOptions: { removeOnComplete: true },
    });

    let injectedChildEnqueueErrors = 0;
    const originalAdd = queue.add.bind(queue);
    (queue as unknown as { add: typeof queue.add }).add = ((
      name: string,
      data: unknown,
      opts?: unknown
    ) => {
      const payload = data as StepJobData | undefined;
      if (payload?.workflowName === 'child-enq-wf' && injectedChildEnqueueErrors === 0) {
        injectedChildEnqueueErrors++;
        return Promise.reject(new Error('Internal server error'));
      }
      return originalAdd(name, data, opts as never);
    }) as typeof queue.add;

    const executor = new WorkflowExecutor(store, queue);
    const worker = new Worker(
      queueName,
      async (job) => await executor.processStep(job.data as unknown as StepJobData),
      { embedded: true, concurrency: 2 }
    );

    let compensations = 0;
    let controlCompensations = 0;
    try {
      const child = new Workflow<{ v: number }>('child-enq-wf').step('work', async (ctx) => ({
        doubled: ctx.input.v * 2,
      }));
      const parent = new Workflow<{ v: number }>('parent-enq-wf')
        .step('reserve', async (ctx) => ({ reserved: ctx.input.v }), {
          compensate: async () => {
            compensations++;
          },
        })
        .subWorkflow('child-enq-wf', (ctx) => ({ v: ctx.input.v }));
      const badParent = new Workflow('bad-parent-wf')
        .step('reserve', async () => ({ reserved: true }), {
          compensate: async () => {
            controlCompensations++;
          },
        })
        .subWorkflow('missing-child-wf', () => ({}));
      executor.register(child);
      executor.register(parent);
      executor.register(badParent);

      const handle = await executor.start('parent-enq-wf', { v: 7 });
      const finalExec = await executor.waitForCompletion(handle.id, { timeoutMs: 10_000 });
      expect(injectedChildEnqueueErrors).toBe(1);
      expect(compensations).toBe(0);
      expect(finalExec.state).toBe('completed');

      const badHandle = await executor.start('bad-parent-wf', {});
      const badExec = await executor.waitForCompletion(badHandle.id, { timeoutMs: 10_000 });
      expect(badExec.state).toBe('failed');
      expect(badExec.rollbackStatus).toBe('completed');
      expect(controlCompensations).toBe(1);
    } finally {
      executor.close(true);
      await worker.close(true);
      await queue.close();
      store.close();
    }
  }, 15_000);
});
