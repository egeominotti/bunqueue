/**
 * Regression test: executeWorkflowStepJob must release an acquired node lease even
 * when execution is aborted or inactive immediately after acquireNodeClaim returns.
 */

import { afterEach, describe, expect, test } from 'bun:test';
import { mkdtempSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import {
  ExecutionAbortRegistry,
  executeWorkflowStepJob,
  type StepJobRunnerDeps,
} from '../src/client/workflow/executorNodeRunner';
import { WorkflowStore } from '../src/client/workflow/store';
import {
  toWorkflowStoreBackend,
  type NodeClaimOutcome,
  type WorkflowStoreBackend,
} from '../src/client/workflow/storeBackend';
import { Workflow } from '../src/client/workflow/workflow';

const tempDirs: string[] = [];

function createFixture(opts: {
  abortLeaseBeforeReturn?: boolean;
  deactivateOnClaim?: boolean;
  currentNodeIndex?: number;
  unregisteredWorkflow?: boolean;
  releaseError?: Error;
}) {
  const dir = mkdtempSync(join(tmpdir(), 'bunqueue-repro-lease-release-'));
  tempDirs.push(dir);
  const store = new WorkflowStore(join(dir, 'workflow.sqlite'));
  const base = toWorkflowStoreBackend(store);
  const wf = new Workflow('wf-lease-release').step('s1', async () => 'done');
  const now = Date.now();
  const exec = {
    id: `wf-lease-${crypto.randomUUID()}`,
    workflowName: 'wf-lease-release',
    state: 'running' as const,
    input: { ok: true },
    steps: {},
    currentNodeIndex: opts.currentNodeIndex ?? 0,
    signals: {},
    createdAt: now,
    updatedAt: now,
  };
  store.save(exec);

  let active = true;
  let releaseCalls = 0;

  const wrapped: WorkflowStoreBackend = new Proxy(base, {
    get(target, prop, receiver) {
      if (prop === 'acquireNodeClaim') {
        return async (executionId: string, nodeIndex: number): Promise<NodeClaimOutcome> => {
          const claim = await target.acquireNodeClaim(executionId, nodeIndex);
          if (claim.kind !== 'acquired') return claim;
          if (opts.deactivateOnClaim) active = false;
          const controller = new AbortController();
          if (opts.abortLeaseBeforeReturn) controller.abort(new Error('lease already lost'));
          return {
            kind: 'acquired',
            exec: claim.exec,
            lease: {
              ...claim.lease,
              signal: controller.signal,
              async release(): Promise<void> {
                releaseCalls++;
                await claim.lease.release();
                if (opts.releaseError) throw opts.releaseError;
              },
            },
          };
        };
      }
      const value = Reflect.get(target, prop, receiver);
      return typeof value === 'function' ? value.bind(target) : value;
    },
  });

  const deps: StepJobRunnerDeps = {
    store: wrapped,
    emitter: null,
    nodesInFlight: new Set<string>(),
    aborts: new ExecutionAbortRegistry(),
    resolveWorkflow: () => (opts.unregisteredWorkflow ? undefined : wf),
    isActive: () => active,
    assertActive: () => {
      if (!active) throw new Error('inactive');
    },
    createNodeDeps: () => {
      throw new Error('node execution must not run when aborted or inactive');
    },
    compensate: async () => {},
    scheduleTimeoutCheck: () => {},
  };

  return {
    deps,
    store,
    execId: exec.id,
    getReleaseCalls: () => releaseCalls,
  };
}

afterEach(() => {
  for (const dir of tempDirs.splice(0)) {
    rmSync(dir, { recursive: true, force: true });
  }
});

describe('executeWorkflowStepJob lease release and error precedence', () => {
  test('releases acquired lease when lease.signal is already aborted on acquireNodeClaim return', async () => {
    const fixture = createFixture({ abortLeaseBeforeReturn: true });
    try {
      const result = await executeWorkflowStepJob(fixture.deps, {
        executionId: fixture.execId,
        workflowName: 'wf-lease-release',
        nodeIndex: 0,
      });
      expect(result).toBeNull();
      expect(fixture.getReleaseCalls()).toBe(1);
      expect(fixture.deps.nodesInFlight.size).toBe(0);
    } finally {
      fixture.store.close();
    }
  });

  test('releases acquired lease when executor becomes inactive during acquireNodeClaim', async () => {
    const fixture = createFixture({ deactivateOnClaim: true });
    try {
      const result = await executeWorkflowStepJob(fixture.deps, {
        executionId: fixture.execId,
        workflowName: 'wf-lease-release',
        nodeIndex: 0,
      });
      expect(result).toBeNull();
      expect(fixture.getReleaseCalls()).toBe(1);
      expect(fixture.deps.nodesInFlight.size).toBe(0);
    } finally {
      fixture.store.close();
    }
  });

  test('preserves original body error instead of masking it with a non-transient release error', async () => {
    const fixture = createFixture({
      unregisteredWorkflow: true,
      releaseError: new Error('release-cleanup-boom'),
    });
    try {
      await expect(
        executeWorkflowStepJob(fixture.deps, {
          executionId: fixture.execId,
          workflowName: 'wf-lease-release',
          nodeIndex: 0,
        })
      ).rejects.toThrow('Workflow "wf-lease-release" not registered');
      expect(fixture.getReleaseCalls()).toBe(1);
      expect(fixture.deps.nodesInFlight.size).toBe(0);
    } finally {
      fixture.store.close();
    }
  });

  test('propagates a non-transient release error when node execution succeeds', async () => {
    const fixture = createFixture({
      currentNodeIndex: 1,
      releaseError: new Error('release-cleanup-boom'),
    });
    try {
      await expect(
        executeWorkflowStepJob(fixture.deps, {
          executionId: fixture.execId,
          workflowName: 'wf-lease-release',
          nodeIndex: 1,
        })
      ).rejects.toThrow('release-cleanup-boom');
      expect(fixture.getReleaseCalls()).toBe(1);
      expect(fixture.deps.nodesInFlight.size).toBe(0);
    } finally {
      fixture.store.close();
    }
  });

  test('suppresses a transient PostgreSQL release error when node execution succeeds', async () => {
    const transientPgErr = Object.assign(
      new Error('terminating connection due to admin shutdown'),
      {
        code: '57P01',
      }
    );
    const fixture = createFixture({
      currentNodeIndex: 1,
      releaseError: transientPgErr,
    });
    try {
      const result = await executeWorkflowStepJob(fixture.deps, {
        executionId: fixture.execId,
        workflowName: 'wf-lease-release',
        nodeIndex: 1,
      });
      expect(result).toBeNull();
      expect(fixture.getReleaseCalls()).toBe(1);
      expect(fixture.deps.nodesInFlight.size).toBe(0);
    } finally {
      fixture.store.close();
    }
  });
});
