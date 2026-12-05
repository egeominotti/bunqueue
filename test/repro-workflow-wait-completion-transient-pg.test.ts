/**
 * Regression test for Proxmox Phase 2 P6 finding:
 * `Engine.waitForCompletion()` must NOT immediately abort with a transient PostgreSQL
 * disconnect (`ERR_POSTGRES_CONNECTION_CLOSED`, `57P03`, `ECONNREFUSED`, etc.) while
 * polling during a DB VM power-cut / failover. Non-transient errors and timeout expiry
 * must still reject promptly.
 */

import { describe, expect, test } from 'bun:test';
import { waitForWorkflowCompletion } from '../src/client/workflow/waitCompletion';
import type { WorkflowStoreBackend } from '../src/client/workflow/storeBackend';
import type { Execution } from '../src/client/workflow/types';

function makeExecution(state: Execution['state'], overrides: Partial<Execution> = {}): Execution {
  const now = Date.now();
  return {
    id: 'wf_wait_transient_1',
    workflowName: 'resilient-wf',
    state,
    input: { n: 1 },
    steps: state === 'completed' ? { s1: { status: 'completed', result: 42 } } : {},
    currentNodeIndex: state === 'completed' ? 1 : 0,
    signals: {},
    createdAt: now,
    updatedAt: now,
    ...overrides,
  };
}

function makeStubStore(overrides: Partial<WorkflowStoreBackend>): WorkflowStoreBackend {
  return {
    isAsync: true,
    ensureReady: async () => {},
    get: async () => null,
    ...overrides,
  } as unknown as WorkflowStoreBackend;
}

describe('waitForWorkflowCompletion transient PostgreSQL disconnect resilience (Proxmox P6)', () => {
  test('rides out transient ERR_POSTGRES_CONNECTION_CLOSED on initial read and mid-wait polls until completion', async () => {
    let getCalls = 0;
    const store = makeStubStore({
      async get() {
        getCalls++;
        if (getCalls === 1) {
          const err = new Error('Connection closed') as Error & { code: string };
          err.code = 'ERR_POSTGRES_CONNECTION_CLOSED';
          throw err;
        }
        if (getCalls === 2) return makeExecution('running');
        if (getCalls === 3) {
          const err = new Error('the database system is starting up') as Error & {
            errno: string;
          };
          err.errno = '57P03';
          throw err;
        }
        if (getCalls === 4) {
          const err = new Error('Connection closed') as Error & { code: string };
          err.code = 'ERR_POSTGRES_CONNECTION_CLOSED';
          throw err;
        }
        return makeExecution('completed');
      },
    });

    const settled = await waitForWorkflowCompletion(
      {
        store,
        emitter: null,
        assertActive: () => {},
        isActive: () => true,
      },
      'wf_wait_transient_1',
      { timeoutMs: 5_000, pollIntervalMs: 25 }
    );

    expect(getCalls).toBe(5);
    expect(settled.state).toBe('completed');
    expect(settled.steps.s1?.result).toBe(42);
  });

  test('rides out transient ensureReady failure during initial DB reboot', async () => {
    let readyCalls = 0;
    const store = makeStubStore({
      async ensureReady() {
        readyCalls++;
        if (readyCalls <= 2) {
          const err = new Error('connect ECONNREFUSED') as Error & { code: string };
          err.code = 'ECONNREFUSED';
          throw err;
        }
      },
      async get() {
        return makeExecution('completed');
      },
    });

    const settled = await waitForWorkflowCompletion(
      {
        store,
        emitter: null,
        assertActive: () => {},
        isActive: () => true,
      },
      'wf_wait_transient_1',
      { timeoutMs: 5_000, pollIntervalMs: 25 }
    );

    expect(readyCalls).toBe(3);
    expect(settled.state).toBe('completed');
  });

  test('control: non-transient store error still rejects immediately', async () => {
    let calls = 0;
    const store = makeStubStore({
      async get() {
        calls++;
        throw new Error('corrupt workflow row payload');
      },
    });

    await expect(
      waitForWorkflowCompletion(
        {
          store,
          emitter: null,
          assertActive: () => {},
          isActive: () => true,
        },
        'wf_wait_transient_1',
        { timeoutMs: 5_000, pollIntervalMs: 25 }
      )
    ).rejects.toThrow('corrupt workflow row payload');
    expect(calls).toBe(1);
  });

  test('rejects with timeout when transient PostgreSQL disconnects persist past timeoutMs', async () => {
    const store = makeStubStore({
      async get() {
        const err = new Error('Connection closed') as Error & { code: string };
        err.code = 'ERR_POSTGRES_CONNECTION_CLOSED';
        throw err;
      },
    });

    await expect(
      waitForWorkflowCompletion(
        {
          store,
          emitter: null,
          assertActive: () => {},
          isActive: () => true,
        },
        'wf_wait_transient_1',
        { timeoutMs: 180, pollIntervalMs: 25 }
      )
    ).rejects.toThrow(/Timed out waiting for execution/);
  });

  test('enforces timeoutMs immediately even while an in-flight store.get() is hung', async () => {
    const gate: { release: (() => void) | null; timer: ReturnType<typeof setTimeout> | null } = {
      release: null,
      timer: null,
    };
    const store = makeStubStore({
      async get() {
        await new Promise<void>((resolve) => {
          gate.release = resolve;
          gate.timer = setTimeout(resolve, 1_500);
          gate.timer.unref?.();
        });
        return makeExecution('running');
      },
    });

    const t0 = Date.now();
    try {
      await expect(
        waitForWorkflowCompletion(
          {
            store,
            emitter: null,
            assertActive: () => {},
            isActive: () => true,
          },
          'wf_wait_transient_1',
          { timeoutMs: 120, pollIntervalMs: 25 }
        )
      ).rejects.toThrow(/Timed out waiting for execution/);
      expect(Date.now() - t0).toBeLessThan(600);
    } finally {
      if (gate.timer) clearTimeout(gate.timer);
      gate.release?.();
    }
  });
});
