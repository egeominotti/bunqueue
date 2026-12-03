import { afterEach, describe, expect, test } from 'bun:test';
import { BatchExecution } from '../src/client/worker/batchExecution';
import type { FlowJobData, Job } from '../src/client/types';

function makeJob(id: string, value: number): Job<{ value: number } & FlowJobData> {
  return {
    id,
    name: 'batch-item',
    data: { value },
    queueName: 'batch-q',
    attemptsMade: 0,
    timestamp: Date.now(),
    progress: 0,
    updateProgress: async () => {},
    log: async () => {},
    getState: async () => 'active',
    remove: async () => {},
    retry: async () => {},
    getChildrenValues: async () => ({}),
    updateData: async () => {},
    promote: async () => {},
    changeDelay: async () => {},
    changePriority: async () => {},
    extendLock: async () => 0,
    clearLogs: async () => {},
    getDependencies: async () => ({ processed: {}, unprocessed: [] }),
    getDependenciesCount: async () => ({ processed: 0, unprocessed: 0 }),
    moveToCompleted: async () => null,
    moveToFailed: async () => {},
    moveToWait: async () => false,
    moveToDelayed: async () => {},
    moveToWaitingChildren: async () => false,
    waitUntilFinished: async () => undefined,
    discard: () => {},
    getFailedChildrenValues: async () => ({}),
    getIgnoredChildrenFailures: async () => ({}),
    removeChildDependency: async () => false,
    removeDeduplicationKey: async () => false,
    removeUnprocessedChildren: async () => {},
    isWaiting: async () => false,
    isActive: async () => true,
    isDelayed: async () => false,
    isCompleted: async () => false,
    isFailed: async () => false,
    isWaitingChildren: async () => false,
    asJSON: () => ({}) as ReturnType<Job['asJSON']>,
    opts: {},
  } as unknown as Job<{ value: number } & FlowJobData>;
}

const origWithResolvers = Promise.withResolvers;
const origAbortSignalAny = AbortSignal.any;

afterEach(() => {
  Object.defineProperty(Promise, 'withResolvers', {
    value: origWithResolvers,
    configurable: true,
    writable: true,
  });
  Object.defineProperty(AbortSignal, 'any', {
    value: origAbortSignalAny,
    configurable: true,
    writable: true,
  });
});

describe('BatchExecution Node.js 20 compatibility (W1-1)', () => {
  test('works when Promise.withResolvers is unavailable (Node 20)', async () => {
    Object.defineProperty(Promise, 'withResolvers', {
      value: undefined,
      configurable: true,
      writable: true,
    });

    const batch = new BatchExecution<{ value: number }, number>(async (leader) => {
      const members = leader.getBatch?.() ?? [leader];
      return members.reduce((sum, item) => sum + item.data.value, 0);
    }, 2);

    const h0 = batch.handler(0);
    const h1 = batch.handler(1);
    const [r0, r1] = await Promise.all([h0(makeJob('1', 10)), h1(makeJob('2', 32))]);
    expect(r0).toBe(42);
    expect(r1).toBe(42);
  });

  test('works and propagates aborts with cleanup when AbortSignal.any is unavailable (Node 20.0-20.2)', async () => {
    Object.defineProperty(AbortSignal, 'any', {
      value: undefined,
      configurable: true,
      writable: true,
    });

    const c0 = new AbortController();
    const c1 = new AbortController();
    let observedSignal: AbortSignal | undefined;
    let release!: () => void;
    const gate = new Promise<void>((res) => {
      release = res;
    });

    const batch = new BatchExecution<{ value: number }, string>(async (_leader, ctx) => {
      observedSignal = ctx?.signal;
      await gate;
      return observedSignal?.aborted ? 'aborted' : 'ok';
    }, 2);

    const h0 = batch.handler(0);
    const h1 = batch.handler(1);
    const p = Promise.all([
      h0(makeJob('1', 1), { signal: c0.signal }),
      h1(makeJob('2', 2), { signal: c1.signal }),
    ]);

    await Bun.sleep(10);
    expect(observedSignal).toBeDefined();
    expect(observedSignal?.aborted).toBe(false);

    const reason = new Error('slot aborted');
    c1.abort(reason);
    expect(observedSignal?.aborted).toBe(true);
    expect(observedSignal?.reason).toBe(reason);
    release();

    const [r0, r1] = await p;
    expect(r0).toBe('aborted');
    expect(r1).toBe('aborted');
  });

  test('fallback immediately aborts when an input signal is already aborted', async () => {
    Object.defineProperty(AbortSignal, 'any', {
      value: undefined,
      configurable: true,
      writable: true,
    });

    const c0 = new AbortController();
    const preReason = new Error('already aborted');
    c0.abort(preReason);
    const c1 = new AbortController();
    let seenReason: unknown;
    let seenAborted = false;

    const batch = new BatchExecution<{ value: number }, boolean>(async (_leader, ctx) => {
      seenReason = ctx?.signal.reason;
      seenAborted = ctx?.signal.aborted === true;
      return true;
    }, 2);

    await expect(
      Promise.all([
        batch.handler(0)(makeJob('1', 1), { signal: c0.signal }),
        batch.handler(1)(makeJob('2', 2), { signal: c1.signal }),
      ])
    ).rejects.toBe(preReason);
    expect(seenAborted).toBe(true);
    expect(seenReason).toBe(preReason);
  });
});
