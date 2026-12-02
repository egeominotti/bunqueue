import { describe, expect, test } from 'bun:test';
import { executeTopAction } from '../src/cli/top/actions';
import { createDemoDataSource } from '../src/cli/top/demo';
import { runInteractiveTui, type TopInteractiveIo } from '../src/cli/top/interactive';
import { applySnapshot, createInitialState } from '../src/cli/top/state';
import type {
  DlqTriageSummary,
  JobInspectData,
  QueueInspectData,
  TopCliOptions,
  TopDataSource,
  TopSnapshot,
  TopState,
} from '../src/cli/top/types';

const BASE_OPTS: TopCliOptions = {
  intervalMs: 1000,
  once: false,
  demo: true,
  view: 'queues',
  theme: 'cyber',
  dlqLimit: 200,
};

function deferred<T>() {
  let resolve!: (value: T) => void;
  let reject!: (reason?: unknown) => void;
  const promise = new Promise<T>((res, rej) => {
    resolve = res;
    reject = rej;
  });
  return { promise, resolve, reject };
}

describe('bunqueue top: executeTopAction stale-reply guards', () => {
  test('ignores stale inspect-queue, inspect-job, and load-dlq replies after navigation', async () => {
    const demo = createDemoDataSource();
    const initialSnap = await demo.fetchSnapshot();
    const qGate = deferred<QueueInspectData>();
    const jGate = deferred<JobInspectData>();
    const dGate = deferred<DlqTriageSummary>();

    const source: TopDataSource = {
      ...demo,
      fetchQueueDetail: () => qGate.promise,
      fetchJobDetail: () => jGate.promise,
      fetchDlqTriage: () => dGate.promise,
    };

    let state: TopState = applySnapshot(createInitialState(BASE_OPTS), initialSnap);
    state = {
      ...state,
      inspectQueue: 'billing-webhooks',
      inspectJobId: 'job-a',
      view: 'dlq',
      dlqQueue: 'billing-webhooks',
    };
    let redraws = 0;

    const pQueue = executeTopAction(
      source,
      { type: 'inspect-queue', queue: 'billing-webhooks' },
      BASE_OPTS,
      () => state,
      (s) => {
        state = s;
      },
      async () => {},
      () => {
        redraws += 1;
      }
    );
    const pJob = executeTopAction(
      source,
      { type: 'inspect-job', jobId: 'job-a' },
      BASE_OPTS,
      () => state,
      (s) => {
        state = s;
      },
      async () => {},
      () => {
        redraws += 1;
      }
    );
    const pDlq = executeTopAction(
      source,
      { type: 'load-dlq', queue: 'billing-webhooks' },
      BASE_OPTS,
      () => state,
      (s) => {
        state = s;
      },
      async () => {},
      () => {
        redraws += 1;
      }
    );

    // Operator navigates away before any of the three requests finish
    state = {
      ...state,
      inspectQueue: 'emails-transactional',
      inspectJobId: 'job-b',
      dlqQueue: 'ai-agent-runs',
    };

    qGate.resolve(await demo.fetchQueueDetail('billing-webhooks'));
    jGate.resolve(await demo.fetchJobDetail('job-a'));
    dGate.resolve(await demo.fetchDlqTriage('billing-webhooks', 200));

    await Promise.all([pQueue, pJob, pDlq]);

    expect(state.inspectData).toBeNull();
    expect(state.inspectJobData).toBeNull();
    expect(state.dlqTriage).toBeNull();
    expect(redraws).toBe(0);
  });

  test('cancel-job only clears inspectJobId when operator is still viewing that exact job', async () => {
    const demo = createDemoDataSource();
    const initialSnap = await demo.fetchSnapshot();
    const cancelGate = deferred<void>();
    const source: TopDataSource = {
      ...demo,
      cancelJob: () => cancelGate.promise,
    };

    let state: TopState = applySnapshot(createInitialState(BASE_OPTS), initialSnap);
    state = { ...state, inspectQueue: 'billing-webhooks', inspectJobId: 'job-old' };

    const pending = executeTopAction(
      source,
      { type: 'cancel-job', jobId: 'job-old' },
      BASE_OPTS,
      () => state,
      (s) => {
        state = s;
      },
      async () => {},
      () => {}
    );

    // Operator already navigated to another job before cancel resolves
    state = { ...state, inspectJobId: 'job-new' };
    cancelGate.resolve();
    await pending;

    expect(state.inspectJobId).toBe('job-new');
  });
});

function createTestIo(opts: { throwOnRawMode?: boolean; throwOnExitWrite?: boolean } = {}) {
  const writes: string[] = [];
  const inputListeners = new Set<(chunk: Buffer | string) => void>();
  const endListeners = new Set<() => void>();
  const resizeListeners = new Set<() => void>();
  const signalListeners = new Map<string, Set<() => void>>();
  let rawModeState = false;
  let paused = false;
  let size = { cols: 110, rows: 30 };

  const io: TopInteractiveIo = {
    color: false,
    getSize: () => size,
    write: (text) => {
      if (opts.throwOnExitWrite && text.includes('\x1b[?1049l')) {
        throw new Error('EPIPE: broken pipe');
      }
      writes.push(text);
    },
    setRawMode: (raw) => {
      if (raw && opts.throwOnRawMode) throw new Error('TTY raw mode unavailable');
      rawModeState = raw;
    },
    resumeInput: () => {
      paused = false;
    },
    pauseInput: () => {
      paused = true;
    },
    onInput: (fn) => inputListeners.add(fn),
    offInput: (fn) => inputListeners.delete(fn),
    onInputEnd: (fn) => endListeners.add(fn),
    offInputEnd: (fn) => endListeners.delete(fn),
    onResize: (fn) => resizeListeners.add(fn),
    offResize: (fn) => resizeListeners.delete(fn),
    onSignal: (sig, fn) => {
      let set = signalListeners.get(sig);
      if (!set) {
        set = new Set();
        signalListeners.set(sig, set);
      }
      set.add(fn);
    },
    offSignal: (sig, fn) => {
      signalListeners.get(sig)?.delete(fn);
    },
  };

  return {
    io,
    writes,
    getRawMode: () => rawModeState,
    isPaused: () => paused,
    sendKey: (chunk: string) => {
      for (const fn of [...inputListeners]) fn(chunk);
    },
    sendEnd: () => {
      for (const fn of [...endListeners]) fn();
    },
    sendSignal: (sig: 'SIGINT' | 'SIGTERM' | 'SIGHUP') => {
      for (const fn of [...(signalListeners.get(sig) ?? [])]) fn();
    },
    resize: (cols: number, rows: number) => {
      size = { cols, rows };
      for (const fn of [...resizeListeners]) fn();
    },
  };
}

describe('bunqueue top: interactive TUI lifecycle and concurrency', () => {
  test('preserves concurrent keystrokes entered while pollOnce awaits fetchSnapshot and queues pending force refresh', async () => {
    const demo = createDemoDataSource();
    let fetchCount = 0;
    let slowGate: ReturnType<typeof deferred<TopSnapshot>> | null = null;
    let closed = false;

    const source: TopDataSource = {
      ...demo,
      async fetchSnapshot() {
        fetchCount += 1;
        if (fetchCount === 2) {
          slowGate = deferred<TopSnapshot>();
          return slowGate.promise;
        }
        return demo.fetchSnapshot();
      },
      close() {
        closed = true;
      },
    };

    const tty = createTestIo();
    const opts: TopCliOptions = { ...BASE_OPTS, demo: false, intervalMs: 5000 };
    const runPromise = runInteractiveTui(source, opts, tty.io);

    // Wait for initial draw and alt-screen setup
    await Bun.sleep(15);
    expect(tty.writes[0]).toBe('\x1b[?1049h\x1b[?25l');
    expect(tty.getRawMode()).toBe(true);

    // Trigger refresh ('r') which enters slow fetchSnapshot #2
    tty.sendKey('r');
    await Bun.sleep(10);
    expect(fetchCount).toBe(2);
    expect(slowGate).not.toBeNull();

    // While fetch #2 is in flight, type a live filter ('/pdf') and press Enter, then request another refresh ('r')
    tty.sendKey('/pdf\r');
    tty.sendKey('r');

    // Now resolve fetch #2; the typed '/pdf' filter MUST survive AND the queued 'r' must trigger fetch #3
    slowGate!.resolve(await demo.fetchSnapshot());
    await Bun.sleep(20);
    expect(fetchCount).toBe(3);
    const latestFrame = tty.writes[tty.writes.length - 1];
    expect(latestFrame).toContain('/pdf');
    expect(latestFrame).toContain('pdf-render');

    // Resize and quit cleanly
    tty.resize(80, 24);
    tty.sendKey('q');
    expect(await runPromise).toBe(0);
    expect(closed).toBe(true);
    expect(tty.getRawMode()).toBe(false);
    expect(tty.isPaused()).toBe(true);
    expect(tty.writes[tty.writes.length - 1]).toBe('\x1b[?25h\x1b[?1049l');
  });

  test('restores alt-screen and closes source if setRawMode throws on startup', async () => {
    const demo = createDemoDataSource();
    let closed = false;
    const source: TopDataSource = {
      ...demo,
      close() {
        closed = true;
      },
    };
    const tty = createTestIo({ throwOnRawMode: true });
    await expect(runInteractiveTui(source, { ...BASE_OPTS, demo: false }, tty.io)).rejects.toThrow(
      /raw mode/i
    );
    expect(closed).toBe(true);
    expect(tty.writes).toContain('\x1b[?1049h\x1b[?25l');
    expect(tty.writes).toContain('\x1b[?25h\x1b[?1049l');
  });

  test('exits cleanly on SIGHUP and stdin EOF even if stdout throws EPIPE during cleanup', async () => {
    for (const trigger of ['SIGHUP', 'EOF'] as const) {
      const demo = createDemoDataSource();
      let closed = false;
      const source: TopDataSource = {
        ...demo,
        close() {
          closed = true;
        },
      };
      const tty = createTestIo({ throwOnExitWrite: true });
      const runPromise = runInteractiveTui(
        source,
        { ...BASE_OPTS, demo: false, intervalMs: 5000 },
        tty.io
      );
      await Bun.sleep(15);
      if (trigger === 'SIGHUP') tty.sendSignal('SIGHUP');
      else tty.sendEnd();
      expect(await runPromise).toBe(0);
      expect(closed).toBe(true);
      expect(tty.getRawMode()).toBe(false);
    }
  });

  test('exits cleanly on mid-session EPIPE in draw() without unhandled rejection', async () => {
    const demo = createDemoDataSource();
    let closed = false;
    const source: TopDataSource = {
      ...demo,
      close() {
        closed = true;
      },
    };
    let writeCount = 0;
    const base = createTestIo();
    const io: TopInteractiveIo = {
      ...base.io,
      write: (text) => {
        writeCount += 1;
        // Throw EPIPE on redraw triggered by keypress/poll (after alt-screen + initial draw)
        if (writeCount >= 3 && !text.includes('\x1b[?1049l')) {
          throw new Error('EPIPE: broken pipe');
        }
        base.io.write(text);
      },
    };
    const runPromise = runInteractiveTui(
      source,
      { ...BASE_OPTS, demo: false, intervalMs: 5000 },
      io
    );
    await Bun.sleep(15);
    base.sendKey('r');
    expect(await runPromise).toBe(0);
    expect(closed).toBe(true);
    expect(base.getRawMode()).toBe(false);
  });

  test('keeps header LIVE instead of RECONNECTING when detail poll fails with job-not-found on a healthy broker', async () => {
    const demo = createDemoDataSource();
    const source: TopDataSource = {
      ...demo,
      async fetchJobDetail() {
        const err = new Error('Job not found');
        err.name = 'BrokerCommandError';
        throw err;
      },
    };
    const tty = createTestIo();
    const runPromise = runInteractiveTui(
      source,
      { ...BASE_OPTS, demo: false, intervalMs: 5000 },
      tty.io
    );
    await Bun.sleep(15);
    // Open queue inspect -> select first job -> trigger refresh poll
    tty.sendKey('\r');
    await Bun.sleep(20);
    tty.sendKey('\r');
    await Bun.sleep(20);
    tty.sendKey('r');
    await Bun.sleep(30);
    const latest = tty.writes[tty.writes.length - 1];
    expect(latest).toContain('LIVE');
    expect(latest).not.toContain('RECONNECTING');
    tty.sendKey('q');
    expect(await runPromise).toBe(0);
  });
});
