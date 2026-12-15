import { CoreE2eHarness, type CoreE2eMode } from '../support/harness';
import { CoverageTracker, ensure, ensureEqual, eventually } from '../support/tracker';

interface Deferred<T> {
  readonly promise: Promise<T>;
  readonly resolve: (value: T) => void;
  readonly reject: (reason: unknown) => void;
}

function createDeferred<T>(): Deferred<T> {
  let resolve!: (value: T) => void;
  let reject!: (reason: unknown) => void;
  const promise = new Promise<T>((res, rej) => {
    resolve = res;
    reject = rej;
  });
  return { promise, resolve, reject };
}

export async function runV6UtilitiesContract(mode: CoreE2eMode): Promise<CoverageTracker> {
  const harness = await CoreE2eHarness.start(mode, 'v6-utilities');
  const tracker = new CoverageTracker(mode, 'v6-utilities-contract');
  const { AsyncFifoQueue, LockManager } = harness.client;

  try {
    // AsyncFifoQueue: completion-order FIFO delivery + counters + waitAll
    const fifo = new AsyncFifoQueue<string>();
    const p1 = createDeferred<string>();
    const p2 = createDeferred<string>();
    tracker.call('AsyncFifoQueue', 'add', () => fifo.add(p1.promise));
    fifo.add(p2.promise);

    ensure(
      tracker.call('AsyncFifoQueue', 'numPending', () => fifo.numPending()) === 2,
      'AsyncFifoQueue.numPending mismatch'
    );
    ensure(
      tracker.call('AsyncFifoQueue', 'numQueued', () => fifo.numQueued()) === 0,
      'AsyncFifoQueue.numQueued initial mismatch'
    );
    ensure(
      tracker.call('AsyncFifoQueue', 'numTotal', () => fifo.numTotal()) === 2,
      'AsyncFifoQueue.numTotal mismatch'
    );

    p2.resolve('second-finished-first');
    p1.resolve('first-finished-second');
    await tracker.invoke('AsyncFifoQueue', 'waitAll', () => fifo.waitAll());
    ensure(fifo.numPending() === 0 && fifo.numQueued() === 2, 'waitAll did not settle pending');

    const firstOut = await tracker.invoke('AsyncFifoQueue', 'fetch', () => fifo.fetch());
    const secondOut = await fifo.fetch();
    const drained = await fifo.fetch();
    ensureEqual(
      [firstOut, secondOut, drained],
      ['second-finished-first', 'first-finished-second', undefined],
      'AsyncFifoQueue FIFO completion order mismatch'
    );

    // LockManager backed by a real Worker and real broker lock leases
    const queue = harness.queue<{ idx: number }>('lm-locks');
    const worker = harness.worker<{ idx: number }>(queue.name, async () => undefined, {
      autorun: false,
      useLocks: true,
      lockDuration: 30_000,
    });
    await worker.waitUntilReady();

    await queue.addBulk([
      { name: 'lm-1', data: { idx: 1 }, opts: { durable: true } },
      { name: 'lm-2', data: { idx: 2 }, opts: { durable: true } },
    ]);
    const pulled1 = await worker.getNextJob();
    const pulled2 = await worker.getNextJob();
    ensure(
      pulled1 && pulled2 && pulled1.token && pulled2.token,
      'failed to pull locked jobs for LockManager contract'
    );
    const id1 = String(pulled1.id);
    const id2 = String(pulled2.id);

    const renewedIds = new Set<string>();
    worker.on('locksRenewed', (ev) => {
      for (const id of ev.jobIds) renewedIds.add(id);
    });

    const lockManager = new LockManager(worker, {
      lockDuration: 30_000,
      lockRenewTime: 25,
      workerId: 'e2e-lock-mgr',
      workerName: 'e2e-lock-mgr',
    });
    harness.addCleanup(() => lockManager.close());

    ensure(
      tracker.call('LockManager', 'isRunning', () => lockManager.isRunning()) === false,
      'LockManager.isRunning should be false before start'
    );
    const ctrl1 = tracker.call('LockManager', 'trackJob', () =>
      lockManager.trackJob(id1, pulled1.token!, Date.now() - 50, true)
    );
    const ctrl2 = lockManager.trackJob(id2, pulled2.token!, Date.now() - 50, true);
    ensure(Boolean(ctrl1 && ctrl2), 'LockManager.trackJob did not create AbortControllers');
    ensure(
      tracker.call('LockManager', 'getActiveJobCount', () => lockManager.getActiveJobCount()) === 2,
      'LockManager.getActiveJobCount mismatch'
    );
    const trackedIds = tracker.call('LockManager', 'getTrackedJobIds', () =>
      lockManager.getTrackedJobIds()
    );
    ensure(
      trackedIds.includes(id1) && trackedIds.includes(id2),
      'LockManager.getTrackedJobIds missed tracked jobs'
    );

    tracker.call('LockManager', 'start', () => lockManager.start());
    ensure(lockManager.isRunning() === true, 'LockManager.start did not set running=true');

    await eventually(
      () => renewedIds.has(id1) && renewedIds.has(id2),
      (ok) => ok === true,
      'LockManager did not renew real broker job locks'
    );

    const isAborted = (ctrl: AbortController): boolean => ctrl.signal.aborted;
    const cancelledOne = tracker.call('LockManager', 'cancelJob', () =>
      lockManager.cancelJob(id1, 'cancel-one')
    );
    ensure(
      cancelledOne === true &&
        isAborted(ctrl1!) &&
        !isAborted(ctrl2!) &&
        lockManager.cancelJob('missing-id') === false,
      'LockManager.cancelJob behavior mismatch'
    );

    tracker.call('LockManager', 'cancelAllJobs', () => lockManager.cancelAllJobs('cancel-all'));
    ensure(isAborted(ctrl2!), 'LockManager.cancelAllJobs did not abort remaining');

    tracker.call('LockManager', 'untrackJob', () => lockManager.untrackJob(id1));
    ensure(lockManager.getActiveJobCount() === 1, 'LockManager.untrackJob did not remove job');

    await tracker.invoke('LockManager', 'close', () => lockManager.close());
    ensure(
      lockManager.isRunning() === false && lockManager.getActiveJobCount() === 0,
      'LockManager.close did not stop and clear state'
    );

    await queue.moveJobToCompleted(id1, 'done-1', pulled1.token);
    await queue.moveJobToCompleted(id2, 'done-2', pulled2.token);
    await worker.close();
  } finally {
    await harness.close();
  }

  return tracker;
}
