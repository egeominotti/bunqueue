import { CoreE2eHarness, type CoreE2eMode } from '../support/harness';
import { CoverageTracker, ensure, ensureEqual, eventually, sleep } from '../support/tracker';

export async function runConcurrencyPoolContract(mode: CoreE2eMode): Promise<CoverageTracker> {
  const harness = await CoreE2eHarness.start(mode, 'concurrency-pool');
  const tracker = new CoverageTracker(mode, 'concurrency-pool-contract');

  try {
    const pool = new harness.client.ConcurrencyPool({ max: 2 });
    const snapshot = () => ({ max: pool.max, active: pool.active, waiting: pool.waiting });
    ensureEqual(snapshot(), { max: 2, active: 0, waiting: 0 }, 'pool initial state bad');

    const release1 = tracker.call('ConcurrencyPool', 'tryAcquire', () => pool.tryAcquire());
    ensure(typeof release1 === 'function', 'tryAcquire #1 returned null');
    ensureEqual(snapshot(), { max: 2, active: 1, waiting: 0 }, 'tryAcquire #1 state');
    const release2 = pool.tryAcquire();
    ensure(typeof release2 === 'function', 'tryAcquire #2 returned null');
    ensureEqual(snapshot(), { max: 2, active: 2, waiting: 0 }, 'tryAcquire #2 state');
    ensure(pool.tryAcquire() === null, 'tryAcquire must return null when full');

    const waiter = tracker.invoke('ConcurrencyPool', 'acquire', () => pool.acquire());
    ensureEqual(snapshot(), { max: 2, active: 2, waiting: 1 }, 'waiting count did not increment');

    const ac = new AbortController();
    const aborted = pool.acquire(ac.signal);
    ensureEqual(snapshot(), { max: 2, active: 2, waiting: 2 }, 'second waiter did not queue');
    ac.abort(new Error('pool-cancelled'));
    let abortMessage = '';
    try {
      await aborted;
    } catch (err) {
      abortMessage = err instanceof Error ? err.message : String(err);
    }
    ensure(abortMessage === 'pool-cancelled', `unexpected abort error: ${abortMessage}`);
    ensureEqual(snapshot(), { max: 2, active: 2, waiting: 1 }, 'aborted waiter was not removed');

    release1();
    release1(); // Idempotent double-release must not decrement twice.
    const release3 = await waiter;
    ensureEqual(snapshot(), { max: 2, active: 2, waiting: 0 }, 'waiter did not inherit slot');
    release2();
    release3();
    ensureEqual(snapshot(), { max: 2, active: 0, waiting: 0 }, 'pool did not return to idle');

    // Exercise ConcurrencyPool with a real Worker enforcing max = 1 across 3 jobs.
    pool.max = 1;
    const queue = harness.queue<{ idx: number }>('pool-worker');
    let running = 0;
    let peak = 0;
    let completed = 0;
    const worker = harness.worker<{ idx: number }>(
      queue.name,
      async () => {
        running += 1;
        if (running > peak) peak = running;
        await sleep(25);
        running -= 1;
        completed += 1;
      },
      { concurrency: 3, concurrencyPool: pool }
    );
    await worker.waitUntilReady();
    const jobs = await queue.addBulk([
      { name: 'p1', data: { idx: 1 }, opts: { durable: true } },
      { name: 'p2', data: { idx: 2 }, opts: { durable: true } },
      { name: 'p3', data: { idx: 3 }, opts: { durable: true } },
    ]);
    await eventually(
      async () => await Promise.all(jobs.map((job) => queue.getJobState(job.id))),
      (states) => (states as string[]).every((state) => state === 'completed'),
      'worker bound to ConcurrencyPool did not finish all jobs'
    );
    await worker.close();
    ensure(completed === 3, `expected 3 completed jobs, got ${completed}`);
    ensure(peak === 1, `ConcurrencyPool allowed peak=${peak} concurrent runs with max=1`);
    ensureEqual(snapshot(), { max: 1, active: 0, waiting: 0 }, 'pool leaked slot after jobs');
  } finally {
    await harness.close();
  }

  return tracker;
}
