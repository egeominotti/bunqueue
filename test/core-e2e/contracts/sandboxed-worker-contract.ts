import type { Job } from '../../../src/client';
import { CoreE2eHarness, type CoreE2eMode } from '../support/harness';
import { CoverageTracker, ensure, eventually } from '../support/tracker';

export async function runSandboxedWorkerContract(mode: CoreE2eMode): Promise<CoverageTracker> {
  const harness = await CoreE2eHarness.start(mode, 'sandboxed-worker');
  const tracker = new CoverageTracker(mode, 'sandboxed-worker-contract');

  try {
    const queue = harness.queue<{ value: number }>('jobs');
    const worker = new harness.client.SandboxedWorker<{ value: number }>(queue.name, {
      processor: harness.sandboxProcessorPath(),
      concurrency: 2,
      timeout: 10_000,
      pollInterval: 5,
      ...(mode === 'embedded' ? {} : { connection: harness.connection() }),
    });
    harness.addCleanup(() => worker.stop(true));

    let ready = 0;
    let active = 0;
    let completed = 0;
    let progress = 0;
    let log = '';
    tracker.call('SandboxedWorker', 'once', () =>
      worker.once('ready', () => {
        ready++;
      })
    );
    const onLog = (_job: unknown, message: string) => {
      log = message;
    };
    tracker.call('SandboxedWorker', 'on', () =>
      worker
        .on('active', () => {
          active++;
        })
        .on('completed', (_job, result) => {
          ensure(
            (result as { doubled?: number }).doubled === 42,
            'sandboxed result was not returned from the child process'
          );
          completed++;
        })
        .on('progress', (_job, value) => {
          progress = value;
        })
        .on('log', onLog)
        .on('error', () => undefined)
    );

    await tracker.invoke('SandboxedWorker', 'waitUntilReady', () => worker.waitUntilReady());
    await tracker.invoke('SandboxedWorker', 'start', () => worker.start());
    ensure(ready === 1, 'sandboxed worker did not emit ready');
    ensure(
      tracker.call('SandboxedWorker', 'isRunning', () => worker.isRunning()),
      'not running'
    );
    ensure(!tracker.call('SandboxedWorker', 'isClosed', () => worker.isClosed()), 'closed early');
    const health = tracker.call('SandboxedWorker', 'getHealth', () => worker.getHealth());
    ensure(mode === 'embedded' ? health === null : health !== null, 'unexpected getHealth');
    tracker.call('SandboxedWorker', 'pause', () => worker.pause());
    ensure(
      tracker.call('SandboxedWorker', 'isPaused', () => worker.isPaused()),
      'not paused'
    );
    tracker.call('SandboxedWorker', 'resume', () => worker.resume());
    ensure(!worker.isPaused(), 'still paused after resume');
    tracker.call('SandboxedWorker', 'rateLimit', () => worker.rateLimit(5));
    ensure(
      typeof tracker.call('SandboxedWorker', 'isRateLimited', () => worker.isRateLimited()) ===
        'boolean',
      'isRateLimited did not return boolean'
    );
    ensure(
      tracker.call('SandboxedWorker', 'getRateLimiterInfo', () => worker.getRateLimiterInfo()) ===
        null,
      'expected null rateLimiterInfo without limiter'
    );
    ensure(
      !tracker.call('SandboxedWorker', 'cancelJob', () => worker.cancelJob('nonexistent-id')),
      'cancelJob returned true for missing id'
    );
    tracker.call('SandboxedWorker', 'cancelAllJobs', () => worker.cancelAllJobs('noop'));
    ensure(
      !tracker.call('SandboxedWorker', 'isJobCancelled', () =>
        worker.isJobCancelled('nonexistent-id')
      ),
      'isJobCancelled returned true for missing id'
    );

    const stats = tracker.call('SandboxedWorker', 'getStats', () => worker.getStats());
    ensure(
      stats.total === 2 && stats.idle === 2,
      `unexpected sandbox stats: ${JSON.stringify(stats)}`
    );

    const job = await queue.add('sandbox', { value: 21 }, { durable: true });
    await eventually(
      () => queue.getJobState(job.id),
      (state) => state === 'completed',
      'sandboxed worker did not complete its real queue job',
      20_000
    );
    await eventually(
      () => active === 1 && completed === 1,
      (ready) => ready === true,
      'sandboxed lifecycle events did not fire once',
      5_000
    );
    ensure(active === 1 && completed === 1, 'sandboxed lifecycle events did not fire once');
    ensure(progress === 50, `sandboxed progress was ${progress}`);
    ensure(log === 'sandbox processor completed', `sandboxed log was ${JSON.stringify(log)}`);

    // Exercise real rateLimitGroup on a grouped job (move back to wait with short cooldown, then complete)
    let groupLimited = false;
    let groupDone = false;
    const onActiveGroup = (activeJob: Job<{ value: number }>) => {
      if (activeJob.name !== 'grouped-rl' || groupLimited) return;
      groupLimited = true;
      void tracker
        .invoke('SandboxedWorker', 'rateLimitGroup', () => worker.rateLimitGroup(activeJob, 25))
        .then(() => {
          groupDone = true;
        });
    };
    worker.on('active', onActiveGroup);
    const groupedJob = await queue.add(
      'grouped-rl',
      { value: 21 },
      { durable: true, group: { id: 'g-core-e2e' } }
    );
    await eventually(
      () => Promise.resolve(groupDone),
      (ok) => ok === true,
      'sandboxed worker did not apply rateLimitGroup',
      15_000
    );
    worker.off('active', onActiveGroup);
    await eventually(
      () => queue.getJobState(groupedJob.id),
      (state) => state === 'completed',
      'grouped job did not complete after rateLimitGroup cooldown',
      15_000
    );
    tracker.call('SandboxedWorker', 'off', () => worker.off('log', onLog));

    await tracker.invoke('SandboxedWorker', 'stop', () => worker.stop());
    await tracker.invoke('SandboxedWorker', 'close', () => worker.close());
    ensure(worker.isClosed(), 'sandboxed worker did not mark isClosed');
    ensure(!worker.isRunning() && worker.getStats().total === 0, 'sandboxed worker did not stop');
  } finally {
    await harness.close();
  }

  return tracker;
}
