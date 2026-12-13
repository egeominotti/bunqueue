import type { Job } from '../../../src/client';
import { CoreE2eHarness, type CoreE2eMode } from '../support/harness';
import { CoverageTracker, ensure, eventually } from '../support/tracker';

export async function runQueueForwardContract(mode: CoreE2eMode): Promise<CoverageTracker> {
  const harness = await CoreE2eHarness.start(mode, 'queue-forward');
  const tracker = new CoverageTracker(mode, 'queue-forward-contract');

  try {
    const remoteBroker = await harness.startSecondaryBroker();
    const source = harness.queue<{ value: number }>('source');
    const remoteName = harness.unique('remote');
    const remote = new harness.client.Queue<{ value: number }>(remoteName, {
      embedded: false,
      connection: remoteBroker.connection,
      autoBatch: { enabled: false },
    });
    harness.addCleanup(() => remote.close());

    const forwarder = tracker.call('Queue', 'forward', () =>
      source.forward({
        to: remoteBroker.connection,
        queue: remoteName,
        durable: true,
        concurrency: 1,
      })
    );
    let forwardedId = '';
    tracker.call('Forwarder', 'on', () =>
      forwarder.on('forwarded', (info) => {
        forwardedId = info.remoteId;
      })
    );
    await tracker.invoke('Forwarder', 'waitUntilReady', () => forwarder.waitUntilReady());
    const local = await source.add('forward-me', { value: 42 }, { durable: true });
    await eventually(
      () => remote.countAsync(),
      (count) => count === 1,
      'forwarded job did not reach remote broker'
    );
    const remoteJobs = (await remote.getJobsAsync({ end: -1 })) as Job<{ value: number }>[];
    ensure(remoteJobs[0]?.data.value === 42, 'forwarded payload mismatch');
    ensure(forwardedId === `fwd:${source.name}:${local.id}`, 'forwarded event ID mismatch');
    await tracker.invoke('Forwarder', 'close', () => forwarder.close());
  } finally {
    await harness.close();
  }

  return tracker;
}
