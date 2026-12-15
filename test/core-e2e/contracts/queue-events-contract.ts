import { CoreE2eHarness, type CoreE2eMode } from '../support/harness';
import { CoverageTracker, ensure, eventually } from '../support/tracker';

export async function runQueueEventsContract(mode: CoreE2eMode): Promise<CoverageTracker> {
  const harness = await CoreE2eHarness.start(mode, 'queue-events');
  const { QueueEvents, QueueEventsProducer } = harness.client;
  const tracker = new CoverageTracker(mode, 'queue-events-contract');

  try {
    const queue = harness.queue<{ value: number }>('events');
    const events = new QueueEvents<number>(queue.name, harness.queueOptions());
    harness.addCleanup(() => events.close());
    let observedErrors = 0;
    const onError = (error: Error) => {
      ensure(error.message === 'public event error', 'QueueEvents changed the error payload');
      observedErrors++;
    };
    tracker.call('QueueEvents', 'on', () => events.on('error', onError));
    tracker.call('QueueEvents', 'once', () =>
      events.once('error', () => {
        observedErrors++;
      })
    );
    await tracker.invoke('QueueEvents', 'waitUntilReady', () => events.waitUntilReady());
    tracker.call('QueueEvents', 'emitError', () =>
      events.emitError(new Error('public event error'))
    );
    ensure(observedErrors === 2, 'QueueEvents on/once listeners did not both receive emitError');
    tracker.call('QueueEvents', 'off', () => events.off('error', onError));
    const qeTraced = await tracker.invoke('QueueEvents', 'trace', () =>
      events.trace(harness.client.SpanKind.CONSUMER, 'events-op', queue.name, () => 'qe-ok')
    );
    ensure(qeTraced === 'qe-ok', 'QueueEvents.trace returned unexpected value');
    ensure(events.qualifiedName.endsWith(`:${queue.name}`), 'QueueEvents.qualifiedName mismatch');
    ensure(events.closing === undefined, 'open QueueEvents should not have closing set');

    const manualEvents = new QueueEvents(queue.name, { ...harness.queueOptions(), autorun: false });
    harness.addCleanup(() => manualEvents.close());
    await tracker.invoke('QueueEvents', 'run', () => manualEvents.run());
    let customReceived = false;
    manualEvents.once('custom-e2e', () => {
      customReceived = true;
    });
    const producer = new QueueEventsProducer(queue.name, harness.queueOptions());
    harness.addCleanup(() => producer.close());
    await tracker.invoke('QueueEventsProducer', 'waitUntilReady', () => producer.waitUntilReady());
    const qepTraced = await tracker.invoke('QueueEventsProducer', 'trace', () =>
      producer.trace(harness.client.SpanKind.PRODUCER, 'publish-op', queue.name, () => 'qep-ok')
    );
    ensure(qepTraced === 'qep-ok', 'QueueEventsProducer.trace returned unexpected value');
    ensure(
      producer.qualifiedName.endsWith(`:${queue.name}`),
      'QueueEventsProducer.qualifiedName mismatch'
    );
    await tracker.invoke('QueueEventsProducer', 'publishEvent', () =>
      producer.publishEvent({ eventName: 'custom-e2e', ok: true })
    );
    await eventually(
      () => customReceived,
      (ok) => ok === true,
      `${mode} custom QueueEventsProducer event was not delivered`
    );
    await tracker.invoke('QueueEventsProducer', 'close', () => producer.close());
    const disconnectingProducer = new QueueEventsProducer(queue.name, harness.queueOptions());
    await tracker.invoke('QueueEventsProducer', 'disconnect', () =>
      disconnectingProducer.disconnect()
    );

    let waitingId = '';
    events.once('waiting', ({ jobId }) => {
      waitingId = jobId;
    });
    let completedEvent = null as { jobId: string; returnvalue: number } | null;
    events.once('completed', (event) => {
      completedEvent = event;
    });
    const worker = harness.worker<{ value: number }, number>(
      queue.name,
      async (job) => job.data.value * 2
    );
    const added = await queue.add('event', { value: 21 }, { durable: true });
    await eventually(
      () => waitingId,
      (id) => id === added.id,
      `${mode} waiting event was not delivered`
    );
    await eventually(
      () => completedEvent,
      (event) => event !== null,
      `${mode} completed event was not delivered`
    );
    ensure(
      completedEvent?.jobId === added.id && completedEvent.returnvalue === 42,
      `${mode} completed event payload mismatch`
    );
    await worker.close();

    tracker.call('QueueEvents', 'close', () => events.close());
    const disconnecting = new QueueEvents(harness.unique('disconnect'), harness.queueOptions());
    await disconnecting.waitUntilReady();
    await tracker.invoke('QueueEvents', 'disconnect', () => disconnecting.disconnect());
  } finally {
    await harness.close();
  }

  return tracker;
}
