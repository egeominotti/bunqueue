import type { Job, JobOptions, Queue } from '../../../src/client';
import type { CoreE2eHarness } from './harness';
import { ensure } from './tracker';

export async function pullAndFailJob(
  harness: CoreE2eHarness,
  queue: Pick<Queue<unknown>, 'name'>,
  expectedId: string,
  reason = 'fixture failure'
): Promise<void> {
  const worker = harness.worker(
    queue.name,
    async () => {
      throw new Error(reason);
    },
    { autorun: false, useLocks: true, lockDuration: 30_000 }
  );
  await worker.waitUntilReady();
  const pulled = await worker.getNextJob();
  ensure(pulled && String(pulled.id) === expectedId, `worker did not pull ${expectedId}`);
  await worker.processJobManually(pulled, pulled.token);
  await worker.close();
}

export async function createFailedJob<T>(
  harness: CoreE2eHarness,
  queue: Queue<T>,
  data: T,
  options: JobOptions = {}
): Promise<Job<T>> {
  const added = await queue.add('failed', data, {
    ...options,
    attempts: 1,
    backoff: 0,
    durable: true,
  });
  await pullAndFailJob(harness, queue, added.id, 'fixture failure');
  const failed = await queue.getJob(added.id);
  ensure(failed, `failed job ${added.id} could not be read`);
  return failed;
}

export async function retryFailedJob(
  harness: CoreE2eHarness,
  queueOrName: Queue<unknown> | string,
  id: string
): Promise<void> {
  const owned = typeof queueOrName === 'string';
  const queue = owned ? new harness.client.Queue(queueOrName, harness.queueOptions()) : queueOrName;
  try {
    const count = await queue.retryDlqAsync(id);
    ensure(count === 1, `broker did not retry ${id}`);
  } finally {
    if (owned) await queue.disconnect();
  }
}

export async function activateFailedJob(
  harness: CoreE2eHarness,
  queueOrName: Queue<unknown> | string,
  id: string
): Promise<string> {
  await retryFailedJob(harness, queueOrName, id);
  const queueName = typeof queueOrName === 'string' ? queueOrName : queueOrName.name;
  const worker = harness.worker(queueName, async () => undefined, {
    autorun: false,
    useLocks: true,
    lockDuration: 30_000,
  });
  await worker.waitUntilReady();
  const pulled = await worker.getNextJob();
  ensure(pulled && String(pulled.id) === id, `worker did not lease ${id}`);
  ensure(pulled.token, `worker did not issue a lock token for ${id}`);
  return pulled.token;
}
