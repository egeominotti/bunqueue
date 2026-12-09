import assert from 'node:assert/strict';
import './canonical-sandboxed.mjs';
import { randomUUID } from 'node:crypto';
import { Queue, Worker, QueueEvents, UnrecoverableError } from '../dist/index.js';
import { waitFor, withBroker } from './canonical-harness.mjs';

await withBroker(async (connection) => {
  const name = `canonical-worker-${randomUUID()}`;
  const queue = new Queue(name, { embedded: false, connection });
  const events = new QueueEvents(name, { embedded: false, connection });
  const errors = [];
  const eventErrors = [];
  const completed = [];
  let worker;
  events.on('error', (error) => eventErrors.push(error.message));
  events.on('completed', (event) => completed.push(event.jobId));
  try {
    await events.waitUntilReady();
    worker = new Worker(
      name,
      async (job) => {
        await job.updateProgress(50);
        await job.log('processing');
        if (job.name === 'fail') throw new UnrecoverableError('canonical failure');
        return { doubled: job.data.n * 2 };
      },
      { embedded: false, connection, concurrency: 2 }
    );
    worker.on('error', (error) => errors.push(error));
    await worker.waitUntilReady();
    const success = await queue.add('success', { n: 7 });
    const failure = await queue.add('fail', { n: 9 }, { attempts: 3 });
    assert.deepEqual(await queue.waitJobUntilFinished(success.id, events, 10_000), { doubled: 14 });
    await waitFor(async () => (await queue.getJobState(failure.id)) === 'failed');
    await waitFor(() => completed.includes(success.id));
    await worker.close();
    assert.equal((await queue.getJobCountsAsync()).completed, 1);
    assert.equal((await queue.getJobCountsAsync()).failed, 1);
    assert.equal((await queue.getDlqAsync())[0].job.attemptsMade, 1);
    assert.equal((await queue.getMetrics('completed')).meta.count, 1);
    assert.deepEqual(errors, []);
    assert.deepEqual(eventErrors, ['canonical failure']);
    console.log(
      'PASS canonical Worker: processing, progress, logs, events, results, unrecoverable failure, shutdown'
    );
  } finally {
    if (worker) await worker.close();
    events.close();
    await queue.disconnect();
  }

  // Batch worker test (exercises BatchExecution on Node 20+ without Promise.withResolvers)
  const batchName = `canonical-batch-worker-${randomUUID()}`;
  const batchQueue = new Queue(batchName, { embedded: false, connection });
  let batchWorker;
  const seenBatches = [];
  try {
    await batchQueue.addBulk([
      { name: 'item', data: { n: 10 } },
      { name: 'item', data: { n: 20 } },
    ]);
    batchWorker = new Worker(
      batchName,
      async (leader) => {
        const members = leader.getBatch?.() ?? [leader];
        const sum = members.reduce((acc, item) => acc + item.data.n, 0);
        seenBatches.push(members.length);
        return { sum, count: members.length };
      },
      { embedded: false, connection, batch: { size: 2, minSize: 2, timeout: 1000 } }
    );
    await batchWorker.waitUntilReady();
    await waitFor(async () => (await batchQueue.getJobCountsAsync()).completed === 2);
    assert.deepEqual(seenBatches, [2]);
    console.log('PASS canonical Worker batch: Node 20 compatible batch execution');
  } finally {
    if (batchWorker) await batchWorker.close();
    await batchQueue.disconnect();
  }

  // Pull predicates (minWaitMs / minWaiting) through compiled canonical Worker
  const predName = `canonical-pull-pred-${randomUUID()}`;
  const predQueue = new Queue(predName, { embedded: false, connection });
  const gatedSeen = [];
  let gatedWorker;
  try {
    gatedWorker = new Worker(
      predName,
      async (job) => {
        gatedSeen.push({ id: job.id, at: Date.now() });
        return 'ok';
      },
      {
        embedded: false,
        connection,
        minWaitMs: 250,
        minWaiting: 2,
        batchSize: 1,
        concurrency: 1,
        pollTimeout: 300,
        heartbeatInterval: 0,
      }
    );
    await gatedWorker.waitUntilReady();
    await predQueue.add('one', { n: 1 });
    await new Promise((r) => setTimeout(r, 320));
    assert.equal(gatedSeen.length, 0, 'minWaiting=2 must hold with 1 waiting job');
    const secondPushedAt = Date.now();
    await predQueue.add('two', { n: 2 });
    await waitFor(() => gatedSeen.length === 1);
    assert.ok(
      gatedSeen[0].at >= secondPushedAt,
      'first job should only be claimed once backlog threshold is met'
    );
    console.log('PASS canonical Worker pull predicates: minWaitMs + minWaiting');
  } finally {
    if (gatedWorker) await gatedWorker.close();
    await predQueue.disconnect();
  }

  // Weighted rate limiting (weight / TPM) through compiled canonical Queue + Worker
  const weightName = `canonical-weight-${randomUUID()}`;
  const weightQueue = new Queue(weightName, { embedded: false, connection });
  const weightedSeen = [];
  let weightWorker;
  try {
    await assert.rejects(() => weightQueue.add('bad', {}, { weight: 0 }), /weight/i);
    weightWorker = new Worker(
      weightName,
      async (job) => {
        weightedSeen.push({ weight: job.opts.weight, at: performance.now() });
        return 'ok';
      },
      {
        embedded: false,
        connection,
        concurrency: 2,
        batchSize: 2,
        pollTimeout: 200,
        heartbeatInterval: 0,
        limiter: { max: 100_000, duration: 150 },
      }
    );
    await weightWorker.waitUntilReady();
    const [w1, w2, w3] = await weightQueue.addBulk([
      { name: 'a', data: { n: 1 }, opts: { weight: 60_000 } },
      { name: 'b', data: { n: 2 }, opts: { weight: 60_000 } },
      { name: 'c', data: { n: 3 }, opts: { weight: 150_000 } },
    ]);
    await Promise.all([w1, w2, w3].map((j) => weightQueue.waitJobUntilFinished(j.id, null, 5000)));
    assert.deepEqual(
      weightedSeen.map((s) => s.weight),
      [60_000, 60_000, 150_000]
    );
    assert.ok(weightedSeen[1].at - weightedSeen[0].at >= 105, 'second weighted job must wait');
    assert.ok(
      weightedSeen[2].at - weightedSeen[1].at >= 105,
      'oversize job must wait for empty window'
    );
    console.log('PASS canonical Worker weighted rate limiting: TPM budget + oversize admission');
  } finally {
    if (weightWorker) await weightWorker.close();
    await weightQueue.disconnect();
  }

  // Capability / tag routing (tags) through compiled canonical Worker
  const tagsName = `canonical-tags-${randomUUID()}`;
  const tagsQueue = new Queue(tagsName, { embedded: false, connection });
  const h100Seen = [];
  const plainSeen = [];
  let h100Worker;
  let plainWorker;
  try {
    h100Worker = new Worker(
      tagsName,
      async (job) => {
        h100Seen.push(job.name);
        return 'h100';
      },
      {
        embedded: false,
        connection,
        tags: ['gpu:h100', 'region:eu', 'gpu:h100'],
        pollTimeout: 300,
        heartbeatInterval: 0,
      }
    );
    await h100Worker.waitUntilReady();
    await tagsQueue.add('h100-eu', { gpu: 'h100' }, { tags: ['gpu:h100', 'region:eu', 'llama3'] });
    await tagsQueue.add('a100-eu', { gpu: 'a100' }, { tags: ['gpu:a100', 'region:eu'] });
    await waitFor(() => h100Seen.length === 1);
    await new Promise((r) => setTimeout(r, 150));
    assert.deepEqual(h100Seen, ['h100-eu']);
    await h100Worker.close();
    h100Worker = undefined;

    plainWorker = new Worker(
      tagsName,
      async (job) => {
        plainSeen.push(job.name);
        return 'any';
      },
      { embedded: false, connection, tags: [], pollTimeout: 300, heartbeatInterval: 0 }
    );
    await waitFor(() => plainSeen.length === 1);
    assert.deepEqual(plainSeen, ['a100-eu']);
    console.log('PASS canonical Worker capability tag routing: ALL containment + empty tags');
  } finally {
    if (h100Worker) await h100Worker.close();
    if (plainWorker) await plainWorker.close();
    await tagsQueue.disconnect();
  }
});
