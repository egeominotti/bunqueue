import type { TutorialLesson } from '../lib/tutorial/types';

export const TUTORIAL_LESSONS_PART2: TutorialLesson[] = [
  {
    id: 'retries-and-unrecoverable',
    number: 5,
    chapter: 'Reliability',
    title: 'Retries, Backoff & UnrecoverableError',
    summary: 'Retry transient errors while sending fatal errors straight to DLQ.',
    explanation:
      'Set `{ attempts: 3, backoff: { type: "exponential", delay: 20 } }` to retry transient failures automatically.\n\n- Throw `new UnrecoverableError("...")` to skip remaining retries and move immediately to the DLQ.',
    assignment:
      'Give `flaky-webhook` `attempts: 3` so it succeeds on attempt 2, and throw `UnrecoverableError` for `bad-payload`.',
    hint: 'Set `{ attempts: 3, backoff: 15 }` on `flaky-webhook` and throw `new UnrecoverableError("Invalid payload")` when `job.data.invalid` is true.',
    starterCode: `import { Queue, Worker, UnrecoverableError } from 'bunqueue/client';

const queue = new Queue('webhooks', { embedded: true });
let tries = 0;

const worker = new Worker('webhooks', async (job) => {
  if (job.data.invalid) {
    throw new Error('Invalid payload');
  }
  tries++;
  if (tries < 2) throw new Error('503 temporary outage');
  return { deliveredOnAttempt: tries };
}, { embedded: true });

await queue.add('flaky-webhook', { url: '/hook' }, { attempts: 1, backoff: 15 });
await queue.add('bad-payload', { invalid: true }, { attempts: 3, backoff: 15 });

await sleep(140);
console.log('Counts:', await queue.getJobCounts());
await worker.close();`,
    solutionCode: `import { Queue, Worker, UnrecoverableError } from 'bunqueue/client';

const queue = new Queue('webhooks', { embedded: true });
let tries = 0;

const worker = new Worker('webhooks', async (job) => {
  if (job.data.invalid) {
    throw new UnrecoverableError('Invalid payload');
  }
  tries++;
  if (tries < 2) throw new Error('503 temporary outage');
  return { deliveredOnAttempt: tries };
}, { embedded: true });

await queue.add('flaky-webhook', { url: '/hook' }, { attempts: 3, backoff: 15 });
await queue.add('bad-payload', { invalid: true }, { attempts: 3, backoff: 15 });

await sleep(140);
console.log('Counts:', await queue.getJobCounts());
await worker.close();`,
    verify: ({ snapshot }) => {
      const flaky = snapshot.jobs.find((j) => j.name === 'flaky-webhook');
      const bad = snapshot.jobs.find((j) => j.name === 'bad-payload');
      if (flaky?.state === 'completed' && bad?.state === 'dlq' && bad.attemptsMade === 1) {
        return {
          passed: true,
          message: 'flaky-webhook recovered on retry; bad-payload skipped retries straight to DLQ.',
        };
      }
      return {
        passed: false,
        message:
          'Make flaky-webhook succeed via attempts: 3 and fail bad-payload in 1 attempt via UnrecoverableError.',
      };
    },
  },
  {
    id: 'dead-letter-queue',
    number: 6,
    chapter: 'Reliability',
    title: 'Dead Letter Queue (DLQ)',
    summary: 'Inspect failed jobs in the DLQ and replay them after fixing the bug.',
    explanation:
      'Exhausted jobs land in the **Dead Letter Queue** with their failure reason preserved.\n\n- Inspect entries with `queue.getDlq()` and replay them with `queue.retryDlq()`.',
    assignment:
      'Fix the outage flag (`gatewayUp = true`) and call `queue.retryDlq()` so the failed payment completes.',
    hint: 'After `gatewayUp = true;`, call `queue.retryDlq();` and wait ~40ms for the worker to reprocess it.',
    starterCode: `import { Queue, Worker } from 'bunqueue/client';

const queue = new Queue('payments', { embedded: true });
let gatewayUp = false;

const worker = new Worker('payments', async (job) => {
  if (!gatewayUp) throw new Error('Stripe gateway unreachable');
  return { charged: job.data.amount };
}, { embedded: true });

await queue.add('charge-42', { amount: 99 }, { attempts: 1 });
await sleep(40);
console.log('DLQ before retry:', queue.getDlq().length);

gatewayUp = true;
// TODO: replay DLQ jobs with queue.retryDlq()
await sleep(50);
console.log('DLQ after retry:', queue.getDlq().length);
await worker.close();`,
    solutionCode: `import { Queue, Worker } from 'bunqueue/client';

const queue = new Queue('payments', { embedded: true });
let gatewayUp = false;

const worker = new Worker('payments', async (job) => {
  if (!gatewayUp) throw new Error('Stripe gateway unreachable');
  return { charged: job.data.amount };
}, { embedded: true });

await queue.add('charge-42', { amount: 99 }, { attempts: 1 });
await sleep(40);
console.log('DLQ before retry:', queue.getDlq().length);

gatewayUp = true;
queue.retryDlq();
await sleep(50);
console.log('DLQ after retry:', queue.getDlq().length);
await worker.close();`,
    verify: ({ snapshot }) => {
      const charge = snapshot.jobs.find((j) => j.name === 'charge-42');
      if (charge?.state === 'completed' && snapshot.events.includes('payments:dlq-retried')) {
        return { passed: true, message: 'charge-42 was replayed from DLQ and completed cleanly.' };
      }
      return { passed: false, message: 'Call queue.retryDlq() after setting gatewayUp = true.' };
    },
  },
  {
    id: 'deduplication-idempotency',
    number: 7,
    chapter: 'Reliability',
    title: 'Deduplication & Idempotency',
    summary: 'Collapse duplicate webhook deliveries using deduplication keys.',
    explanation:
      'Pass `{ deduplication: { id: "key", ttl: 5000 } }` to guarantee only one job is enqueued per key during the TTL window.\n\n- Duplicate `add()` calls return the existing job ID without double-charging.',
    assignment:
      'Add `deduplication: { id: "order-99", ttl: 5000 }` to both `add()` calls so only 1 job is created.',
    hint: 'Pass `{ deduplication: { id: "order-99", ttl: 5000 } }` as the 3rd argument to both `queue.add()` calls.',
    starterCode: `import { Queue } from 'bunqueue/client';

const queue = new Queue('orders', { embedded: true });

const first = await queue.add('sync-order', { orderId: 99 });
const duplicate = await queue.add('sync-order', { orderId: 99 });

console.log('Same job ID?', first.id === duplicate.id);
console.log('Active dedup job:', await queue.getDeduplicationJobId('order-99'));`,
    solutionCode: `import { Queue } from 'bunqueue/client';

const queue = new Queue('orders', { embedded: true });
const opts = { deduplication: { id: 'order-99', ttl: 5000 } };

const first = await queue.add('sync-order', { orderId: 99 }, opts);
const duplicate = await queue.add('sync-order', { orderId: 99 }, opts);

console.log('Same job ID?', first.id === duplicate.id);
console.log('Active dedup job:', await queue.getDeduplicationJobId('order-99'));`,
    verify: ({ snapshot }) => {
      const jobs = snapshot.jobs.filter((j) => j.name === 'sync-order');
      if (jobs.length === 1 && snapshot.events.includes('orders:duplicated')) {
        return { passed: true, message: 'Duplicate enqueue collapsed cleanly into 1 job.' };
      }
      return {
        passed: false,
        message: 'Use deduplication: { id: "order-99", ttl: 5000 } on both add() calls.',
      };
    },
  },
  {
    id: 'cron-repeating-jobs',
    number: 8,
    chapter: 'Reliability',
    title: 'Cron & Repeating Jobs',
    summary: 'Register a recurring scheduler with upsertJobScheduler.',
    explanation:
      'Use `queue.upsertJobScheduler(id, { every, limit, immediately }, template)` to emit recurring jobs without external cron daemons.\n\n- In this browser sandbox, use short millisecond intervals (like `every: 25`) so you see multiple ticks immediately.',
    assignment:
      'Register scheduler `heartbeat-cron` with `every: 25, limit: 3, immediately: true` and process all 3 ticks.',
    hint: 'Change `limit: 1` to `limit: 3` inside `upsertJobScheduler`.',
    starterCode: `import { Queue, Worker } from 'bunqueue/client';

const queue = new Queue('schedules', { embedded: true });
let runs = 0;

const worker = new Worker('schedules', async (job) => {
  runs++;
  console.log('Tick', runs, job.name);
  return { tick: runs };
}, { embedded: true });

await queue.upsertJobScheduler(
  'heartbeat-cron',
  { every: 25, limit: 1, immediately: true },
  { name: 'ping-health', data: { target: 'api' } }
);

await sleep(120);
console.log('Total ticks completed:', runs);
await worker.close();`,
    solutionCode: `import { Queue, Worker } from 'bunqueue/client';

const queue = new Queue('schedules', { embedded: true });
let runs = 0;

const worker = new Worker('schedules', async (job) => {
  runs++;
  console.log('Tick', runs, job.name);
  return { tick: runs };
}, { embedded: true });

await queue.upsertJobScheduler(
  'heartbeat-cron',
  { every: 25, limit: 3, immediately: true },
  { name: 'ping-health', data: { target: 'api' } }
);

await sleep(120);
console.log('Total ticks completed:', runs);
await worker.close();`,
    verify: ({ snapshot }) => {
      const ticks = snapshot.jobs.filter(
        (j) => j.name === 'ping-health' && j.state === 'completed'
      );
      if (ticks.length === 3) {
        return { passed: true, message: 'Scheduler emitted and completed all 3 recurring ticks.' };
      }
      return {
        passed: false,
        message: `Expected 3 completed ping-health ticks, got ${ticks.length}.`,
      };
    },
  },
];
