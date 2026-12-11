import type { TutorialLesson } from '../lib/tutorial/types';

export const TUTORIAL_LESSONS_PART1: TutorialLesson[] = [
  {
    id: 'first-queue-worker',
    number: 1,
    chapter: 'Foundations',
    title: 'Your First Queue & Worker',
    summary: 'Enqueue a job with Queue and process it with Worker.',
    explanation:
      'A `Queue` adds jobs and a `Worker` processes them asynchronously.\n\n- Both share the same queue name (`emails`).\n- Returning a value from the processor stores it as the job result.',
    assignment: 'Return `{ sent: true, to: job.data.to }` from the worker processor.',
    hint: 'Replace `return { sent: false };` with `return { sent: true, to: job.data.to };`.',
    starterCode: `import { Queue, Worker } from 'bunqueue/client';

const queue = new Queue('emails', { embedded: true });

const worker = new Worker('emails', async (job) => {
  console.log('Processing email for', job.data.to);
  return { sent: false };
}, { embedded: true });

const job = await queue.add('welcome', { to: 'ada@bunqueue.dev' });
const result = await job.waitUntilFinished();
console.log('Result:', result);
await worker.close();`,
    solutionCode: `import { Queue, Worker } from 'bunqueue/client';

const queue = new Queue('emails', { embedded: true });

const worker = new Worker('emails', async (job) => {
  console.log('Processing email for', job.data.to);
  return { sent: true, to: job.data.to };
}, { embedded: true });

const job = await queue.add('welcome', { to: 'ada@bunqueue.dev' });
const result = await job.waitUntilFinished();
console.log('Result:', result);
await worker.close();`,
    verify: ({ snapshot }) => {
      const done = snapshot.jobs.find((j) => j.name === 'welcome' && j.state === 'completed');
      const res = done?.result as { sent?: boolean; to?: string } | undefined;
      if (res?.sent === true && res?.to === 'ada@bunqueue.dev') {
        return {
          passed: true,
          message: 'Job completed with { sent: true, to: "ada@bunqueue.dev" }.',
        };
      }
      return { passed: false, message: 'Return { sent: true, to: job.data.to } from the worker.' };
    },
  },
  {
    id: 'job-priorities',
    number: 2,
    chapter: 'Foundations',
    title: 'Job Priorities',
    summary: 'Higher numeric priority jumps ahead of waiting jobs.',
    explanation:
      'bunqueue uses a priority heap where **higher numbers run first** (FIFO within equal priority).\n\n- Pass `{ priority: 10 }` as the 3rd argument to `queue.add()`.',
    assignment: 'Give the `urgent-alert` job `priority: 10` so it runs before `weekly-digest`.',
    hint: 'Change `{ priority: 0 }` on `urgent-alert` to `{ priority: 10 }`.',
    starterCode: `import { Queue, Worker } from 'bunqueue/client';

const queue = new Queue('alerts', { embedded: true });
await queue.add('weekly-digest', { kind: 'low' }, { priority: 1 });
await queue.add('urgent-alert', { kind: 'critical' }, { priority: 0 });

const order: string[] = [];
const worker = new Worker('alerts', async (job) => {
  order.push(job.name);
  console.log('Ran:', job.name, 'priority=' + job.priority);
  return order.length;
}, { embedded: true, concurrency: 1 });

await sleep(40);
console.log('Execution order:', order.join(' -> '));
await worker.close();`,
    solutionCode: `import { Queue, Worker } from 'bunqueue/client';

const queue = new Queue('alerts', { embedded: true });
await queue.add('weekly-digest', { kind: 'low' }, { priority: 1 });
await queue.add('urgent-alert', { kind: 'critical' }, { priority: 10 });

const order: string[] = [];
const worker = new Worker('alerts', async (job) => {
  order.push(job.name);
  console.log('Ran:', job.name, 'priority=' + job.priority);
  return order.length;
}, { embedded: true, concurrency: 1 });

await sleep(40);
console.log('Execution order:', order.join(' -> '));
await worker.close();`,
    verify: ({ snapshot }) => {
      const urgent = snapshot.jobs.find((j) => j.name === 'urgent-alert');
      const digest = snapshot.jobs.find((j) => j.name === 'weekly-digest');
      if (urgent?.priority === 10 && urgent.result === 1 && digest?.result === 2) {
        return { passed: true, message: 'urgent-alert (P10) jumped ahead and executed first.' };
      }
      return { passed: false, message: 'Set priority: 10 on urgent-alert so it runs first.' };
    },
  },
  {
    id: 'delayed-jobs',
    number: 3,
    chapter: 'Foundations',
    title: 'Delayed Jobs',
    summary: 'Schedule a job to run after a millisecond delay.',
    explanation:
      'Jobs with `{ delay: ms }` enter the **delayed** lane and automatically promote to waiting once due.\n\n- Check the **Queue Lanes** tab to see delayed scheduling in action.',
    assignment: 'Schedule `follow-up` with `delay: 60` (ms) and wait for it to complete.',
    hint: 'Pass `{ delay: 60 }` to `queue.add(...)` so the job enters the delayed lane first.',
    starterCode: `import { Queue, Worker } from 'bunqueue/client';

const queue = new Queue('reminders', { embedded: true });
const worker = new Worker('reminders', async (job) => {
  console.log('Reminder sent for', job.data.user);
  return 'delivered';
}, { embedded: true });

const job = await queue.add('follow-up', { user: 'grace' }, { delay: 0 });
await job.waitUntilFinished();
await worker.close();`,
    solutionCode: `import { Queue, Worker } from 'bunqueue/client';

const queue = new Queue('reminders', { embedded: true });
const worker = new Worker('reminders', async (job) => {
  console.log('Reminder sent for', job.data.user);
  return 'delivered';
}, { embedded: true });

const job = await queue.add('follow-up', { user: 'grace' }, { delay: 60 });
await job.waitUntilFinished();
await worker.close();`,
    verify: ({ snapshot }) => {
      const j = snapshot.jobs.find((x) => x.name === 'follow-up');
      if (
        j?.state === 'completed' &&
        (j.delay ?? 0) >= 50 &&
        snapshot.events.includes('reminders:delayed')
      ) {
        return {
          passed: true,
          message: `follow-up waited ${j.delay}ms in delayed lane and completed.`,
        };
      }
      return {
        passed: false,
        message: 'Pass { delay: 60 } on follow-up so it schedules via the delayed lane.',
      };
    },
  },
  {
    id: 'progress-and-logs',
    number: 4,
    chapter: 'Foundations',
    title: 'Progress & Job Logs',
    summary: 'Report live completion percentage and structured logs.',
    explanation:
      'Long-running jobs can publish progress (`0..100`) with `job.updateProgress(n)` and attach searchable logs with `job.log(msg)`.\n\n- `QueueEvents` receives every progress update in real time.',
    assignment: 'Report progress reaching `100` and write at least 2 logs via `job.log()`.',
    hint: 'Call `await job.updateProgress(100);` and `await job.log("Export ready");` before returning.',
    starterCode: `import { Queue, Worker, QueueEvents } from 'bunqueue/client';

const queue = new Queue('exports', { embedded: true });
const events = new QueueEvents('exports');
events.on('progress', (e) => console.log('Progress event:', e));

const worker = new Worker('exports', async (job) => {
  await job.log('Fetching rows');
  await job.updateProgress(50);
  // TODO: log completion and updateProgress(100)
  return { rows: 420 };
}, { embedded: true });

const job = await queue.add('csv-export', { table: 'orders' });
await job.waitUntilFinished();
await worker.close();
await events.close();`,
    solutionCode: `import { Queue, Worker, QueueEvents } from 'bunqueue/client';

const queue = new Queue('exports', { embedded: true });
const events = new QueueEvents('exports');
events.on('progress', (e) => console.log('Progress event:', e));

const worker = new Worker('exports', async (job) => {
  await job.log('Fetching rows');
  await job.updateProgress(50);
  await job.log('Export ready');
  await job.updateProgress(100);
  return { rows: 420 };
}, { embedded: true });

const job = await queue.add('csv-export', { table: 'orders' });
await job.waitUntilFinished();
await worker.close();
await events.close();`,
    verify: ({ snapshot }) => {
      const j = snapshot.jobs.find((x) => x.name === 'csv-export');
      if (j?.state === 'completed' && j.progress === 100 && j.logs.length >= 2) {
        return {
          passed: true,
          message: `Progress reached 100% with ${j.logs.length} job logs recorded.`,
        };
      }
      return {
        passed: false,
        message: 'Call job.updateProgress(100) and record at least 2 job.log() entries.',
      };
    },
  },
];
