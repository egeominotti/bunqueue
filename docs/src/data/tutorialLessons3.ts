import type { TutorialLesson } from '../lib/tutorial/types';

export const TUTORIAL_LESSONS_PART3: TutorialLesson[] = [
  {
    id: 'fifo-groups',
    number: 9,
    chapter: 'Scale & Control',
    title: 'FIFO Groups (Multi-Tenant)',
    summary: 'Serialize jobs per tenant while running different tenants in parallel.',
    explanation:
      'Passing `{ groupId: "tenant-a" }` guarantees **strict sequential execution per tenant** even with high worker concurrency (`concurrency: 4`).\n\n- Meanwhile `tenant-b` never blocks behind `tenant-a`.',
    assignment:
      'Assign `groupId: "tenant-a"` to both `a-1`/`a-2` and `groupId: "tenant-b"` to `b-1` so `tenant-a` never overlaps.',
    hint: 'Add `groupId: "tenant-a"` on `a-1` and `a-2`, and `groupId: "tenant-b"` on `b-1`.',
    starterCode: `import { Queue, Worker } from 'bunqueue/client';

const queue = new Queue('tenants', { embedded: true });
await queue.addBulk([
  { name: 'a-1', data: { step: 1 } },
  { name: 'a-2', data: { step: 2 } },
  { name: 'b-1', data: { step: 1 } },
]);

const activePerTenant = new Map<string, number>();
let overlapDetected = false;

const worker = new Worker('tenants', async (job) => {
  const g = job.groupId ?? 'none';
  const count = (activePerTenant.get(g) ?? 0) + 1;
  if (count > 1) overlapDetected = true;
  activePerTenant.set(g, count);
  await sleep(25);
  activePerTenant.set(g, count - 1);
  console.log('Finished', job.name, 'group=' + g);
  return { group: g, overlapDetected };
}, { embedded: true, concurrency: 4 });

await sleep(100);
console.log('Overlap detected:', overlapDetected);
await worker.close();`,
    solutionCode: `import { Queue, Worker } from 'bunqueue/client';

const queue = new Queue('tenants', { embedded: true });
await queue.addBulk([
  { name: 'a-1', data: { step: 1 }, opts: { groupId: 'tenant-a' } },
  { name: 'a-2', data: { step: 2 }, opts: { groupId: 'tenant-a' } },
  { name: 'b-1', data: { step: 1 }, opts: { groupId: 'tenant-b' } },
]);

const activePerTenant = new Map<string, number>();
let overlapDetected = false;

const worker = new Worker('tenants', async (job) => {
  const g = job.groupId ?? 'none';
  const count = (activePerTenant.get(g) ?? 0) + 1;
  if (count > 1) overlapDetected = true;
  activePerTenant.set(g, count);
  await sleep(25);
  activePerTenant.set(g, count - 1);
  console.log('Finished', job.name, 'group=' + g);
  return { group: g, overlapDetected };
}, { embedded: true, concurrency: 4 });

await sleep(100);
console.log('Overlap detected:', overlapDetected);
await worker.close();`,
    verify: ({ snapshot }) => {
      const a1 = snapshot.jobs.find((j) => j.name === 'a-1');
      const a2 = snapshot.jobs.find((j) => j.name === 'a-2');
      const b1 = snapshot.jobs.find((j) => j.name === 'b-1');
      const clean = [a1, a2, b1].every(
        (j) =>
          j?.state === 'completed' &&
          (j.result as { overlapDetected?: boolean })?.overlapDetected === false
      );
      if (
        clean &&
        a1?.groupId === 'tenant-a' &&
        a2?.groupId === 'tenant-a' &&
        b1?.groupId === 'tenant-b'
      ) {
        return {
          passed: true,
          message: 'tenant-a ran strictly FIFO while tenant-b executed in parallel.',
        };
      }
      return {
        passed: false,
        message: 'Set groupId: "tenant-a" on a-1/a-2 and groupId: "tenant-b" on b-1.',
      };
    },
  },
  {
    id: 'weighted-rate-limiting',
    number: 10,
    chapter: 'Scale & Control',
    title: 'Weighted Rate Limiting (LLM TPM)',
    summary: 'Throttle LLM API queues by token cost using per-job weight.',
    explanation:
      'LLM APIs enforce **tokens per minute (TPM)**, not just requests per second.\n\n- Call `queue.setGlobalRateLimit(budget, windowMs)` and tag each job with `{ weight: tokens }`.',
    assignment:
      'Set a global token budget (`setGlobalRateLimit(1000, 120)`) and give `large-prompt` `weight: 800` and `small-prompt` `weight: 200`.',
    hint: 'Uncomment `queue.setGlobalRateLimit(1000, 120)` and pass `{ weight: 800 }` and `{ weight: 200 }`.',
    starterCode: `import { Queue, Worker } from 'bunqueue/client';

const queue = new Queue('llm-calls', { embedded: true });
// TODO: queue.setGlobalRateLimit(1000, 120);

const worker = new Worker('llm-calls', async (job) => {
  console.log('Model call:', job.name, 'tokens=' + job.weight);
  return { tokens: job.weight };
}, { embedded: true, concurrency: 2 });

await queue.add('large-prompt', { model: 'gpt-4o' });
await queue.add('small-prompt', { model: 'gpt-4o-mini' });

await sleep(80);
await worker.close();`,
    solutionCode: `import { Queue, Worker } from 'bunqueue/client';

const queue = new Queue('llm-calls', { embedded: true });
queue.setGlobalRateLimit(1000, 120);

const worker = new Worker('llm-calls', async (job) => {
  console.log('Model call:', job.name, 'tokens=' + job.weight);
  return { tokens: job.weight };
}, { embedded: true, concurrency: 2 });

await queue.add('large-prompt', { model: 'gpt-4o' }, { weight: 800 });
await queue.add('small-prompt', { model: 'gpt-4o-mini' }, { weight: 200 });

await sleep(80);
await worker.close();`,
    verify: ({ snapshot }) => {
      const large = snapshot.jobs.find((j) => j.name === 'large-prompt');
      const small = snapshot.jobs.find((j) => j.name === 'small-prompt');
      if (
        large?.state === 'completed' &&
        large.weight === 800 &&
        small?.state === 'completed' &&
        small.weight === 200
      ) {
        return {
          passed: true,
          message: 'Both weighted LLM calls completed within the 1,000-token budget.',
        };
      }
      return {
        passed: false,
        message:
          'Set weight: 800 on large-prompt and weight: 200 on small-prompt with setGlobalRateLimit.',
      };
    },
  },
  {
    id: 'queue-control-minwaiting',
    number: 11,
    chapter: 'Scale & Control',
    title: 'Queue Control & Batch Gating',
    summary: 'Pause/resume queues and gate pulls with minWaiting.',
    explanation:
      'You can `queue.pause()` / `queue.resume()` traffic cleanly during deployments, and set `{ minWaiting: N }` on a Worker to hold pulls until a full batch is ready.',
    assignment:
      'Call `queue.resume()` and enqueue the 3rd job so the `minWaiting: 3` worker processes all 3 jobs.',
    hint: 'Add `await queue.add("item-3", { n: 3 });` and call `queue.resume();`.',
    starterCode: `import { Queue, Worker } from 'bunqueue/client';

const queue = new Queue('batch-ingest', { embedded: true });
queue.pause();

await queue.add('item-1', { n: 1 });
await queue.add('item-2', { n: 2 });

const worker = new Worker('batch-ingest', async (job) => {
  console.log('Ingested', job.name);
  return job.data.n;
}, { embedded: true, concurrency: 3, minWaiting: 3 });

// TODO: enqueue item-3 and call queue.resume()
await sleep(50);
console.log('Counts:', await queue.getJobCounts());
await worker.close();`,
    solutionCode: `import { Queue, Worker } from 'bunqueue/client';

const queue = new Queue('batch-ingest', { embedded: true });
queue.pause();

await queue.add('item-1', { n: 1 });
await queue.add('item-2', { n: 2 });

const worker = new Worker('batch-ingest', async (job) => {
  console.log('Ingested', job.name);
  return job.data.n;
}, { embedded: true, concurrency: 3, minWaiting: 3 });

await queue.add('item-3', { n: 3 });
queue.resume();
await sleep(50);
console.log('Counts:', await queue.getJobCounts());
await worker.close();`,
    verify: ({ snapshot }) => {
      const done = snapshot.jobs.filter(
        (j) => j.queue === 'batch-ingest' && j.state === 'completed'
      );
      if (done.length === 3 && snapshot.events.includes('batch-ingest:resumed')) {
        return {
          passed: true,
          message: 'Queue resumed and minWaiting: 3 batch completed all 3 items.',
        };
      }
      return {
        passed: false,
        message: 'Enqueue item-3 and call queue.resume() so all 3 jobs complete.',
      };
    },
  },
  {
    id: 'simple-mode-bunqueue',
    number: 12,
    chapter: 'Scale & Control',
    title: 'Simple Mode (All-in-One Bunqueue)',
    summary: 'Combine Queue + Worker + named routes in one Bunqueue instance.',
    explanation:
      'For fast services, `new Bunqueue("app", { routes })` gives you a single object that both enqueues and routes jobs by name.\n\n- Each key in `routes` handles jobs pushed with that name.',
    assignment:
      'Add an `invoice` route handler to `routes` that returns `{ invoiced: job.data.id }`.',
    hint: 'Add `invoice: async (job) => ({ invoiced: job.data.id }),` inside `routes`.',
    starterCode: `import { Bunqueue } from 'bunqueue/client';

const app = new Bunqueue('billing', {
  routes: {
    receipt: async (job) => ({ sent: job.data.id }),
    // TODO: add invoice route
  },
});

const r1 = await app.add('receipt', { id: 'R-1' });
const r2 = await app.add('invoice', { id: 'INV-7' });
console.log('Receipt:', await r1.waitUntilFinished());
console.log('Invoice:', await r2.waitUntilFinished().catch((e) => e.message));
await app.close();`,
    solutionCode: `import { Bunqueue } from 'bunqueue/client';

const app = new Bunqueue('billing', {
  routes: {
    receipt: async (job) => ({ sent: job.data.id }),
    invoice: async (job) => ({ invoiced: job.data.id }),
  },
});

const r1 = await app.add('receipt', { id: 'R-1' });
const r2 = await app.add('invoice', { id: 'INV-7' });
console.log('Receipt:', await r1.waitUntilFinished());
console.log('Invoice:', await r2.waitUntilFinished());
await app.close();`,
    verify: ({ snapshot }) => {
      const inv = snapshot.jobs.find((j) => j.name === 'invoice');
      const res = inv?.result as { invoiced?: string } | undefined;
      if (inv?.state === 'completed' && res?.invoiced === 'INV-7') {
        return { passed: true, message: 'Both Simple Mode routes executed cleanly.' };
      }
      return {
        passed: false,
        message: 'Register the invoice route returning { invoiced: job.data.id }.',
      };
    },
  },
];
