import type { TutorialLesson } from '../lib/tutorial/types';

export const TUTORIAL_LESSONS_PART4: TutorialLesson[] = [
  {
    id: 'gpu-capability-tag-routing',
    number: 13,
    chapter: 'AI Agents & GPU Fleets',
    title: 'GPU & Capability Tag Routing',
    summary: 'Route jobs strictly to workers matching all required hardware tags.',
    explanation:
      'Tag a job with `{ tags: ["gpu:h100", "region:eu"] }` and advertise worker capabilities with `{ tags: [...] }`.\n\n- bunqueue enforces **ALL-tag containment** so an H100 inference job never lands on a CPU worker.',
    assignment:
      'Add `tags: ["gpu:h100", "region:eu"]` to the H100 worker so `llama-70b` routes exclusively to `gpu-eu-1`.',
    hint: 'Pass `tags: ["gpu:h100", "region:eu"]` in the options of the `gpu-eu-1` Worker.',
    starterCode: `import { Queue, Worker } from 'bunqueue/client';

const queue = new Queue('inference', { embedded: true });

const cpuWorker = new Worker('inference', async (job) => {
  console.log('CPU worker ran', job.name);
  return 'cpu';
}, { embedded: true, name: 'cpu-node', tags: ['cpu'] });

const gpuWorker = new Worker('inference', async (job) => {
  console.log('H100 EU worker ran', job.name);
  return 'h100-eu';
}, { embedded: true, name: 'gpu-eu-1', tags: ['gpu:a10g'] });

await queue.add('llama-70b', { prompt: 'Summarize' }, { tags: ['gpu:h100', 'region:eu'] });
await sleep(50);
console.log('Counts:', await queue.getJobCounts());
await cpuWorker.close();
await gpuWorker.close();`,
    solutionCode: `import { Queue, Worker } from 'bunqueue/client';

const queue = new Queue('inference', { embedded: true });

const cpuWorker = new Worker('inference', async (job) => {
  console.log('CPU worker ran', job.name);
  return 'cpu';
}, { embedded: true, name: 'cpu-node', tags: ['cpu'] });

const gpuWorker = new Worker('inference', async (job) => {
  console.log('H100 EU worker ran', job.name);
  return 'h100-eu';
}, { embedded: true, name: 'gpu-eu-1', tags: ['gpu:h100', 'region:eu'] });

await queue.add('llama-70b', { prompt: 'Summarize' }, { tags: ['gpu:h100', 'region:eu'] });
await sleep(50);
console.log('Counts:', await queue.getJobCounts());
await cpuWorker.close();
await gpuWorker.close();`,
    verify: ({ snapshot }) => {
      const job = snapshot.jobs.find((j) => j.name === 'llama-70b');
      if (job?.state === 'completed' && job.processedBy === 'gpu-eu-1') {
        return { passed: true, message: 'llama-70b matched all tags and executed on gpu-eu-1.' };
      }
      return {
        passed: false,
        message: 'Update gpu-eu-1 worker tags to ["gpu:h100", "region:eu"].',
      };
    },
  },
  {
    id: 'live-token-streaming',
    number: 14,
    chapter: 'AI Agents & GPU Fleets',
    title: 'Live Token Streaming',
    summary: 'Stream incremental LLM chunks from a worker and replay them live.',
    explanation:
      'Workers call `await job.stream(chunk)` to emit tokens as they are generated, and clients consume them live with `for await (const ev of queue.streamJob(job.id))`.\n\n- Open the **Stream & Workflow** tab below to watch chunks stream in!',
    assignment:
      'Stream all 3 tokens (`"Hello "`, `"from "`, `"bunqueue!"`) with `await job.stream(token)`.',
    hint: 'Uncomment `await job.stream(token);` inside the worker loop.',
    starterCode: `import { Queue, Worker } from 'bunqueue/client';

const queue = new Queue('chat', { embedded: true });

const worker = new Worker('chat', async (job) => {
  const tokens = ['Hello ', 'from ', 'bunqueue!'];
  for (const token of tokens) {
    // TODO: await job.stream(token);
    await sleep(15);
  }
  return { text: tokens.join('') };
}, { embedded: true });

const job = await queue.add('reply', { prompt: 'Say hi' });
const received: string[] = [];
for await (const ev of queue.streamJob(job.id)) {
  if (ev.type === 'chunk') received.push(String(ev.data));
}
console.log('Streamed text:', received.join(''));
await worker.close();`,
    solutionCode: `import { Queue, Worker } from 'bunqueue/client';

const queue = new Queue('chat', { embedded: true });

const worker = new Worker('chat', async (job) => {
  const tokens = ['Hello ', 'from ', 'bunqueue!'];
  for (const token of tokens) {
    await job.stream(token);
    await sleep(15);
  }
  return { text: tokens.join('') };
}, { embedded: true });

const job = await queue.add('reply', { prompt: 'Say hi' });
const received: string[] = [];
for await (const ev of queue.streamJob(job.id)) {
  if (ev.type === 'chunk') received.push(String(ev.data));
}
console.log('Streamed text:', received.join(''));
await worker.close();`,
    verify: ({ snapshot }) => {
      const job = snapshot.jobs.find((j) => j.name === 'reply');
      const chunks = job ? (snapshot.streams[job.id] ?? []) : [];
      if (
        job?.state === 'completed' &&
        chunks.length >= 3 &&
        chunks.join('') === 'Hello from bunqueue!'
      ) {
        return { passed: true, message: 'All 3 live tokens streamed and replayed cleanly.' };
      }
      return {
        passed: false,
        message: 'Call await job.stream(token) inside the worker loop to stream all 3 tokens.',
      };
    },
  },
  {
    id: 'parent-child-flows',
    number: 15,
    chapter: 'Orchestration',
    title: 'Parent-Child Flows (FlowProducer)',
    summary: 'Fan out parallel child jobs and aggregate their results in a parent job.',
    explanation:
      '`FlowProducer` schedules an atomic dependency tree: children run first in parallel, and the parent only starts once every child succeeds.\n\n- Read all child return values inside the parent using `await job.getChildrenValues()`.',
    assignment:
      'Sum the child scores from `await job.getChildrenValues()` and return `{ total: 30 }` from `aggregate`.',
    hint: 'Compute `const total = Object.values(children).reduce((a, b) => a + b, 0);` and return `{ total }`.',
    starterCode: `import { FlowProducer, Worker } from 'bunqueue/client';

const flow = new FlowProducer();

const childWorker = new Worker('tasks', async (job) => {
  console.log('Child finished:', job.name);
  return job.data.score;
}, { embedded: true, concurrency: 2 });

const parentWorker = new Worker('reports', async (job) => {
  const children = await job.getChildrenValues<number>();
  console.log('Children values:', children);
  return { total: 0 };
}, { embedded: true });

const tree = await flow.add({
  name: 'aggregate',
  queueName: 'reports',
  data: { report: 'Q4' },
  children: [
    { name: 'region-us', queueName: 'tasks', data: { score: 12 } },
    { name: 'region-eu', queueName: 'tasks', data: { score: 18 } },
  ],
});

const result = await tree.job.waitUntilFinished();
console.log('Parent result:', result);
await childWorker.close();
await parentWorker.close();`,
    solutionCode: `import { FlowProducer, Worker } from 'bunqueue/client';

const flow = new FlowProducer();

const childWorker = new Worker('tasks', async (job) => {
  console.log('Child finished:', job.name);
  return job.data.score;
}, { embedded: true, concurrency: 2 });

const parentWorker = new Worker('reports', async (job) => {
  const children = await job.getChildrenValues<number>();
  const total = Object.values(children).reduce((a, b) => a + b, 0);
  console.log('Aggregated total:', total);
  return { total };
}, { embedded: true });

const tree = await flow.add({
  name: 'aggregate',
  queueName: 'reports',
  data: { report: 'Q4' },
  children: [
    { name: 'region-us', queueName: 'tasks', data: { score: 12 } },
    { name: 'region-eu', queueName: 'tasks', data: { score: 18 } },
  ],
});

const result = await tree.job.waitUntilFinished();
console.log('Parent result:', result);
await childWorker.close();
await parentWorker.close();`,
    verify: ({ snapshot }) => {
      const parent = snapshot.jobs.find((j) => j.name === 'aggregate');
      const res = parent?.result as { total?: number } | undefined;
      if (parent?.state === 'completed' && res?.total === 30) {
        return { passed: true, message: 'Parent aggregated both children into { total: 30 }.' };
      }
      return {
        passed: false,
        message: 'Sum Object.values(children) inside parentWorker and return { total: 30 }.',
      };
    },
  },
  {
    id: 'durable-workflows-saga-signals',
    number: 16,
    chapter: 'Orchestration',
    title: 'Workflows, Saga Rollback & Signals',
    summary: 'Orchestrate multi-step workflows with automatic Saga compensation and human signals.',
    explanation:
      '`Workflow` + `Engine` run durable multi-step pipelines:\n\n- `.waitFor("approved")` parks execution until `engine.signal(id, "approved", payload)` arrives.\n- If a later step throws, every completed step with a `compensate` handler automatically rolls back in reverse order. Inspect the timeline in **Stream & Workflow**!',
    assignment:
      'Send the `"approved"` signal to resume the parked workflow AND add a `compensate` handler on `reserve-inventory` so rollback completes cleanly when `charge-card` fails.',
    hint: 'Add `{ compensate: () => { console.log("Released inventory"); } }` to `reserve-inventory`, and call `await engine.signal(run.id, "approved", { by: "alice" });`.',
    starterCode: `import { Workflow, Engine } from 'bunqueue/workflow';

const checkout = new Workflow('checkout')
  .step('reserve-inventory', async (ctx) => {
    console.log('Reserved SKU:', ctx.input.sku);
    return { reservationId: 'res-1' };
  })
  .waitFor('approved')
  .step('charge-card', async () => {
    throw new Error('Card declined');
  });

const engine = new Engine().register(checkout);
const run = await engine.start('checkout', { sku: 'GPU-H100' });
await sleep(20);
console.log('State while parked:', engine.getExecution(run.id)?.state);

// TODO: call await engine.signal(run.id, 'approved', { by: 'alice' });
await sleep(30);
console.log('Final workflow:', engine.getExecution(run.id));`,
    solutionCode: `import { Workflow, Engine } from 'bunqueue/workflow';

const checkout = new Workflow('checkout')
  .step(
    'reserve-inventory',
    async (ctx) => {
      console.log('Reserved SKU:', ctx.input.sku);
      return { reservationId: 'res-1' };
    },
    {
      compensate: async () => {
        console.log('Released inventory reservation');
      },
    }
  )
  .waitFor('approved')
  .step('charge-card', async () => {
    throw new Error('Card declined');
  });

const engine = new Engine().register(checkout);
const run = await engine.start('checkout', { sku: 'GPU-H100' });
await sleep(20);
console.log('State while parked:', engine.getExecution(run.id)?.state);

await engine.signal(run.id, 'approved', { by: 'alice' });
const final = await engine.waitForCompletion(run.id);
console.log('Final state:', final.state, 'rollback:', final.rollbackStatus);`,
    verify: ({ snapshot }) => {
      const wf = snapshot.workflows.find((w) => w.workflowName === 'checkout');
      const compensated = wf?.steps.some(
        (s) => s.name === 'reserve-inventory' && s.status === 'compensated'
      );
      if (
        wf?.state === 'failed' &&
        wf.rollbackStatus === 'completed' &&
        compensated &&
        'approved' in wf.signals
      ) {
        return {
          passed: true,
          message: 'Signal resumed checkout and Saga rollback compensated reserve-inventory!',
        };
      }
      return {
        passed: false,
        message:
          'Add compensate on reserve-inventory and resume with engine.signal(run.id, "approved", ...).',
      };
    },
  },
];
