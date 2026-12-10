export interface HeroInstallMode {
  readonly id: string;
  readonly label: string;
  readonly prompt: string;
  readonly cmd: string;
}

export interface HeroCodeTab {
  readonly id: string;
  readonly label: string;
  readonly mode: string;
  readonly transport: 'embedded' | 'tcp' | 'diff';
  readonly file: {
    readonly name: string;
    readonly lang: string;
    readonly code: string;
  };
}

export const HERO_INSTALL_MODES: readonly HeroInstallMode[] = [
  {
    id: 'cli',
    label: 'macOS / Linux',
    prompt: '$',
    cmd: 'curl -fsSL https://bunqueue.dev/install.sh | sh',
  },
  { id: 'bun', label: 'Bun', prompt: '$', cmd: 'bun add bunqueue' },
  {
    id: 'docker',
    label: 'Docker',
    prompt: '$',
    cmd: 'docker run -d -p 127.0.0.1:6789:6789 -p 127.0.0.1:6790:6790 egeominotti/bunqueue:alpine',
  },
  { id: 'win', label: 'Windows', prompt: '>', cmd: 'irm https://bunqueue.dev/install.ps1 | iex' },
];

export const BULLMQ_DIFF_SNIPPET = [
  "- import { Queue, Worker } from 'bullmq';",
  "+ import { Queue, Worker } from 'bunqueue/client';",
  '',
  "- const connection = { host: 'localhost', port: 6379 };",
  "+ const storage = { embedded: true, dataPath: './bunqueue.db' };",
  '',
  "- const queue = new Queue('emails', { connection });",
  "+ const queue = new Queue('emails', storage);",
  '',
  "  new Worker('emails', async (job) => {",
  '    const out = await sendEmail(job.data);',
  '    return { ok: true, out };',
  '- }, { connection });',
  '+ }, storage);',
].join('\n');

export const HERO_CODE_TABS: readonly HeroCodeTab[] = [
  {
    id: 'bun-jobs',
    label: 'Jobs',
    mode: 'Embedded · SQLite WAL, zero Redis',
    transport: 'embedded',
    file: {
      name: 'jobs.ts',
      lang: 'typescript',
      code: [
        "import { Queue, Worker } from 'bunqueue/client';",
        '',
        "const emails = new Queue('emails', { embedded: true, dataPath: './jobs.db' });",
        '',
        "new Worker('emails', async (job) => {",
        '  await sendEmail(job.data.to, job.data.subject);',
        '  return { delivered: true };',
        "}, { embedded: true, dataPath: './jobs.db', concurrency: 10 });",
        '',
        "await emails.add('welcome', { to: 'alex@acme.dev', subject: 'Welcome!' }, {",
        '  attempts: 3, backoff: 1_000,',
        '});',
      ].join('\n'),
    },
  },
  {
    id: 'ai-bun',
    label: 'AI / LLM',
    mode: 'Embedded · TPM token budget + SSE stream',
    transport: 'embedded',
    file: {
      name: 'llm-worker.ts',
      lang: 'typescript',
      code: [
        "import { Queue, Worker } from 'bunqueue/client';",
        '',
        "const chat = new Queue('llm-chat', { embedded: true });",
        'await chat.setGlobalRateLimitAsync(120_000, 60_000); // 120K TPM',
        '',
        "new Worker('llm-chat', async (job) => {",
        '  for await (const tok of streamLlm(job.data.prompt)) {',
        "    await job.stream(tok, { event: 'token' });",
        '  }',
        '  return { ok: true };',
        '}, { embedded: true });',
        '',
        "await chat.add('reply', { prompt: 'Summarize Q4' }, { weight: 4_200 });",
      ].join('\n'),
    },
  },
  {
    id: 'python-gpu',
    label: 'Python',
    mode: 'TCP :6789 · PyTorch / vLLM GPU worker',
    transport: 'tcp',
    file: {
      name: 'gpu_worker.py',
      lang: 'python',
      code: [
        'from bunqueue import Worker',
        '',
        'def run_inference(job):',
        '    for tok in generate_tokens(job.data["prompt"]):',
        '        job.stream(tok, event="token")',
        '    return {"model": "llama-3.3-70b"}',
        '',
        'worker = Worker(',
        '    "inference", run_inference,',
        '    host="localhost", port=6789,',
        '    tags=["gpu:h100", "model:llama3"],',
        '    concurrency=2,',
        ')',
        'worker.run()',
      ].join('\n'),
    },
  },
  {
    id: 'go',
    label: 'Go',
    mode: 'TCP :6789 · Spot / overflow worker',
    transport: 'tcp',
    file: {
      name: 'overflow_worker.go',
      lang: 'go',
      code: [
        'worker := bunqueue.NewWorker("inference", func(job *bunqueue.Job) (any, error) {',
        '    _, err := job.Stream(map[string]any{"tok": "ok"}, "token")',
        '    return map[string]any{"model": "llama-3.3-70b"}, err',
        '}, bunqueue.WorkerOptions{',
        '    Host: "localhost", Port: 6789,',
        '    Tags:       []string{"gpu:a100", "tier:spot"},',
        '    MinWaitMs:  2000, // burst after 2s wait',
        '    MinWaiting: 10,   // and backlog >= 10',
        '})',
        'worker.Run()',
      ].join('\n'),
    },
  },
  {
    id: 'rust',
    label: 'Rust',
    mode: 'TCP :6789 · Rust GPU / edge worker',
    transport: 'tcp',
    file: {
      name: 'worker.rs',
      lang: 'rust',
      code: [
        'use bunqueue_client::{ProcessError, Value, Worker, WorkerOptions};',
        '',
        'let worker = Worker::new("inference", |job| {',
        '    job.stream_event("token", Value::from("Hello"))',
        '        .map_err(|e| ProcessError::retryable(e.to_string()))?;',
        '    Ok(Value::from("done"))',
        '}, WorkerOptions {',
        '    tags: vec!["gpu:h100".into(), "region:eu".into()],',
        '    concurrency: 4, ..Default::default()',
        '});',
        'worker.run()?;',
      ].join('\n'),
    },
  },
  {
    id: 'agent-saga',
    label: 'Saga',
    mode: 'Workflow Engine · Durable steps + approval',
    transport: 'embedded',
    file: {
      name: 'refund-agent.ts',
      lang: 'typescript',
      code: [
        "import { Workflow, Engine } from 'bunqueue/workflow';",
        '',
        "const agent = new Workflow('refund-agent')",
        "  .step('plan', (ctx) => llmPlan(ctx.input))",
        "  .step('hold', (ctx) => holdFunds(ctx.steps.plan), {",
        '    compensate: (ctx) => releaseFunds(ctx.steps.hold),',
        '  })',
        "  .waitFor('human-approval', { timeout: 3_600_000 })",
        "  .step('refund', (ctx) => issueRefund(ctx.steps.hold));",
        '',
        "const engine = new Engine({ embedded: true, dataPath: './agents.db' });",
        'engine.register(agent);',
        "await engine.start('refund-agent', { ticketId: 'T-42' });",
      ].join('\n'),
    },
  },
  {
    id: 'bullmq-diff',
    label: 'BullMQ',
    mode: 'Drop-in API · switch in 4 lines',
    transport: 'diff',
    file: {
      name: 'migrate-from-bullmq.diff',
      lang: 'diff',
      code: BULLMQ_DIFF_SNIPPET,
    },
  },
];
