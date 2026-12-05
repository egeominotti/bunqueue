import { firstJobRuntime } from './firstJob';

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
  '    await sendEmail(job.data);',
  '    return { sent: true };',
  '- }, { connection });',
  '+ }, storage);',
].join('\n');

export const HERO_CODE_TABS: readonly HeroCodeTab[] = [
  {
    id: 'bun',
    label: 'Bun',
    mode: 'Embedded · zero external server',
    transport: 'embedded',
    file: {
      name: 'jobs.ts',
      lang: 'typescript',
      code: [
        "import { Queue, Worker } from 'bunqueue/client';",
        '',
        "const queue = new Queue<{ to: string }>('emails', {",
        '  embedded: true,',
        '});',
        '',
        "new Worker<{ to: string }>('emails', async (job) => {",
        "  console.log('Processing:', job.data.to);",
        '  return { sent: true };',
        '}, { embedded: true });',
        '',
        "await queue.add('welcome', { to: 'hello@example.com' });",
      ].join('\n'),
    },
  },
  {
    id: 'bullmq-diff',
    label: 'BullMQ Diff',
    mode: 'Drop-in API · remove Redis & ioredis',
    transport: 'diff',
    file: {
      name: 'migrate-from-bullmq.diff',
      lang: 'diff',
      code: BULLMQ_DIFF_SNIPPET,
    },
  },
  {
    id: 'node',
    label: 'Node.js',
    mode: 'TCP :6789 · MessagePack',
    transport: 'tcp',
    file: firstJobRuntime('node').files[0],
  },
  {
    id: 'python',
    label: 'Python',
    mode: 'TCP :6789 · MessagePack',
    transport: 'tcp',
    file: firstJobRuntime('python').files[0],
  },
  {
    id: 'go',
    label: 'Go',
    mode: 'TCP :6789 · MessagePack',
    transport: 'tcp',
    file: firstJobRuntime('go').files[0],
  },
  {
    id: 'rust',
    label: 'Rust',
    mode: 'TCP :6789 · MessagePack',
    transport: 'tcp',
    file: firstJobRuntime('rust').files[0],
  },
  {
    id: 'deno',
    label: 'Deno',
    mode: 'TCP :6789 · MessagePack',
    transport: 'tcp',
    file: firstJobRuntime('deno').files[0],
  },
];
