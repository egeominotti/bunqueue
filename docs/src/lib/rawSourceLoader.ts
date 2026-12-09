import { readFile } from 'node:fs/promises';
import { dirname, resolve } from 'node:path';
import { fileURLToPath } from 'node:url';
import rootPackage from '../../../package.json';

const DOCS_ROOT = fileURLToPath(new URL('../..', import.meta.url));

/** Read the current bunqueue package version directly from the root manifest. */
export function readBunqueueVersion(): string {
  return rootPackage.version;
}

/** Resolve a Vite `?raw` import relative to a docs content file. */
export async function loadRawSource(
  pageFilePath: string | undefined,
  specifier: string
): Promise<string> {
  if (!pageFilePath) {
    throw new Error(`Cannot resolve ${specifier}: the content entry has no file path`);
  }
  const relativeSource = specifier.replace(/[?#].*$/, '');
  const roots = [process.cwd(), resolve(process.cwd(), 'docs'), DOCS_ROOT];
  for (const root of roots) {
    const sourcePath = resolve(dirname(resolve(root, pageFilePath)), relativeSource);
    try {
      return await readFile(sourcePath, 'utf8');
    } catch (error) {
      if ((error as NodeJS.ErrnoException).code !== 'ENOENT') throw error;
    }
  }
  throw new Error(`Cannot resolve raw documentation source ${specifier} from ${pageFilePath}`);
}

/** Concise, self-contained Markdown overview used by `/index.md` and `/llms-full.txt`. */
export function homepageAgentMarkdown(site: string, version: string): string {
  const base = site.replace(/\/$/, '');
  return [
    `bunqueue (v${version}) is a free, MIT-licensed job queue and durable workflow engine built for AI agents, LLM APIs, GPU fleets, and general background jobs. Written in TypeScript for Bun with \`msgpackr\` as its only direct runtime dependency.`,
    '',
    '## Core capabilities',
    '',
    '- **AI, LLM & GPU primitives built in:** 64-bit weighted TPM rate limiting (`weight`), stateless capability/GPU tag routing (`tags` with `@>` matching and strict group FIFO), multi-tier overflow pull predicates (`minWaitMs`, `minWaiting`), and bounded worker-to-client incremental SSE streaming (`job.stream()`, `GET /jobs/:id/stream`, `Last-Event-ID` replay, PostgreSQL HA cross-broker fan-out).',
    '- **Embedded SQLite WAL to PostgreSQL 17-19 HA:** Start embedded in-process on Bun (memory or one-file SQLite WAL) or run active-active stateless TCP/HTTP brokers on PostgreSQL 17-19 with zero external message broker.',
    '- **Polyglot SDKs across 6 runtimes (C01-C23):** Enqueue from TypeScript (Bun, Node.js, Deno, Cloudflare Workers), Go, or Rust and process on Python PyTorch/vLLM GPU workers over one binary MessagePack TCP v3 protocol.',
    '- **Durable AI Agent Workflows & Operations:** Multi-step saga orchestration with compensation, `.parallel()`, `.branch()`, `.sleep()`, `.waitFor()` human approvals, `bunqueue top` TUI, Web Dashboard, native TLS with `SIGHUP` reload, Prometheus metrics, S3 backups, and a 79-tool MCP server (`bunqueue-mcp`).',
    '',
    '## Quick install',
    '',
    '```bash',
    'bun add bunqueue',
    '```',
    '',
    '```typescript',
    "import { Queue, Worker } from 'bunqueue/client';",
    '',
    "const llm = new Queue('inference', { embedded: true });",
    'await llm.setGlobalRateLimitAsync(120_000, 60_000); // 120K TPM budget',
    '',
    "const worker = new Worker('inference', async (job) => {",
    '  for await (const tok of streamModel(job.data.prompt)) {',
    "    await job.stream(tok, { event: 'token' });",
    '  }',
    "  return { model: 'llama-3.3-70b' };",
    "}, { embedded: true, tags: ['gpu:h100', 'region:eu'] });",
    '',
    "await llm.add('chat', { prompt: 'Explain Raft' }, { weight: 4_200, tags: ['gpu:h100', 'region:eu'] });",
    '```',
    '',
    '## Start here',
    '',
    `- [AI Agents, LLMs & GPU Fleets](${base}/guide/ai-gpu-queues/): TPM rate limits, GPU tag routing, overflow tiers, and durable agent architecture`,
    `- [Incremental Job Streaming & SSE](${base}/guide/streaming/): Stream tokens from workers to browsers via \`job.stream()\` and \`GET /jobs/:id/stream\``,
    `- [Quick Start](${base}/guide/quickstart/): First working job in 60 seconds`,
    `- [Workflow Engine](${base}/guide/workflow/): Durable multi-step sagas and human approvals`,
    `- [MCP Server for AI Agents](${base}/guide/mcp/): 79 tools over stdio or Streamable HTTP`,
    `- [SQLite & PostgreSQL 17-19 Storage](${base}/guide/databases/): Choosing embedded, SQLite server, or PG multi-broker`,
    `- [bunqueue vs BullMQ Benchmark](${base}/guide/bullmq-benchmark/): Reproducible in-memory and on-disk numbers`,
    `- [HTTP REST API](${base}/api/http/) & [OpenAPI spec](${base}/openapi.json)`,
    `- [Agent discovery: llms.txt](${base}/llms.txt), [llms-full.txt](${base}/llms-full.txt), [SKILL.md](${base}/skill.md), [MCP Server Card](${base}/.well-known/mcp/server-card.json)`,
    '',
  ].join('\n');
}
