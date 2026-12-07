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
    `bunqueue (v${version}) is a free, MIT-licensed job queue and durable workflow engine for Bun, written in TypeScript with \`msgpackr\` as its only direct runtime dependency.`,
    '',
    '## Core capabilities',
    '',
    '- **Zero Redis required:** Run embedded in-process (memory or one-file SQLite WAL) or as a standalone TCP/HTTP server backed by SQLite WAL or PostgreSQL 17-19 for active-active multi-broker clusters.',
    '- **BullMQ-compatible API across 6 runtimes:** Official clients for TypeScript (Bun, Node.js, Deno, Cloudflare Workers), Python, Go, and Rust.',
    '- **Durable Workflow Engine:** Multi-step orchestration with saga compensation, `.parallel()`, `.branch()`, `.sleep()`, `.waitFor()` human approvals, nested sub-workflows, and PostgreSQL 17-19 multi-pod leases.',
    '- **Operations & AI Agents built in:** `bunqueue top` terminal UI, Web Dashboard, native TLS with `SIGHUP` reload, Prometheus metrics, S3 backups, and a 79-tool MCP server (`bunqueue-mcp`).',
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
    "const queue = new Queue('emails', { embedded: true });",
    "await queue.add('welcome', { to: 'user@example.com' }, { attempts: 3, backoff: 1000 });",
    '',
    "const worker = new Worker('emails', async (job) => ({ sent: true, id: job.id }), {",
    '  embedded: true,',
    '  concurrency: 10,',
    '});',
    '```',
    '',
    '## Start here',
    '',
    `- [Quick Start](${base}/guide/quickstart/): First working job in 60 seconds`,
    `- [bunqueue vs BullMQ Benchmark](${base}/guide/bullmq-benchmark/): Reproducible in-memory and on-disk numbers`,
    `- [Workflow Engine](${base}/guide/workflow/): Durable multi-step sagas and approvals`,
    `- [MCP Server for AI Agents](${base}/guide/mcp/): 79 tools over stdio or Streamable HTTP`,
    `- [SQLite & PostgreSQL 17-19 Storage](${base}/guide/databases/): Choosing embedded, SQLite server, or PG multi-broker`,
    `- [HTTP REST API](${base}/api/http/) & [OpenAPI spec](${base}/openapi.json)`,
    `- [Agent discovery: llms.txt](${base}/llms.txt), [llms-full.txt](${base}/llms-full.txt), [SKILL.md](${base}/skill.md), [MCP Server Card](${base}/.well-known/mcp/server-card.json)`,
    '',
  ].join('\n');
}
