import type { APIRoute } from 'astro';
import { getCollection } from 'astro:content';
import { readFile } from 'node:fs/promises';
import { dirname, resolve } from 'node:path';
import { toAgentMarkdown } from '../lib/agent-markdown';
import { inlineFirstJobCode, inlineRawCodeImports } from '../lib/llms-full';

/**
 * Full-text dump of the docs for LLM grounding (https://llmstxt.org/).
 * Companion to the curated /llms.txt: this concatenates every page's title,
 * description, canonical URL and body into one file an LLM can ingest without
 * crawling. Tested sources imported with `?raw` are expanded into fenced code
 * blocks, then each body is converted to plain Markdown (lib/agent-markdown.ts:
 * no imports, JSX or layout HTML; tabs, asides and cards keep their meaning).
 * Referenced from robots.txt.
 */
const SITE = 'https://bunqueue.dev';

// Sidebar order so the dump reads top-to-bottom like the docs, with every
// section's sub-pages grouped directly after its overview hub.
const ORDER = [
  'index',
  'guide/quickstart',
  'guide/introduction',
  'guide/installation',
  'academy',
  'guide/simple-mode',
  'guide/use-cases',
  'guide/migration',
  'guide/comparison',
  'guide/bullmq-benchmark',
  'faq',
  'guide/queue',
  'guide/queue/adding-jobs',
  'guide/queue/options',
  'guide/queue/deduplication',
  'guide/queue/querying',
  'guide/queue/control',
  'guide/queue/progress',
  'guide/queue/limits',
  'guide/rate-limiting',
  'guide/queue/job-groups',
  'guide/queue-group',
  'guide/queue/metrics',
  'guide/queue/advanced',
  'guide/worker',
  'guide/worker/concurrency',
  'guide/worker/job-object',
  'guide/worker/events',
  'guide/worker/errors',
  'guide/worker/lifecycle',
  'guide/worker/stalls',
  'guide/stall-detection',
  'guide/cpu-intensive-workers',
  'guide/worker/sandboxed',
  'guide/worker/options',
  'guide/cron',
  'guide/cron/recipes',
  'guide/queue/schedulers',
  'guide/cron/reference',
  'guide/dlq',
  'guide/dlq/operations',
  'guide/queue/dlq',
  'guide/dlq/auto-retry',
  'guide/dlq/configuration',
  'guide/dlq/reference',
  'guide/flow',
  'guide/flow/patterns',
  'guide/flow/failures',
  'guide/flow/reference',
  'guide/workflow',
  'guide/workflow/quickstart',
  'guide/workflow/steps',
  'guide/workflow/rollback',
  'guide/workflow/durability',
  'guide/workflow/approval',
  'guide/workflow/api',
  'guide/mcp',
  'guide/workflow/ai-agents',
  'guide/workflow/agent-sdks',
  'guide/sdks',
  'guide/cli',
  'guide/integrations',
  'guide/hono',
  'guide/elysia',
  'guide/server',
  'guide/deployment',
  'guide/production',
  'guide/configuration',
  'guide/env-vars',
  'guide/databases',
  'guide/tls',
  'guide/dashboard',
  'guide/monitoring',
  'guide/telemetry',
  'guide/webhooks',
  'guide/backup',
  'guide/iot-edge',
  'examples',
  'examples/postgres-multibroker',
  'examples/postgres-multibroker/docker',
  'examples/postgres-multibroker/queues-workers',
  'examples/postgres-multibroker/reliability',
  'examples/postgres-multibroker/flows',
  'examples/postgres-multibroker/operations',
  'examples/postgres-multibroker/validation',
  'reference',
  'api/http',
  'api/tcp',
  'api/tcp/jobs',
  'api/tcp/queries',
  'api/tcp/control',
  'api/tcp/dlq',
  'api/tcp/cron',
  'api/tcp/flows',
  'api/tcp/monitoring',
  'api/tcp/workers',
  'api/types',
  'guide/glossary',
  'guide/benchmarks',
  'guide/sdk-benchmarks',
  'guide/version-performance-2-9-4',
  'architecture',
  'architecture/client-sdk',
  'architecture/domain-layer',
  'architecture/application-layer',
  'architecture/tcp-protocol',
  'architecture/persistence',
  'architecture/model-based-testing',
  'architecture/data-structures',
  'architecture/cron-scheduler',
  'troubleshooting',
  'changelog',
  'simulator',
  'security',
  'contributing',
];

const rank = (id: string) => {
  const i = ORDER.indexOf(id);
  return i === -1 ? ORDER.length + 1 : i;
};

const urlFor = (id: string) => (id === 'index' || id === '' ? `${SITE}/` : `${SITE}/${id}/`);

async function loadRawSource(pageFilePath: string | undefined, specifier: string): Promise<string> {
  if (!pageFilePath)
    throw new Error(`Cannot resolve ${specifier}: the content entry has no file path`);

  const relativeSource = specifier.replace(/[?#].*$/, '');
  const roots = [process.cwd(), resolve(process.cwd(), 'docs')];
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

export const GET: APIRoute = async () => {
  const docs = await getCollection('docs');
  const pages = docs
    .filter((e) => e.id !== '404' && !e.id.startsWith('blog'))
    .sort((a, b) => rank(a.id) - rank(b.id) || a.id.localeCompare(b.id));

  const head =
    '# bunqueue: full documentation\n\n' +
    '> Concatenated full text of the bunqueue documentation for LLM grounding. ' +
    'bunqueue is a high-performance job queue for the Bun runtime, using in-memory storage ' +
    'by default, optional SQLite (WAL), or PostgreSQL 16-18 for multi-broker deployments, without Redis. ' +
    'It provides a BullMQ-compatible API and a native MCP server. ' +
    `Canonical site: ${SITE}. Curated index: ${SITE}/llms.txt\n`;

  const sections = await Promise.all(
    pages.map(async (e) => {
      const desc = e.data.description ? `${e.data.description}\n` : '';
      const raw = toAgentMarkdown(
        inlineFirstJobCode(
          await inlineRawCodeImports(e.body ?? '', (specifier) =>
            loadRawSource(e.filePath, specifier)
          )
        ),
        { site: SITE }
      );
      return `\n\n---\n\n# ${e.data.title}\n${desc}URL: ${urlFor(e.id)}\n\n${raw}`;
    })
  );
  const body = sections.join('');

  return new Response(head + body, {
    headers: { 'Content-Type': 'text/plain; charset=utf-8' },
  });
};
