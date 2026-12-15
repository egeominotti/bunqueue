import type { APIRoute } from 'astro';
import { getCollection } from 'astro:content';
import { toAgentMarkdown } from '../lib/agent-markdown';
import { inlineFirstJobCode, inlineRawCodeImports } from '../lib/llms-full';
import { homepageAgentMarkdown, loadRawSource, readBunqueueVersion } from '../lib/rawSourceLoader';

/**
 * Full-text dump of the core documentation for LLM grounding (https://llmstxt.org/).
 * Companion to the curated /llms.txt: concatenates every guide, API, architecture,
 * and example page (excluding /changelog/ and /blog/ so the file fits comfortably
 * inside modern LLM context windows; full changelog lives at /changelog.md).
 */
const SITE = 'https://bunqueue.dev';
const VERSION = readBunqueueVersion();

// Sidebar order so the dump reads top-to-bottom like the docs, with every
// section's sub-pages grouped directly after its overview hub.
const ORDER = [
  'index',
  'table-of-content',
  'tutorial',
  'guide/introduction',
  'guide/quickstart',
  'guide/installation',
  'guide/migration',
  'guide/comparison',
  'guide/bun-background-jobs',
  'guide/queue',
  'guide/queue/deduplication',
  'guide/queue/manage',
  'guide/queue/groups',
  'guide/worker',
  'guide/worker/errors',
  'guide/worker/reliability',
  'guide/cpu-intensive-workers',
  'guide/rate-limiting',
  'guide/streaming',
  'guide/relay',
  'guide/dlq',
  'guide/cron',
  'guide/flow',
  'guide/simple-mode',
  'guide/workflow',
  'guide/workflow/quickstart',
  'guide/workflow/steps',
  'guide/workflow/rollback',
  'guide/workflow/durability',
  'guide/workflow/approval',
  'guide/workflow/ai-agents',
  'guide/workflow/agent-sdks',
  'guide/ai-gpu-queues',
  'guide/mcp',
  'guide/sdks',
  'guide/sdks/typescript',
  'guide/sdks/python',
  'guide/sdks/go',
  'guide/sdks/rust',
  'guide/elysia',
  'guide/hono',
  'examples',
  'examples/postgres-multibroker',
  'examples/postgres-multibroker/setup',
  'guide/use-cases',
  'guide/deployment',
  'guide/kubernetes',
  'guide/databases',
  'guide/server',
  'guide/configuration',
  'guide/env-vars',
  'security',
  'guide/tls',
  'guide/monitoring',
  'guide/dashboard',
  'guide/top',
  'guide/cli',
  'guide/webhooks',
  'guide/backup',
  'guide/iot-edge',
  'troubleshooting',
  'faq',
  'simulator',
  'k8s-simulator',
  'academy',
  'reference',
  'api/http',
  'api/http/jobs',
  'api/http/queues',
  'api/http/dlq-cron',
  'api/http/monitoring',
  'api/http/realtime-events',
  'api/tcp',
  'api/tcp/jobs',
  'api/tcp/control',
  'api/tcp/monitoring',
  'api/types',
  'guide/benchmarks',
  'guide/bullmq-benchmark',
  'architecture',
  'architecture/data-structures',
  'architecture/persistence',
  'architecture/tcp-protocol',
  'architecture/cron-scheduler',
  'contributing',
];

const rank = (id: string) => {
  const i = ORDER.indexOf(id);
  return i === -1 ? ORDER.length + 1 : i;
};

const urlFor = (id: string) => (id === 'index' || id === '' ? `${SITE}/` : `${SITE}/${id}/`);

export const GET: APIRoute = async () => {
  const docs = await getCollection('docs');
  const pages = docs
    .filter((e) => e.id !== '404' && e.id !== 'changelog' && !e.id.startsWith('blog'))
    .sort((a, b) => rank(a.id) - rank(b.id) || a.id.localeCompare(b.id));

  const head =
    `# bunqueue v${VERSION}: full documentation\n\n` +
    '> Concatenated full text of the bunqueue documentation for LLM grounding. ' +
    'bunqueue is the operational job queue and durable workflow engine built for AI Agents, LLM APIs, and GPU fleets. ' +
    'Embed in Bun or deploy a single signed binary on in-memory, SQLite (WAL), or PostgreSQL 17-19 (active-active HA) ' +
    'with weighted TPM rate limits, capability tag routing, live SSE token streaming, BullMQ-compatible APIs across ' +
    'TypeScript, Python, Go, and Rust, and a native 79-tool MCP server. ' +
    `Canonical site: ${SITE}. Curated index: ${SITE}/llms.txt. ` +
    `Full changelog: ${SITE}/changelog.md. OpenAPI: ${SITE}/openapi.json. ` +
    `MCP card: ${SITE}/.well-known/mcp/server-card.json\n`;

  const sections = await Promise.all(
    pages.map(async (e) => {
      const desc = e.data.description ? `${e.data.description}\n` : '';
      const raw =
        e.id === 'index' || e.id === ''
          ? homepageAgentMarkdown(SITE, VERSION)
          : toAgentMarkdown(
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
