import type { APIRoute, GetStaticPaths } from 'astro';
import { getCollection } from 'astro:content';
import { toAgentMarkdown } from '../lib/agent-markdown';
import { inlineFirstJobCode, inlineRawCodeImports } from '../lib/llms-full';
import { homepageAgentMarkdown, loadRawSource, readBunqueueVersion } from '../lib/rawSourceLoader';

/**
 * Markdown twin of every doc page, served at `/<slug>.md`, for AI crawlers and
 * agents that prefer clean Markdown over rendered HTML+nav (GEO). Both Vite
 * `?raw` imports and shared first-job examples are expanded into code fences,
 * then converted to plain Markdown via `toAgentMarkdown()`.
 */
const SITE = 'https://bunqueue.dev';
const VERSION = readBunqueueVersion();

export const getStaticPaths: GetStaticPaths = async () => {
  const docs = await getCollection('docs');
  return docs
    .filter((e) => e.id !== '404')
    .map((e) => ({ params: { slug: e.id }, props: { entry: e } }));
};

export const GET: APIRoute = async ({ props }) => {
  const e = (props as { entry: Awaited<ReturnType<typeof getCollection>>[number] }).entry;
  const isHome = e.id === 'index' || e.id === '';
  const url = isHome ? `${SITE}/` : `${SITE}/${e.id}/`;
  const front =
    `# ${e.data.title}\n\n` +
    (e.data.description ? `${e.data.description}\n\n` : '') +
    `Version: bunqueue v${VERSION}\n` +
    `Canonical: ${url}\n\n---\n\n`;

  const body = isHome
    ? homepageAgentMarkdown(SITE, VERSION)
    : toAgentMarkdown(
        inlineFirstJobCode(
          await inlineRawCodeImports(e.body ?? '', (specifier) =>
            loadRawSource(e.filePath, specifier)
          )
        ),
        { site: SITE }
      );

  return new Response(front + body, {
    headers: { 'Content-Type': 'text/markdown; charset=utf-8' },
  });
};
