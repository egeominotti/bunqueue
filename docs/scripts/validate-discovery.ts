import { readdir, readFile } from 'node:fs/promises';
import { dirname, join, relative, resolve, sep } from 'node:path';
import { fileURLToPath } from 'node:url';
import { rawCodeSpecifiers } from '../src/lib/llms-full';
import { readSeoHead, referencePages } from '../src/lib/reference-seo';
import { isNonIndexableContentEntry } from '../src/lib/releasePostPolicy';
import { validateDiscoveryArtifacts } from './validate-discovery-artifacts';
import { validateIndexableSeoHtml } from './validate-discovery-seo';
import apiVersions from '../src/data/apiVersions.json';

const DOCS_ROOT = fileURLToPath(new URL('..', import.meta.url));
const CONTENT_ROOT = join(DOCS_ROOT, 'src/content/docs');
const DIST_ROOT = join(DOCS_ROOT, 'dist');
const SITE = 'https://bunqueue.dev';
const failures: string[] = [];

const asPosix = (path: string) => path.split(sep).join('/');

async function walk(directory: string): Promise<string[]> {
  const files: string[] = [];
  for (const entry of await readdir(directory, { withFileTypes: true })) {
    const path = join(directory, entry.name);
    if (entry.isDirectory()) files.push(...(await walk(path)));
    else files.push(path);
  }
  return files;
}

const contentId = (file: string) =>
  asPosix(relative(CONTENT_ROOT, file))
    .replace(/\.(?:md|mdx)$/, '')
    .replace(/\/index$/, '');
const canonicalUrl = (id: string) => (id === 'index' || id === '' ? `${SITE}/` : `${SITE}/${id}/`);
const locations = (xml: string) => [...xml.matchAll(/<loc>([^<]+)<\/loc>/g)].map((m) => m[1]);

function compareSets(label: string, actual: string[], expected: string[]): void {
  const actualSet = new Set(actual);
  const expectedSet = new Set(expected);
  if (actualSet.size !== actual.length) failures.push(`${label} contains duplicate URLs`);
  if (expectedSet.size !== expected.length)
    failures.push(`content tree defines duplicate ${label} URLs`);
  for (const url of expectedSet)
    if (!actualSet.has(url)) failures.push(`${label} is missing ${url}`);
  for (const url of actualSet)
    if (!expectedSet.has(url)) failures.push(`${label} contains unexpected URL ${url}`);
}

const contentFiles = (await walk(CONTENT_ROOT)).filter((file) => /\.mdx?$/.test(file));
const pages = await Promise.all(
  contentFiles.map(async (file) => ({
    file,
    id: contentId(file),
    body: await readFile(file, 'utf8'),
  }))
);
const indexableUrls = pages
  .filter(({ id, body }) => !isNonIndexableContentEntry(id, body))
  .map(({ id }) => canonicalUrl(id));
const nonIndexableHtmlUrls = pages
  .filter(({ id, body }) => id !== '404' && isNonIndexableContentEntry(id, body))
  .map(({ id }) => canonicalUrl(id));
const currentReference = referencePages(
  join(DOCS_ROOT, 'public/reference'),
  apiVersions.current,
  SITE
);
const llmsUrlsExpected = pages
  .filter(
    ({ id }) => id !== '404' && id !== 'changelog' && id !== 'blog' && !id.startsWith('blog/')
  )
  .map(({ id }) => canonicalUrl(id));
const llmsUrlSet = new Set(llmsUrlsExpected);

const llmsFull = await readFile(join(DIST_ROOT, 'llms-full.txt'), 'utf8');
const llmsUrls = [...llmsFull.matchAll(/^URL: (https:\/\/bunqueue\.dev\/.*)$/gm)].map(
  (match) => match[1]
);
compareSets('llms-full.txt', llmsUrls, llmsUrlsExpected);

const multiBrokerUrls = [
  '',
  'docker/',
  'queues-workers/',
  'reliability/',
  'flows/',
  'operations/',
  'validation/',
].map((slug) => `${SITE}/examples/postgres-multibroker/${slug}`);
const routePositions = multiBrokerUrls.map((url) => llmsFull.indexOf(`URL: ${url}`));
if (routePositions.some((p) => p < 0))
  failures.push('llms-full.txt is missing a PostgreSQL multi-broker section');
else if (routePositions.some((p, i) => i > 0 && p <= routePositions[i - 1]))
  failures.push('llms-full.txt PostgreSQL multi-broker sections are out of reading order');

let rawSourceCount = 0;
for (const { file, id, body } of pages) {
  for (const specifier of rawCodeSpecifiers(body)) {
    const sourcePath = resolve(dirname(file), specifier.replace(/[?#].*$/, ''));
    const source = (await readFile(sourcePath, 'utf8')).replace(/\n+$/, '');
    const pageUrl = canonicalUrl(id);
    rawSourceCount++;
    if (llmsUrlSet.has(pageUrl)) {
      const sectionStart = llmsFull.indexOf(`URL: ${pageUrl}`);
      const sectionEnd = llmsFull.indexOf('\n\n---\n\n# ', sectionStart + 1);
      const section = llmsFull.slice(sectionStart, sectionEnd < 0 ? undefined : sectionEnd);
      if (!source || sectionStart < 0 || !section.includes(source)) {
        failures.push(`llms-full.txt does not inline ${asPosix(relative(DOCS_ROOT, sourcePath))}`);
      }
    }
    const mdTwinPath = join(DIST_ROOT, `${id || 'index'}.md`);
    try {
      const mdTwin = await readFile(mdTwinPath, 'utf8');
      if (!source || !mdTwin.includes(source)) {
        failures.push(
          `${id || 'index'}.md does not inline ${asPosix(relative(DOCS_ROOT, sourcePath))}`
        );
      }
    } catch {
      failures.push(`Missing Markdown twin ${id || 'index'}.md for raw source page`);
    }
  }
}
if (/<Code\b[^>]*\bcode=\{[A-Za-z_$][\w$]*\}/s.test(llmsFull)) {
  failures.push('llms-full.txt contains an unresolved executable-example Code component');
}

const RAW_JSX_COMPONENT =
  /<(?:TldrCard|DecisionGrid|DiagramFrame|ArchDiagram|FlowDiagram|StateDiagram|SequenceDiagram|MetricBars|FirstJobCode|GuideEpisode|K8sIsoDiagram|OpsIsoDiagram|DocIsoDiagram|BenchIsoDiagram|BenchIsoChart|BenchMetricBars|BenchScorecard|BenchCompareTable|ApiVersionsList)\b/;
const RAW_JSX_EXPR = /\{[A-Za-z_$][\w$]*\.map\s*\(/;

function findRawJsxLeak(markdown: string): string | null {
  let fence: { marker: string; length: number } | null = null;
  for (const line of markdown.split('\n')) {
    const m = /^\s*(?:>\s?)*\s*(`{3,}|~{3,})(.*)$/.exec(line);
    if (fence) {
      if (m && m[1][0] === fence.marker && m[1].length >= fence.length && !m[2].trim())
        fence = null;
      continue;
    }
    if (m) {
      fence = { marker: m[1][0], length: m[1].length };
      continue;
    }
    const stripped = line.replace(/`[^`]+`/g, '');
    const leak = RAW_JSX_COMPONENT.exec(stripped) ?? RAW_JSX_EXPR.exec(stripped);
    if (leak) return leak[0];
  }
  return null;
}

const llmsLeak = findRawJsxLeak(llmsFull);
if (llmsLeak) {
  failures.push(`llms-full.txt contains raw docs component JSX (${llmsLeak})`);
}

const builtMdFiles = (await walk(DIST_ROOT)).filter((file) => file.endsWith('.md'));
for (const mdFile of builtMdFiles) {
  const mdText = await readFile(mdFile, 'utf8');
  const mdLeak = findRawJsxLeak(mdText);
  const rel = asPosix(relative(DIST_ROOT, mdFile));
  if (mdLeak) failures.push(`${rel} contains raw docs component JSX (${mdLeak})`);
  if (/^Version: bunqueue v0\.0\./m.test(mdText))
    failures.push(`${rel} resolved placeholder version v0.0.x`);
}

const curated = await readFile(join(DOCS_ROOT, 'public/llms.txt'), 'utf8');
const curatedInternalUrls = [...curated.matchAll(/https:\/\/bunqueue\.dev(?:\/[^\s)>\]]*)?/g)].map(
  (match) => match[0].replace(/#.*$/, '')
);
const indexableUrlSet = new Set(indexableUrls);
const curatedDiscoveryArtifacts = new Set([
  `${SITE}/llms-full.txt`,
  `${SITE}/changelog.md`,
  `${SITE}/skill.md`,
  `${SITE}/openapi.json`,
  `${SITE}/.well-known/mcp/server-card.json`,
  `${SITE}/.well-known/agent-skills/index.json`,
]);
for (const url of new Set(curatedInternalUrls)) {
  if (curatedDiscoveryArtifacts.has(url)) {
    const artifactPath = join(DIST_ROOT, new URL(url).pathname.slice(1));
    try {
      await readFile(artifactPath, 'utf8');
    } catch {
      failures.push(`llms.txt links to missing discovery artifact ${url}`);
    }
    continue;
  }
  if (!indexableUrlSet.has(url)) {
    failures.push(`llms.txt links to non-canonical page ${url}`);
  }
}
if (!curated.includes(`[PostgreSQL Multi-Broker Example](${multiBrokerUrls[0]})`)) {
  failures.push('llms.txt does not link the PostgreSQL multi-broker example hub');
}

function htmlPathFor(url: string): string {
  const route = new URL(url).pathname.slice(1);
  return join(DIST_ROOT, route.endsWith('/') || route === '' ? `${route}index.html` : route);
}

const indexableHtmlEntries: Array<{ url: string; html: string }> = [];
for (const url of indexableUrls) {
  const html = await readFile(htmlPathFor(url), 'utf8');
  indexableHtmlEntries.push({ url, html });
  const head = readSeoHead(html);
  if (head.canonicals.length !== 1 || head.canonicals[0] !== url)
    failures.push(`${url} does not have exactly one matching canonical`);
  if (head.noindex) failures.push(`Indexable sitemap page ${url} is noindex`);
  if (head.titles.length !== 1 || !head.titles[0].trim())
    failures.push(`${url} does not have exactly one nonempty title`);
  if (head.descriptions.length !== 1 || !head.descriptions[0].trim())
    failures.push(`${url} does not have exactly one nonempty description`);
}
validateIndexableSeoHtml(indexableHtmlEntries, failures);
for (const url of nonIndexableHtmlUrls) {
  if (!readSeoHead(await readFile(htmlPathFor(url), 'utf8')).noindex)
    failures.push(`Non-indexable release or duplicate page ${url} is missing noindex`);
}

// The current API reference stays out of search results and the sitemap, but keeps
// specific metadata and a self canonical for readers and link previews.
const referenceTitles = new Set<string>();
const referenceDescriptions = new Set<string>();
for (const { url } of currentReference) {
  const head = readSeoHead(await readFile(htmlPathFor(url), 'utf8'));
  if (head.canonicals.length !== 1 || head.canonicals[0] !== url)
    failures.push(`${url} does not have exactly one matching canonical`);
  if (!head.noindex) failures.push(`Current reference page ${url} is indexable`);
  if (head.titles.length !== 1 || !head.titles[0].trim())
    failures.push(`${url} does not have exactly one nonempty title`);
  if (head.descriptions.length !== 1 || !head.descriptions[0].trim())
    failures.push(`${url} does not have exactly one nonempty description`);
  const [title] = head.titles;
  const [description] = head.descriptions;
  if (referenceTitles.has(title)) failures.push(`Current reference repeats title ${title}`);
  if (referenceDescriptions.has(description) || description === 'Documentation for bunqueue')
    failures.push(`Current reference has a generic or repeated description at ${url}`);
  referenceTitles.add(title);
  referenceDescriptions.add(description);
}
for (const entry of await readdir(join(DIST_ROOT, 'reference'), { withFileTypes: true })) {
  if (!entry.isDirectory() || entry.name === apiVersions.current) continue;
  for (const file of (await walk(join(DIST_ROOT, 'reference', entry.name))).filter((file) =>
    file.endsWith('.html')
  )) {
    if (!readSeoHead(await readFile(file, 'utf8')).noindex) {
      failures.push(
        `Historical or development reference is indexable: ${asPosix(relative(DIST_ROOT, file))}`
      );
    }
  }
}
const hosting = JSON.parse(await readFile(join(DOCS_ROOT, 'vercel.json'), 'utf8')) as {
  headers: { source: string; headers: { key: string; value: string }[] }[];
};
for (const rule of hosting.headers) {
  if (
    rule.source !== '/(.*).md' &&
    rule.source !== '/llms-full.txt' &&
    rule.headers.some(
      ({ key, value }) =>
        key.toLowerCase() === 'x-robots-tag' && /\b(?:noindex|none)\b/i.test(value)
    )
  )
    failures.push(`Hosting noindex header may block indexable HTML: ${rule.source}`);
}

const sitemap = await readFile(join(DIST_ROOT, 'sitemap-0.xml'), 'utf8');
const sitemapIndex = await readFile(join(DIST_ROOT, 'sitemap-index.xml'), 'utf8');
if (
  !sitemap.startsWith('<?xml') ||
  !sitemap.includes('xmlns="http://www.sitemaps.org/schemas/sitemap/0.9"')
) {
  failures.push('sitemap-0.xml is not a Sitemap Protocol document');
}
compareSets('sitemap-0.xml', locations(sitemap), indexableUrls);
const indexLocations = locations(sitemapIndex);
if (indexLocations.length !== 1 || indexLocations[0] !== `${SITE}/sitemap-0.xml`) {
  failures.push('sitemap-index.xml does not point exclusively to the generated sitemap');
}
for (const match of sitemap.matchAll(/<lastmod>([^<]+)<\/lastmod>/g)) {
  if (Number.isNaN(Date.parse(match[1]))) failures.push(`sitemap has invalid lastmod ${match[1]}`);
}

const builtHtmlFiles = (await walk(DIST_ROOT)).filter((file) => file.endsWith('.html'));
await validateDiscoveryArtifacts(DOCS_ROOT, DIST_ROOT, SITE, builtHtmlFiles, failures);

if (failures.length > 0) {
  console.error(`Discovery validation failed (${failures.length}):`);
  for (const failure of failures) console.error(`  - ${failure}`);
  process.exit(1);
}

console.log(
  `Discovery outputs OK: ${llmsUrls.length} full-text pages, ` +
    `${indexableUrls.length} sitemap URLs, ${rawSourceCount} inlined sources`
);
