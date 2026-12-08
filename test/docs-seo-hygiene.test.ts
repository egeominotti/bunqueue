import { describe, expect, test } from 'bun:test';
import { readdirSync, readFileSync } from 'node:fs';
import { join, relative, sep } from 'node:path';
import {
  decodeHtmlEntities,
  MAX_DESC_CHARS,
  MAX_TITLE_CHARS,
  MIN_DESC_CHARS,
  renderedTitleLength,
  validateIndexableSeoHtml,
} from '../docs/scripts/validate-discovery-seo';
import { isNonIndexableContentEntry } from '../docs/src/lib/releasePostPolicy';

const CONTENT_ROOT = new URL('../docs/src/content/docs', import.meta.url).pathname;

function walkDocs(dir: string): string[] {
  const out: string[] = [];
  for (const entry of readdirSync(dir, { withFileTypes: true })) {
    const full = join(dir, entry.name);
    if (entry.isDirectory()) out.push(...walkDocs(full));
    else if (/\.mdx?$/.test(entry.name)) out.push(full);
  }
  return out.sort();
}

function parseFrontmatterField(raw: string, field: 'title' | 'description'): string {
  const fmMatch = raw.replace(/\r\n/g, '\n').match(/^---\n([\s\S]*?)\n---/);
  const lineMatch = fmMatch?.[1].match(new RegExp(`^${field}:\\s*(.+)$`, 'm'));
  const value = lineMatch?.[1].trim() ?? '';
  if (value.startsWith("'") && value.endsWith("'")) return value.slice(1, -1).replace(/''/g, "'");
  if (value.startsWith('"') && value.endsWith('"')) {
    return value.slice(1, -1).replace(/\\(["\\])/g, '$1');
  }
  return value;
}

function renderedTitleText(rawTitle: string): string {
  const trimmed = decodeHtmlEntities(rawTitle).trim();
  return !trimmed ? '' : /bunqueue/i.test(trimmed) ? trimmed : `${trimmed} | bunqueue`;
}

function validHtml(opts: {
  title?: string;
  desc?: string;
  url?: string;
  h1?: string;
  extraHead?: string;
  jsonLd?: unknown[];
}): string {
  const url = opts.url ?? 'https://bunqueue.dev/guide/example/';
  const title = opts.title ?? 'Example Guide | bunqueue';
  const desc =
    opts.desc ??
    'Learn how bunqueue schedules durable background jobs on SQLite WAL or PostgreSQL 17-19 without Redis across six runtimes.';
  const scripts = (
    opts.jsonLd ?? [
      { '@context': 'https://schema.org', '@type': 'TechArticle', headline: title, url },
    ]
  )
    .map((obj) => `<script type="application/ld+json">${JSON.stringify(obj)}</script>`)
    .join('');
  return (
    `<!doctype html><html><head><title>${title}</title>` +
    `<meta name="description" content="${desc}"/>` +
    `<link rel="canonical" href="${url}"/>` +
    `${opts.extraHead ?? ''}${scripts}</head>` +
    `<body>${opts.h1 ?? '<h1>Example Guide</h1>'}</body></html>`
  );
}

describe('docs SEO hygiene validator', () => {
  test('decodeHtmlEntities and renderedTitleLength handle entities and Starlight suffix accurately', () => {
    expect(decodeHtmlEntities('A &amp; B &lt;C&gt; &quot;D&quot; &#39;E&#x27;')).toBe(
      `A & B <C> "D" 'E'`
    );
    expect(decodeHtmlEntities('Queue &amp; Worker')).toHaveLength(14);
    expect(renderedTitleLength('Quick Start')).toBe('Quick Start | bunqueue'.length);
    expect(renderedTitleLength('bunqueue vs BullMQ')).toBe('bunqueue vs BullMQ'.length);
    expect(renderedTitleLength('Replace BullMQ: Migrate to bunqueue')).toBe(
      'Replace BullMQ: Migrate to bunqueue'.length
    );
  });

  test('validateIndexableSeoHtml accepts valid pages including TechArticle without git dates', () => {
    const failures: string[] = [];
    validateIndexableSeoHtml(
      [
        {
          url: 'https://bunqueue.dev/guide/new-uncommitted/',
          html: validHtml({
            url: 'https://bunqueue.dev/guide/new-uncommitted/',
            title: 'Queue &amp; Workers | bunqueue',
          }),
        },
        {
          url: 'https://bunqueue.dev/blog/launch-post/',
          html: validHtml({
            url: 'https://bunqueue.dev/blog/launch-post/',
            title: 'Launching bunqueue v3',
            desc: 'Read how bunqueue ships durable queues and workflows on SQLite WAL and PostgreSQL 17-19 with zero Redis operational overhead.',
            extraHead: '<meta property="og:type" content="article"/>',
            jsonLd: [
              {
                '@context': 'https://schema.org',
                '@type': 'BlogPosting',
                headline: 'Launching bunqueue v3',
                datePublished: '2026-12-08',
                dateModified: '2026-12-08T12:00:00Z',
              },
            ],
          }),
        },
      ],
      failures
    );
    expect(failures).toEqual([]);
  });

  test('validateIndexableSeoHtml catches oversized/duplicate titles & descriptions, H1 count, blog og:type/dates, and bad JSON-LD', () => {
    const failures: string[] = [];
    const dupDesc =
      'Duplicate description shared between two indexable routes that exceeds seventy characters comfortably for testing.';
    validateIndexableSeoHtml(
      [
        {
          url: 'https://bunqueue.dev/guide/too-long/',
          html: validHtml({
            url: 'https://bunqueue.dev/guide/too-long/',
            title: 'A'.repeat(MAX_TITLE_CHARS + 1),
            desc: 'Short desc',
            h1: '<h1>One</h1><h1>Two</h1>',
          }),
        },
        {
          url: 'https://bunqueue.dev/guide/dup-a/',
          html: validHtml({
            url: 'https://bunqueue.dev/guide/dup-a/',
            title: 'Duplicate Title | bunqueue',
            desc: dupDesc,
            h1: '',
            jsonLd: [
              {
                '@context': 'https://schema.org',
                '@type': 'TechArticle',
                dateModified: 'not-a-date',
              },
            ],
          }),
        },
        {
          url: 'https://bunqueue.dev/guide/dup-b/',
          html: validHtml({
            url: 'https://bunqueue.dev/guide/dup-b/',
            title: 'Duplicate Title | bunqueue',
            desc: dupDesc,
          }),
        },
        {
          url: 'https://bunqueue.dev/blog/missing-meta/',
          html: validHtml({
            url: 'https://bunqueue.dev/blog/missing-meta/',
            title: 'Blog Missing Meta | bunqueue',
            desc: 'D'.repeat(MAX_DESC_CHARS + 1),
            extraHead: '<meta property="og:type" content="website"/>',
            jsonLd: [{ '@context': 'https://schema.org', '@type': 'BlogPosting' }],
          }).replace('</head>', '<script type="application/ld+json">{bad json</script></head>'),
        },
      ],
      failures
    );
    for (const needle of [
      'title length',
      'description length',
      'duplicate title',
      'duplicate description',
      'expected 1 <h1>, found 2',
      'expected 1 <h1>, found 0',
      'og:type="article"',
      'BlogPosting missing valid datePublished',
      'invalid dateModified',
      'invalid JSON-LD',
    ]) {
      expect(failures.some((f) => f.includes(needle))).toBe(true);
    }
  });

  test('validateIndexableSeoHtml avoids double-decoding, handles missing head/empty title, strips HTML comments, validates @graph & calendar dates', () => {
    const cleanFailures: string[] = [];
    validateIndexableSeoHtml(
      [
        {
          url: 'https://bunqueue.dev/guide/entity-literal/',
          html: validHtml({
            url: 'https://bunqueue.dev/guide/entity-literal/',
            title: 'Use &amp;amp; in HTML | bunqueue',
            desc: 'Document literal &amp;amp; HTML entities cleanly without false duplicate collisions or undercounted description lengths.',
            h1: '<!-- <h1>Commented out heading</h1> --><h1>Real Heading</h1>',
          }),
        },
        {
          url: 'https://bunqueue.dev/guide/entity-single/',
          html: validHtml({
            url: 'https://bunqueue.dev/guide/entity-single/',
            title: 'Use &amp; in HTML | bunqueue',
            desc: 'Document literal &amp; HTML entities cleanly without false duplicate collisions or undercounted description lengths.',
          }),
        },
        {
          url: 'https://bunqueue.dev/blog/unquoted-meta/',
          html: validHtml({
            url: 'https://bunqueue.dev/blog/unquoted-meta/',
            title: 'Unquoted Meta Blog | bunqueue',
            desc: 'Verify blog posts with unquoted og:type=article and spaced JSON-LD attributes pass validation without false failures.',
            extraHead:
              '<!-- <meta property="og:type" content="website"/> --><meta property=og:type content=article>',
            jsonLd: [],
          }).replace(
            '</head>',
            `<script type = "application/ld+json">${JSON.stringify({
              '@context': 'https://schema.org',
              '@type': 'BlogPosting',
              datePublished: '2026-02-28',
            })}</script></head>`
          ),
        },
      ],
      cleanFailures
    );
    expect(cleanFailures).toEqual([]);

    const badFailures: string[] = [];
    validateIndexableSeoHtml(
      [
        {
          url: 'https://bunqueue.dev/guide/no-head/',
          html: '<html><body><h1>No head</h1></body></html>',
        },
        {
          url: 'https://bunqueue.dev/guide/empty-title/',
          html: validHtml({
            url: 'https://bunqueue.dev/guide/empty-title/',
            title: '',
            jsonLd: [
              {
                '@context': 'https://schema.org',
                '@graph': [
                  { '@type': 'SoftwareApplication', dateModified: '2026-02-31' },
                  { '@type': 'TechArticle', datePublished: '2026-04-31' },
                ],
              },
              ['unexpected-array-root'],
            ],
          }),
        },
      ],
      badFailures
    );
    for (const needle of [
      'no complete <head>',
      'missing or empty <title>',
      'SoftwareApplication has invalid dateModified',
      'TechArticle has invalid datePublished',
      'invalid JSON-LD root object',
    ]) {
      expect(badFailures.some((f) => f.includes(needle))).toBe(true);
    }
  });

  test('every indexable source doc obeys title (<=65c rendered), description (70-160c), and uniqueness bounds', () => {
    const violations: string[] = [];
    const seenTitles = new Map<string, string>();
    const seenDescs = new Map<string, string>();
    const checkDup = (map: Map<string, string>, key: string, label: string, id: string) => {
      if (map.has(key)) violations.push(`${id}: dup ${label} with ${map.get(key)}`);
      else map.set(key, id);
    };
    for (const file of walkDocs(CONTENT_ROOT)) {
      const id = relative(CONTENT_ROOT, file)
        .split(sep)
        .join('/')
        .replace(/\.(?:md|mdx)$/, '')
        .replace(/\/index$/, '');
      const raw = readFileSync(file, 'utf8');
      if (isNonIndexableContentEntry(id, raw)) continue;
      const title = parseFrontmatterField(raw, 'title');
      const desc = parseFrontmatterField(raw, 'description');
      const len = renderedTitleLength(title);
      if (!title || len > MAX_TITLE_CHARS) violations.push(`${id}: title ${len}c`);
      if (desc.length < MIN_DESC_CHARS || desc.length > MAX_DESC_CHARS) {
        violations.push(`${id}: desc ${desc.length}c`);
      }
      checkDup(seenTitles, renderedTitleText(title).toLowerCase(), 'title', id);
      checkDup(seenDescs, decodeHtmlEntities(desc).trim().toLowerCase(), 'desc', id);
    }
    expect(violations).toEqual([]);
  });
});
