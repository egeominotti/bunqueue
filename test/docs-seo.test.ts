import { expect, test } from 'bun:test';
import { mkdirSync, mkdtempSync, readFileSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { dirname, join } from 'node:path';
import { pathToFileURL } from 'node:url';
import {
  applyReferenceSeo,
  readSeoHead,
  referencePages,
  referenceSeo,
} from '../docs/src/lib/reference-seo';
import { emitRoot404Html } from '../docs/src/lib/dist404';
import {
  GENERATED_RELEASE_MARKER,
  isGeneratedReleasePost,
  isNonIndexableContentEntry,
} from '../docs/src/lib/releasePostPolicy';

test('hosting headers and markdown rewrites keep HTML indexable, assets cacheable, and reference HTML intact', () => {
  const config = JSON.parse(
    readFileSync(new URL('../docs/vercel.json', import.meta.url), 'utf8')
  ) as {
    rewrites: { source: string; destination: string }[];
    headers: { source: string; headers: { key: string; value: string }[] }[];
  };
  const noindexRules = config.headers.filter((rule) =>
    rule.headers.some(
      (header) =>
        header.key.toLowerCase() === 'x-robots-tag' && /\b(?:noindex|none)\b/i.test(header.value)
    )
  );
  expect(noindexRules.map((rule) => rule.source)).toEqual(['/(.*).md', '/llms-full.txt']);
  expect(config.headers.some((rule) => rule.source === '/(.*)')).toBe(false);

  const mdRewrite = config.rewrites.find((rule) => rule.destination === '/:path.md');
  expect(mdRewrite).toBeDefined();
  const reMatch = /^\/:path\((.+)\)\/$/.exec(mdRewrite!.source);
  expect(reMatch).not.toBeNull();
  const routeRe = new RegExp(`^/(${reMatch![1]})/$`);
  expect(routeRe.test('/guide/quickstart/')).toBe(true);
  expect(routeRe.test('/reference/')).toBe(true);
  expect(routeRe.test('/reference/v2.9/')).toBe(false);
  expect(routeRe.test('/reference/v2.8/')).toBe(false);
  expect(routeRe.test('/404/')).toBe(false);
});

test('robots.txt disallows /pagefind/ in every named User-agent block and openapi.json separates PULL from list', () => {
  const robots = readFileSync(new URL('../docs/public/robots.txt', import.meta.url), 'utf8');
  const blocks = robots.split(/(?=^User-agent:)/m).filter((b) => /^User-agent:/m.test(b));
  expect(blocks.length).toBeGreaterThanOrEqual(8);
  for (const block of blocks) {
    expect(block).toMatch(/^Disallow:\s*\/pagefind\/$/m);
  }
  const openapi = JSON.parse(
    readFileSync(new URL('../docs/public/openapi.json', import.meta.url), 'utf8')
  ) as { paths: Record<string, { get?: { summary?: string } }> };
  expect(openapi.paths['/queues/{queue}/jobs']?.get?.summary).toMatch(/\bPULL\b/i);
  expect(openapi.paths['/queues/{queue}/jobs/list']?.get?.summary).toMatch(/read-only/i);
});

test('emitRoot404Html copies 404/index.html to root 404.html idempotently', async () => {
  const root = mkdtempSync(join(tmpdir(), 'bunqueue-dist-404-'));
  try {
    mkdirSync(join(root, '404'), { recursive: true });
    writeFileSync(join(root, '404/index.html'), '<html><body>404</body></html>');
    await emitRoot404Html(root);
    expect(readFileSync(join(root, '404.html'), 'utf8')).toBe('<html><body>404</body></html>');
    await emitRoot404Html(root);
    expect(readFileSync(join(root, '404.html'), 'utf8')).toBe('<html><body>404</body></html>');
  } finally {
    rmSync(root, { recursive: true, force: true });
  }
});

test('release post indexability policy excludes generated patch notes and duplicates only', () => {
  expect(
    isGeneratedReleasePost('blog/bunqueue-v2-9-10', `${GENERATED_RELEASE_MARKER}\n# Release`)
  ).toBe(true);
  expect(isGeneratedReleasePost('blog/bunqueue-v2-9-26', '# Hand-written milestone post')).toBe(
    false
  );
  expect(
    isNonIndexableContentEntry('blog/bunqueue-v2-9-10', `${GENERATED_RELEASE_MARKER}\nbody`)
  ).toBe(true);
  expect(isNonIndexableContentEntry('blog/benchmarks-vs-bullmq', '# Redirected')).toBe(true);
  expect(isNonIndexableContentEntry('404', '# Not found')).toBe(true);
  expect(isNonIndexableContentEntry('blog/bunqueue-v2-9-26', '# Milestone')).toBe(false);
  expect(isNonIndexableContentEntry('guide/quickstart', '# Quick Start')).toBe(false);
});

const SITE = 'https://bunqueue.dev';
const current = 'v2.9';
const html =
  '<!doctype html><html><head data-theme="light"><title>Worker | bunqueue</title>' +
  '<meta name="description" content="Documentation for bunqueue"/>' +
  '<script>const value = "$& $1";</script></head><body><h1>Worker</h1></body></html>';
const page = {
  file: 'classes/client.Worker.html',
  url: `${SITE}/reference/v2.9/classes/client.Worker.html`,
};

function fixture() {
  const root = mkdtempSync(join(tmpdir(), 'bunqueue-docs-seo-'));
  const publicRoot = join(root, 'public', 'reference');
  const distRoot = join(root, 'dist');
  const files = [
    'v2.9/index.html',
    'v2.9/classes/client.Worker.html',
    'v2.9/interfaces/client.Job.html',
    'v2.8/index.html',
    'dev/index.html',
  ];
  for (const base of [join(root, 'public'), distRoot]) {
    for (const file of files) {
      const target = join(base, 'reference', file);
      mkdirSync(dirname(target), { recursive: true });
      const content = file.startsWith(`${current}/`)
        ? html
        : html.replace('</head>', '<meta name="robots" content="noindex, follow"></head>');
      writeFileSync(target, content);
    }
  }
  writeFileSync(join(publicRoot, current, 'assets.js'), '');
  return {
    root,
    publicRoot,
    distRoot,
    cleanup: () => rmSync(root, { recursive: true, force: true }),
  };
}

test('current reference URLs are deterministic, current-only, and canonicalize directory indexes', () => {
  const files = fixture();
  try {
    const pages = referencePages(files.publicRoot, current, SITE);
    expect(pages).toEqual([
      page,
      { file: 'index.html', url: `${SITE}/reference/v2.9/` },
      {
        file: 'interfaces/client.Job.html',
        url: `${SITE}/reference/v2.9/interfaces/client.Job.html`,
      },
    ]);
    expect(referencePages(files.publicRoot, current, SITE)).toEqual(pages);
    expect(pages.some(({ url }) => /\/v2\.8\/|\/dev\/|index\.html$/.test(url))).toBe(false);
    writeFileSync(join(files.publicRoot, current, 'classes/client.Query&#.html'), html);
    expect(referencePages(files.publicRoot, current, SITE).map(({ url }) => url)).toContain(
      `${SITE}/reference/v2.9/classes/client.Query%26%23.html`
    );
    expect(() => referencePages(files.publicRoot, 'dev', SITE)).toThrow(
      'Invalid current API version'
    );
    expect(() => referencePages(files.publicRoot, '../v2.9', SITE)).toThrow(
      'Invalid current API version'
    );
    rmSync(join(files.publicRoot, current, 'index.html'));
    expect(() => referencePages(files.publicRoot, current, SITE)).toThrow('has no index.html');
  } finally {
    files.cleanup();
  }
});

test('current reference metadata is specific, noindex-follow, and distinguishes equal type names', () => {
  const result = applyReferenceSeo(html, page, current);
  const head = readSeoHead(result);
  expect(head).toEqual({
    titles: ['Worker class (client) | bunqueue v2.9 API'],
    descriptions: [
      'TypeScript API for the Worker class in bunqueue v2.9 (client). Explore its members, signatures, and related types.',
    ],
    canonicals: [page.url],
    noindex: true,
  });
  expect(result).toContain('<meta name="robots" content="noindex, follow"/>');
  const alternative = applyReferenceSeo(
    html,
    {
      file: 'interfaces/domain_types_worker.Worker.html',
      url: `${SITE}/reference/v2.9/interfaces/domain_types_worker.Worker.html`,
    },
    current
  );
  expect(readSeoHead(alternative).titles[0]).not.toBe(head.titles[0]);
  expect(readSeoHead(alternative).descriptions[0]).not.toBe(head.descriptions[0]);
  expect(result).toContain(
    '<meta property="og:url" content="https://bunqueue.dev/reference/v2.9/classes/client.Worker.html"/>'
  );
  expect(result).toContain('<body><h1>Worker</h1></body>');
  expect(result).toContain('<script>const value = "$& $1";</script>');
});

test('metadata replacement is idempotent, escapes attributes, and replaces stale duplicates', () => {
  const special = {
    file: 'functions/client.run<&".html',
    url: `${SITE}/reference/v2.9/functions/test.html?a=1&b="two"`,
  };
  const stale = html.replace(
    '</head>',
    '<LINK HREF="https://old.example/" REL="canonical">' +
      '<meta content="Old description" name="DESCRIPTION">' +
      '<meta property="og:title" content="Old title"></head>'
  );
  const result = applyReferenceSeo(stale, special, current);
  expect(applyReferenceSeo(result, special, current)).toBe(result);
  expect(result).toContain('run&lt;&amp;&quot;');
  expect(result).toContain('test.html?a=1&amp;b=&quot;two&quot;');
  expect(readSeoHead(result).canonicals).toEqual([special.url]);
  expect(readSeoHead(result).descriptions).toHaveLength(1);
  expect(result).not.toContain('https://old.example/');
  expect(result).not.toContain('Old title');
});

test('missing heads fail the build and existing robots directives become one noindex, follow', () => {
  expect(() => applyReferenceSeo('<header>Not a head</header>', page, current)).toThrow(
    'no complete head'
  );
  for (const name of ['robots', 'googlebot', 'bingbot']) {
    for (const directive of ['NOINDEX, nofollow', 'none', 'index, follow']) {
      const existing = html.replace(
        '</head>',
        `<meta content='${directive}' name='${name}'></head>`
      );
      const result = applyReferenceSeo(existing, page, current);
      expect(result).not.toContain(`content='${directive}' name='${name}'`);
      expect(result.match(/<meta name="robots"/g)).toHaveLength(1);
      expect(result).toContain('<meta name="robots" content="noindex, follow"/>');
      expect(applyReferenceSeo(result, page, current)).toBe(result);
    }
  }
});

test('reference build integration updates only built current pages and preserves frozen sources and history', async () => {
  const files = fixture();
  try {
    const source = readFileSync(join(files.publicRoot, current, page.file), 'utf8');
    const historical = readFileSync(join(files.distRoot, 'reference/v2.8/index.html'), 'utf8');
    const dev = readFileSync(join(files.distRoot, 'reference/dev/index.html'), 'utf8');
    const { integration } = referenceSeo(files.publicRoot, current, SITE);
    const hook = integration.hooks['astro:build:done']!;
    // Deliberately partial hook context: no pages or assets, and a logger with only info().
    const context = { dir: pathToFileURL(`${files.distRoot}/`), logger: { info: () => {} } };
    await hook(context as unknown as Parameters<typeof hook>[0]);
    const result = readFileSync(join(files.distRoot, 'reference', current, page.file), 'utf8');
    expect(readSeoHead(result).canonicals).toEqual([page.url]);
    expect(readSeoHead(result).noindex).toBe(true);
    await hook(context as unknown as Parameters<typeof hook>[0]);
    expect(readFileSync(join(files.distRoot, 'reference', current, page.file), 'utf8')).toBe(
      result
    );
    expect(readFileSync(join(files.publicRoot, current, page.file), 'utf8')).toBe(source);
    expect(readFileSync(join(files.distRoot, 'reference/v2.8/index.html'), 'utf8')).toBe(
      historical
    );
    expect(readFileSync(join(files.distRoot, 'reference/dev/index.html'), 'utf8')).toBe(dev);
    expect(readSeoHead(historical).noindex).toBe(true);
    expect(readSeoHead(dev).noindex).toBe(true);
  } finally {
    files.cleanup();
  }
});
