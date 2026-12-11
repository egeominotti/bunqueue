import { access, readFile } from 'node:fs/promises';
import { join, relative, sep } from 'node:path';
import { readSeoHead } from '../src/lib/reference-seo';

const asPosix = (p: string) => p.split(sep).join('/');

async function exists(path: string): Promise<boolean> {
  try {
    await access(path);
    return true;
  } catch {
    return false;
  }
}

/** Validates Vercel 404.html, /skill.md links, markdown rewrites, robots.txt, OpenAPI, and CSS dedup. */
export async function validateDiscoveryArtifacts(
  docsRoot: string,
  distRoot: string,
  site: string,
  builtHtmlFiles: string[],
  failures: string[]
): Promise<void> {
  // 1. Static root 404.html required by Vercel when trailingSlash: 'always' emits 404/index.html
  if (await exists(join(distRoot, '404', 'index.html'))) {
    const root404 = join(distRoot, '404.html');
    if (!(await exists(root404))) {
      failures.push('dist/404.html is missing (required by Vercel static hosting)');
    } else {
      const html = await readFile(root404, 'utf8');
      if (!readSeoHead(html).noindex) failures.push('dist/404.html is missing noindex');
      if (html.includes('application/ld+json')) failures.push('dist/404.html emits JSON-LD');
    }
  }

  // 2. /skill.md companion link resolution
  const skillPath = join(distRoot, 'skill.md');
  if (await exists(skillPath)) {
    const skillText = await readFile(skillPath, 'utf8');
    if (skillText.trim().length < 500) {
      failures.push(`dist/skill.md is unexpectedly short (${skillText.trim().length} bytes)`);
    }
    for (const match of skillText.matchAll(/\]\(([^)\s]+)\)/g)) {
      const target = match[1].replace(/#.*$/, '');
      if (/^https?:\/\//.test(target) || target.startsWith('mailto:')) continue;
      const rel = target.startsWith('/') ? target.slice(1) : target;
      const diskPath = rel.endsWith('/') ? join(distRoot, rel, 'index.html') : join(distRoot, rel);
      if (!(await exists(diskPath))) {
        failures.push(`dist/skill.md contains broken link: ${target}`);
      }
    }
  }

  // 3. robots.txt discovery pointers + Disallow: /pagefind/ in every User-agent block (RFC 9309)
  const robots = await readFile(join(docsRoot, 'public/robots.txt'), 'utf8');
  for (const required of [
    `Sitemap: ${site}/sitemap-index.xml`,
    `${site}/llms.txt`,
    `${site}/llms-full.txt`,
  ]) {
    if (!robots.includes(required)) failures.push(`robots.txt is missing ${required}`);
  }
  const blocks = robots.split(/(?=^User-agent:)/m).filter((b) => /^User-agent:/m.test(b));
  for (const block of blocks) {
    const ua = /^User-agent:\s*(.+)$/m.exec(block)?.[1]?.trim() ?? 'unknown';
    if (!/^Disallow:\s*\/pagefind\/$/m.test(block)) {
      failures.push(`robots.txt User-agent ${ua} is missing Disallow: /pagefind/`);
    }
  }

  // 4. OpenAPI sanity: GET /queues/{queue}/jobs is mutating PULL; /jobs/list is read-only listing
  const openApiPath = join(docsRoot, 'public/openapi.json');
  if (await exists(openApiPath)) {
    const spec = JSON.parse(await readFile(openApiPath, 'utf8')) as {
      paths?: Record<string, { get?: { summary?: string } }>;
    };
    const pullSummary = spec.paths?.['/queues/{queue}/jobs']?.get?.summary ?? '';
    if (!/\bPULL\b|pull|dequeue/i.test(pullSummary)) {
      failures.push('openapi.json GET /queues/{queue}/jobs must document PULL/dequeue semantics');
    }
    if (!spec.paths?.['/queues/{queue}/jobs/list']?.get) {
      failures.push('openapi.json is missing read-only GET /queues/{queue}/jobs/list');
    }
  }

  // 5. Vercel Accept: text/markdown rewrites must never catch directory HTML routes lacking a .md twin
  const vercel = JSON.parse(await readFile(join(docsRoot, 'vercel.json'), 'utf8')) as {
    rewrites?: { source: string; destination: string; has?: { key: string; value: string }[] }[];
    redirects?: { source: string; destination: string; permanent?: boolean }[];
  };
  if (vercel.redirects?.length) {
    const redirectSources = new Set(vercel.redirects.map((r) => r.source));
    for (const rule of vercel.redirects) {
      const targetPath = rule.destination.replace(/#.*$/, '');
      if (redirectSources.has(targetPath)) {
        failures.push(`vercel.json redirect chain: ${rule.source} -> ${rule.destination}`);
      }
    }
  }
  const mdRewrite = vercel.rewrites?.find((r) => r.destination === '/:path.md');
  if (mdRewrite) {
    const reMatch = /^\/:path\((.+)\)\/$/.exec(mdRewrite.source);
    if (!reMatch) {
      failures.push(`Unexpected markdown rewrite source syntax: ${mdRewrite.source}`);
    } else {
      const routeRe = new RegExp(`^/(${reMatch[1]})/$`);
      for (const htmlFile of builtHtmlFiles) {
        const rel = asPosix(relative(distRoot, htmlFile));
        if (!rel.endsWith('/index.html')) continue;
        const route = `/${rel.slice(0, -'index.html'.length)}`;
        const m = routeRe.exec(route);
        if (!m) continue;
        const mdTwin = join(distRoot, `${m[1]}.md`);
        if (!(await exists(mdTwin))) {
          failures.push(`Markdown rewrite matches ${route} but ${m[1]}.md does not exist in dist/`);
        }
      }
    }
  }

  // 6. Diagram CSS hygiene: zero duplicate stylesheet links, and omitted from non-diagram pages
  for (const htmlFile of builtHtmlFiles) {
    const rel = asPosix(relative(distRoot, htmlFile));
    if (rel.startsWith('reference/')) continue;
    const html = await readFile(htmlFile, 'utf8');
    const cssLinks = [...html.matchAll(/<link[^>]+rel="stylesheet"[^>]+href="([^"]+)"/g)].map(
      (m) => m[1]
    );
    const seen = new Set<string>();
    for (const href of cssLinks) {
      if (/(?:docs-diagrams|k8s-iso)/.test(href)) {
        if (seen.has(href)) failures.push(`${rel} links stylesheet ${href} more than once`);
        seen.add(href);
      }
    }
    if (rel === 'index.html' || rel === 'changelog/index.html') {
      for (const href of cssLinks) {
        if (/(?:docs-diagrams|k8s-iso)/.test(href)) {
          failures.push(`Non-diagram page ${rel} unexpectedly loads ${href}`);
        }
      }
    }
  }
}
