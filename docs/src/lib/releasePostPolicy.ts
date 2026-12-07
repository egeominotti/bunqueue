import { readFileSync } from 'node:fs';
import { join } from 'node:path';

/**
 * Auto-generated patch release notes duplicate `/changelog/` verbatim and carry
 * this generator marker. Hand-written milestone release posts remove the marker
 * and stay indexable; auto-generated patch notes stay reachable on `/blog/` but
 * are `noindex, follow` and excluded from `sitemap-0.xml` to preserve crawl budget.
 */
export const GENERATED_RELEASE_MARKER =
  '<!-- Generated from changelog.md by docs/scripts/generate-release-posts.ts. Edit the changelog and regenerate. -->';

/** Obsolete editorial duplicates that 301-redirect to canonical guides in `vercel.json`. */
export const REDIRECTED_DUPLICATE_IDS = new Set(['blog/benchmarks-vs-bullmq']);

const RELEASE_ID_RE = /^blog\/bunqueue-v\d+-\d+-\d+$/;

export function isGeneratedReleasePost(id: string, body: string): boolean {
  return RELEASE_ID_RE.test(id) && body.includes(GENERATED_RELEASE_MARKER);
}

export function isNonIndexableContentEntry(id: string, body: string): boolean {
  return id === '404' || REDIRECTED_DUPLICATE_IDS.has(id) || isGeneratedReleasePost(id, body);
}

export function isNonIndexableContentPath(docsRoot: string, pathname: string): boolean {
  const id = pathname.replace(/^\//, '').replace(/\/$/, '');
  if (id === '404' || REDIRECTED_DUPLICATE_IDS.has(id)) return true;
  if (!RELEASE_ID_RE.test(id)) return false;
  try {
    const raw = readFileSync(join(docsRoot, 'src/content/docs', `${id}.md`), 'utf8');
    return raw.includes(GENERATED_RELEASE_MARKER);
  } catch {
    return false;
  }
}
