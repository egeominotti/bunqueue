import { readSeoHead } from '../src/lib/reference-seo';

export const MAX_TITLE_CHARS = 65;
export const MIN_DESC_CHARS = 70;
export const MAX_DESC_CHARS = 160;

const NAMED_ENTITIES: Record<string, string> = {
  '&amp;': '&',
  '&quot;': '"',
  '&apos;': "'",
  '&lt;': '<',
  '&gt;': '>',
};

export function decodeHtmlEntities(input: string): string {
  return input.replace(/&(?:amp|quot|apos|lt|gt|#\d+|#x[\da-f]+);/gi, (entity) => {
    if (!entity.startsWith('&#')) return NAMED_ENTITIES[entity.toLowerCase()] ?? entity;
    const isHex = entity[2].toLowerCase() === 'x';
    const point = Number.parseInt(entity.slice(isHex ? 3 : 2, -1), isHex ? 16 : 10);
    return point > 0 && point <= 0x10ffff ? String.fromCodePoint(point) : '\ufffd';
  });
}

/** Starlight appends " | bunqueue" unless the title already mentions bunqueue. */
export function renderedTitleLength(rawTitle: string): number {
  const trimmed = decodeHtmlEntities(rawTitle).trim();
  if (!trimmed) return 0;
  return /bunqueue/i.test(trimmed) ? trimmed.length : trimmed.length + ' | bunqueue'.length;
}

function stripHtmlComments(html: string): string {
  return html.replace(/<!--[\s\S]*?-->/g, '');
}

function isValidIsoDate(value: unknown): boolean {
  if (typeof value !== 'string') return false;
  const match = /^(\d{4})-(\d{2})-(\d{2})(?:$|T)/.exec(value);
  if (!match) return false;
  const year = Number(match[1]);
  const month = Number(match[2]);
  const day = Number(match[3]);
  const parsed = Date.parse(value);
  if (Number.isNaN(parsed)) return false;
  const check = new Date(Date.UTC(year, month - 1, day));
  return (
    check.getUTCFullYear() === year &&
    check.getUTCMonth() === month - 1 &&
    check.getUTCDate() === day
  );
}

function countVisibleH1(html: string): number {
  const stripped = stripHtmlComments(html)
    .replace(/<script\b[^>]*>[\s\S]*?<\/script>/gi, '')
    .replace(/<style\b[^>]*>[\s\S]*?<\/style>/gi, '')
    .replace(/<template\b[^>]*>[\s\S]*?<\/template>/gi, '');
  return [...stripped.matchAll(/<h1\b[^>]*>/gi)].length;
}

function readAttr(tag: string, name: string): string | undefined {
  const re = new RegExp(`\\b${name}\\s*=\\s*(?:"([^"]*)"|'([^']*)'|([^\\s/>]+))`, 'i');
  const match = re.exec(tag);
  if (!match) return undefined;
  return decodeHtmlEntities(match[1] ?? match[2] ?? match[3] ?? '').trim();
}

function extractOgTypes(html: string): string[] {
  const headMatch = stripHtmlComments(html).match(/<head(?:\s[^>]*)?>([\s\S]*?)<\/head>/i);
  if (!headMatch) return [];
  const types: string[] = [];
  for (const [tag] of headMatch[1].matchAll(/<meta\b(?:[^"'<>]|"[^"]*"|'[^']*')*>/gi)) {
    if ((readAttr(tag, 'property') ?? '').toLowerCase() !== 'og:type') continue;
    types.push((readAttr(tag, 'content') ?? '').toLowerCase());
  }
  return types;
}

function validateJsonLdNode(
  url: string,
  node: Record<string, unknown>,
  failures: string[]
): boolean {
  const type = node['@type'];
  if (type === 'BlogPosting') {
    if (!isValidIsoDate(node.datePublished)) {
      failures.push(`${url}: BlogPosting missing valid datePublished`);
    }
    if (node.dateModified !== undefined && !isValidIsoDate(node.dateModified)) {
      failures.push(`${url}: BlogPosting has invalid dateModified (${String(node.dateModified)})`);
    }
    return true;
  }
  if (type === 'TechArticle' || type === 'SoftwareApplication') {
    if (node.datePublished !== undefined && !isValidIsoDate(node.datePublished)) {
      failures.push(`${url}: ${type} has invalid datePublished (${String(node.datePublished)})`);
    }
    if (node.dateModified !== undefined && !isValidIsoDate(node.dateModified)) {
      failures.push(`${url}: ${type} has invalid dateModified (${String(node.dateModified)})`);
    }
  }
  return false;
}

function validateJsonLdBlocks(
  url: string,
  html: string,
  isBlogPost: boolean,
  failures: string[]
): void {
  let sawBlogPosting = false;
  const cleaned = stripHtmlComments(html);
  for (const match of cleaned.matchAll(/<script\b([^>]*)>([\s\S]*?)<\/script>/gi)) {
    if ((readAttr(`<script ${match[1]}>`, 'type') ?? '').toLowerCase() !== 'application/ld+json') {
      continue;
    }
    let parsed: unknown;
    try {
      parsed = JSON.parse(match[2]);
    } catch {
      failures.push(`${url}: invalid JSON-LD block`);
      continue;
    }
    if (!parsed || typeof parsed !== 'object' || Array.isArray(parsed)) {
      failures.push(`${url}: invalid JSON-LD root object`);
      continue;
    }
    const obj = parsed as Record<string, unknown>;
    const nodes: Record<string, unknown>[] = Array.isArray(obj['@graph'])
      ? obj['@graph'].filter(
          (item): item is Record<string, unknown> =>
            Boolean(item) && typeof item === 'object' && !Array.isArray(item)
        )
      : [obj];
    for (const node of nodes) {
      if (validateJsonLdNode(url, node, failures)) sawBlogPosting = true;
    }
  }
  if (isBlogPost && !sawBlogPosting) {
    failures.push(`${url}: indexable blog post missing BlogPosting JSON-LD`);
  }
}

export function validateIndexableSeoHtml(
  entries: Array<{ url: string; html: string }>,
  failures: string[]
): void {
  const seenTitles = new Map<string, string>();
  const seenDescs = new Map<string, string>();

  for (const { url, html } of entries) {
    let head: ReturnType<typeof readSeoHead>;
    try {
      head = readSeoHead(html);
    } catch {
      failures.push(`${url}: no complete <head> element`);
      continue;
    }
    // readSeoHead already decodes HTML entities once; never decode a second time.
    const title = (head.titles[0] ?? '').trim();
    const desc = (head.descriptions[0] ?? '').trim();

    if (!title) {
      failures.push(`${url}: missing or empty <title>`);
    } else if (title.length > MAX_TITLE_CHARS) {
      failures.push(
        `${url}: title length ${title.length}c exceeds ${MAX_TITLE_CHARS}c ("${title}")`
      );
    }
    if (desc.length < MIN_DESC_CHARS || desc.length > MAX_DESC_CHARS) {
      failures.push(
        `${url}: description length ${desc.length}c outside ${MIN_DESC_CHARS}-${MAX_DESC_CHARS}c`
      );
    }

    const normTitle = title.toLowerCase();
    if (normTitle) {
      const prev = seenTitles.get(normTitle);
      if (prev) failures.push(`${url}: duplicate title with ${prev} ("${title}")`);
      else seenTitles.set(normTitle, url);
    }
    const normDesc = desc.toLowerCase();
    if (normDesc) {
      const prev = seenDescs.get(normDesc);
      if (prev) failures.push(`${url}: duplicate description with ${prev}`);
      else seenDescs.set(normDesc, url);
    }

    const h1Count = countVisibleH1(html);
    if (h1Count !== 1) {
      failures.push(`${url}: expected 1 <h1>, found ${h1Count}`);
    }

    const pathname = new URL(url).pathname;
    const isBlogPost = pathname.startsWith('/blog/') && pathname !== '/blog/';
    if (isBlogPost) {
      const ogTypes = extractOgTypes(html);
      if (ogTypes.length !== 1 || ogTypes[0] !== 'article') {
        failures.push(`${url}: blog post must emit exactly one og:type="article"`);
      }
    }

    validateJsonLdBlocks(url, html, isBlogPost, failures);
  }
}
