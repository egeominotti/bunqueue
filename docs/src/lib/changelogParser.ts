/** Build-time parser for `docs/src/content/docs/changelog.md` powering `/changelog/`. */

export type ChangeCategory =
  'upgrade' | 'features' | 'performance' | 'bugfixes' | 'security' | 'other';
type CatCounts = Record<ChangeCategory, number>;

export interface ChangelogItem {
  readonly html: string;
  readonly text: string;
  readonly isFixed: boolean;
  readonly subItems: readonly string[];
  readonly blocks: readonly string[];
}

export interface ChangelogSection {
  readonly title: string;
  readonly category: ChangeCategory;
  readonly subgroups: readonly {
    readonly title: string | null;
    readonly items: readonly ChangelogItem[];
  }[];
  readonly blocks: readonly string[];
}

export interface ChangelogRelease {
  readonly version: string;
  readonly id: string;
  readonly slug: string;
  readonly dateIso: string;
  readonly dateLabel: string;
  readonly series: string;
  readonly note: string | null;
  readonly categories: readonly ChangeCategory[];
  readonly introBlocks: readonly string[];
  readonly summary: string;
  readonly searchText: string;
  readonly sections: readonly ChangelogSection[];
}

export interface ParsedChangelog {
  readonly releases: readonly ChangelogRelease[];
  readonly totalReleases: number;
  readonly last90Days: number;
  readonly seriesCounts: readonly { readonly series: string; readonly count: number }[];
  readonly categoryCounts: CatCounts;
}

const RELEASE_RE = /^## \[(\d+\.\d+\.\d+[^\]\s]*)\]\s*-\s*(\d{4}-\d{2}-\d{2})(?:\s+\((.+)\))?\s*$/;
const FENCE_RE = /^\s*(```|~~~)/;
const TABLE_ROW_RE = /^\s*\|.+\|\s*$/;
const TABLE_SEP_RE = /^\s*\|(?:\s*:?-{3,}:?\s*\|)+\s*$/;
const CAT_ORDER = ['upgrade', 'features', 'performance', 'bugfixes', 'security', 'other'] as const;
const ESC = { '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;', "'": '&#39;' } as const;
const DATE_FMT = new Intl.DateTimeFormat('en-US', { dateStyle: 'medium', timeZone: 'UTC' });

export function classifySection(rawTitle: string): ChangeCategory {
  const t = rawTitle.trim().toLowerCase();
  if (/upgrade|breaking|behavior changes|migration|removed|deprecat/.test(t)) return 'upgrade';
  if (/^security\b/.test(t)) return 'security';
  if (/^(performance|perf)\b/.test(t)) return 'performance';
  if (/^(bug\s*fix(?:es)?|fixed|fixes)\b|\bfixes$/.test(t)) return 'bugfixes';
  if (/^(new\b|features?|added|highlights|what's new)/.test(t)) return 'features';
  return 'other';
}

const escapeHtml = (s: string) => s.replace(/[&<>"']/g, (c) => ESC[c as keyof typeof ESC]);
const isSafeHref = (h: string) => !/^\/[/\\]/.test(h) && /^(?:[/#]|https?:\/\/)/i.test(h);
const formatText = (s: string) =>
  s
    .replace(/\*\*([^*\n]+)\*\*/g, '<strong>$1</strong>')
    .replace(/(^|[\s(])\*([^*\n]+)\*(?=[\s).,;:!?]|$)/g, '$1<em>$2</em>');

/** Convert inline Markdown (`code`, **bold**, *italic*, [links](url)) into safe HTML. */
export function renderInlineMarkdown(raw: string): string {
  const tokens: string[] = [];
  const stash = (html: string) => `\u0000${tokens.push(html) - 1}\u0000`;
  const restore = (s: string) => s.replace(/\u0000(\d+)\u0000/g, (_, i) => tokens[Number(i)] ?? '');
  const masked = raw
    .replaceAll('\u0000', '')
    .replace(/`([^`]+)`/g, (_, c: string) => stash(`<code>${escapeHtml(c)}</code>`))
    .replace(/\[([^\]]+)\]\(([^)\s]+)\)/g, (_, label: string, href: string) => {
      const text = restore(formatText(escapeHtml(label)));
      if (!isSafeHref(href)) return stash(text);
      const ext = /^https?:\/\//i.test(href) ? ' target="_blank" rel="noopener noreferrer"' : '';
      return stash(`<a href="${escapeHtml(href)}"${ext}>${text}</a>`);
    });
  return restore(formatText(escapeHtml(masked)));
}

const stripMarkdown = (raw: string) =>
  raw
    .replace(/\[([^\]]+)\]\([^)]+\)|`([^`]+)`|\*\*([\s\S]+?)\*\*/g, (_, a, b, c) => a ?? b ?? c)
    .replace(/(^|[\s(])\*([^*\n]+)\*(?=[\s).,;:!?]|$)/g, '$1$2')
    .replace(/\s+/g, ' ')
    .trim();

function parseTableBlock(lines: readonly string[], start: number) {
  const splitRow = (l: string) =>
    l
      .trim()
      .slice(1, -1)
      .split(/(?<!\\)\|/);
  const norm = (c: string) => c.replaceAll('\\|', '|').trim();
  const headers = splitRow(lines[start]).map(norm);
  const rows: string[][] = [];
  let i = start + 2;
  while (i < lines.length && TABLE_ROW_RE.test(lines[i]) && !TABLE_SEP_RE.test(lines[i])) {
    rows.push(splitRow(lines[i++]).map(norm));
  }
  const th = headers.map((h) => `<th>${renderInlineMarkdown(h)}</th>`).join('');
  const tb = rows
    .map((r) => `<tr>${r.map((c) => `<td>${renderInlineMarkdown(c)}</td>`).join('')}</tr>`)
    .join('');
  return {
    html: `<div class="docs-table-scroll"><table><thead><tr>${th}</tr></thead>${tb ? `<tbody>${tb}</tbody>` : ''}</table></div>`,
    nextIdx: i,
  };
}

function truncateSummary(text: string, max = 148): string {
  if (text.length <= max) return text;
  const cut = text.slice(0, max - 3);
  const sp = cut.lastIndexOf(' ');
  return `${(sp > 80 ? cut.slice(0, sp) : cut).replace(/[.,;:]+$/, '')}...`;
}

function parseSectionLines(title: string, lines: readonly string[]): ChangelogSection {
  const subgroups: { title: string | null; items: ChangelogItem[] }[] = [];
  const blocks: string[] = [];
  let group: { title: string | null; items: ChangelogItem[] } = { title: null, items: [] };
  let cur: {
    line: string;
    subs: string[];
    blocks: string[];
    para: string[];
    blank: boolean;
  } | null = null;
  let secPara: string[] = [];
  let inFence = false;

  const flushParas = (markBlank = false, includeSec = true) => {
    if (includeSec && secPara.length > 0)
      blocks.push(`<p>${renderInlineMarkdown(secPara.splice(0).join(' '))}</p>`);
    if (cur && cur.para.length > 0)
      cur.blocks.push(
        `<p class="cl-item-p">${renderInlineMarkdown(cur.para.splice(0).join(' '))}</p>`
      );
    if (markBlank && cur) cur.blank = true;
  };
  const flushBullet = (alsoSec = false) => {
    flushParas(false, alsoSec);
    if (!cur) return;
    const trimmed = cur.line.replace(/^[-*]\s+/, '').trim();
    const fixed = /^Fixed:\s+(.+)$/.exec(trimmed);
    const subs = cur.subs.map((s) => s.replace(/^\s+[-*]\s+/, '').trim()).filter(Boolean);
    group.items.push({
      html: fixed
        ? `<span class="cl-fixed-pill">Fixed</span> ${renderInlineMarkdown(fixed[1])}`
        : renderInlineMarkdown(trimmed),
      text: stripMarkdown(
        [trimmed, ...subs, cur.blocks.join(' ').replace(/<[^>]+>/g, ' ')].join(' ')
      ),
      isFixed: Boolean(fixed),
      subItems: subs.map(renderInlineMarkdown),
      blocks: cur.blocks,
    });
    cur = null;
  };

  for (let i = 0; i < lines.length; i++) {
    const line = lines[i];
    if (FENCE_RE.test(line)) {
      flushParas();
      inFence = !inFence;
      continue;
    }
    if (inFence) continue;
    const h4 = /^####\s+(.+)$/.exec(line);
    if (h4) {
      flushBullet(true);
      if (group.items.length > 0) subgroups.push(group);
      group = { title: h4[1].trim(), items: [] };
    } else if (!line.trim()) {
      flushParas(true);
    } else if (TABLE_ROW_RE.test(line) && i + 1 < lines.length && TABLE_SEP_RE.test(lines[i + 1])) {
      const tbl = parseTableBlock(lines, i);
      if (cur && /^\s+/.test(line)) {
        flushParas(true);
        cur.blocks.push(tbl.html);
      } else {
        flushBullet(true);
        blocks.push(tbl.html);
      }
      i = tbl.nextIdx - 1;
    } else if (/^[-*]\s+/.test(line)) {
      flushBullet(true);
      cur = { line, subs: [], blocks: [], para: [], blank: false };
    } else if (/^\s{2,}[-*]\s+/.test(line) && cur) {
      flushParas();
      cur.subs.push(line);
      cur.blank = false;
    } else if (/^\s+\S/.test(line) && cur) {
      if (cur.subs.length > 0 && !cur.blank) cur.subs[cur.subs.length - 1] += ` ${line.trim()}`;
      else if (cur.blank || cur.blocks.length > 0) cur.para.push(line.trim());
      else cur.line += ` ${line.trim()}`;
    } else {
      const clean = line.trim();
      flushBullet();
      if (clean.startsWith('<') || TABLE_SEP_RE.test(clean)) flushParas();
      else secPara.push(clean);
    }
  }
  flushBullet(true);
  if (group.items.length > 0) subgroups.push(group);
  return { title, category: classifySection(title), subgroups, blocks };
}

export function parseChangelogReleases(markdown: string): ParsedChangelog {
  const raw: {
    v: string;
    d: string;
    n: string | null;
    s: { t: string; l: string[] }[];
    i: string[];
  }[] = [];
  let cur: (typeof raw)[number] | null = null;
  let sec: { t: string; l: string[] } | null = null;
  let inFence = false;

  for (const line of markdown.split('\n')) {
    if (FENCE_RE.test(line)) inFence = !inFence;
    if (!inFence && line.startsWith('## ')) {
      const m = RELEASE_RE.exec(line);
      cur = m ? { v: m[1], d: m[2], n: m[3]?.trim() ?? null, s: [], i: [] } : null;
      if (cur) raw.push(cur);
      sec = null;
    } else if (cur && !inFence && line.startsWith('### ')) {
      cur.s.push((sec = { t: line.slice(4).trim(), l: [] }));
    } else if (cur) (sec ? sec.l : cur.i).push(line);
  }

  const seriesMap = new Map<string, number>();
  const categoryCounts = Object.fromEntries(CAT_ORDER.map((c) => [c, 0])) as CatCounts;
  const nowMs = raw[0] ? Date.parse(`${raw[0].d}T00:00:00Z`) : Date.now();
  let last90Days = 0;

  const releases: ChangelogRelease[] = raw.map((r) => {
    const sections = r.s.map((s) => parseSectionLines(s.t, s.l));
    const catSet = new Set(sections.map((s) => s.category));
    const categories = CAT_ORDER.filter((c) => catSet.has(c));
    for (const c of categories) categoryCounts[c] += 1;

    const parts = r.v.split('.');
    const series = parts.length >= 2 ? `v${parts[0]}.${parts[1]}` : `v${r.v}`;
    seriesMap.set(series, (seriesMap.get(series) ?? 0) + 1);
    const ts = Date.parse(`${r.d}T00:00:00Z`);
    if (Number.isFinite(ts) && nowMs - ts <= 90 * 86_400_000) last90Days += 1;

    const introBlocks = parseSectionLines('', r.i).blocks;
    const items = sections.flatMap((s) => s.subgroups.flatMap((g) => g.items));
    const introPlain = stripMarkdown(r.i.filter((l) => l.trim()).join(' '));
    const secText = sections
      .map(
        (s) =>
          `${s.title} ${s.blocks.join(' ').replace(/<[^>]+>/g, ' ')} ${s.subgroups.map((g) => g.title ?? '').join(' ')}`
      )
      .join(' ');
    const rawSearch = `${r.v} ${r.d} ${series} ${r.n ?? ''} ${introPlain} ${secText} ${items.map((x) => x.text.slice(0, 110)).join(' ')} ${items.map((x) => x.text.slice(110)).join(' ')}`;
    const dashVer = r.v.replaceAll('.', '-');
    return {
      version: r.v,
      id: `v${dashVer}`,
      slug: `bunqueue-v${dashVer}`,
      dateIso: r.d,
      dateLabel: Number.isFinite(ts) ? DATE_FMT.format(new Date(ts)) : r.d,
      series,
      note: r.n,
      categories,
      introBlocks,
      summary: truncateSummary(items[0]?.text || introPlain || `Release ${r.v}`),
      searchText: rawSearch
        .replace(/[<>]|\s+/g, ' ')
        .trim()
        .toLowerCase()
        .slice(0, 4000),
      sections,
    };
  });

  return {
    releases,
    totalReleases: releases.length,
    last90Days,
    seriesCounts: [...seriesMap.entries()].map(([series, count]) => ({ series, count })),
    categoryCounts,
  };
}
