import { describe, expect, test } from 'bun:test';
import { readFileSync } from 'node:fs';
import { join } from 'node:path';
import {
  classifySection,
  parseChangelogReleases,
  renderInlineMarkdown,
} from '../docs/src/lib/changelogParser';

const CHANGELOG_PATH = join(import.meta.dir, '../docs/src/content/docs/changelog.md');

describe('changelogParser', () => {
  test('classifies both bun-v1.4.3 and legacy Keep-a-Changelog headings accurately', () => {
    expect(classifySection('Upgrade notes')).toBe('upgrade');
    expect(classifySection('Breaking Changes')).toBe('upgrade');
    expect(classifySection('New in queues & workers')).toBe('features');
    expect(classifySection('Features')).toBe('features');
    expect(classifySection('Added')).toBe('features');
    expect(classifySection('Performance & packaging')).toBe('performance');
    expect(classifySection('Bugfixes')).toBe('bugfixes');
    expect(classifySection('Bug fixes')).toBe('bugfixes');
    expect(classifySection('Fixed')).toBe('bugfixes');
    expect(classifySection('Security')).toBe('security');
    expect(classifySection('Other improvements')).toBe('other');
  });

  test('escapes raw HTML, rejects unsafe and protocol-relative links, and keeps href clean', () => {
    const rendered = renderInlineMarkdown(
      '<script>alert(1)</script> [ok](/guide/queue/) [bad](javascript:alert(1)) [proto](//evil.com/phish) [slash](/\\evil.com) `<b>code</b>` **PostgreSQL `v22 -> v27` (`COUNT(*)`)**'
    );
    expect(rendered).not.toContain('<script>');
    expect(rendered).toContain('&lt;script&gt;');
    expect(rendered).toContain('<a href="/guide/queue/">ok</a>');
    expect(rendered).not.toContain('javascript:');
    expect(rendered).not.toContain('//evil.com');
    expect(rendered).not.toContain('/\\evil.com');
    expect(rendered).toContain('proto');
    expect(rendered).toContain('<code>&lt;b&gt;code&lt;/b&gt;</code>');
    expect(rendered).toContain(
      '<strong>PostgreSQL <code>v22 -&gt; v27</code> (<code>COUNT(*)</code>)</strong>'
    );
    expect(rendered).not.toContain('**');

    const withMarkers = renderInlineMarkdown(
      '[spec](https://example.com/a**b**c/*d*?x=1&y=\'2\'&z="3") **[bold link](/guide/worker/)** [**bold** `code`](https://example.com/p)'
    );
    expect(withMarkers).toContain(
      '<a href="https://example.com/a**b**c/*d*?x=1&amp;y=&#39;2&#39;&amp;z=&quot;3&quot;" target="_blank" rel="noopener noreferrer">spec</a>'
    );
    expect(withMarkers).not.toContain('&amp;amp;');
    expect(withMarkers).not.toContain('&amp;#39;');
    expect(withMarkers).not.toContain('&amp;quot;');
    expect(withMarkers).not.toContain('<strong>b</strong>');
    expect(withMarkers).toContain('<strong><a href="/guide/worker/">bold link</a></strong>');
    expect(withMarkers).toContain(
      '<a href="https://example.com/p" target="_blank" rel="noopener noreferrer"><strong>bold</strong> <code>code</code></a>'
    );
  });

  test('parses indented GFM tables, preserves v2.9.19 intro prose, and emits zero raw table pipes across all releases', () => {
    const raw = readFileSync(CHANGELOG_PATH, 'utf8');
    const parsed = parseChangelogReleases(raw);

    const v2920 = parsed.releases.find((r) => r.version === '2.9.20');
    expect(v2920).toBeDefined();
    const v2920Tables = v2920!.sections.flatMap((s) =>
      s.subgroups.flatMap((g) => g.items.flatMap((i) => i.blocks))
    );
    expect(
      v2920Tables.filter((b) => b.includes('<div class="docs-table-scroll"><table>')).length
    ).toBe(1);
    expect(v2920Tables.some((b) => b.includes('<th>Worker processes</th>'))).toBe(true);
    expect(v2920Tables.some((b) => b.includes('53,102 jobs/s'))).toBe(true);
    expect(v2920Tables.some((b) => b.includes('Single events (outside a batch)'))).toBe(true);

    const v2919 = parsed.releases.find((r) => r.version === '2.9.19');
    expect(v2919).toBeDefined();
    expect(v2919!.introBlocks.length).toBe(2);
    expect(v2919!.introBlocks[0]).toContain(
      'Algorithmic work on the broker&#39;s data structures.'
    );
    expect(v2919!.introBlocks[1]).toContain('Figures below are diagnostic measurements');
    expect(v2919!.searchText).toContain('algorithmic');
    const v2919Tables = v2919!.sections.flatMap((s) =>
      s.subgroups.flatMap((g) => g.items.flatMap((i) => i.blocks))
    );
    expect(
      v2919Tables.filter((b) => b.includes('<div class="docs-table-scroll"><table>')).length
    ).toBe(7);
    expect(v2919Tables.some((b) => b.includes('<code>getStats</code>'))).toBe(true);

    const rawPipeRe = /\|\s*:?-{3,}:?\s*\|/;
    for (const rel of parsed.releases) {
      for (const p of rel.introBlocks) expect(rawPipeRe.test(p)).toBe(false);
      for (const sec of rel.sections) {
        for (const blk of sec.blocks) expect(rawPipeRe.test(blk)).toBe(false);
        for (const grp of sec.subgroups) {
          for (const it of grp.items) {
            expect(rawPipeRe.test(it.html)).toBe(false);
            for (const sub of it.subItems) expect(rawPipeRe.test(sub)).toBe(false);
            for (const blk of it.blocks) expect(rawPipeRe.test(blk)).toBe(false);
          }
        }
      }
    }
  });

  test('parses the full production changelog cleanly with zero raw bold markers and full search coverage', () => {
    const raw = readFileSync(CHANGELOG_PATH, 'utf8');
    const parsed = parseChangelogReleases(raw);
    expect(parsed.totalReleases).toBeGreaterThanOrEqual(260);
    const latest = parsed.releases[0];
    expect(latest.version).toMatch(/^\d+\.\d+\.\d+$/);
    expect(latest.dateIso).toMatch(/^\d{4}-\d{2}-\d{2}$/);
    const v2927 = parsed.releases.find((r) => r.version === '2.9.27');
    expect(v2927).toBeDefined();
    expect(v2927?.dateIso).toBe('2026-12-10');
    expect(v2927?.slug).toBe('bunqueue-v2-9-27');
    expect(v2927?.categories).toContain('upgrade');
    expect(v2927?.categories).toContain('features');
    expect(v2927?.categories).toContain('performance');
    expect(v2927?.categories).toContain('bugfixes');
    expect(v2927?.summary.length).toBeGreaterThan(10);
    expect(v2927?.searchText).toContain('tpm');
    expect(v2927?.searchText).toContain('postgresql');
    const v2924 = parsed.releases.find((r) => r.version === '2.9.24');
    expect(v2924?.searchText).toContain('postgresql');
    expect(parsed.releases.every((r) => !/[<>]/.test(r.searchText))).toBe(true);
    expect(parsed.releases.every((r) => !r.summary.includes('**'))).toBe(true);
    const expandedHtml = parsed.releases
      .slice(0, 10)
      .flatMap((r) =>
        r.sections.flatMap((s) => s.subgroups.flatMap((g) => g.items.map((i) => i.html)))
      );
    expect(
      expandedHtml.every((h) => !h.replace(/<code>[\s\S]*?<\/code>/g, '').includes('**'))
    ).toBe(true);
    expect(
      latest.sections.some((s) => s.subgroups.some((g) => g.items.some((i) => i.isFixed)))
    ).toBe(true);
  });
});
