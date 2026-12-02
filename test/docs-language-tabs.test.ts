import { describe, expect, test } from 'bun:test';
import { readFileSync } from 'node:fs';
import { join } from 'node:path';

const DOCS_ROOT = join(import.meta.dir, '../docs/src/content/docs/guide');
const LANGUAGE_LABELS = ['TypeScript', 'Python', 'PHP', 'Go', 'Rust', 'Elixir'];
const GUIDE_PATTERNS = [
  'queue/*.{md,mdx}',
  'worker/*.{md,mdx}',
  'cron/*.{md,mdx}',
  'dlq/*.{md,mdx}',
  'flow/*.{md,mdx}',
  'rate-limiting.mdx',
  'cpu-intensive-workers.mdx',
];
const QUICKSTART_HUBS = [
  'queue/index.mdx',
  'worker/index.mdx',
  'cron/index.mdx',
  'dlq/index.mdx',
  'flow/index.mdx',
];

function guideFiles(): string[] {
  const files = new Set<string>();
  for (const pattern of GUIDE_PATTERNS) {
    for (const file of new Bun.Glob(pattern).scanSync({ cwd: DOCS_ROOT })) files.add(file);
  }
  return [...files].sort();
}

describe('documented SDK language tabs', () => {
  const files = guideFiles();
  let languageGroupCount = 0;

  test('discovers every canonical core guide and quick-start language group', () => {
    expect(files).toHaveLength(12);
    expect(languageGroupCount).toBe(QUICKSTART_HUBS.length);
  });

  for (const file of files) {
    const source = readFileSync(join(DOCS_ROOT, file), 'utf8');
    const groups = [
      ...source.matchAll(/<Tabs\b[^>]*syncKey=["']lang["'][^>]*>([\s\S]*?)<\/Tabs>/g),
    ];
    languageGroupCount += groups.length;

    if (QUICKSTART_HUBS.includes(file)) {
      test(`${file} provides one clean 6-language Quick Start tab group`, () => {
        expect(groups).toHaveLength(1);
      });
    }

    for (const [index, group] of groups.entries()) {
      test(`${file} language group ${index + 1} lists all 6 SDKs with zero dead stub tabs`, () => {
        const tabs = [
          ...group[1].matchAll(/<TabItem\b[^>]*label=["']([^"']+)["'][^>]*>([\s\S]*?)<\/TabItem>/g),
        ];
        expect(tabs.map((m) => m[1])).toEqual(LANGUAGE_LABELS);
        for (const [, label, body] of tabs) {
          expect(body, `${file} (${label})`).not.toMatch(/not shown here|not supported/i);
          expect(body, `${file} (${label})`).toMatch(/```[^\n]*\n[\s\S]*?```/);
        }
      });
    }
  }
});
