import { describe, expect, test } from 'bun:test';
import { readFileSync } from 'node:fs';
import { join } from 'node:path';
import ts from 'typescript';

const DOCS_ROOT = join(import.meta.dir, '../docs/src/content/docs/guide');
const QUEUE_GUIDES = [
  'queue/index.mdx',
  'queue/deduplication.mdx',
  'queue/manage.mdx',
  'rate-limiting.mdx',
  'queue/groups.mdx',
] as const;

/** `parseDiagnostics` is an internal TypeScript SourceFile field, not in the public typings. */
type ParsedSourceFile = ts.SourceFile & { parseDiagnostics: readonly ts.DiagnosticWithLocation[] };

function duplicateTopLevelConstants(code: string): string[] {
  const source = ts.createSourceFile(
    'snippet.ts',
    code,
    ts.ScriptTarget.Latest,
    true
  ) as ParsedSourceFile;
  if (source.parseDiagnostics.length > 0) {
    throw new Error(
      source.parseDiagnostics.map((diagnostic) => String(diagnostic.messageText)).join('; ')
    );
  }
  const names = new Set<string>();
  const duplicates = new Set<string>();
  for (const statement of source.statements) {
    if (!ts.isVariableStatement(statement)) continue;
    if (!(statement.declarationList.flags & (ts.NodeFlags.Const | ts.NodeFlags.Let))) continue;
    for (const declaration of statement.declarationList.declarations) {
      if (!ts.isIdentifier(declaration.name)) continue;
      if (names.has(declaration.name.text)) duplicates.add(declaration.name.text);
      names.add(declaration.name.text);
    }
  }
  return [...duplicates];
}

describe('Queue guide snippets', () => {
  test('all canonical Queue guides contain valid TypeScript fences without redeclared bindings', () => {
    let tsFenceCount = 0;
    for (const guide of QUEUE_GUIDES) {
      const source = readFileSync(join(DOCS_ROOT, guide), 'utf8');
      const fences = [...source.matchAll(/^```typescript\b[^\n]*\n([\s\S]*?)^```$/gm)];
      expect(fences.length, guide).toBeGreaterThan(0);
      for (const [index, fence] of fences.entries()) {
        tsFenceCount++;
        expect(duplicateTopLevelConstants(fence[1]), `${guide} ts fence #${index + 1}`).toEqual([]);
      }
    }
    expect(tsFenceCount).toBeGreaterThanOrEqual(15);
  });

  test('TTL deduplication keys are not documented as custom job ids', () => {
    const source = readFileSync(join(DOCS_ROOT, 'queue/deduplication.mdx'), 'utf8');
    expect(source).toContain('getDeduplicationJobId');
    expect(source).toContain('removeDeduplicationKey');
    expect(source).not.toContain('Deduplication ids are stored as custom ids on the broker.');
    expect(source).toContain('## Custom ID limits');

    const elixirSdk = readFileSync(join(DOCS_ROOT, 'sdks/elixir.mdx'), 'utf8');
    expect(elixirSdk).toContain('deduplication:');
  });
});
