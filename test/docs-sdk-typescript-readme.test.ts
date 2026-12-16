import { beforeAll, describe, expect, test } from 'bun:test';
import { existsSync, readFileSync } from 'node:fs';
import { join } from 'node:path';
import ts from 'typescript';

const ROOT = join(import.meta.dir, '..');
const README_PATH = join(ROOT, 'sdk/typescript/README.md');
const MIGRATION_PATH = join(ROOT, 'sdk/typescript/MIGRATION.md');
const DIST_INDEX_DTS = join(ROOT, 'sdk/typescript/dist/index.d.ts');
const DIST_LEGACY_DTS = join(ROOT, 'sdk/typescript/dist/legacy.d.ts');

function extractCodeBlocks(markdown: string, lang: string): string[] {
  const blocks: string[] = [];
  const pattern = new RegExp(`\`\`\`${lang}\\n([\\s\\S]*?)\`\`\``, 'g');
  for (const match of markdown.matchAll(pattern)) {
    blocks.push(match[1]);
  }
  return blocks;
}

describe('sdk/typescript/README.md contract & strict TypeScript verification', () => {
  beforeAll(() => {
    // Docs-only CI jobs and fresh checkouts do not run build:client beforehand;
    // build declarations on demand only when missing so built trees stay zero-cost.
    if (!existsSync(DIST_INDEX_DTS) || !existsSync(DIST_LEGACY_DTS)) {
      const result = Bun.spawnSync([process.execPath, 'scripts/build-portable-client.ts'], {
        cwd: ROOT,
        stdout: 'pipe',
        stderr: 'pipe',
      });
      if (result.exitCode !== 0) {
        throw new Error(
          `Failed to build portable client declarations: ${result.stderr.toString('utf8')}`
        );
      }
    }
  }, 30_000);
  test('preserves required anchors and links to MIGRATION.md and LEGACY.md', () => {
    const readme = readFileSync(README_PATH, 'utf8');
    expect(existsSync(MIGRATION_PATH)).toBe(true);
    expect(readme).toContain('## Runtime support');
    expect(readme).toContain('## Migrating from 0.1.x');
    expect(readme).toContain('./MIGRATION.md');
    expect(readme).toContain('./LEGACY.md');
    expect(readme).not.toContain(
      'TCP mode (`embedded: false`) is the default whenever you pass `connection`'
    );
  });

  test('every typescript code block compiles cleanly under strict TypeScript against published dist declarations', () => {
    const readme = readFileSync(README_PATH, 'utf8');
    const blocks = extractCodeBlocks(readme, 'typescript');
    expect(blocks.length).toBeGreaterThanOrEqual(8);

    const files = new Map<string, string>();
    blocks.forEach((code, idx) => {
      // Wrap each block in an async function if it uses top-level await without colliding imports.
      const importLines: string[] = [];
      const bodyLines: string[] = [];
      for (const line of code.split('\n')) {
        if (/^\s*import\s/.test(line)) importLines.push(line);
        else bodyLines.push(line);
      }
      const wrapped = `${importLines.join('\n')}\nexport async function __snippet_${idx}() {\n${bodyLines.join('\n')}\n}\n`;
      files.set(join(ROOT, `__readme_ts_snippet_${idx}.ts`), wrapped);
    });

    const options: ts.CompilerOptions = {
      target: ts.ScriptTarget.ES2022,
      module: ts.ModuleKind.NodeNext,
      moduleResolution: ts.ModuleResolutionKind.NodeNext,
      lib: ['lib.es2022.d.ts'],
      strict: true,
      noEmit: true,
      skipLibCheck: true,
      types: ['node'],
      baseUrl: ROOT,
      paths: {
        'bunqueue-client': ['sdk/typescript/dist/index.d.ts'],
        'bunqueue-client/legacy': ['sdk/typescript/dist/legacy.d.ts'],
      },
    };

    const host = ts.createCompilerHost(options);
    const originalGetSourceFile = host.getSourceFile.bind(host);
    host.getSourceFile = (fileName, languageVersion, onError, shouldCreateNewSourceFile) => {
      const code = files.get(fileName);
      return code === undefined
        ? originalGetSourceFile(fileName, languageVersion, onError, shouldCreateNewSourceFile)
        : ts.createSourceFile(fileName, code, languageVersion, true);
    };

    const program = ts.createProgram([...files.keys()], options, host);
    const errors = [...files.keys()].flatMap((fileName) => {
      const sf = program.getSourceFile(fileName);
      if (!sf) return [`Missing virtual file: ${fileName}`];
      const diagnostics = [
        ...program.getSyntacticDiagnostics(sf),
        ...program.getSemanticDiagnostics(sf),
      ];
      return diagnostics.map((d) => {
        const pos = sf.getLineAndCharacterOfPosition(d.start ?? 0);
        return `${fileName}:${pos.line + 1} TS${d.code}: ${ts.flattenDiagnosticMessageText(d.messageText, '\n')}`;
      });
    });

    expect(errors).toEqual([]);
  });
});
