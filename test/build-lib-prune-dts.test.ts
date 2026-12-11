import { afterEach, describe, expect, test } from 'bun:test';
import { existsSync, mkdirSync, mkdtempSync, readFileSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import {
  collectRelativeSpecifiers,
  pruneUnreachableDeclarations,
  resolveDeclarationTarget,
} from '../scripts/lib/pruneDts';

const tempDirs: string[] = [];

function makeFixture(files: Record<string, string>): string {
  const dir = mkdtempSync(join(tmpdir(), 'bunqueue-prune-dts-'));
  tempDirs.push(dir);
  for (const [rel, content] of Object.entries(files)) {
    const abs = join(dir, rel);
    mkdirSync(join(abs, '..'), { recursive: true });
    writeFileSync(abs, content, 'utf8');
  }
  return dir;
}

afterEach(() => {
  while (tempDirs.length > 0) {
    const dir = tempDirs.pop();
    if (dir) rmSync(dir, { recursive: true, force: true });
  }
});

describe('pruneUnreachableDeclarations', () => {
  test('extracts relative import, export, inline import(), declare module, import=require, and triple-slash reference specifiers while ignoring comments', () => {
    const content = [
      '/// <reference path="./ambient.d.ts" />',
      "// import { Commented } from './commented-out';",
      "/* export * from './block-commented'; */",
      "import { A } from './alpha';",
      "import type { B } from '../shared/beta.js';",
      "export * from './gamma';",
      "export { D } from './delta/index';",
      "import './side-effect';",
      "import { external } from 'some-external-pkg';",
      "export type DotLiteral = './not-an-import';",
      'import {\n  MultiA,\n  MultiB,\n} from "./multiline";',
      "export type Inline = import('./nested/inline').Thing;",
      "declare module './augmented' { export const z: number; }",
      "import legacy = require('./legacy-cjs');",
    ].join('\n');

    expect(collectRelativeSpecifiers(content)).toEqual([
      './ambient.d.ts',
      './alpha',
      '../shared/beta.js',
      './gamma',
      './delta/index',
      './side-effect',
      './multiline',
      './nested/inline',
      './augmented',
      './legacy-cjs',
    ]);
  });

  test('resolves extensionless, .js, .ts, root index, directory index, and parent relative declaration targets', () => {
    const dir = makeFixture({
      'index.d.ts': '',
      'client/index.d.ts': '',
      'client/alpha.d.ts': '',
      'client/nested/index.d.ts': '',
      'shared/beta.d.ts': '',
      'shared/gamma.d.mts': '',
    });

    expect(resolveDeclarationTarget(dir, 'client/index.d.ts', '..')).toBe('index.d.ts');
    expect(resolveDeclarationTarget(dir, 'index.d.ts', '.')).toBe('index.d.ts');
    expect(resolveDeclarationTarget(dir, 'client/index.d.ts', '../../outside')).toBeNull();
    expect(resolveDeclarationTarget(dir, 'client/index.d.ts', './alpha')).toBe('client/alpha.d.ts');
    expect(resolveDeclarationTarget(dir, 'client/index.d.ts', './alpha.js')).toBe(
      'client/alpha.d.ts'
    );
    expect(resolveDeclarationTarget(dir, 'client/index.d.ts', './alpha.ts')).toBe(
      'client/alpha.d.ts'
    );
    expect(resolveDeclarationTarget(dir, 'client/index.d.ts', './nested')).toBe(
      'client/nested/index.d.ts'
    );
    expect(resolveDeclarationTarget(dir, 'client/index.d.ts', '../shared/beta.js')).toBe(
      'shared/beta.d.ts'
    );
    expect(resolveDeclarationTarget(dir, 'client/index.d.ts', '../shared/gamma.mjs')).toBe(
      'shared/gamma.d.mts'
    );
    expect(resolveDeclarationTarget(dir, 'client/index.d.ts', './missing')).toBeNull();
  });

  test('keeps transitive reachable declarations across cycles and removes unreachable .d.ts and empty dirs', () => {
    const dir = makeFixture({
      'main.d.ts': [
        '/// <reference path="./ambient.d.ts" />',
        "export { Foo } from './public/foo';",
        "export type Bar = import('./nested').Bar;",
      ].join('\n'),
      'ambient.d.ts': 'export interface AmbientFlag { ok: boolean; }\n',
      'public/foo.d.ts': "import { CycleB } from './cycleB.js';\nexport type Foo = CycleB;\n",
      'public/cycleB.d.ts': "import { Foo } from './foo';\nexport interface CycleB { f?: Foo; }\n",
      'nested/index.d.ts': "import '../shared/side';\nexport type Bar = string;\n",
      'shared/side.d.ts': 'export {};\n',
      'internal/cli/unused.d.ts': 'export const unused: number;\n',
      'internal/postgres/schema.d.ts': 'export const hugeSql: "CREATE TABLE ...";\n',
      'main.js': 'export const main = true;\n',
      bunqueue: 'compiled-binary-sentinel',
    });

    const result = pruneUnreachableDeclarations(dir, ['main.d.ts']);

    expect(result.kept).toEqual([
      'ambient.d.ts',
      'main.d.ts',
      'nested/index.d.ts',
      'public/cycleB.d.ts',
      'public/foo.d.ts',
      'shared/side.d.ts',
    ]);
    expect(result.removed).toEqual(['internal/cli/unused.d.ts', 'internal/postgres/schema.d.ts']);
    expect(existsSync(join(dir, 'internal'))).toBe(false);
    expect(existsSync(join(dir, 'main.js'))).toBe(true);
    expect(readFileSync(join(dir, 'bunqueue'), 'utf8')).toBe('compiled-binary-sentinel');
  });

  test('throws clearly when a declared public entrypoint is missing', () => {
    const dir = makeFixture({
      'main.d.ts': 'export {};\n',
    });

    expect(() => pruneUnreachableDeclarations(dir, ['main.d.ts', 'client/index.d.ts'])).toThrow(
      /client\/index\.d\.ts/
    );
    expect(() => pruneUnreachableDeclarations(dir, ['../outside.d.ts'])).toThrow(/escapes/i);
  });

  test('follows relative triple-slash reference types directives', () => {
    const content = [
      '/// <reference types="./local-types" />',
      '/// <reference types="bun-types" />',
      "export { A } from './a';",
    ].join('\n');
    expect(collectRelativeSpecifiers(content)).toEqual(['./local-types', './a']);
  });
});
