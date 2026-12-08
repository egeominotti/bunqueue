import { existsSync, readdirSync, readFileSync, rmdirSync, statSync, unlinkSync } from 'node:fs';
import { dirname, isAbsolute, join, normalize, relative, sep } from 'node:path';
import ts from 'typescript';

export interface PruneDtsResult {
  kept: string[];
  removed: string[];
}

function toPosix(relPath: string): string {
  return relPath.split(sep).join('/');
}

function isDeclarationFile(fileName: string): boolean {
  return fileName.endsWith('.d.ts') || fileName.endsWith('.d.mts') || fileName.endsWith('.d.cts');
}

function isFile(absPath: string): boolean {
  try {
    return statSync(absPath).isFile();
  } catch {
    return false;
  }
}

export function collectRelativeSpecifiers(content: string): string[] {
  const info = ts.preProcessFile(content, true, true);
  const candidates: Array<{ pos: number; spec: string }> = [];

  for (const ref of info.referencedFiles) {
    if (ref.fileName.startsWith('.')) {
      candidates.push({ pos: ref.pos, spec: ref.fileName });
    }
  }
  for (const typeRef of info.typeReferenceDirectives) {
    if (typeRef.fileName.startsWith('.')) {
      candidates.push({ pos: typeRef.pos, spec: typeRef.fileName });
    }
  }
  for (const imp of info.importedFiles) {
    if (imp.fileName.startsWith('.')) {
      candidates.push({ pos: imp.pos, spec: imp.fileName });
    }
  }
  if (info.ambientExternalModules) {
    const sourceFile = ts.createSourceFile('entry.d.ts', content, ts.ScriptTarget.Latest, false);
    const visit = (node: ts.Node): void => {
      if (
        ts.isModuleDeclaration(node) &&
        ts.isStringLiteral(node.name) &&
        node.name.text.startsWith('.')
      ) {
        candidates.push({ pos: node.name.getStart(sourceFile), spec: node.name.text });
      }
      ts.forEachChild(node, visit);
    };
    visit(sourceFile);
  }

  candidates.sort((a, b) => a.pos - b.pos);
  const seen = new Set<string>();
  const specifiers: string[] = [];
  for (const { spec } of candidates) {
    if (!seen.has(spec)) {
      seen.add(spec);
      specifiers.push(spec);
    }
  }
  return specifiers;
}

export function resolveDeclarationTarget(
  rootDir: string,
  fromFileRel: string,
  specifier: string
): string | null {
  if (!specifier.startsWith('.')) return null;

  const baseDir = dirname(join(rootDir, fromFileRel));
  const rawAbs = normalize(join(baseDir, specifier));
  const rel = toPosix(relative(rootDir, rawAbs));
  if (rel.startsWith('../') || rel === '..') return null;

  const candidates: string[] = [];
  if (rel === '' || rel === '.') {
    candidates.push('index.d.ts', 'index.d.mts', 'index.d.cts');
  } else if (isDeclarationFile(rel)) {
    candidates.push(rel);
  } else if (rel.endsWith('.js') || rel.endsWith('.ts')) {
    candidates.push(`${rel.slice(0, -3)}.d.ts`);
  } else if (rel.endsWith('.mjs') || rel.endsWith('.mts')) {
    candidates.push(`${rel.slice(0, -4)}.d.mts`);
  } else if (rel.endsWith('.cjs') || rel.endsWith('.cts')) {
    candidates.push(`${rel.slice(0, -4)}.d.cts`);
  } else {
    candidates.push(
      `${rel}.d.ts`,
      `${rel}.d.mts`,
      `${rel}.d.cts`,
      `${rel}/index.d.ts`,
      `${rel}/index.d.mts`,
      `${rel}/index.d.cts`
    );
  }

  for (const candidate of candidates) {
    if (isFile(join(rootDir, candidate))) {
      return candidate;
    }
  }
  return null;
}

function walkDeclarationFiles(rootDir: string, currentDir: string, out: string[]): void {
  for (const entry of readdirSync(currentDir, { withFileTypes: true })) {
    const abs = join(currentDir, entry.name);
    if (entry.isDirectory()) {
      walkDeclarationFiles(rootDir, abs, out);
    } else if (entry.isFile() && isDeclarationFile(entry.name)) {
      out.push(toPosix(relative(rootDir, abs)));
    }
  }
}

export function pruneEmptyDirs(currentDir: string): void {
  for (const entry of readdirSync(currentDir, { withFileTypes: true })) {
    if (!entry.isDirectory()) continue;
    const abs = join(currentDir, entry.name);
    pruneEmptyDirs(abs);
    try {
      if (readdirSync(abs).length === 0) {
        rmdirSync(abs);
      }
    } catch (error) {
      const code = (error as NodeJS.ErrnoException).code;
      if (code !== 'ENOTEMPTY' && code !== 'ENOENT') throw error;
    }
  }
}

export function pruneUnreachableDeclarations(
  rootDir: string,
  entryRelPaths: readonly string[]
): PruneDtsResult {
  const queue: string[] = [];
  const kept = new Set<string>();

  for (const rawEntry of entryRelPaths) {
    if (isAbsolute(rawEntry)) {
      throw new Error(`Declaration entrypoint escapes ${rootDir}: ${rawEntry}`);
    }
    const normalized = toPosix(normalize(rawEntry));
    if (normalized === '' || normalized === '..' || normalized.startsWith('../')) {
      throw new Error(`Declaration entrypoint escapes ${rootDir}: ${rawEntry}`);
    }
    const abs = join(rootDir, normalized);
    if (!existsSync(abs) || !isFile(abs)) {
      throw new Error(`Missing declaration entrypoint in ${rootDir}: ${normalized}`);
    }
    if (!kept.has(normalized)) {
      kept.add(normalized);
      queue.push(normalized);
    }
  }

  while (queue.length > 0) {
    const current = queue.shift()!;
    const content = readFileSync(join(rootDir, current), 'utf8');
    for (const spec of collectRelativeSpecifiers(content)) {
      const target = resolveDeclarationTarget(rootDir, current, spec);
      if (target && !kept.has(target)) {
        kept.add(target);
        queue.push(target);
      }
    }
  }

  const allDeclarations: string[] = [];
  walkDeclarationFiles(rootDir, rootDir, allDeclarations);

  const removed: string[] = [];
  for (const rel of allDeclarations) {
    if (!kept.has(rel)) {
      unlinkSync(join(rootDir, rel));
      removed.push(rel);
    }
  }

  pruneEmptyDirs(rootDir);

  return {
    kept: Array.from(kept).sort(),
    removed: removed.sort(),
  };
}
