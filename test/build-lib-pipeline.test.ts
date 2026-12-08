import { afterEach, describe, expect, test } from 'bun:test';
import {
  existsSync,
  mkdirSync,
  mkdtempSync,
  readdirSync,
  readFileSync,
  rmSync,
  statSync,
  symlinkSync,
  utimesSync,
  writeFileSync,
} from 'node:fs';
import { tmpdir } from 'node:os';
import { dirname, join, resolve } from 'node:path';
import { buildLib } from '../scripts/build-lib';
import { acquireLock } from '../scripts/lib/syncDist';

const REPO_ROOT = resolve(import.meta.dir, '..');
const tempDirs: string[] = [];

function createTempOutDir(): string {
  const dir = mkdtempSync(join(tmpdir(), 'bunqueue-build-lib-'));
  tempDirs.push(dir);
  return join(dir, 'dist');
}

function listAllFiles(dir: string, prefix = ''): string[] {
  const files: string[] = [];
  for (const entry of readdirSync(dir, { withFileTypes: true })) {
    const rel = prefix ? `${prefix}/${entry.name}` : entry.name;
    if (entry.isDirectory()) {
      files.push(...listAllFiles(join(dir, entry.name), rel));
    } else if (entry.isFile()) {
      files.push(rel);
    }
  }
  return files.sort();
}

afterEach(() => {
  while (tempDirs.length > 0) {
    const dir = tempDirs.pop();
    if (dir) rmSync(dir, { recursive: true, force: true });
  }
});

describe('scripts/build-lib pipeline', () => {
  test('bundles 7 Bun entrypoints + standalone bun-only.js, prunes unreachable .d.ts, and preserves dist/bunqueue', async () => {
    const outDir = createTempOutDir();
    mkdirSync(join(outDir, 'stale-internal'), { recursive: true });
    writeFileSync(join(outDir, 'stale-internal', 'obsolete.js'), 'export {};\n');
    writeFileSync(join(outDir, 'stale-internal', 'obsolete.d.ts'), 'export {};\n');
    writeFileSync(join(outDir, 'bunqueue'), 'compiled-binary-sentinel');

    const summary = await buildLib({ rootDir: REPO_ROOT, outDir, noCheck: true });

    const requiredJs = [
      'main.js',
      'client/index.js',
      'application/queueManager.js',
      'mcp/index.js',
      'client/workflow/index.js',
      'agents/index.js',
      'cli/index.js',
      'bun-only.js',
    ];
    for (const rel of requiredJs) {
      expect(existsSync(join(outDir, rel)), `missing ${rel}`).toBe(true);
    }

    const requiredDts = [
      'main.d.ts',
      'client/index.d.ts',
      'application/queueManager.d.ts',
      'mcp/index.d.ts',
      'client/workflow/index.d.ts',
      'agents/index.d.ts',
    ];
    for (const rel of requiredDts) {
      expect(existsSync(join(outDir, rel)), `missing ${rel}`).toBe(true);
    }

    for (const bin of ['main.js', 'cli/index.js', 'mcp/index.js']) {
      const firstLine = readFileSync(join(outDir, bin), 'utf8').split(/\r?\n/)[0];
      expect(firstLine, `${bin} shebang`).toBe('#!/usr/bin/env bun');
      expect(statSync(join(outDir, bin)).mode & 0o111, `${bin} executable bit`).not.toBe(0);
    }

    const transpiler = new Bun.Transpiler({ loader: 'js' });
    const bunOnly = readFileSync(join(outDir, 'bun-only.js'), 'utf8');
    expect(transpiler.scanImports(bunOnly)).toEqual([]);
    expect(bunOnly).toContain('bun.sh');

    // Regression: #93 defense-in-depth require-bun guard must be a standalone
    // zero-import module imported FIRST by client and workflow entrypoints so
    // ESM evaluation order runs it before any chunk touching Bun.* at top level.
    const requireBunPath = join(outDir, 'require-bun.js');
    expect(existsSync(requireBunPath), 'missing standalone require-bun.js').toBe(true);
    const requireBunSrc = readFileSync(requireBunPath, 'utf8');
    expect(transpiler.scanImports(requireBunSrc)).toEqual([]);
    expect(requireBunSrc).toContain('bunqueue is Bun-only');
    for (const guardedEntry of ['client/index.js', 'client/workflow/index.js']) {
      const entryAbs = join(outDir, guardedEntry);
      const entrySource = readFileSync(entryAbs, 'utf8');
      const imports = transpiler.scanImports(entrySource);
      expect(imports.length, `${guardedEntry} has static imports`).toBeGreaterThan(0);
      const firstTarget = resolve(dirname(entryAbs), imports[0]!.path);
      expect(firstTarget, `${guardedEntry} first import must be require-bun.js`).toBe(
        requireBunPath
      );
    }

    // Live non-Bun ESM evaluation check (when real Node is installed):
    // stub bun:* builtins and import client/workflow directly to prove the #93
    // guard fires BEFORE any top-level Bun.env access (not ReferenceError).
    const nodeBin = Bun.which('node');
    let realNode = false;
    if (nodeBin) {
      try {
        const nodeProbe = Bun.spawnSync(
          [nodeBin, '-e', 'process.stdout.write(process.versions.bun ? "bun" : "node")'],
          { stdout: 'pipe', stderr: 'pipe' }
        );
        realNode = nodeProbe.exitCode === 0 && nodeProbe.stdout.toString() === 'node';
      } catch {
        realNode = false;
      }
    }
    if (realNode && nodeBin) {
      const stageParent = dirname(outDir);
      writeFileSync(join(stageParent, 'package.json'), JSON.stringify({ type: 'module' }));
      mkdirSync(join(stageParent, 'node_modules'), { recursive: true });
      symlinkSync(
        join(REPO_ROOT, 'node_modules', 'msgpackr'),
        join(stageParent, 'node_modules', 'msgpackr'),
        'dir'
      );
      const hookScript = [
        "import * as nodeModule from 'node:module';",
        "import { pathToFileURL } from 'node:url';",
        'const stubUrl = "data:text/javascript,export default {}; export class Database {} export class SQL {}";',
        'if (typeof nodeModule.registerHooks === "function") {',
        '  nodeModule.registerHooks({',
        '    resolve(specifier, ctx, next) {',
        '      if (specifier.startsWith("bun:")) return { url: stubUrl, shortCircuit: true };',
        '      return next(specifier, ctx);',
        '    },',
        '  });',
        '} else if (typeof nodeModule.register === "function") {',
        '  const loader = `export async function resolve(s, c, n) { if (s.startsWith("bun:")) return { url: ${JSON.stringify(stubUrl)}, shortCircuit: true }; return n(s, c); }`;',
        '  nodeModule.register("data:text/javascript," + encodeURIComponent(loader));',
        '}',
        'for (const rel of ["client/index.js", "client/workflow/index.js"]) {',
        '  try {',
        '    await import(pathToFileURL(process.argv[1] + "/" + rel).href);',
        '    console.error("UNEXPECTED_SUCCESS:" + rel); process.exit(2);',
        '  } catch (err) {',
        '    const msg = String(err?.message ?? err);',
        '    if (!msg.includes("bunqueue is Bun-only")) {',
        '      console.error("WRONG_ERROR:" + rel + ":" + err?.name + ":" + msg); process.exit(3);',
        '    }',
        '  }',
        '}',
      ].join('\n');
      const runNode = Bun.spawnSync([nodeBin, '--input-type=module', '-e', hookScript, outDir], {
        cwd: REPO_ROOT,
        stdout: 'pipe',
        stderr: 'pipe',
      });
      expect(
        { code: runNode.exitCode, stderr: runNode.stderr.toString() },
        'real Node ESM eval of client/workflow must hit require-bun guard'
      ).toEqual({ code: 0, stderr: '' });
    }

    const mcpEntry = readFileSync(join(outDir, 'mcp/index.js'), 'utf8');
    expect(mcpEntry).not.toMatch(/from\s*["']@modelcontextprotocol\/sdk/);
    expect(mcpEntry).not.toMatch(/from\s*["']zod["']/);

    expect(summary.jsFiles).toBeGreaterThanOrEqual(8);
    expect(summary.jsFiles).toBeLessThan(80);
    expect(summary.dtsFiles).toBeGreaterThanOrEqual(6);
    expect(summary.dtsFiles).toBeLessThan(400);
    expect(summary.removedDtsFiles).toBeGreaterThan(400);

    const allFiles = listAllFiles(outDir);
    expect(allFiles.filter((f) => f.startsWith('benchmark/'))).toEqual([]);
    expect(existsSync(join(outDir, 'stale-internal'))).toBe(false);
    expect(readFileSync(join(outDir, 'bunqueue'), 'utf8')).toBe('compiled-binary-sentinel');
  }, 60_000);

  test('concurrent buildLib invocations never cause bun-only.js to disappear or corrupt output', async () => {
    const outDir = createTempOutDir();
    await buildLib({ rootDir: REPO_ROOT, outDir, noCheck: true });

    let vanished = false;
    const poller = setInterval(() => {
      if (!existsSync(join(outDir, 'bun-only.js'))) {
        vanished = true;
      }
    }, 5);

    try {
      const [first, second] = await Promise.all([
        buildLib({ rootDir: REPO_ROOT, outDir, noCheck: true }),
        buildLib({ rootDir: REPO_ROOT, outDir, noCheck: true }),
      ]);
      expect(first.jsFiles).toBe(second.jsFiles);
      expect(first.dtsFiles).toBe(second.dtsFiles);
    } finally {
      clearInterval(poller);
    }

    expect(vanished).toBe(false);
    expect(existsSync(join(outDir, 'bun-only.js'))).toBe(true);
    expect(existsSync(join(outDir, 'client/index.js'))).toBe(true);
  }, 60_000);

  test('evicts a stale lock from a crashed build without deadlocking and cleans orphan temp files', async () => {
    const outDir = createTempOutDir();
    mkdirSync(outDir, { recursive: true });
    writeFileSync(join(outDir, 'orphan.js.__tmp__.99999.dead'), 'stale');

    const lockDir = `${outDir}.__lock__`;
    mkdirSync(lockDir, { recursive: true });
    const expired = new Date(Date.now() - 25_000);
    utimesSync(lockDir, expired, expired);

    const started = Date.now();
    const summary = await buildLib({ rootDir: REPO_ROOT, outDir, noCheck: true });
    const elapsedMs = Date.now() - started;

    expect(elapsedMs).toBeLessThan(20_000);
    expect(summary.jsFiles).toBeGreaterThanOrEqual(8);
    expect(existsSync(lockDir)).toBe(false);
    expect(existsSync(join(outDir, 'orphan.js.__tmp__.99999.dead'))).toBe(false);
  }, 30_000);

  test('acquireLock bounds dangling-symlink errors and prevents stale holders from releasing another owners lock', async () => {
    const dir = mkdtempSync(join(tmpdir(), 'bunqueue-lock-safety-'));
    tempDirs.push(dir);

    // 1. Dangling symlink must time out cleanly instead of busy-spinning forever.
    const danglingLock = join(dir, 'dangling.__lock__');
    symlinkSync(join(dir, 'nonexistent-target'), danglingLock);
    const t0 = Date.now();
    await expect(acquireLock(danglingLock, 80, 60_000)).rejects.toThrow(
      /Timed out waiting for build lock/
    );
    expect(Date.now() - t0).toBeLessThan(2_000);

    // 2. Owner-verified release: evicted holder A cannot delete active holder B's lock.
    const ownedLock = join(dir, 'owned.__lock__');
    const releaseA = await acquireLock(ownedLock, 5_000, 50);
    expect(typeof releaseA).toBe('function');
    const expired = new Date(Date.now() - 500);
    utimesSync(ownedLock, expired, expired);

    const releaseB = await acquireLock(ownedLock, 5_000, 50);
    expect(typeof releaseB).toBe('function');
    if (typeof releaseA === 'function') releaseA();
    expect(existsSync(ownedLock), "holder A release must not delete holder B's live lock").toBe(
      true
    );
    if (typeof releaseB === 'function') releaseB();
    expect(existsSync(ownedLock)).toBe(false);
  });

  test('examples/postgres-multibroker/client.Dockerfile copies build:lib scripts before running build:lib', () => {
    const dockerfile = readFileSync(
      join(REPO_ROOT, 'examples/postgres-multibroker/client.Dockerfile'),
      'utf8'
    );
    const buildIdx = dockerfile.indexOf('RUN bun run build:lib');
    expect(buildIdx).toBeGreaterThan(0);
    const beforeBuild = dockerfile.slice(0, buildIdx);
    expect(beforeBuild).toMatch(/COPY\s+.*scripts\/build-lib\.ts|COPY\s+scripts\s+/);
    expect(beforeBuild).toMatch(/COPY\s+.*scripts\/lib|COPY\s+scripts\s+/);
  });
});
