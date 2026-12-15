import { afterAll, describe, expect, test } from 'bun:test';
import {
  existsSync,
  mkdirSync,
  mkdtempSync,
  readFileSync,
  readdirSync,
  rmSync,
  statSync,
  symlinkSync,
  writeFileSync,
} from 'node:fs';
import { tmpdir } from 'node:os';
import { dirname, join, resolve } from 'node:path';

const root = join(import.meta.dir, '..');
const workspace = mkdtempSync(join(tmpdir(), 'bunqueue-package-consumer-'));

afterAll(() => {
  rmSync(workspace, { recursive: true, force: true });
});

function attempt(command: string[], cwd = root): { code: number | null; output: string } {
  const result = Bun.spawnSync(command, { cwd, stdout: 'pipe', stderr: 'pipe' });
  return {
    code: result.exitCode,
    output: `${result.stdout.toString()}${result.stderr.toString()}`.trim(),
  };
}

function run(command: string[], cwd = root): string {
  const { code, output } = attempt(command, cwd);
  if (code !== 0) {
    throw new Error(`${command.join(' ')} failed with exit ${code}:\n${output}`);
  }
  return output;
}

function walkPackageStats(dir: string): {
  totalFiles: number;
  jsFiles: number;
  dtsFiles: number;
  totalBytes: number;
} {
  let totalFiles = 0;
  let jsFiles = 0;
  let dtsFiles = 0;
  let totalBytes = 0;
  const visit = (current: string): void => {
    for (const entry of readdirSync(current, { withFileTypes: true })) {
      const abs = join(current, entry.name);
      if (entry.isDirectory()) {
        visit(abs);
      } else if (entry.isFile()) {
        totalFiles++;
        totalBytes += statSync(abs).size;
        if (entry.name.endsWith('.d.ts')) dtsFiles++;
        else if (entry.name.endsWith('.js')) jsFiles++;
      }
    }
  };
  visit(dir);
  return { totalFiles, jsFiles, dtsFiles, totalBytes };
}

describe('published package consumer contract', () => {
  test('the packed tarball exposes every documented Bun entrypoint', () => {
    run([process.execPath, 'run', 'build:lib']);
    run([process.execPath, 'pm', 'pack', '--ignore-scripts', '--destination', workspace]);

    const archive = readdirSync(workspace).find((name) => name.endsWith('.tgz'));
    expect(archive).toBeDefined();

    // Reproduce the real installed layout instead of symlinking the package
    // itself: Bun resolves a dependency by walking up from the IMPORTING file's
    // realpath, so a symlinked package looks for `msgpackr` next to the
    // extraction directory and never sees the consumer's node_modules.
    // Unpacking in place is what a package manager does, and it is the only
    // arrangement that exercises the published resolution paths.
    const consumer = join(workspace, 'consumer');
    const modules = join(consumer, 'node_modules');
    const packageRoot = join(modules, 'bunqueue');
    mkdirSync(packageRoot, { recursive: true });
    run(
      ['tar', '-xzf', join(workspace, archive!), '-C', packageRoot, '--strip-components=1'],
      workspace
    );

    const manifest = JSON.parse(readFileSync(join(packageRoot, 'package.json'), 'utf8')) as {
      version: string;
      exports: Record<string, unknown>;
      dependencies: Record<string, string>;
    };
    // Membership, not JSON key order: reordering package.json keys is not a
    // contract change, but dropping or adding an entrypoint is.
    expect(Object.keys(manifest.exports).sort()).toEqual([
      '.',
      './agents',
      './client',
      './mcp',
      './package.json',
      './queue',
      './workflow',
    ]);
    expect(existsSync(join(packageRoot, 'dist/client/index.js'))).toBe(true);
    expect(existsSync(join(packageRoot, 'dist/client/workflow/index.js'))).toBe(true);
    expect(existsSync(join(packageRoot, 'dist/agents/index.js'))).toBe(true);
    expect(existsSync(join(packageRoot, 'dist/agents/index.d.ts'))).toBe(true);
    expect(existsSync(join(packageRoot, 'dist/mcp/index.d.ts'))).toBe(true);

    // Pin the code-splitting and reachable .d.ts footprint budget so an
    // accidental revert to unbundled tsc emit (>5.4 MiB) fails here immediately.
    const stats = walkPackageStats(packageRoot);
    expect(stats.totalFiles).toBeLessThanOrEqual(500);
    expect(stats.jsFiles).toBeLessThanOrEqual(80);
    expect(stats.dtsFiles).toBeLessThanOrEqual(400);
    expect(stats.totalBytes).toBeLessThanOrEqual(4.25 * 1024 * 1024);

    // Unpacked executable bins must keep executable permissions in the tarball.
    for (const binRel of ['dist/main.js', 'dist/cli/index.js', 'dist/mcp/index.js']) {
      expect(statSync(join(packageRoot, binRel)).mode & 0o111, `${binRel} mode`).not.toBe(0);
    }

    // `dist/bun-only.js` must remain a zero-import standalone Node ESM stub,
    // and `dist/require-bun.js` must be imported FIRST by `./client` and
    // `./workflow` so ESM eval order hits the #93 guard before any Bun.* read.
    const transpiler = new Bun.Transpiler({ loader: 'js' });
    const bunOnlySource = readFileSync(join(packageRoot, 'dist/bun-only.js'), 'utf8');
    expect(transpiler.scanImports(bunOnlySource)).toEqual([]);
    const requireBunAbs = join(packageRoot, 'dist/require-bun.js');
    expect(existsSync(requireBunAbs)).toBe(true);
    const requireBunSource = readFileSync(requireBunAbs, 'utf8');
    expect(transpiler.scanImports(requireBunSource)).toEqual([]);
    expect(requireBunSource).toContain('bunqueue is Bun-only');
    for (const guardedRel of ['dist/client/index.js', 'dist/client/workflow/index.js']) {
      const guardedAbs = join(packageRoot, guardedRel);
      const imports = transpiler.scanImports(readFileSync(guardedAbs, 'utf8'));
      expect(imports.length, `${guardedRel} imports`).toBeGreaterThan(0);
      expect(resolve(dirname(guardedAbs), imports[0]!.path)).toBe(requireBunAbs);
    }

    // A real `bun add bunqueue` also installs the manifest's runtime
    // dependencies. Providing exactly those — and nothing else — keeps the
    // consumer offline while asserting the stronger property: the DECLARED
    // dependency set is sufficient to import every documented entrypoint. An
    // undeclared runtime import fails here instead of in a user's project.
    const declared = Object.keys(manifest.dependencies ?? {}).sort();
    expect(declared).toEqual([]);
    for (const dependency of declared) {
      const source = join(root, 'node_modules', dependency);
      expect(existsSync(source)).toBe(true);
      symlinkSync(source, join(modules, dependency), 'dir');
    }

    // Every entrypoint the exports map advertises, not just the popular three.
    const probe = [
      "import { defineConfig } from 'bunqueue';",
      "import { Queue, Worker } from 'bunqueue/client';",
      "import { Engine } from 'bunqueue/workflow';",
      "import { QueueManager } from 'bunqueue/queue';",
      "import { AgentJournal, consumeAgentTurn, runAgentEffect, mapClaudeMessages } from 'bunqueue/agents';",
      "console.log([defineConfig, Queue, Worker, Engine, QueueManager, AgentJournal, consumeAgentTurn, runAgentEffect, mapClaudeMessages].map(value => typeof value).join(' '));",
    ].join('\n');

    expect(run([process.execPath, '-e', probe], consumer)).toBe(
      'function function function function function function function function function'
    );

    // Executable bin entrypoints must retain shebangs, import.meta.main routing,
    // and exact package.json version reporting from the unpacked tarball.
    expect(
      run([process.execPath, join(packageRoot, 'dist/cli/index.js'), '--version'], consumer)
    ).toContain(manifest.version);
    expect(
      run([process.execPath, join(packageRoot, 'dist/main.js'), '--version'], consumer)
    ).toContain(manifest.version);

    const typeProbe = join(consumer, 'group-types.ts');
    writeFileSync(
      typeProbe,
      [
        "import type { BunqueueConfig } from 'bunqueue';",
        "import type { GroupJobOptions, GroupWorkerOptions } from 'bunqueue/client';",
        "import type { QueueManager } from 'bunqueue/queue';",
        "import type { Engine, Workflow } from 'bunqueue/workflow';",
        "import type { AgentRunIdentity, AgentTurnOptions } from 'bunqueue/agents';",
        'const cfg: BunqueueConfig = { server: { tcpPort: 6789 } };',
        "const job: GroupJobOptions = { id: 'tenant-a' };",
        'const worker: GroupWorkerOptions = { concurrency: 2, limit: { max: 10, duration: 1000 } };',
        'const managerRef: QueueManager | null = null;',
        'const engineRef: Engine | null = null;',
        'const workflowRef: Workflow | null = null;',
        "const identity: AgentRunIdentity = { executionId: 'run-a', stepId: 'step-a' };",
        'const turn: AgentTurnOptions<{ ok: boolean }> = { schema: { parse: () => ({ ok: true }) } };',
        '// @ts-expect-error A journal identity requires both execution and step IDs.',
        "const incomplete: AgentRunIdentity = { executionId: 'run-a' };",
        '// @ts-expect-error The schema must produce the declared output type.',
        "const invalid: AgentTurnOptions<boolean> = { schema: { parse: () => 'wrong' } };",
        'void [cfg, job, worker, managerRef, engineRef, workflowRef, identity, turn, incomplete, invalid];',
      ].join('\n')
    );
    run(
      [
        process.execPath,
        join(root, 'node_modules/.bin/tsc'),
        '--noEmit',
        '--strict',
        '--skipLibCheck',
        '--target',
        'ESNext',
        '--module',
        'ESNext',
        '--moduleResolution',
        'bundler',
        typeProbe,
      ],
      consumer
    );

    // Bun can supply a `node` fallback executable. Check the actual runtime
    // before asserting the packed Node guard; probe errors must still fail.
    const node = Bun.which('node');
    if (node) {
      const runtime = attempt([node, '-p', 'Boolean(process.versions.bun)'], consumer);
      expect(runtime.code).toBe(0);
      expect(['true', 'false']).toContain(runtime.output);
      if (runtime.output === 'false') {
        const guard = attempt([node, '-e', "import('bunqueue/agents');"], consumer);
        expect(guard.code).toBe(1);
        expect(guard.output).toContain('bunqueue is Bun-only and requires the Bun runtime');

        // Also prove the #93 defense-in-depth guard inside dist/client/index.js
        // and dist/client/workflow/index.js runs BEFORE any top-level Bun.* read.
        const directGuardScript = [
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
          'for (const rel of ["dist/client/index.js", "dist/client/workflow/index.js"]) {',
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
        const directGuard = attempt(
          [node, '--input-type=module', '-e', directGuardScript, packageRoot],
          consumer
        );
        expect(directGuard).toEqual({ code: 0, output: '' });
      }
    }

    // `./mcp` is the one entrypoint with an optional peer. A consumer without
    // `@modelcontextprotocol/sdk` must get the actionable install message rather
    // than a module-resolution stack trace, so lock that contract here — the
    // published package is what users actually hit this on.
    // `src/mcp/index.ts` exits deterministically with 1, so assert exactly that:
    // `not.toBe(0)` would also accept a null exit code from a signal-killed
    // process and quietly green-light a future crash.
    const mcp = attempt([process.execPath, '-e', "await import('bunqueue/mcp');"], consumer);
    expect(mcp.code).toBe(1);
    expect(mcp.output).toContain('@modelcontextprotocol/sdk');
    expect(mcp.output).toContain('bun add @modelcontextprotocol/sdk');
  }, 60_000);
});
