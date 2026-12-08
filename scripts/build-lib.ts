import { chmodSync, existsSync, mkdirSync, readFileSync, rmSync, writeFileSync } from 'node:fs';
import { createRequire } from 'node:module';
import { dirname, join, relative, resolve, sep } from 'node:path';
import { pruneUnreachableDeclarations } from './lib/pruneDts';
import { acquireLock, syncStageIntoOutDir, walkFiles } from './lib/syncDist';

export interface BuildLibOptions {
  rootDir?: string;
  noCheck?: boolean;
  outDir?: string;
}

export interface BuildLibSummary {
  jsFiles: number;
  dtsFiles: number;
  removedDtsFiles: number;
}

const BUN_ENTRYPOINTS = [
  'src/main.ts',
  'src/client/index.ts',
  'src/application/queueManager.ts',
  'src/mcp/index.ts',
  'src/client/workflow/index.ts',
  'src/agents/index.ts',
  'src/cli/index.ts',
] as const;

const REQUIRED_JS_OUTPUTS = [
  'main.js',
  'client/index.js',
  'application/queueManager.js',
  'mcp/index.js',
  'client/workflow/index.js',
  'agents/index.js',
  'cli/index.js',
  'bun-only.js',
  'require-bun.js',
] as const;

const REQUIRE_BUN_GUARDED_OUTPUTS = ['client/index.js', 'client/workflow/index.js'] as const;
const BIN_JS_OUTPUTS = new Set<string>(['main.js', 'cli/index.js', 'mcp/index.js']);

function toPosix(relPath: string): string {
  return relPath.split(sep).join('/');
}

interface PackageManifest {
  exports?: Record<string, string | { types?: string }>;
  dependencies?: Record<string, string>;
  peerDependencies?: Record<string, string>;
}

function readPackageManifest(rootDir: string): PackageManifest {
  return JSON.parse(readFileSync(join(rootDir, 'package.json'), 'utf8')) as PackageManifest;
}

function readPublicDeclarationEntries(pkg: PackageManifest): string[] {
  const entries: string[] = [];
  for (const target of Object.values(pkg.exports ?? {})) {
    if (typeof target === 'object' && target !== null && typeof target.types === 'string') {
      const prefix = './dist/';
      if (!target.types.startsWith(prefix)) {
        throw new Error(`Unsupported package.json export types path: ${target.types}`);
      }
      entries.push(target.types.slice(prefix.length));
    }
  }
  if (entries.length === 0) {
    throw new Error('No public declaration entrypoints found in package.json exports');
  }
  return entries.sort();
}

function readExternalPackages(pkg: PackageManifest): string[] {
  const externals = new Set<string>(['zod']);
  for (const name of Object.keys(pkg.dependencies ?? {})) externals.add(name);
  for (const name of Object.keys(pkg.peerDependencies ?? {})) externals.add(name);
  return Array.from(externals).sort();
}

function runTscDeclarations(rootDir: string, stageDir: string, noCheck: boolean): void {
  const req = createRequire(join(rootDir, 'package.json'));
  const tscBin = req.resolve('typescript/bin/tsc');
  const args = [
    process.execPath,
    tscBin,
    '-p',
    join(rootDir, 'tsconfig.build.json'),
    '--emitDeclarationOnly',
    '--outDir',
    stageDir,
  ];
  if (noCheck) args.push('--noCheck');

  const result = Bun.spawnSync(args, { cwd: rootDir, stdout: 'pipe', stderr: 'pipe' });
  if (result.exitCode !== 0) {
    const output = `${result.stdout.toString()}${result.stderr.toString()}`.trim();
    throw new Error(`tsc declaration emit failed with exit ${result.exitCode}:\n${output}`);
  }
}

async function bundleStandaloneModule(
  srcRoot: string,
  entryAbs: string,
  stageDir: string,
  label: string
): Promise<void> {
  const result = await Bun.build({
    entrypoints: [entryAbs],
    root: srcRoot,
    outdir: stageDir,
    target: 'node',
    format: 'esm',
    splitting: false,
    minify: { whitespace: true, syntax: true, identifiers: false },
  });
  if (!result.success) {
    const details = result.logs.map((log) => log.message).join('\n');
    throw new Error(`Bun.build (${label}) failed:\n${details}`);
  }
}

async function bundleJavaScript(
  rootDir: string,
  stageDir: string,
  externals: string[]
): Promise<void> {
  const srcRoot = join(rootDir, 'src');
  const requireBunAbs = resolve(srcRoot, 'require-bun.ts');

  const externalizeRequireBun: Bun.BunPlugin = {
    name: 'externalize-require-bun',
    setup(build) {
      build.onResolve({ filter: /require-bun(\.ts|\.js)?$/ }, (args) => {
        if (!args.importer) return undefined;
        const raw = resolve(dirname(args.importer), args.path.replace(/\.js$/, '.ts'));
        const candidate = raw.endsWith('.ts') ? raw : `${raw}.ts`;
        if (candidate !== requireBunAbs) return undefined;
        const rel = toPosix(relative(dirname(args.importer), requireBunAbs)).replace(
          /\.ts$/,
          '.js'
        );
        return { path: rel.startsWith('.') ? rel : `./${rel}`, external: true };
      });
    },
  };

  const bunBuild = await Bun.build({
    entrypoints: BUN_ENTRYPOINTS.map((entry) => join(rootDir, entry)),
    root: srcRoot,
    outdir: stageDir,
    target: 'bun',
    format: 'esm',
    splitting: true,
    minify: { whitespace: true, syntax: true, identifiers: false },
    external: externals,
    plugins: [externalizeRequireBun],
  });
  if (!bunBuild.success) {
    const details = bunBuild.logs.map((log) => log.message).join('\n');
    throw new Error(`Bun.build (bun entrypoints) failed:\n${details}`);
  }

  await bundleStandaloneModule(srcRoot, join(srcRoot, 'bun-only.ts'), stageDir, 'bun-only stub');
  await bundleStandaloneModule(srcRoot, requireBunAbs, stageDir, 'require-bun guard');
  hoistRequireBunFirst(stageDir);
}

function hoistRequireBunFirst(stageDir: string): void {
  const requireBunAbs = join(stageDir, 'require-bun.js');
  for (const guarded of REQUIRE_BUN_GUARDED_OUTPUTS) {
    const entryAbs = join(stageDir, guarded);
    const rel = toPosix(relative(dirname(entryAbs), requireBunAbs));
    const specifier = rel.startsWith('.') ? rel : `./${rel}`;
    const escaped = specifier.replace(/[.*+?^${}()|[\]\\]/g, '\\$&');
    const bareImportRe = new RegExp(`import\\s*["']${escaped}["']\\s*;?`, 'g');
    const source = readFileSync(entryAbs, 'utf8');
    if (!bareImportRe.test(source)) {
      throw new Error(`Expected ${guarded} to import ${specifier}`);
    }
    const stripped = source.replace(bareImportRe, '');
    const withGuardFirst = stripped.startsWith('// @bun\n')
      ? `// @bun\nimport"${specifier}";${stripped.slice('// @bun\n'.length)}`
      : `import"${specifier}";\n${stripped}`;
    writeFileSync(entryAbs, withGuardFirst, 'utf8');
  }
}

function verifyStage(stageDir: string, publicDtsEntries: readonly string[]): void {
  const transpiler = new Bun.Transpiler({ loader: 'js' });
  for (const rel of REQUIRED_JS_OUTPUTS) {
    if (!existsSync(join(stageDir, rel))) {
      throw new Error(`Missing expected JS entrypoint in staged build: ${rel}`);
    }
  }
  for (const rel of publicDtsEntries) {
    if (!existsSync(join(stageDir, rel))) {
      throw new Error(`Missing expected declaration entrypoint in staged build: ${rel}`);
    }
  }
  for (const bin of BIN_JS_OUTPUTS) {
    const abs = join(stageDir, bin);
    const firstLine = readFileSync(abs, 'utf8').split(/\r?\n/)[0];
    if (firstLine !== '#!/usr/bin/env bun') {
      throw new Error(`Missing #!/usr/bin/env bun shebang in ${bin}`);
    }
    chmodSync(abs, 0o755);
  }
  const stub = readFileSync(join(stageDir, 'bun-only.js'), 'utf8');
  if (transpiler.scanImports(stub).length > 0) {
    throw new Error('dist/bun-only.js must remain standalone with zero imports');
  }

  const requireBunAbs = join(stageDir, 'require-bun.js');
  const requireBunSrc = readFileSync(requireBunAbs, 'utf8');
  if (
    transpiler.scanImports(requireBunSrc).length > 0 ||
    !requireBunSrc.includes('bunqueue is Bun-only')
  ) {
    throw new Error('dist/require-bun.js must remain a standalone zero-import Bun guard');
  }
  for (const guarded of REQUIRE_BUN_GUARDED_OUTPUTS) {
    const entryAbs = join(stageDir, guarded);
    const imports = transpiler.scanImports(readFileSync(entryAbs, 'utf8'));
    const firstTarget = imports[0] ? resolve(dirname(entryAbs), imports[0].path) : '';
    if (firstTarget !== requireBunAbs) {
      throw new Error(
        `Expected ${guarded} to import require-bun.js first, got: ${imports[0]?.path ?? 'none'}`
      );
    }
  }
}

export async function buildLib(options: BuildLibOptions = {}): Promise<BuildLibSummary> {
  const rootDir = resolve(options.rootDir ?? join(import.meta.dir, '..'));
  const outDir = resolve(options.outDir ?? join(rootDir, 'dist'));
  const noCheck = Boolean(options.noCheck);
  const pkg = readPackageManifest(rootDir);
  const publicDtsEntries = readPublicDeclarationEntries(pkg);
  const externals = readExternalPackages(pkg);

  mkdirSync(dirname(outDir), { recursive: true });
  const stageDir = `${outDir}.__stage__.${process.pid}.${Date.now()}.${Math.random().toString(36).slice(2, 8)}`;
  const lockDir = `${outDir}.__lock__`;

  try {
    mkdirSync(stageDir, { recursive: true });
    runTscDeclarations(rootDir, stageDir, noCheck);
    const pruned = pruneUnreachableDeclarations(stageDir, publicDtsEntries);
    await bundleJavaScript(rootDir, stageDir, externals);
    verifyStage(stageDir, publicDtsEntries);

    const stagedFiles: string[] = [];
    walkFiles(stageDir, stageDir, stagedFiles);

    const releaseLock = await acquireLock(lockDir);
    try {
      syncStageIntoOutDir(stageDir, outDir, stagedFiles, BIN_JS_OUTPUTS);
    } finally {
      releaseLock();
    }

    const jsFiles = stagedFiles.filter((file) => file.endsWith('.js')).length;
    return {
      jsFiles,
      dtsFiles: pruned.kept.length,
      removedDtsFiles: pruned.removed.length,
    };
  } finally {
    rmSync(stageDir, { recursive: true, force: true });
  }
}

if (import.meta.main) {
  const noCheck = process.argv.includes('--noCheck');
  const summary = await buildLib({ noCheck });
  console.log(
    `Built library dist/: ${summary.jsFiles} JS files, ${summary.dtsFiles} .d.ts files (pruned ${summary.removedDtsFiles} internal .d.ts).`
  );
}
