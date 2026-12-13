import {
  copyFileSync,
  existsSync,
  mkdirSync,
  mkdtempSync,
  readdirSync,
  readFileSync,
  rmSync,
  unlinkSync,
  writeFileSync,
} from 'node:fs';
import { tmpdir } from 'node:os';
import { dirname, join, resolve } from 'node:path';
import { fileURLToPath } from 'node:url';

export interface PackConsumerOptions {
  repoRoot?: string;
  skipBuild?: boolean;
  entryPath?: string;
  outFilename?: string;
}

export interface PackedConsumer {
  readonly packDir: string;
  readonly tarballPath: string;
  readonly consumerDir: string;
  readonly packageDir: string;
  readonly declarationEntryPath: string;
  readonly workerPath: string;
  readonly sandboxProcessorPath: string;
  readonly cjsVerified: boolean;
  cleanup(): void;
}

function runChecked(command: string[], cwd: string, label: string): string {
  const result = Bun.spawnSync(command, {
    cwd,
    stdin: 'ignore',
    stdout: 'pipe',
    stderr: 'pipe',
  });
  const stdout = result.stdout.toString();
  const stderr = result.stderr.toString();
  if (result.exitCode !== 0) {
    const detail = (stderr.trim() || stdout.trim()).slice(0, 2000);
    throw new Error(`${label} failed (exit ${result.exitCode}): ${detail}`);
  }
  return stdout;
}

function formatBuildLogs(logs: readonly { level?: string; message?: string }[]): string {
  return logs.map((entry) => entry.message ?? String(entry)).join('\n');
}

async function verifyCjsRebundle(consumerDir: string, packDir: string): Promise<void> {
  const probePath = join(consumerDir, '.cjs-probe.mjs');
  const outDir = join(packDir, 'cjs-out');
  writeFileSync(
    probePath,
    [
      "import * as sdk from 'bunqueue-client';",
      'export const verify = () =>',
      "  typeof sdk.Queue === 'function' &&",
      "  typeof sdk.Worker === 'function' &&",
      "  typeof sdk.BrokerAdmin === 'function' &&",
      "  typeof sdk.Connection === 'function';",
      '',
    ].join('\n'),
    'utf8'
  );
  try {
    const build = await Bun.build({
      entrypoints: [probePath],
      outdir: outDir,
      naming: 'bundle.cjs',
      format: 'cjs',
      target: 'node',
      throw: false,
    });
    const errors = build.logs.filter((entry) => entry.level === 'error');
    if (!build.success || errors.length > 0 || build.outputs.length === 0) {
      throw new Error(`CJS re-bundle verification failed:\n${formatBuildLogs(build.logs)}`);
    }
  } finally {
    if (existsSync(probePath)) unlinkSync(probePath);
  }
}

export async function bundleIntoConsumer(
  entryPath: string,
  consumerDir: string,
  outFilename: string
): Promise<string> {
  const build = await Bun.build({
    entrypoints: [entryPath],
    outdir: consumerDir,
    naming: outFilename,
    target: 'node',
    format: 'esm',
    external: ['bunqueue-client'],
    throw: false,
  });
  const errors = build.logs.filter((entry) => entry.level === 'error');
  if (!build.success || errors.length > 0) {
    throw new Error(`Bundling ${entryPath} failed:\n${formatBuildLogs(build.logs)}`);
  }
  const workerPath = join(consumerDir, outFilename);
  if (!existsSync(workerPath)) {
    throw new Error(`Expected bundled entry missing at ${workerPath}`);
  }
  const bundled = readFileSync(workerPath, 'utf8');
  if (/from\s+["']bun:/.test(bundled)) {
    throw new Error(`Bundled ${outFilename} leaked a bun:* import`);
  }
  if (!/from\s*["']bunqueue-client["']/.test(bundled)) {
    throw new Error(`Bundled ${outFilename} does not import external bunqueue-client`);
  }
  return workerPath;
}

export async function preparePackedConsumer(
  opts: PackConsumerOptions = {}
): Promise<PackedConsumer> {
  const defaultRoot = resolve(dirname(fileURLToPath(import.meta.url)), '../..');
  const repoRoot = resolve(opts.repoRoot ?? defaultRoot);
  const sdkDir = join(repoRoot, 'sdk', 'typescript');
  const bunBin = process.env.BUN_BIN ?? process.execPath;

  if (!opts.skipBuild) {
    runChecked([bunBin, 'run', 'build'], sdkDir, 'sdk/typescript build');
  }

  const packDir = mkdtempSync(join(tmpdir(), 'bq-cert-pack-'));
  const consumerDir = mkdtempSync(join(tmpdir(), 'bq-cert-consumer-'));
  let cleaned = false;
  const cleanup = (): void => {
    if (cleaned) return;
    cleaned = true;
    rmSync(packDir, { recursive: true, force: true });
    rmSync(consumerDir, { recursive: true, force: true });
  };

  try {
    runChecked(
      [bunBin, 'pm', 'pack', '--ignore-scripts', '--destination', packDir],
      sdkDir,
      'bun pm pack'
    );
    const tarballName = readdirSync(packDir).find(
      (name) => name.startsWith('bunqueue-client-') && name.endsWith('.tgz')
    );
    if (!tarballName) {
      throw new Error(`No bunqueue-client-*.tgz tarball produced in ${packDir}`);
    }
    const tarballPath = join(packDir, tarballName);
    const packageDir = join(consumerDir, 'node_modules', 'bunqueue-client');
    mkdirSync(packageDir, { recursive: true });
    runChecked(
      ['tar', '-xzf', tarballPath, '-C', packageDir, '--strip-components=1'],
      consumerDir,
      'tar extract bunqueue-client'
    );

    const declarationEntryPath = join(packageDir, 'dist', 'index.d.ts');
    for (const requiredFile of [
      join(packageDir, 'dist', 'index.js'),
      declarationEntryPath,
      join(packageDir, 'dist', 'embedded.js'),
    ]) {
      if (!existsSync(requiredFile)) {
        throw new Error(`Packed tarball missing required file: ${requiredFile}`);
      }
    }

    writeFileSync(
      join(consumerDir, 'package.json'),
      `${JSON.stringify({ name: 'cert-consumer', type: 'module' }, null, 2)}\n`,
      'utf8'
    );

    await verifyCjsRebundle(consumerDir, packDir);
    const entryPath =
      opts.entryPath ?? join(repoRoot, 'scripts', 'sdk-certify', 'runtime-worker.ts');
    const outFilename = opts.outFilename ?? 'cert-worker.mjs';
    const workerPath = await bundleIntoConsumer(entryPath, consumerDir, outFilename);

    const fixtureSource = join(repoRoot, 'test', 'core-e2e', 'fixtures', 'sandbox-processor.mjs');
    const sandboxProcessorPath = join(consumerDir, 'sandbox-processor.mjs');
    copyFileSync(fixtureSource, sandboxProcessorPath);

    return {
      packDir,
      tarballPath,
      consumerDir,
      packageDir,
      declarationEntryPath,
      workerPath,
      sandboxProcessorPath,
      cjsVerified: true,
      cleanup,
    };
  } catch (error) {
    cleanup();
    throw error;
  }
}
