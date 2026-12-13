#!/usr/bin/env bun
import { existsSync, mkdirSync, readFileSync } from 'node:fs';
import { dirname, join, resolve } from 'node:path';
import { fileURLToPath } from 'node:url';
import { loadBaselineSummary, writeProfileReport } from './sdk-profile/report';
import type { ProfileSummaryJson } from './sdk-profile/types';
import { cleanupSdkResources } from './sdk-sandbox-cleanup';

interface DockerProfileOptions {
  runtimes: string;
  outDir: string;
  baselinePath?: string;
  skipBuild: boolean;
}

const ROOT = resolve(dirname(fileURLToPath(import.meta.url)), '..');
const IMAGE = 'bunqueue-sdk-test:typescript';
const MEMORY = Bun.env.BUNQUEUE_SDK_PROFILE_MEMORY ?? '4g';
const CPUS = Bun.env.BUNQUEUE_SDK_PROFILE_CPUS;

function parseArgs(argv: readonly string[]): DockerProfileOptions {
  const runId = `docker-${new Date().toISOString().replaceAll(':', '-')}`;
  let runtimes = 'bun-tcp,bun-embedded,node-tcp,deno-tcp';
  let outDir = join(ROOT, 'artifacts', 'sdk-profile', runId);
  let baselinePath: string | undefined;
  let skipBuild = false;

  for (let i = 0; i < argv.length; i++) {
    const arg = argv[i];
    if (arg === '--skip-build') skipBuild = true;
    else if (arg === '--runtimes' && i + 1 < argv.length) runtimes = argv[++i];
    else if (arg === '--out-dir' && i + 1 < argv.length) outDir = resolve(argv[++i]);
    else if (arg === '--baseline' && i + 1 < argv.length) baselinePath = resolve(argv[++i]);
    else throw new Error(`Unknown or incomplete flag: ${arg}`);
  }
  return { runtimes, outDir, baselinePath, skipBuild };
}

function dockerSync(args: string[]): ReturnType<typeof Bun.spawnSync> {
  return Bun.spawnSync(['docker', ...args], {
    cwd: ROOT,
    stdin: 'ignore',
    stdout: 'pipe',
    stderr: 'pipe',
  });
}

function dockerAvailable(): boolean {
  const res = dockerSync(['info', '--format', '{{.ServerVersion}}']);
  if (res.exitCode === 0) return true;
  const detail = res.stderr?.toString().trim() || res.stdout?.toString().trim() || '';
  console.error(`Docker daemon is unavailable${detail ? `: ${detail}` : ''}`);
  return false;
}

const shellQuote = (v: string): string => `'${v.replaceAll("'", "'\\''")}'`;

function buildContainerScript(opts: DockerProfileOptions): string {
  return [
    'set -euo pipefail',
    'rm -rf /workspace/.prof-out && mkdir -p /workspace/.prof-out',
    'if [ ! -f /workspace/sdk/typescript/dist/index.js ]; then (cd /workspace/sdk/typescript && bun run build); fi',
    `bun scripts/profile-sdk-client.ts --runtimes ${shellQuote(opts.runtimes)} --skip-build --out-dir /workspace/.prof-out`,
  ].join('\n');
}

function buildRunArgs(container: string, script: string): string[] {
  const envFlags = ['CI=1', 'TZ=UTC', 'TMPDIR=/tmp'].flatMap((entry) => ['--env', entry]);
  return [
    'docker',
    'run',
    '--name',
    container,
    '--init',
    '--cap-drop',
    'ALL',
    '--security-opt',
    'no-new-privileges:true',
    '--pids-limit',
    '2048',
    '--memory',
    MEMORY,
    ...(CPUS ? ['--cpus', CPUS] : []),
    '--stop-timeout',
    '10',
    '--tmpfs',
    '/tmp:rw,nosuid,nodev,exec,size=4g',
    ...envFlags,
    IMAGE,
    'bash',
    '-c',
    script,
  ];
}

async function main(): Promise<void> {
  const opts = parseArgs(process.argv.slice(2));
  const baseline = opts.baselinePath ? loadBaselineSummary(opts.baselinePath) : undefined;
  if (!dockerAvailable()) process.exit(1);

  const activeContainers = new Set<string>();
  let activeProc: ReturnType<typeof Bun.spawn> | null = null;
  let cleanedUp = false;

  const runStreaming = async (command: string[]): Promise<number> => {
    const proc = Bun.spawn(command, {
      cwd: ROOT,
      stdin: 'ignore',
      stdout: 'inherit',
      stderr: 'inherit',
    });
    activeProc = proc;
    try {
      return await proc.exited;
    } finally {
      if (activeProc === proc) activeProc = null;
    }
  };

  const cleanup = (): void => {
    if (cleanedUp) return;
    cleanedUp = true;
    try {
      activeProc?.kill('SIGTERM');
    } catch {
      // Process already exited.
    }
    cleanupSdkResources(activeContainers, null, ROOT);
  };

  const handleSignal = (code: number): void => {
    try {
      cleanup();
    } finally {
      process.exit(code);
    }
  };
  process.once('SIGINT', () => handleSignal(130));
  process.once('SIGTERM', () => handleSignal(143));

  const imageExists = dockerSync(['image', 'inspect', IMAGE]).exitCode === 0;
  if (!opts.skipBuild || !imageExists) {
    console.log(`Building ${IMAGE}...`);
    const buildCode = await runStreaming([
      'docker',
      'build',
      '--file',
      'Dockerfile.sdk-test',
      '--target',
      'typescript-sdk',
      '--tag',
      IMAGE,
      '.',
    ]);
    if (buildCode !== 0) process.exit(buildCode);
  }

  const container = `bunqueue-sdk-profile-${process.pid}`.slice(0, 63);
  try {
    activeContainers.add(container);
    const exitCode = await runStreaming(buildRunArgs(container, buildContainerScript(opts)));
    mkdirSync(opts.outDir, { recursive: true });
    const copied = dockerSync(['cp', `${container}:/workspace/.prof-out/.`, opts.outDir]);
    if (copied.exitCode !== 0) {
      console.error(
        `Failed to copy profile artifacts from ${container}: ${copied.stderr?.toString().trim() ?? ''}`
      );
      process.exitCode = 1;
      return;
    }
    const mdPath = join(opts.outDir, 'summary.md');
    const jsonPath = join(opts.outDir, 'summary.json');
    if (!existsSync(mdPath) || !existsSync(jsonPath)) {
      console.error(`Missing profile summary artifacts in ${opts.outDir}`);
      process.exitCode = 1;
      return;
    }
    if (baseline) {
      const summary = JSON.parse(readFileSync(jsonPath, 'utf8')) as ProfileSummaryJson;
      writeProfileReport(opts.outDir, summary, baseline, opts.baselinePath);
    }
    console.log(`\nHost profile artifacts copied to ${opts.outDir}`);
    if (exitCode !== 0) process.exitCode = exitCode;
  } finally {
    cleanup();
  }
}

await main();
