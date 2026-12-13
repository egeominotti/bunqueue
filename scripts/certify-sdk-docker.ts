#!/usr/bin/env bun
import { existsSync, mkdirSync } from 'node:fs';
import { dirname, join, resolve } from 'node:path';
import { fileURLToPath } from 'node:url';
import { cleanupSdkResources } from './sdk-sandbox-cleanup';
import {
  startSdkPostgresInfrastructure,
  type SdkPostgresInfrastructure,
} from './sdk-sandbox-postgres';

interface DockerCliOptions {
  runtimes: string;
  outDir: string;
  skipBuild: boolean;
  skipNode20: boolean;
  skipChaos: boolean;
}

const ROOT = resolve(dirname(fileURLToPath(import.meta.url)), '..');
const IMAGE = 'bunqueue-sdk-test:typescript';
const MEMORY = Bun.env.BUNQUEUE_SDK_CERTIFY_MEMORY ?? '4g';
const CPUS = Bun.env.BUNQUEUE_SDK_CERTIFY_CPUS;

function parseArgs(argv: readonly string[]): DockerCliOptions {
  const runId = new Date().toISOString().replaceAll(':', '-');
  let runtimes = 'bun-embedded,bun-tcp,node-tcp,deno-tcp,postgres-tcp,workers-tcp';
  let outDir = join(ROOT, 'artifacts', 'sdk-certify', runId);
  let skipBuild = false;
  let skipNode20 = false;
  let skipChaos = false;
  for (let i = 0; i < argv.length; i++) {
    const arg = argv[i];
    if (arg === '--skip-build') skipBuild = true;
    else if (arg === '--skip-node20') skipNode20 = true;
    else if (arg === '--skip-chaos') skipChaos = true;
    else if (arg === '--runtimes' && i + 1 < argv.length) runtimes = argv[++i];
    else if (arg === '--out-dir' && i + 1 < argv.length) outDir = resolve(argv[++i]);
    else throw new Error(`Unknown or incomplete flag: ${arg}`);
  }
  return { runtimes, outDir, skipBuild, skipNode20, skipChaos };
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

function buildContainerScript(opts: DockerCliOptions, runNode20: boolean): string {
  const chaosFlag = opts.skipChaos ? ' --skip-chaos' : '';
  const lines = [
    'set -u',
    'rm -rf /workspace/.cert-out && mkdir -p /workspace/.cert-out',
    `bun scripts/certify-sdk-client.ts --runtimes ${shellQuote(opts.runtimes)} --postgres-url "$BUNQUEUE_POSTGRES_URL" --out-dir /workspace/.cert-out${chaosFlag}`,
    'rc1=$?',
    'rc2=0',
  ];
  if (runNode20) {
    lines.push(
      'echo ""',
      'echo "=== Certifying node-tcp (Node 20) ==="',
      `bun scripts/certify-sdk-client.ts --runtimes node-tcp --node-bin node20 --skip-build --out-dir /workspace/.cert-out/node20${chaosFlag}`,
      'rc2=$?'
    );
  }
  lines.push('if [ "$rc1" -ne 0 ] || [ "$rc2" -ne 0 ]; then exit 1; fi');
  return lines.join('\n');
}

function buildRunArgs(
  container: string,
  postgres: SdkPostgresInfrastructure,
  script: string
): string[] {
  const envFlags = [
    'CI=1',
    'TZ=UTC',
    'TMPDIR=/tmp',
    'WRANGLER_SEND_METRICS=false',
    'CLOUDFLARE_CF_FETCH_ENABLED=false',
    `BUNQUEUE_POSTGRES_URL=${postgres.url}`,
  ].flatMap((entry) => ['--env', entry]);
  return [
    'docker',
    'run',
    '--name',
    container,
    '--init',
    '--network',
    postgres.network,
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
  if (!dockerAvailable()) process.exit(1);

  const runNode20 =
    opts.runtimes
      .split(',')
      .map((s) => s.trim())
      .includes('node-tcp') && !opts.skipNode20;
  const activeContainers = new Set<string>();
  let activeProc: ReturnType<typeof Bun.spawn> | null = null;
  let pgStartup: Promise<SdkPostgresInfrastructure> | null = null;
  let postgres: SdkPostgresInfrastructure | null = null;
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
    const pg = postgres;
    postgres = null;
    cleanupSdkResources(activeContainers, pg, ROOT);
  };

  const handleSignal = (signal: string, code: number): void => {
    void (async () => {
      if (pgStartup && !postgres) {
        try {
          postgres = await Promise.race([
            pgStartup,
            new Promise<null>((r) => {
              const t = setTimeout(() => r(null), 5_000);
              t.unref?.();
            }),
          ]);
        } catch {
          // Startup already cleaned up its own resources.
        }
      }
      try {
        cleanup();
      } catch (error) {
        console.error(`${signal} cleanup failed:`, error);
        process.exit(1);
      }
      process.exit(code);
    })();
  };
  process.once('SIGINT', () => handleSignal('SIGINT', 130));
  process.once('SIGTERM', () => handleSignal('SIGTERM', 143));

  const imageExists = dockerSync(['image', 'inspect', IMAGE]).exitCode === 0;
  if (!opts.skipBuild || !imageExists) {
    console.log(`Building ${IMAGE}...`);
    const buildCmd = [
      'docker',
      'build',
      '--file',
      'Dockerfile.sdk-test',
      '--target',
      'typescript-sdk',
      '--tag',
      IMAGE,
      '.',
    ];
    const buildCode = await runStreaming(buildCmd);
    if (buildCode !== 0) process.exit(buildCode);
  }

  const container = `bunqueue-sdk-certify-${process.pid}`.slice(0, 63);
  try {
    pgStartup = startSdkPostgresInfrastructure(ROOT);
    postgres = await pgStartup;
    pgStartup = null;
    activeContainers.add(container);

    const exitCode = await runStreaming(
      buildRunArgs(container, postgres, buildContainerScript(opts, runNode20))
    );
    mkdirSync(opts.outDir, { recursive: true });
    const copied = dockerSync(['cp', `${container}:/workspace/.cert-out/.`, opts.outDir]);
    if (copied.exitCode !== 0) {
      console.error(
        `Failed to copy artifacts from ${container}: ${copied.stderr?.toString().trim() ?? ''}`
      );
      process.exitCode = 1;
      return;
    }
    const expected = [
      join(opts.outDir, 'certification-matrix.md'),
      join(opts.outDir, 'certification-matrix.json'),
      ...(runNode20
        ? [
            join(opts.outDir, 'node20', 'certification-matrix.md'),
            join(opts.outDir, 'node20', 'certification-matrix.json'),
          ]
        : []),
    ];
    const missing = expected.filter((artifact) => !existsSync(artifact));
    if (missing.length > 0) {
      console.error(`Certification matrix artifacts missing:\n${missing.join('\n')}`);
      process.exitCode = 1;
      return;
    }
    console.log(`\nHost artifacts copied to ${opts.outDir}`);
    if (exitCode !== 0) process.exitCode = exitCode;
  } finally {
    cleanup();
  }
}

await main();
