import { existsSync, readdirSync } from 'node:fs';
import { join, resolve } from 'node:path';
import { ALL_PROFILE_RUNTIMES, type ProfileRuntime } from './types';

export interface ProfileCliOptions {
  runtimes: ProfileRuntime[];
  nodeBin: string;
  outDir: string;
  runId: string;
  baselinePath?: string;
  skipBuild: boolean;
  skipLeakProof: boolean;
}

const VALID_RUNTIMES = new Set<string>(ALL_PROFILE_RUNTIMES);

export function parseProfileCliArgs(argv: readonly string[], repoRoot: string): ProfileCliOptions {
  const runId = new Date().toISOString().replaceAll(':', '-');
  let runtimesRaw = 'bun-tcp,bun-embedded,node-tcp,workers';
  let nodeBin = 'node';
  let outDir = join(repoRoot, 'artifacts', 'sdk-profile', runId);
  let baselinePath: string | undefined;
  let skipBuild = false;
  let skipLeakProof = false;

  for (let i = 0; i < argv.length; i++) {
    const arg = argv[i];
    if (arg === '--skip-build') skipBuild = true;
    else if (arg === '--skip-leak-proof') skipLeakProof = true;
    else if (arg === '--runtimes' && i + 1 < argv.length) runtimesRaw = argv[++i];
    else if (arg === '--node-bin' && i + 1 < argv.length) nodeBin = argv[++i];
    else if (arg === '--out-dir' && i + 1 < argv.length) outDir = resolve(argv[++i]);
    else if (arg === '--baseline' && i + 1 < argv.length) baselinePath = resolve(argv[++i]);
    else throw new Error(`Unknown or incomplete flag: ${arg}`);
  }

  const runtimes: ProfileRuntime[] = [];
  for (const raw of runtimesRaw.split(',').map((s) => s.trim())) {
    if (!raw) continue;
    if (!VALID_RUNTIMES.has(raw)) {
      throw new Error(`Invalid runtime "${raw}". Valid: ${ALL_PROFILE_RUNTIMES.join(', ')}`);
    }
    const rt = raw as ProfileRuntime;
    if (!runtimes.includes(rt)) runtimes.push(rt);
  }
  if (runtimes.length === 0) throw new Error('At least one runtime must be specified');
  return { runtimes, nodeBin, outDir, runId, baselinePath, skipBuild, skipLeakProof };
}

export function buildProfileRuntimeCommand(
  runtime: Exclude<ProfileRuntime, 'workers'>,
  cli: ProfileCliOptions,
  bunBin: string,
  runnerPath: string,
  runnerArgs: string[]
): string[] {
  const cpuName = `${runtime}.cpuprofile`;
  const heapName = `${runtime}.heapprofile`;
  if (runtime === 'node-tcp') {
    return [
      cli.nodeBin,
      '--expose-gc',
      '--cpu-prof',
      '--cpu-prof-dir',
      cli.outDir,
      '--cpu-prof-name',
      cpuName,
      '--heap-prof',
      '--heap-prof-dir',
      cli.outDir,
      '--heap-prof-name',
      heapName,
      runnerPath,
      ...runnerArgs,
    ];
  }
  if (runtime === 'deno-tcp') {
    return [
      'deno',
      'run',
      '-A',
      '--node-modules-dir=manual',
      '--v8-flags=--expose-gc',
      runnerPath,
      '--inspector-prof-dir',
      cli.outDir,
      ...runnerArgs,
    ];
  }
  return [
    bunBin,
    '--cpu-prof',
    '--cpu-prof-dir',
    cli.outDir,
    '--cpu-prof-name',
    cpuName,
    '--heap-prof',
    '--heap-prof-dir',
    cli.outDir,
    '--heap-prof-name',
    heapName,
    runnerPath,
    ...runnerArgs,
  ];
}

export function findProfileFile(
  dir: string,
  preferredName: string,
  beforeSet: Set<string>,
  ext: string
): string | null {
  const exact = join(dir, preferredName);
  if (!beforeSet.has(preferredName) && existsSync(exact)) return exact;
  if (!existsSync(dir)) return null;
  const created = readdirSync(dir)
    .filter((f) => f.endsWith(ext) && !beforeSet.has(f))
    .sort();
  return created.length > 0 ? join(dir, created[created.length - 1]) : null;
}
