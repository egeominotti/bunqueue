import { existsSync, mkdirSync, readFileSync, rmSync } from 'node:fs';
import { join } from 'node:path';
import type { BrokerProcessManager } from '../sdk-certify/broker-process';
import { buildWorkerEnv, runProcess, type ActiveChild } from '../sdk-certify/orchestrator-helpers';
import { round2, type RuntimeProfileOutput } from './types';

function unpackTarballIntoWorkers(tarballPath: string, workersDir: string): void {
  const pkgDir = join(workersDir, 'node_modules', 'bunqueue-client');
  rmSync(pkgDir, { recursive: true, force: true });
  mkdirSync(pkgDir, { recursive: true });
  const res = Bun.spawnSync(['tar', '-xzf', tarballPath, '-C', pkgDir, '--strip-components=1'], {
    cwd: workersDir,
    stdin: 'ignore',
    stdout: 'pipe',
    stderr: 'pipe',
  });
  if (res.exitCode !== 0) {
    const detail = res.stderr.toString().trim() || res.stdout.toString().trim();
    throw new Error(`Failed to unpack bunqueue-client into workers dir: ${detail}`);
  }
}

export async function runWorkersProfileProbe(opts: {
  repoRoot: string;
  tarballPath: string;
  bunBin: string;
  nodeBin: string;
  brokers: BrokerProcessManager;
  outPath: string;
  activeChildren: Set<ActiveChild>;
}): Promise<RuntimeProfileOutput> {
  const workersDir = join(opts.repoRoot, 'sdk', 'typescript', 'tests', 'workers');
  const driverPath = join(opts.repoRoot, 'scripts', 'sdk-profile', 'workers-driver.mjs');
  const started = performance.now();

  if (!existsSync(join(workersDir, 'node_modules', 'wrangler'))) {
    const install = Bun.spawnSync(
      [opts.bunBin, 'install', '--frozen-lockfile', '--ignore-scripts'],
      { cwd: workersDir, stdin: 'ignore', stdout: 'pipe', stderr: 'pipe' }
    );
    if (install.exitCode !== 0) {
      return {
        runtime: 'workers',
        runtimeVersion: 'workerd (unavailable)',
        platform: `${process.platform}-${process.arch}`,
        workloads: [],
        leakProof: null,
        errors: [`wrangler install failed: ${install.stderr.toString().trim()}`],
        wallMs: round2(performance.now() - started),
      };
    }
  }

  unpackTarballIntoWorkers(opts.tarballPath, workersDir);

  const authToken = 'workers-secret';
  const mainBroker = await opts.brokers.startBroker();
  const authBroker = await opts.brokers.startBroker({ authTokens: [authToken] });

  try {
    const res = await runProcess(
      [
        opts.nodeBin,
        driverPath,
        '--workers-dir',
        workersDir,
        '--host',
        mainBroker.host,
        '--port',
        String(mainBroker.port),
        '--auth-port',
        String(authBroker.port),
        '--auth-token',
        authToken,
        '--out',
        opts.outPath,
      ],
      workersDir,
      buildWorkerEnv(opts.bunBin, { CLOUDFLARE_CF_FETCH_ENABLED: 'false' }),
      opts.activeChildren
    );

    if (!existsSync(opts.outPath)) {
      return {
        runtime: 'workers',
        runtimeVersion: 'workerd',
        platform: `${process.platform}-${process.arch}`,
        workloads: [],
        leakProof: null,
        errors: [`workers probe missing output (exit ${res.exitCode}): ${res.stderrTail}`],
        wallMs: round2(performance.now() - started),
      };
    }

    let parsed: RuntimeProfileOutput;
    try {
      parsed = JSON.parse(readFileSync(opts.outPath, 'utf8')) as RuntimeProfileOutput;
    } catch (error) {
      const detail = error instanceof Error ? error.message : String(error);
      return {
        runtime: 'workers',
        runtimeVersion: 'workerd',
        platform: `${process.platform}-${process.arch}`,
        workloads: [],
        leakProof: null,
        errors: [`Invalid workers probe JSON (exit ${res.exitCode}): ${detail}`],
        wallMs: round2(performance.now() - started),
      };
    }
    if (!Array.isArray(parsed.errors)) parsed.errors = [];
    if (res.exitCode !== 0 && parsed.errors.length === 0) {
      parsed.errors.push(`workers probe exited ${res.exitCode}: ${res.stderrTail}`);
    }
    return parsed;
  } finally {
    await authBroker.stop().catch(() => {});
    await mainBroker.stop().catch(() => {});
  }
}
