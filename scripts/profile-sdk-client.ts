#!/usr/bin/env bun
import { existsSync, mkdirSync, mkdtempSync, readdirSync, readFileSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { basename, dirname, join, resolve } from 'node:path';
import { fileURLToPath } from 'node:url';
import { BrokerProcessManager } from './sdk-certify/broker-process';
import {
  buildWorkerEnv,
  runProcess,
  stopActiveChildren,
  type ActiveChild,
} from './sdk-certify/orchestrator-helpers';
import { preparePackedConsumer, type PackedConsumer } from './sdk-certify/pack-consumer';
import { scanForTestDoubles } from './sdk-certify/report';
import {
  buildProfileRuntimeCommand,
  findProfileFile,
  parseProfileCliArgs,
  type ProfileCliOptions,
} from './sdk-profile/cli-helpers';
import { parseCpuProfile } from './sdk-profile/cpuprofile-parse';
import { isProfileSummaryOk, loadBaselineSummary, writeProfileReport } from './sdk-profile/report';
import {
  formatError,
  round2,
  type ProfileRuntime,
  type ProfileSummaryJson,
  type RuntimeProfileOutput,
} from './sdk-profile/types';
import { runWorkersProfileProbe } from './sdk-profile/workers-probe';

const REPO_ROOT = resolve(dirname(fileURLToPath(import.meta.url)), '..');
const BUN_BIN = process.env.BUN_BIN ?? process.execPath;

async function executeRuntime(
  runtime: ProfileRuntime,
  cli: ProfileCliOptions,
  consumer: PackedConsumer,
  brokers: BrokerProcessManager,
  tempDir: string,
  activeChildren: Set<ActiveChild>
): Promise<RuntimeProfileOutput> {
  const outPath = join(tempDir, `${runtime}.json`);
  if (runtime === 'workers') {
    return runWorkersProfileProbe({
      repoRoot: REPO_ROOT,
      tarballPath: consumer.tarballPath,
      bunBin: BUN_BIN,
      nodeBin: cli.nodeBin,
      brokers,
      outPath,
      activeChildren,
    });
  }

  mkdirSync(cli.outDir, { recursive: true });
  rmSync(join(cli.outDir, `${runtime}.cpuprofile`), { force: true });
  rmSync(join(cli.outDir, `${runtime}.heapprofile`), { force: true });
  const filesBefore = new Set(readdirSync(cli.outDir));
  const started = performance.now();
  const baseArgs = [
    '--runtime',
    runtime,
    '--out',
    outPath,
    ...(cli.skipLeakProof ? ['--skip-leak-proof'] : []),
  ];

  const broker = runtime === 'bun-embedded' ? null : await brokers.startBroker();
  const embeddedDir = runtime === 'bun-embedded' ? mkdtempSync(join(tempDir, 'embed-')) : null;
  try {
    const runnerArgs = broker
      ? [...baseArgs, '--host', broker.host, '--port', String(broker.port)]
      : [...baseArgs, '--data-path', join(embeddedDir!, 'embedded.db')];
    const cmd = buildProfileRuntimeCommand(runtime, cli, BUN_BIN, consumer.workerPath, runnerArgs);
    const res = await runProcess(
      cmd,
      consumer.consumerDir,
      buildWorkerEnv(BUN_BIN),
      activeChildren
    );

    const makeFailure = (msg: string): RuntimeProfileOutput => ({
      runtime,
      runtimeVersion: runtime,
      platform: `${process.platform}-${process.arch}`,
      workloads: [],
      leakProof: null,
      errors: [msg],
      wallMs: round2(performance.now() - started),
    });

    let parsed: RuntimeProfileOutput;
    if (!existsSync(outPath)) {
      parsed = makeFailure(`Missing runner JSON output (exit ${res.exitCode}): ${res.stderrTail}`);
    } else {
      try {
        const raw = JSON.parse(readFileSync(outPath, 'utf8')) as RuntimeProfileOutput;
        parsed = raw && typeof raw === 'object' ? raw : makeFailure('Empty runner JSON output');
        if (!Array.isArray(parsed.workloads)) parsed.workloads = [];
        if (!Array.isArray(parsed.errors)) parsed.errors = [];
      } catch (error) {
        parsed = makeFailure(
          `Invalid runner JSON output (exit ${res.exitCode}): ${formatError(error)}`
        );
      }
    }
    if (res.exitCode !== 0 && parsed.errors.length === 0) {
      parsed.errors.push(`Process exited ${res.exitCode}: ${res.stderrTail}`);
    }

    const cpuPath = findProfileFile(
      cli.outDir,
      `${runtime}.cpuprofile`,
      filesBefore,
      '.cpuprofile'
    );
    const heapPath = findProfileFile(
      cli.outDir,
      `${runtime}.heapprofile`,
      filesBefore,
      '.heapprofile'
    );
    if (!cpuPath) {
      parsed.cpuProfile = null;
      parsed.errors.push(`Missing expected CPU profile (${runtime}.cpuprofile)`);
    } else {
      const cpuSummary = parseCpuProfile(cpuPath, 20);
      parsed.cpuProfile = cpuSummary;
      if (!cpuSummary) {
        parsed.errors.push(`Invalid or empty CPU profile at ${basename(cpuPath)}`);
      }
    }
    parsed.heapProfileFile = heapPath ? basename(heapPath) : null;
    return parsed;
  } finally {
    if (broker) await broker.stop();
    if (embeddedDir) rmSync(embeddedDir, { recursive: true, force: true });
  }
}

async function main(): Promise<void> {
  const cli = parseProfileCliArgs(process.argv.slice(2), REPO_ROOT);
  const baseline = cli.baselinePath ? loadBaselineSummary(cli.baselinePath) : undefined;
  const violations = await scanForTestDoubles([join(REPO_ROOT, 'scripts/sdk-profile')]);
  if (violations.length > 0) {
    console.error(`Forbidden test doubles found:\n${violations.join('\n')}`);
    process.exit(1);
  }

  const brokers = new BrokerProcessManager(REPO_ROOT);
  const tempDir = mkdtempSync(join(tmpdir(), 'bq-prof-out-'));
  const activeChildren = new Set<ActiveChild>();
  let consumer: PackedConsumer | null = null;
  let cleanupPromise: Promise<void> | null = null;
  const cleanup = (): Promise<void> => {
    if (cleanupPromise) return cleanupPromise;
    cleanupPromise = (async () => {
      try {
        await stopActiveChildren(activeChildren);
      } finally {
        try {
          await brokers.closeAll();
        } finally {
          consumer?.cleanup();
          rmSync(tempDir, { recursive: true, force: true });
        }
      }
    })();
    return cleanupPromise;
  };
  process.once('SIGINT', () => void cleanup().finally(() => process.exit(130)));
  process.once('SIGTERM', () => void cleanup().finally(() => process.exit(143)));

  const results: Partial<Record<ProfileRuntime, RuntimeProfileOutput>> = {};
  try {
    consumer = await preparePackedConsumer({
      repoRoot: REPO_ROOT,
      skipBuild: cli.skipBuild,
      entryPath: join(REPO_ROOT, 'scripts', 'sdk-profile', 'runner.ts'),
      outFilename: 'profile-runner.mjs',
    });
    console.log(
      `Packed ${basename(consumer.tarballPath)} for profiling (${cli.runtimes.join(', ')})`
    );

    for (const rt of cli.runtimes) {
      console.log(`\n=== Profiling ${rt} ===`);
      results[rt] = await executeRuntime(rt, cli, consumer, brokers, tempDir, activeChildren);
    }

    const ok = isProfileSummaryOk(cli.runtimes, results);
    const summary: ProfileSummaryJson = {
      runId: cli.runId,
      generatedAt: new Date().toISOString(),
      hostPlatform: `${process.platform}-${process.arch}`,
      runtimes: cli.runtimes,
      results,
      ok,
    };
    const report = writeProfileReport(cli.outDir, summary, baseline, cli.baselinePath);
    console.log(`\nSummary MD:   ${report.mdPath}\nSummary JSON: ${report.jsonPath}`);
    if (!ok) process.exitCode = 1;
  } finally {
    await cleanup();
  }
}

await main();
