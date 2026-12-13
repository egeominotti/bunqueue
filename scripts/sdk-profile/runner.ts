/// <reference path="../sdk-certify/bunqueue-client.d.ts" />
import { mkdirSync, writeFileSync } from 'node:fs';
import { dirname, join } from 'node:path';
import process from 'node:process';
import { closeAllSharedPools, closeSharedTcpClient, shutdownManager } from 'bunqueue-client';
import { runLeakProof } from './leak-proof';
import {
  formatError,
  round2,
  validateLeakProof,
  type LeakProofResult,
  type ProfileRuntime,
  type RuntimeProfileContext,
  type RuntimeProfileOutput,
  type WorkloadResult,
} from './types';
import { runAdvancedWorkloads } from './workloads-advanced';
import { runMicroWorkloads } from './workloads-micro';
import { runTcpWorkloads } from './workloads-tcp';

interface RunnerArgs {
  runtime: Exclude<ProfileRuntime, 'workers'>;
  outPath: string;
  host?: string;
  port?: number;
  dataPath?: string;
  inspectorProfDir?: string;
  skipLeakProof: boolean;
}

interface InspectorHandle {
  stopAndWrite(dir: string, runtime: string): Promise<void>;
}

function parseArgs(argv: readonly string[]): RunnerArgs {
  let runtime: Exclude<ProfileRuntime, 'workers'> = 'bun-tcp';
  let outPath = '';
  let host: string | undefined;
  let port: number | undefined;
  let dataPath: string | undefined;
  let inspectorProfDir: string | undefined;
  let skipLeakProof = false;

  for (let i = 0; i < argv.length; i++) {
    const arg = argv[i];
    if (arg === '--runtime' && i + 1 < argv.length) {
      runtime = argv[++i] as Exclude<ProfileRuntime, 'workers'>;
    } else if (arg === '--out' && i + 1 < argv.length) {
      outPath = argv[++i];
    } else if (arg === '--host' && i + 1 < argv.length) {
      host = argv[++i];
    } else if (arg === '--port' && i + 1 < argv.length) {
      port = Number(argv[++i]);
    } else if (arg === '--data-path' && i + 1 < argv.length) {
      dataPath = argv[++i];
    } else if (arg === '--inspector-prof-dir' && i + 1 < argv.length) {
      inspectorProfDir = argv[++i];
    } else if (arg === '--skip-leak-proof') {
      skipLeakProof = true;
    } else {
      throw new Error(`Unknown runner flag: ${arg}`);
    }
  }
  if (!outPath) throw new Error('runner requires --out <path>');
  return { runtime, outPath, host, port, dataPath, inspectorProfDir, skipLeakProof };
}

function detectRuntimeVersion(): string {
  const g = globalThis as {
    Bun?: { version?: string };
    Deno?: { version?: { deno?: string } };
  };
  if (g.Bun?.version) return `bun ${g.Bun.version}`;
  if (g.Deno?.version?.deno) return `deno ${g.Deno.version.deno}`;
  return `node ${process.version}`;
}

async function startInspectorProfiling(): Promise<InspectorHandle> {
  const inspector = await import('node:inspector/promises');
  const session = new inspector.Session();
  session.connect();
  try {
    await session.post('Profiler.enable');
    await session.post('Profiler.start');
  } catch (error) {
    session.disconnect();
    throw error;
  }
  let heapActive = false;
  try {
    await session.post('HeapProfiler.startSampling');
    heapActive = true;
  } catch {
    heapActive = false;
  }
  return {
    async stopAndWrite(dir: string, runtime: string): Promise<void> {
      mkdirSync(dir, { recursive: true });
      try {
        const cpu = (await session.post('Profiler.stop')) as { profile?: unknown };
        if (!cpu?.profile) {
          throw new Error('Profiler.stop returned an empty CPU profile');
        }
        writeFileSync(join(dir, `${runtime}.cpuprofile`), JSON.stringify(cpu.profile), 'utf8');
        if (heapActive) {
          const heap = (await session.post('HeapProfiler.stopSampling')) as {
            profile?: unknown;
          };
          if (heap?.profile) {
            writeFileSync(
              join(dir, `${runtime}.heapprofile`),
              JSON.stringify(heap.profile),
              'utf8'
            );
          }
        }
      } finally {
        session.disconnect();
      }
    },
  };
}

async function main(): Promise<void> {
  const args = parseArgs(process.argv.slice(2));
  const embedded = args.runtime === 'bun-embedded';
  if (!embedded && (!args.host || !args.port || !Number.isInteger(args.port) || args.port <= 0)) {
    throw new Error(`TCP runtime ${args.runtime} requires --host and valid --port`);
  }

  const ctx: RuntimeProfileContext = {
    runtime: args.runtime,
    embedded,
    host: args.host,
    port: args.port,
    dataPath: args.dataPath,
  };

  const workloads: WorkloadResult[] = [];
  const errors: string[] = [];
  let leakProof: LeakProofResult | null = null;
  let inspector: InspectorHandle | null = null;
  if (args.inspectorProfDir) {
    try {
      inspector = await startInspectorProfiling();
    } catch (error) {
      const detail = `inspector-profile-start: ${formatError(error)}`;
      errors.push(detail);
      console.error(`[${args.runtime}] ERROR ${detail}`);
    }
  }
  const totalStart = performance.now();

  const runSuite = async (label: string, fn: () => Promise<WorkloadResult[]>): Promise<void> => {
    try {
      const items = await fn();
      for (const item of items) {
        workloads.push(item);
        console.log(
          `[${args.runtime}] ${item.name.padEnd(30)} ${String(Math.round(item.opsPerSec)).padStart(9)} ops/s  p50=${item.p50Ms.toFixed(2)}ms p95=${item.p95Ms.toFixed(2)}ms p99=${item.p99Ms.toFixed(2)}ms`
        );
      }
    } catch (error) {
      const detail = `${label}: ${formatError(error)}`;
      errors.push(detail);
      console.error(`[${args.runtime}] ERROR ${detail}`);
    }
  };

  try {
    await runSuite('workloads-tcp', () => runTcpWorkloads(ctx));
    await runSuite('workloads-advanced', () => runAdvancedWorkloads(ctx));
    await runSuite('workloads-micro', () => runMicroWorkloads(ctx));

    if (!args.skipLeakProof) {
      try {
        leakProof = await runLeakProof(ctx);
        console.log(
          `[${args.runtime}] leak-proof drift=${leakProof.cycle2To5DriftPct}% (${leakProof.cycle2HeapMiB} -> ${leakProof.cycle5HeapMiB} MiB, gc=${leakProof.gcAvailable}, leaked=${leakProof.leaked})`
        );
        for (const issue of validateLeakProof(leakProof)) {
          errors.push(issue);
          console.error(`[${args.runtime}] ERROR ${issue}`);
        }
      } catch (error) {
        const detail = `leak-proof: ${formatError(error)}`;
        errors.push(detail);
        console.error(`[${args.runtime}] ERROR ${detail}`);
      }
    }
  } finally {
    try {
      closeAllSharedPools();
    } catch {
      // Ignore cleanup errors.
    }
    try {
      closeSharedTcpClient();
    } catch {
      // Ignore cleanup errors.
    }
    try {
      shutdownManager();
    } catch {
      // Ignore cleanup errors.
    }
    if (inspector && args.inspectorProfDir) {
      try {
        await inspector.stopAndWrite(args.inspectorProfDir, args.runtime);
      } catch (error) {
        errors.push(`inspector-profile: ${formatError(error)}`);
      }
    }
  }

  const output: RuntimeProfileOutput = {
    runtime: args.runtime,
    runtimeVersion: detectRuntimeVersion(),
    platform: `${process.platform}-${process.arch}`,
    workloads,
    leakProof,
    errors,
    wallMs: round2(performance.now() - totalStart),
  };

  mkdirSync(dirname(args.outPath), { recursive: true });
  writeFileSync(args.outPath, `${JSON.stringify(output, null, 2)}\n`, 'utf8');
  process.exitCode = errors.length > 0 ? 1 : 0;
}

await main();
