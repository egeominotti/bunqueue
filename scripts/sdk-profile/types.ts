/// <reference path="../sdk-certify/bunqueue-client.d.ts" />
import type { Queue } from 'bunqueue-client';

export type QueueOpts = NonNullable<ConstructorParameters<typeof Queue>[1]>;
export type ConnOpts = NonNullable<QueueOpts['connection']>;

export type ProfileRuntime = 'bun-tcp' | 'bun-embedded' | 'node-tcp' | 'deno-tcp' | 'workers';

export const ALL_PROFILE_RUNTIMES: readonly ProfileRuntime[] = [
  'bun-tcp',
  'bun-embedded',
  'node-tcp',
  'deno-tcp',
  'workers',
];

export type WorkloadCategory = 'tcp' | 'advanced' | 'micro' | 'workers';

export interface WorkloadResult {
  name: string;
  category: WorkloadCategory;
  ops: number;
  wallMs: number;
  opsPerSec: number;
  p50Ms: number;
  p95Ms: number;
  p99Ms: number;
  note?: string;
}

export interface LeakCycleSample {
  cycle: number;
  rssMiB: number;
  heapUsedMiB: number;
  activeHandles: number | null;
}

export interface LeakProofResult {
  cycles: LeakCycleSample[];
  cycle2HeapMiB: number;
  cycle5HeapMiB: number;
  cycle2To5DriftPct: number;
  leaked: boolean;
  gcAvailable: boolean;
}

export interface CpuHotspotRow {
  fn: string;
  location: string;
  selfMs: number;
  selfPct: number;
  totalMs: number;
  totalPct: number;
  hits: number;
}

export interface CpuProfileSummary {
  file: string;
  totalMs: number;
  activeMs: number;
  idleMs: number;
  sampleCount: number;
  topSelf: CpuHotspotRow[];
  topTotal: CpuHotspotRow[];
}

export interface RuntimeProfileContext {
  runtime: Exclude<ProfileRuntime, 'workers'>;
  embedded: boolean;
  host?: string;
  port?: number;
  dataPath?: string;
}

export interface RuntimeProfileOutput {
  runtime: ProfileRuntime;
  runtimeVersion: string;
  platform: string;
  workloads: WorkloadResult[];
  leakProof: LeakProofResult | null;
  errors: string[];
  cpuProfile?: CpuProfileSummary | null;
  heapProfileFile?: string | null;
  wallMs: number;
}

export interface ProfileSummaryJson {
  runId: string;
  generatedAt: string;
  hostPlatform: string;
  runtimes: ProfileRuntime[];
  results: Partial<Record<ProfileRuntime, RuntimeProfileOutput>>;
  ok: boolean;
}

export function round2(value: number): number {
  return Math.round(value * 100) / 100;
}

export function round3(value: number): number {
  return Math.round(value * 1000) / 1000;
}

export function percentile(sorted: readonly number[], p: number): number {
  if (sorted.length === 0) return 0;
  const idx = Math.min(sorted.length - 1, Math.max(0, Math.ceil((p / 100) * sorted.length) - 1));
  return sorted[idx];
}

export function buildWorkloadResult(
  name: string,
  category: WorkloadCategory,
  ops: number,
  wallMs: number,
  samplesMs: readonly number[],
  note?: string
): WorkloadResult {
  const sorted = [...samplesMs].sort((a, b) => a - b);
  const safeWall = Math.max(wallMs, 0.001);
  return {
    name,
    category,
    ops,
    wallMs: round2(wallMs),
    opsPerSec: round2((ops / safeWall) * 1000),
    p50Ms: round3(percentile(sorted, 50)),
    p95Ms: round3(percentile(sorted, 95)),
    p99Ms: round3(percentile(sorted, 99)),
    ...(note ? { note } : {}),
  };
}

let queueCounter = 0;

export function uniqQueue(prefix: string): string {
  queueCounter += 1;
  return `prof-${prefix}-${Date.now().toString(36)}-${queueCounter}`;
}

export function tcpConnection(ctx: RuntimeProfileContext, extra: Partial<ConnOpts> = {}): ConnOpts {
  return {
    host: ctx.host ?? '127.0.0.1',
    port: ctx.port ?? 6789,
    ...extra,
  };
}

export function queueOptions(
  ctx: RuntimeProfileContext,
  extra: {
    autoBatch?: QueueOpts['autoBatch'];
    connection?: Partial<ConnOpts>;
  } = {}
): QueueOpts {
  if (ctx.embedded) {
    return {
      embedded: true,
      ...(ctx.dataPath ? { dataPath: ctx.dataPath } : {}),
      ...(extra.autoBatch ? { autoBatch: extra.autoBatch } : {}),
    };
  }
  return {
    embedded: false,
    connection: tcpConnection(ctx, extra.connection),
    ...(extra.autoBatch ? { autoBatch: extra.autoBatch } : {}),
  };
}

export async function runConcurrent(
  total: number,
  concurrency: number,
  fn: (index: number) => Promise<void>
): Promise<number[]> {
  const samples = new Array<number>(total);
  let nextIdx = 0;
  const workerCount = Math.min(Math.max(1, concurrency), total);
  const workers = Array.from({ length: workerCount }, async () => {
    while (true) {
      const idx = nextIdx++;
      if (idx >= total) return;
      const t0 = performance.now();
      await fn(idx);
      samples[idx] = performance.now() - t0;
    }
  });
  await Promise.all(workers);
  return samples;
}

export function formatError(error: unknown): string {
  if (error instanceof Error) return `${error.name}: ${error.message}`;
  return String(error);
}

export function validateLeakProof(lp: LeakProofResult): string[] {
  const errs: string[] = [];
  if (!lp.gcAvailable) {
    errs.push('leak-proof: forced GC unavailable; cannot verify bounded heap drift');
  }
  if (lp.cycle2HeapMiB <= 0) {
    errs.push(`leak-proof: invalid cycle 2 heap baseline (${lp.cycle2HeapMiB} MiB)`);
  }
  if (lp.leaked) {
    errs.push(
      `leak-proof: heap drift ${lp.cycle2To5DriftPct}% exceeded 5% threshold (${lp.cycle2HeapMiB} -> ${lp.cycle5HeapMiB} MiB)`
    );
  }
  return errs;
}
