#!/usr/bin/env bun

import type { Subprocess } from 'bun';
import { createSignalShutdown, stopProcess } from './shared/runner-utils';

const ROOT = `${import.meta.dir}/..`;
const DEFAULT_PARALLEL = 3;
const MAX_PARALLEL = 4;
const MAX_CLUSTER_PARALLEL = 2;

/**
 * The selection rule of `bun run test:postgres`: every top-level test file whose name
 * starts with `postgres-` or `repro-postgres-`. A test that skips without
 * `BUNQUEUE_TEST_POSTGRES_URL` must live in such a file, or no runner ever sets the URL
 * for it; `test/postgres-runner-coverage.test.ts` fails when one does not.
 */
export const postgresTestPatterns = [
  'test/postgres-*.test.ts',
  'test/repro-postgres-*.test.ts',
] as const;

/**
 * Files that must run sequentially: shared-table trigger DDL, `CREATE DATABASE`
 * (`template1` lock contention), explicit `LOCK TABLE` or global `bunqueue:schema`
 * advisory lock holds, readiness latency checks, planner `ANALYZE`/`EXPLAIN`
 * assertions on shared tables, database-wide `pg_stat_database` assertions, or
 * 50+-connection clusters.
 */
export const POSTGRES_SERIAL_FILES = [
  'test/postgres-batch-performance.test.ts',
  'test/postgres-completion-prune-plan.test.ts',
  'test/postgres-concurrency-regressions.test.ts',
  'test/postgres-connection-recovery.test.ts',
  'test/postgres-destructive-dependency-locking.test.ts',
  'test/postgres-dlq-generation-race.test.ts',
  'test/postgres-four-processes.test.ts',
  'test/postgres-job-streaming.test.ts',
  'test/postgres-mixed-version-rolling-upgrade.test.ts',
  'test/postgres-multibroker.test.ts',
  'test/postgres-postcommit-maintenance-regressions.test.ts',
  'test/postgres-pull-tags-routing.test.ts',
  'test/postgres-schema-dedup-guard.test.ts',
  'test/postgres-schema-guard.test.ts',
  'test/postgres-ten-processes.test.ts',
  'test/postgres-v6-relay-client.test.ts',
  'test/postgres-v6-relay.test.ts',
  'test/postgres-weighted-rate-limiting.test.ts',
  'test/postgres-workflow-production-wave1.test.ts',
  'test/repro-postgres-issue-199-journal-cursor-index.test.ts',
  'test/repro-postgres-k8s-query-plans.test.ts',
  'test/repro-postgres-profiling-hotpaths.test.ts',
  'test/repro-postgres-relay-bulk-fanout.test.ts',
  'test/repro-postgres-round2-profiling-optimizations.test.ts',
  'test/repro-postgres-schema-init-lock-timeout.test.ts',
  'test/repro-postgres-skeptic-pg-workflow.test.ts',
  'test/repro-postgres-v30-rtt-wal-retention.test.ts',
  'test/repro-postgres-vpc-admission-rtt.test.ts',
] as const;

/**
 * Multi-broker cluster suites (16-32 connections each) and high-throughput
 * fast-check property suites. Bounded to `--parallel=2` (with cluster and
 * fast-check files interleaved) so concurrent connections stay comfortably
 * below stock PostgreSQL `max_connections = 100` and sustained WAL write bursts
 * do not starve shorter tests.
 */
export const POSTGRES_CLUSTER_FILES = [
  'test/postgres-fast-check-admission.test.ts',
  'test/postgres-fast-check-destruction.test.ts',
  'test/postgres-fast-check-distributed.test.ts',
  'test/postgres-fast-check-events.test.ts',
  'test/postgres-fast-check-generation.test.ts',
  'test/postgres-fast-check-lifecycle.test.ts',
  'test/postgres-flow-coverage-concurrent-siblings.test.ts',
  'test/postgres-flow-coverage-cross-queue.test.ts',
  'test/postgres-flow-fail-parent-propagation.test.ts',
  'test/postgres-flow-fail-parent-propagation-multibroker.test.ts',
  'test/postgres-flow-propagation-stale-record.test.ts',
  'test/postgres-public-api-extreme.test.ts',
  'test/postgres-public-api-flow.test.ts',
  'test/postgres-public-api-queue-worker.test.ts',
  'test/postgres-workflow-engine.test.ts',
  'test/repro-postgres-parity-block5.test.ts',
  'test/repro-postgres-public-progress-retry.test.ts',
] as const;

const SERIAL_SET = new Set<string>(POSTGRES_SERIAL_FILES);
const CLUSTER_SET = new Set<string>(POSTGRES_CLUSTER_FILES);

export interface PostgresTestBatch {
  label: 'parallel' | 'cluster' | 'serial';
  parallel: number;
  files: string[];
}

export type PostgresBatchSelector = 'all' | 'parallel' | 'cluster' | 'serial' | 'cluster-serial';

export function selectPostgresTestBatches(
  batches: readonly PostgresTestBatch[],
  selector: string | undefined
): PostgresTestBatch[] {
  if (selector === undefined || selector === 'all') return [...batches];
  if (selector === 'parallel' || selector === 'cluster' || selector === 'serial')
    return batches.filter((batch) => batch.label === selector);
  if (selector === 'cluster-serial')
    return batches.filter((batch) => batch.label === 'cluster' || batch.label === 'serial');
  throw new Error(`Unknown PostgreSQL test batch: ${selector}`);
}

export const postgresTestProfiles = {
  smoke: [
    'test/postgres-config.test.ts',
    'test/postgres-lifecycle.test.ts',
    'test/postgres-multibroker.test.ts',
    'test/postgres-public-api-flow.test.ts',
    'test/postgres-public-api-queue-worker.test.ts',
    'test/postgres-schema-dedup-guard.test.ts',
    'test/postgres-schema-guard.test.ts',
  ],
  destruction: [
    'test/postgres-connection-recovery.test.ts',
    'test/postgres-core-transaction-retry.test.ts',
    'test/postgres-destructive-dependency-locking.test.ts',
    'test/postgres-dlq-generation-race.test.ts',
    'test/postgres-event-retention-races.test.ts',
    'test/postgres-fast-check-destruction.test.ts',
    'test/postgres-postcommit-shutdown-regression.test.ts',
    'test/postgres-process-diagnostics.test.ts',
    'test/postgres-process-output.test.ts',
    'test/postgres-public-api-extreme.test.ts',
    'test/postgres-queue-lifecycle-races.test.ts',
    'test/postgres-schema-dedup-guard.test.ts',
    'test/postgres-shutdown-admission-regressions.test.ts',
  ],
  pressure: [
    'test/postgres-ackb-lock-timeout.test.ts',
    'test/postgres-advisory-lock-collisions.test.ts',
    'test/postgres-batch-performance.test.ts',
    'test/postgres-concurrency-regressions.test.ts',
    'test/postgres-core-transaction-retry.test.ts',
    'test/postgres-fast-check-distributed.test.ts',
    'test/postgres-fast-check-events.test.ts',
    'test/postgres-flow-admission-batching.test.ts',
    'test/postgres-four-processes.test.ts',
    'test/postgres-metric-contention.test.ts',
    'test/postgres-process-diagnostics.test.ts',
    'test/postgres-process-output.test.ts',
    'test/postgres-public-api-extreme.test.ts',
    'test/postgres-ten-processes.test.ts',
  ],
  battle: postgresTestPatterns,
} as const;

export function parsePostgresParallel(
  raw: string | undefined,
  fallback = DEFAULT_PARALLEL
): number {
  if (!raw?.trim()) return fallback;
  const parsed = Number.parseInt(raw, 10);
  return Number.isFinite(parsed) && parsed >= 1 ? Math.min(parsed, MAX_PARALLEL) : fallback;
}

function profileFiles(files: readonly string[]): readonly string[] {
  if (files.length !== 1 || !files[0].startsWith('--profile=')) return files;
  const profile = files[0].slice('--profile='.length) as keyof typeof postgresTestProfiles;
  const selected = postgresTestProfiles[profile];
  if (!selected) throw new Error(`Unknown PostgreSQL test profile: ${profile}`);
  return selected;
}

function expandTestFiles(files: readonly string[], root: string): string[] {
  const selected = profileFiles(files);
  const requested = selected.length > 0 ? selected : postgresTestPatterns;
  const expanded = requested.flatMap((file) => {
    if (!/[*?[{]/.test(file)) return [file];
    return [...new Bun.Glob(file).scanSync({ cwd: root, onlyFiles: true })];
  });
  if (expanded.length === 0) throw new Error('The PostgreSQL test command matched no test files');
  return [...new Set(expanded)].sort((left, right) => left.localeCompare(right));
}

export function postgresTestCommand(
  url: string | undefined,
  files: readonly string[],
  root = ROOT
): string[] {
  if (!url?.trim()) {
    throw new Error('BUNQUEUE_TEST_POSTGRES_URL is required for the PostgreSQL test command');
  }
  return [process.execPath, 'test', ...expandTestFiles(files, root)];
}

function interleaveClusterFiles(files: readonly string[]): string[] {
  const fastCheck = files.filter((file) => file.startsWith('test/postgres-fast-check-'));
  const multiBroker = files.filter((file) => !file.startsWith('test/postgres-fast-check-'));
  const ordered: string[] = [];
  const count = Math.max(fastCheck.length, multiBroker.length);
  for (let i = 0; i < count; i++) {
    if (i < multiBroker.length) ordered.push(multiBroker[i]);
    if (i < fastCheck.length) ordered.push(fastCheck[i]);
  }
  return ordered;
}

export function planPostgresTestBatches(
  files: readonly string[],
  parallel = DEFAULT_PARALLEL
): PostgresTestBatch[] {
  if (parallel <= 1 || files.length <= 1) {
    return [{ label: 'serial', parallel: 1, files: [...files] }];
  }
  const parallelFiles: string[] = [];
  const clusterFiles: string[] = [];
  const serialFiles: string[] = [];
  for (const file of files) {
    if (SERIAL_SET.has(file)) serialFiles.push(file);
    else if (CLUSTER_SET.has(file)) clusterFiles.push(file);
    else parallelFiles.push(file);
  }
  const batches: PostgresTestBatch[] = [];
  if (parallelFiles.length > 0)
    batches.push({
      label: 'parallel',
      parallel: Math.min(parallel, parallelFiles.length),
      files: parallelFiles,
    });
  if (clusterFiles.length > 0)
    batches.push({
      label: 'cluster',
      parallel: Math.min(parallel, MAX_CLUSTER_PARALLEL, clusterFiles.length),
      files: interleaveClusterFiles(clusterFiles),
    });
  if (serialFiles.length > 0) batches.push({ label: 'serial', parallel: 1, files: serialFiles });
  return batches;
}

function batchCommand(batch: PostgresTestBatch, extraFlags: readonly string[] = []): string[] {
  const args = [process.execPath, 'test'];
  if (batch.parallel > 1) args.push(`--parallel=${batch.parallel}`, '--timeout=30000');
  args.push(...extraFlags, ...batch.files);
  return args;
}

if (import.meta.main) {
  let activeChild: Subprocess | null = null;
  const shutdown = createSignalShutdown(async () => {
    const child = activeChild;
    activeChild = null;
    await stopProcess(child);
  });
  shutdown.install();

  try {
    const rawArgs = Bun.argv.slice(2);
    const batchArgs = rawArgs.filter((arg) => arg.startsWith('--batch='));
    if (batchArgs.length > 1) throw new Error('Specify at most one --batch=<selector> flag');
    const batchSelector = batchArgs[0]?.slice('--batch='.length);
    const extraFlags = rawArgs.filter(
      (arg) => arg.startsWith('-') && !arg.startsWith('--profile=') && !arg.startsWith('--batch=')
    );
    const fileArgs = rawArgs.filter(
      (arg) => (!arg.startsWith('-') || arg.startsWith('--profile=')) && !arg.startsWith('--batch=')
    );
    const command = postgresTestCommand(Bun.env.BUNQUEUE_TEST_POSTGRES_URL, fileArgs);
    const files = command.slice(2);
    const parallel = parsePostgresParallel(Bun.env.BUNQUEUE_POSTGRES_PARALLEL);
    const batches = selectPostgresTestBatches(
      planPostgresTestBatches(files, parallel),
      batchSelector
    );
    if (batches.length === 0) {
      throw new Error(`PostgreSQL batch "${batchSelector ?? 'all'}" matched no test files`);
    }
    let exitCode = 0;
    for (const batch of batches) {
      if (shutdown.isStopping()) break;
      if (batches.length > 1) {
        console.log(
          `\n=== PostgreSQL batch: ${batch.label} (${batch.files.length} files, parallel=${batch.parallel}) ===`
        );
      }
      const child = Bun.spawn(batchCommand(batch, extraFlags), {
        cwd: ROOT,
        env: Bun.env,
        stdin: 'inherit',
        stdout: 'inherit',
        stderr: 'inherit',
      });
      activeChild = child;
      const code = await child.exited;
      if (activeChild === child) activeChild = null;
      if (shutdown.isStopping()) break;
      if (code !== 0 && exitCode === 0) exitCode = code;
    }
    if (shutdown.signalExitCode() === null) await shutdown.finish(exitCode);
  } catch (error) {
    console.error(error instanceof Error ? error.message : String(error));
    if (shutdown.signalExitCode() === null) await shutdown.finish(1);
  }
}
