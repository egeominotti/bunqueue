#!/usr/bin/env bun
import { mkdtempSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { basename, dirname, join, resolve } from 'node:path';
import { fileURLToPath } from 'node:url';
import type { CoverageRecord } from '../test/core-e2e/support/tracker';
import type { CertCell } from './sdk-certify/applicability';
import { BrokerProcessManager } from './sdk-certify/broker-process';
import { discoverSdkSurface } from './sdk-certify/discover-surface';
import {
  buildWorkerEnv,
  parseCertifyArgs,
  printCertificationSummary,
  readWorkerOutput,
  runProcess,
  runtimeCommand,
  stopActiveChildren,
  type ActiveChild,
  type CertifyCliOptions,
} from './sdk-certify/orchestrator-helpers';
import { preparePackedConsumer, type PackedConsumer } from './sdk-certify/pack-consumer';
import { scanForTestDoubles, writeCertificationReport } from './sdk-certify/report';
import type { ContractError } from './sdk-certify/worker-helpers';

const REPO_ROOT = resolve(dirname(fileURLToPath(import.meta.url)), '..');
const BUN_BIN = process.env.BUN_BIN ?? process.execPath;

async function executeCell(
  cell: CertCell,
  cli: CertifyCliOptions,
  consumer: PackedConsumer,
  brokers: BrokerProcessManager,
  outDir: string,
  activeChildren: Set<ActiveChild>
): Promise<{ records: Record<string, CoverageRecord[]>; errors: ContractError[] }> {
  const outPath = join(outDir, `${cell}.json`);
  if (cell === 'workers-tcp') {
    const sdkDir = join(REPO_ROOT, 'sdk', 'typescript');
    const res = await runProcess(
      [BUN_BIN, 'run', 'test:workers'],
      sdkDir,
      buildWorkerEnv(BUN_BIN, { BUNQUEUE_WORKERS_COVERAGE_OUT: outPath }),
      activeChildren
    );
    return readWorkerOutput(outPath, cell, res.exitCode, res.stderrTail);
  }

  const baseArgs = [
    consumer.workerPath,
    '--cell',
    cell,
    '--out',
    outPath,
    '--repo-root',
    REPO_ROOT,
    '--sandbox-processor',
    consumer.sandboxProcessorPath,
  ];

  if (cell === 'bun-embedded') {
    const res = await runProcess(
      [BUN_BIN, ...baseArgs],
      consumer.consumerDir,
      buildWorkerEnv(BUN_BIN),
      activeChildren
    );
    return readWorkerOutput(outPath, cell, res.exitCode, res.stderrTail);
  }

  if (cell === 'postgres-tcp' && !cli.postgresUrl) {
    return {
      records: {},
      errors: [
        {
          contract: cell,
          message: 'postgres-tcp requires --postgres-url or BUNQUEUE_POSTGRES_URL',
        },
      ],
    };
  }

  const broker = await brokers.startBroker(
    cell === 'postgres-tcp'
      ? {
          postgresUrl: cli.postgresUrl,
          postgresNamespace: `cert_${Date.now().toString(36)}_${Math.random().toString(36).slice(2, 6)}`,
        }
      : {}
  );
  try {
    const args = [
      ...baseArgs,
      '--host',
      broker.host,
      '--port',
      String(broker.port),
      ...(cell === 'postgres-tcp' && cli.postgresUrl ? ['--pg-url', cli.postgresUrl] : []),
      ...(cli.skipChaos ? [] : ['--run-chaos']),
    ];
    const cmd = runtimeCommand(cell, BUN_BIN, cli.nodeBin, args);
    const res = await runProcess(
      cmd,
      consumer.consumerDir,
      buildWorkerEnv(BUN_BIN),
      activeChildren
    );
    return readWorkerOutput(outPath, cell, res.exitCode, res.stderrTail);
  } finally {
    await broker.stop();
  }
}

async function main(): Promise<void> {
  const cli = parseCertifyArgs(process.argv.slice(2), REPO_ROOT);
  const violations = await scanForTestDoubles([
    join(REPO_ROOT, 'test/core-e2e/contracts'),
    join(REPO_ROOT, 'scripts/sdk-certify'),
    join(REPO_ROOT, 'sdk/typescript/tests/workers'),
  ]);
  if (violations.length > 0) {
    console.error(`Forbidden test doubles found:\n${violations.join('\n')}`);
    process.exit(1);
  }

  const brokers = new BrokerProcessManager(REPO_ROOT);
  const workerOutDir = mkdtempSync(join(tmpdir(), 'bq-cert-out-'));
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
          rmSync(workerOutDir, { recursive: true, force: true });
        }
      }
    })();
    return cleanupPromise;
  };
  const onSignal = (code: number): void => {
    void cleanup().finally(() => process.exit(code));
  };
  process.once('SIGINT', () => onSignal(130));
  process.once('SIGTERM', () => onSignal(143));

  const cellRecords: Partial<Record<CertCell, Record<string, CoverageRecord[]>>> = {};
  const cellErrors: Partial<Record<CertCell, ContractError[]>> = {};

  try {
    consumer = await preparePackedConsumer({ repoRoot: REPO_ROOT, skipBuild: cli.skipBuild });
    const entries = discoverSdkSurface(consumer.declarationEntryPath);
    console.log(
      `Packed ${basename(consumer.tarballPath)} (CJS verified=${consumer.cjsVerified}); discovered ${entries.length} SDK entries.`
    );

    for (const cell of cli.runtimes) {
      console.log(`\n=== Certifying ${cell} ===`);
      const result = await executeCell(cell, cli, consumer, brokers, workerOutDir, activeChildren);
      cellRecords[cell] = result.records;
      cellErrors[cell] = result.errors;
    }

    const report = await writeCertificationReport(cli.outDir, entries, cellRecords, cellErrors);
    const allOk = printCertificationSummary(cli.runtimes, entries, cellRecords, cellErrors);
    console.log(`\nReport: ${report.mdPath}\nJSON:   ${report.jsonPath}`);
    if (!report.ok || !allOk) process.exitCode = 1;
  } finally {
    await cleanup();
  }
}

await main();
