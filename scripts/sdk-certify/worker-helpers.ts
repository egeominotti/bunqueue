import { mkdtempSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { dirname, join, resolve } from 'node:path';
import { fileURLToPath } from 'node:url';
import type {
  ExternalBrokerHandle,
  ExternalBrokerProvider,
} from '../../test/core-e2e/support/runtime-context';
import type { CoverageRecord, CoverageTracker } from '../../test/core-e2e/support/tracker';
import type { CertCell } from './applicability';
import type { BrokerProcessManager } from './broker-process';

export interface WorkerArgs {
  cell: CertCell;
  outPath: string;
  repoRoot: string;
  sandboxProcessorPath: string;
  host?: string;
  port?: number;
  pgUrl?: string;
  runChaos: boolean;
}

export interface ContractError {
  contract: string;
  message: string;
}

export function parseWorkerArgs(argv: readonly string[], workerUrl: string): WorkerArgs {
  const values = new Map<string, string>();
  let runChaos = false;
  for (let i = 0; i < argv.length; i++) {
    const token = argv[i];
    if (token === '--run-chaos') {
      runChaos = true;
      continue;
    }
    if (token.startsWith('--') && i + 1 < argv.length) {
      values.set(token.slice(2), argv[++i]);
    }
  }
  const cell = values.get('cell') as CertCell | undefined;
  const outPath = values.get('out');
  const repoRoot = values.get('repo-root');
  if (!cell || !outPath || !repoRoot) {
    throw new Error('Required flags: --cell <cell> --out <jsonPath> --repo-root <path>');
  }
  const defaultProcessor = join(dirname(fileURLToPath(workerUrl)), 'sandbox-processor.mjs');
  const portRaw = values.get('port');
  return {
    cell,
    outPath: resolve(outPath),
    repoRoot: resolve(repoRoot),
    sandboxProcessorPath: resolve(values.get('sandbox-processor') ?? defaultProcessor),
    host: values.get('host'),
    port: portRaw !== undefined ? Number(portRaw) : undefined,
    pgUrl: values.get('pg-url'),
    runChaos,
  };
}

export function formatError(error: unknown): string {
  if (error instanceof AggregateError) {
    const inner = error.errors.map((e) => (e instanceof Error ? e.message : String(e))).join('; ');
    return `${error.message}: ${inner}`;
  }
  if (error instanceof Error) return error.message || error.name;
  return String(error);
}

function uniqueNs(prefix: string): string {
  return `${prefix}_${Date.now().toString(36)}_${Math.random().toString(36).slice(2, 6)}`;
}

export function createExternalBrokerProvider(
  brokers: BrokerProcessManager,
  primary: { host: string; port: number } | null,
  pgUrl?: string
): ExternalBrokerProvider {
  const startIsolated = () =>
    brokers.startBroker(pgUrl ? { postgresUrl: pgUrl, postgresNamespace: uniqueNs('sec') } : {});

  return {
    async start(prefix: string): Promise<ExternalBrokerHandle> {
      if (!primary) {
        const owned = await startIsolated();
        return {
          connection: { host: owned.host, port: owned.port, poolSize: 1 },
          dataDir: owned.dataDir,
          async restart() {
            throw new Error('restart() unsupported on secondary-only embedded provider');
          },
          async startSecondary() {
            const sec = await startIsolated();
            return {
              connection: { host: sec.host, port: sec.port, poolSize: 1 },
              stop: () => sec.stop(),
            };
          },
          close: () => owned.stop(),
        };
      }

      const scratchDir = mkdtempSync(join(tmpdir(), `bq-cert-ext-${prefix}-`));
      const handle: ExternalBrokerHandle = {
        connection: { host: primary.host, port: primary.port, poolSize: 1 },
        dataDir: scratchDir,
        async restart() {
          throw new Error(
            `restart() is unsupported on shared primary broker ${primary.host}:${primary.port}; use BrokerProcessManager for dedicated restart tests`
          );
        },
        async startSecondary() {
          const sec = await startIsolated();
          return {
            connection: { host: sec.host, port: sec.port, poolSize: 1 },
            stop: () => sec.stop(),
          };
        },
        async close() {
          rmSync(scratchDir, { recursive: true, force: true });
        },
      };
      return handle;
    },
  };
}

export function serializeRecords(tracker: CoverageTracker): Record<string, CoverageRecord[]> {
  const out: Record<string, CoverageRecord[]> = {};
  for (const key of tracker.covered()) {
    out[key] = tracker.recordsFor(key);
  }
  return out;
}
