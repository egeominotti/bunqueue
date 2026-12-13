import { existsSync, readFileSync } from 'node:fs';
import { join, resolve } from 'node:path';
import type { CoverageRecord } from '../../test/core-e2e/support/tracker';
import {
  ALL_CERT_CELLS,
  expectedKeysForCell,
  verifyCellCoverage,
  type CertCell,
} from './applicability';
import type { DiscoveredEntry } from './discover-surface';
import type { ContractError } from './worker-helpers';

export interface CertifyCliOptions {
  runtimes: CertCell[];
  nodeBin: string;
  postgresUrl?: string;
  outDir: string;
  skipBuild: boolean;
  skipChaos: boolean;
}

interface WorkerPayload {
  records?: Record<string, CoverageRecord[]>;
  covered?: Record<string, CoverageRecord[]>;
  errors?: ContractError[];
}

const VALID_CELLS = new Set<string>(ALL_CERT_CELLS);

export function parseCertifyArgs(argv: readonly string[], repoRoot: string): CertifyCliOptions {
  const runId = new Date().toISOString().replaceAll(':', '-');
  let runtimesRaw = 'bun-embedded,bun-tcp,node-tcp';
  let nodeBin = 'node';
  let postgresUrl = process.env.BUNQUEUE_POSTGRES_URL || undefined;
  let outDir = join(repoRoot, 'artifacts', 'sdk-certify', runId);
  let skipBuild = false;
  let skipChaos = false;

  for (let i = 0; i < argv.length; i++) {
    const arg = argv[i];
    if (arg === '--skip-build') skipBuild = true;
    else if (arg === '--skip-chaos') skipChaos = true;
    else if (arg === '--runtimes' && i + 1 < argv.length) runtimesRaw = argv[++i];
    else if (arg === '--node-bin' && i + 1 < argv.length) nodeBin = argv[++i];
    else if (arg === '--postgres-url' && i + 1 < argv.length) postgresUrl = argv[++i];
    else if (arg === '--out-dir' && i + 1 < argv.length) outDir = resolve(argv[++i]);
    else throw new Error(`Unknown or incomplete flag: ${arg}`);
  }

  const runtimes: CertCell[] = [];
  for (const raw of runtimesRaw.split(',').map((s) => s.trim())) {
    if (!raw) continue;
    if (!VALID_CELLS.has(raw)) {
      throw new Error(`Invalid runtime cell "${raw}". Valid: ${ALL_CERT_CELLS.join(', ')}`);
    }
    const cell = raw as CertCell;
    if (!runtimes.includes(cell)) runtimes.push(cell);
  }
  if (runtimes.length === 0) throw new Error('At least one runtime cell must be specified');
  return { runtimes, nodeBin, postgresUrl, outDir, skipBuild, skipChaos };
}

async function relayStream(
  stream: ReadableStream<Uint8Array>,
  target: NodeJS.WriteStream,
  tail: { value: string }
): Promise<void> {
  const decoder = new TextDecoder();
  for await (const chunk of stream) {
    target.write(chunk);
    tail.value = (tail.value + decoder.decode(chunk, { stream: true })).slice(-4000);
  }
}

export type ActiveChild = ReturnType<typeof Bun.spawn>;

export async function runProcess(
  command: string[],
  cwd: string,
  env: Record<string, string | undefined>,
  activeChildren?: Set<ActiveChild>
): Promise<{ exitCode: number; stderrTail: string }> {
  const proc = Bun.spawn(command, {
    cwd,
    env,
    stdin: 'ignore',
    stdout: 'pipe',
    stderr: 'pipe',
  });
  activeChildren?.add(proc);
  try {
    const stdoutTail = { value: '' };
    const stderrTail = { value: '' };
    await Promise.all([
      relayStream(proc.stdout, process.stdout, stdoutTail),
      relayStream(proc.stderr, process.stderr, stderrTail),
    ]);
    const exitCode = await proc.exited;
    return { exitCode, stderrTail: stderrTail.value.trim() };
  } finally {
    activeChildren?.delete(proc);
  }
}

export async function stopActiveChildren(activeChildren: Set<ActiveChild>): Promise<void> {
  const children = [...activeChildren];
  activeChildren.clear();
  await Promise.all(
    children.map(async (proc) => {
      try {
        proc.kill('SIGTERM');
      } catch {
        return;
      }
      let timer: ReturnType<typeof setTimeout> | undefined;
      try {
        await Promise.race([
          proc.exited,
          new Promise<void>((resolveWait) => {
            timer = setTimeout(() => {
              try {
                proc.kill('SIGKILL');
              } catch {
                // Already exited.
              }
              void proc.exited.then(
                () => resolveWait(),
                () => resolveWait()
              );
            }, 3_000);
            timer.unref?.();
          }),
        ]);
      } finally {
        if (timer !== undefined) clearTimeout(timer);
      }
    })
  );
}

export function buildWorkerEnv(
  bunBin: string,
  extra: Record<string, string> = {}
): Record<string, string | undefined> {
  return {
    ...process.env,
    BUNQUEUE_EMBEDDED: '0',
    BUNQUEUE_POSTGRES_URL: '',
    BUN_BIN: bunBin,
    WRANGLER_SEND_METRICS: process.env.WRANGLER_SEND_METRICS ?? 'false',
    ...extra,
  };
}

export function runtimeCommand(
  cell: CertCell,
  bunBin: string,
  nodeBin: string,
  workerArgs: string[]
): string[] {
  if (cell === 'node-tcp') return [nodeBin, ...workerArgs];
  if (cell === 'deno-tcp') return ['deno', 'run', '-A', '--node-modules-dir=manual', ...workerArgs];
  return [bunBin, ...workerArgs];
}

export function readWorkerOutput(
  outPath: string,
  cell: CertCell,
  exitCode: number,
  stderrTail: string
): { records: Record<string, CoverageRecord[]>; errors: ContractError[] } {
  if (!existsSync(outPath)) {
    return {
      records: {},
      errors: [
        {
          contract: cell,
          message: `Missing output JSON (exit ${exitCode})${stderrTail ? `: ${stderrTail}` : ''}`,
        },
      ],
    };
  }
  let parsed: WorkerPayload;
  try {
    parsed = JSON.parse(readFileSync(outPath, 'utf8')) as WorkerPayload;
  } catch (error) {
    const detail = error instanceof Error ? error.message : String(error);
    return {
      records: {},
      errors: [{ contract: cell, message: `Invalid output JSON (exit ${exitCode}): ${detail}` }],
    };
  }
  const records = parsed.records ?? parsed.covered ?? {};
  const errors = Array.isArray(parsed.errors) ? [...parsed.errors] : [];
  if (exitCode !== 0 && errors.length === 0) {
    errors.push({
      contract: cell,
      message: `Process exited with code ${exitCode}${stderrTail ? `: ${stderrTail}` : ''}`,
    });
  }
  return { records, errors };
}

export function printCertificationSummary(
  runtimes: readonly CertCell[],
  entries: readonly DiscoveredEntry[],
  cellRecords: Partial<Record<CertCell, Record<string, CoverageRecord[]>>>,
  cellErrors: Partial<Record<CertCell, ContractError[]>>
): boolean {
  let allOk = true;
  console.log('\n=== Certification Summary ===');
  for (const cell of runtimes) {
    const records = cellRecords[cell] ?? {};
    const covered = new Set(
      Object.entries(records)
        .filter(([, list]) => list.length > 0)
        .map(([key]) => key)
    );
    const expected = expectedKeysForCell(entries, cell);
    const check = verifyCellCoverage(entries, cell, covered);
    const errs = cellErrors[cell] ?? [];
    const cellOk = check.ok && errs.length === 0;
    if (!cellOk) allOk = false;
    console.log(
      `${cell.padEnd(14)} applicable=${expected.length} covered=${expected.length - check.missing.length} missing=${check.missing.length} unexpected=${check.unexpected.length} errors=${errs.length} status=${cellOk ? 'PASS' : 'FAIL'}`
    );
    for (const err of errs) console.error(`  error [${err.contract}]: ${err.message}`);
    if (check.missing.length > 0) {
      const preview = check.missing.slice(0, 10).join(', ');
      console.error(
        `  missing (${check.missing.length}): ${preview}${check.missing.length > 10 ? ', ...' : ''}`
      );
    }
    if (check.unexpected.length > 0) {
      console.error(`  unexpected (${check.unexpected.length}): ${check.unexpected.join(', ')}`);
    }
  }
  return allOk;
}
