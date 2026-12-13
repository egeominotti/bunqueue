import { mkdir, readdir, readFile, writeFile } from 'node:fs/promises';
import { extname, join, resolve } from 'node:path';
import type { CoverageRecord } from '../../test/core-e2e/support/tracker';
import {
  ALL_CERT_CELLS,
  type CertCell,
  expectedKeysForCell,
  isCellApplicable,
  verifyCellCoverage,
} from './applicability';
import type { DiscoveredEntry, SurfaceKind } from './discover-surface';
import {
  renderReportMarkdown,
  type CellContractError,
  type CellStatus,
  type CellSummary,
  type CertificationReportJson,
  type EntryCellReport,
  type MatrixEntryReport,
} from './report-markdown';

export type { CellContractError };

const SOURCE_EXTENSIONS = new Set(['.ts', '.tsx', '.mts', '.cts', '.js', '.jsx', '.mjs', '.cjs']);
const IGNORED_DIRECTORIES = new Set(['node_modules', '.git', 'dist', 'artifacts', '.wrangler']);
const FORBIDDEN_DOUBLE_PATTERN = new RegExp(
  `\\b(?:${['mo' + 'ck', 'spy' + 'On', 'st' + 'ub'].join('|')})\\s*\\(`
);

async function collectSourceFiles(directory: string, out: string[]): Promise<void> {
  const dirEntries = await readdir(directory, { withFileTypes: true });
  for (const entry of dirEntries) {
    if (entry.isDirectory()) {
      if (IGNORED_DIRECTORIES.has(entry.name)) continue;
      await collectSourceFiles(join(directory, entry.name), out);
      continue;
    }
    if (entry.isFile() && SOURCE_EXTENSIONS.has(extname(entry.name))) {
      out.push(join(directory, entry.name));
    }
  }
}

export async function scanForTestDoubles(directories: readonly string[]): Promise<string[]> {
  const files: string[] = [];
  for (const directory of directories) {
    await collectSourceFiles(resolve(directory), files);
  }
  files.sort();

  const violations: string[] = [];
  for (const filePath of files) {
    const content = await readFile(filePath, 'utf8');
    const lines = content.split(/\r?\n/);
    for (let index = 0; index < lines.length; index++) {
      if (FORBIDDEN_DOUBLE_PATTERN.test(lines[index])) {
        violations.push(`${filePath.replaceAll('\\', '/')}:${index + 1}`);
      }
    }
  }
  return violations;
}

function buildCountsByKind(entries: readonly DiscoveredEntry[]): Record<SurfaceKind, number> {
  const counts: Record<SurfaceKind, number> = {
    method: 0,
    'static-method': 0,
    function: 0,
    'error-class': 0,
    value: 0,
  };
  for (const entry of entries) {
    counts[entry.kind]++;
  }
  return counts;
}

function buildReportJson(
  entries: readonly DiscoveredEntry[],
  cellRecords: Partial<Record<CertCell, Record<string, CoverageRecord[]>>>,
  cellErrors?: Partial<Record<CertCell, readonly CellContractError[]>>
): CertificationReportJson {
  const cells = {} as Record<CertCell, CellSummary>;
  let executedCount = 0;
  let allExecutedOk = true;

  for (const cell of ALL_CERT_CELLS) {
    const recordMap = cellRecords[cell];
    const errs = [...(cellErrors?.[cell] ?? [])];
    const expected = expectedKeysForCell(entries, cell);
    if (!recordMap && errs.length === 0) {
      cells[cell] = {
        executed: false,
        status: 'NOT_RUN',
        applicable: expected.length,
        covered: 0,
        missing: [],
        unexpected: [],
        errors: [],
        ok: false,
      };
      continue;
    }
    executedCount++;
    const coveredSet = new Set(
      Object.entries(recordMap ?? {})
        .filter(([, records]) => records.length > 0)
        .map(([key]) => key)
    );
    const check = verifyCellCoverage(entries, cell, coveredSet);
    const cellOk = check.ok && errs.length === 0;
    cells[cell] = {
      executed: true,
      status: cellOk ? 'PASS' : 'FAIL',
      applicable: expected.length,
      covered: expected.length - check.missing.length,
      missing: check.missing,
      unexpected: check.unexpected,
      errors: errs,
      ok: cellOk,
    };
    if (!cellOk) allExecutedOk = false;
  }

  const rows: MatrixEntryReport[] = entries.map((entry) => {
    const entryCells = {} as Record<CertCell, EntryCellReport>;
    for (const cell of ALL_CERT_CELLS) {
      const applicable = isCellApplicable(entry, cell);
      const recordMap = cellRecords[cell];
      const records = recordMap?.[entry.key] ?? [];
      const status: CellStatus = !applicable
        ? 'N/A'
        : !recordMap
          ? 'NOT_RUN'
          : records.length > 0
            ? 'PASS'
            : 'MISSING';
      entryCells[cell] = { applicable, status, records };
    }
    return { ...entry, cells: entryCells };
  });

  return {
    generatedAt: new Date().toISOString(),
    ok: entries.length > 0 && executedCount > 0 && allExecutedOk,
    totalEntries: entries.length,
    countsByKind: buildCountsByKind(entries),
    cells,
    rows,
  };
}

export async function writeCertificationReport(
  outDir: string,
  entries: readonly DiscoveredEntry[],
  cellRecords: Partial<Record<CertCell, Record<string, CoverageRecord[]>>>,
  cellErrors?: Partial<Record<CertCell, readonly CellContractError[]>>
): Promise<{ mdPath: string; jsonPath: string; ok: boolean }> {
  await mkdir(outDir, { recursive: true });
  const report = buildReportJson(entries, cellRecords, cellErrors);
  const mdPath = join(outDir, 'certification-matrix.md');
  const jsonPath = join(outDir, 'certification-matrix.json');
  await Promise.all([
    writeFile(mdPath, renderReportMarkdown(report), 'utf8'),
    writeFile(jsonPath, `${JSON.stringify(report, null, 2)}\n`, 'utf8'),
  ]);
  return { mdPath, jsonPath, ok: report.ok };
}
