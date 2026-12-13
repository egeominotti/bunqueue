import type { CoverageRecord } from '../../test/core-e2e/support/tracker';
import { ALL_CERT_CELLS, type CertCell } from './applicability';
import type { SurfaceKind } from './discover-surface';

export const SURFACE_KINDS: readonly SurfaceKind[] = [
  'method',
  'static-method',
  'function',
  'error-class',
  'value',
];

export type CellStatus = 'PASS' | 'MISSING' | 'N/A' | 'NOT_RUN';
export type CellSummaryStatus = 'PASS' | 'FAIL' | 'NOT_RUN';

export interface CellContractError {
  contract: string;
  message: string;
}

export interface CellSummary {
  executed: boolean;
  status: CellSummaryStatus;
  applicable: number;
  covered: number;
  missing: string[];
  unexpected: string[];
  errors: CellContractError[];
  ok: boolean;
}

export interface EntryCellReport {
  applicable: boolean;
  status: CellStatus;
  records: CoverageRecord[];
}

export interface MatrixEntryReport {
  key: string;
  surface: string;
  member?: string;
  kind: SurfaceKind;
  sourceFile: string;
  cells: Record<CertCell, EntryCellReport>;
}

export interface CertificationReportJson {
  generatedAt: string;
  ok: boolean;
  totalEntries: number;
  countsByKind: Record<SurfaceKind, number>;
  cells: Record<CertCell, CellSummary>;
  rows: MatrixEntryReport[];
}

function escapeCell(text: string): string {
  return text
    .replaceAll(/[\u2013\u2014]/g, '-')
    .replaceAll(/\r?\n/g, ' ')
    .replaceAll('|', '\\|');
}

export function renderReportMarkdown(report: CertificationReportJson): string {
  const lines: string[] = [
    '# bunqueue-client Certification Matrix',
    '',
    `Generated: \`${report.generatedAt}\``,
    `Overall status: **${report.ok ? 'PASS' : 'FAIL'}**`,
    `Discovered surface entries: **${report.totalEntries}**`,
    '',
    '## Surface Breakdown',
    '',
    '| Kind | Count |',
    '| --- | ---: |',
  ];
  for (const kind of SURFACE_KINDS) {
    lines.push(`| \`${kind}\` | ${report.countsByKind[kind]} |`);
  }

  lines.push(
    '',
    '## Runtime Cell Summary',
    '',
    '| Cell | Executed | Applicable | Covered | Missing | Unexpected | Errors | Status |',
    '| --- | --- | ---: | ---: | ---: | ---: | ---: | --- |'
  );
  for (const cell of ALL_CERT_CELLS) {
    const summary = report.cells[cell];
    lines.push(
      `| \`${cell}\` | ${summary.executed ? 'yes' : 'no'} | ${summary.applicable} | ${summary.covered} | ${summary.missing.length} | ${summary.unexpected.length} | ${summary.errors.length} | ${summary.status} |`
    );
  }

  const allErrors = ALL_CERT_CELLS.flatMap((cell) =>
    report.cells[cell].errors.map((err) => ({ cell, ...err }))
  );
  if (allErrors.length > 0) {
    lines.push(
      '',
      '## Contract Errors',
      '',
      '| Cell | Contract | Message |',
      '| --- | --- | --- |'
    );
    for (const err of allErrors) {
      lines.push(
        `| \`${err.cell}\` | \`${escapeCell(err.contract)}\` | ${escapeCell(err.message)} |`
      );
    }
  }

  const headerCells = ALL_CERT_CELLS.map((cell) => `\`${cell}\``).join(' | ');
  const sepCells = ALL_CERT_CELLS.map(() => '---').join(' | ');
  lines.push(
    '',
    '## Surface Coverage Matrix',
    '',
    `| Key | Kind | ${headerCells} |`,
    `| --- | --- | ${sepCells} |`
  );
  for (const row of report.rows) {
    const cellStatuses = ALL_CERT_CELLS.map((cell) => row.cells[cell].status).join(' | ');
    lines.push(`| \`${row.key}\` | \`${row.kind}\` | ${cellStatuses} |`);
  }
  lines.push('');
  return lines.join('\n');
}
