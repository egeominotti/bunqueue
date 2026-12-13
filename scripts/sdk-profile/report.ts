import { existsSync, mkdirSync, readFileSync, writeFileSync } from 'node:fs';
import { join } from 'node:path';
import { renderProfileMarkdown } from './report-markdown';
import {
  validateLeakProof,
  type ProfileRuntime,
  type ProfileSummaryJson,
  type RuntimeProfileOutput,
} from './types';

export function isProfileSummaryOk(
  runtimes: readonly ProfileRuntime[],
  results: Partial<Record<ProfileRuntime, RuntimeProfileOutput>>
): boolean {
  if (runtimes.length === 0) return false;
  return runtimes.every((rt) => {
    const out = results[rt];
    if (!out || out.errors.length > 0) return false;
    if (out.leakProof && validateLeakProof(out.leakProof).length > 0) return false;
    if (rt !== 'workers' && !out.cpuProfile) return false;
    return true;
  });
}

export function loadBaselineSummary(baselinePath: string): ProfileSummaryJson {
  if (!existsSync(baselinePath)) {
    throw new Error(`Baseline summary file not found: ${baselinePath}`);
  }
  const parsed = JSON.parse(readFileSync(baselinePath, 'utf8')) as ProfileSummaryJson;
  if (!parsed || typeof parsed !== 'object' || !parsed.results || !Array.isArray(parsed.runtimes)) {
    throw new Error(`Invalid baseline summary JSON at ${baselinePath}`);
  }
  return parsed;
}

export function writeProfileReport(
  outDir: string,
  summary: ProfileSummaryJson,
  baseline?: ProfileSummaryJson,
  baselinePath?: string
): { mdPath: string; jsonPath: string } {
  mkdirSync(outDir, { recursive: true });
  const mdPath = join(outDir, 'summary.md');
  const jsonPath = join(outDir, 'summary.json');
  writeFileSync(jsonPath, `${JSON.stringify(summary, null, 2)}\n`, 'utf8');
  writeFileSync(mdPath, renderProfileMarkdown(summary, baseline, baselinePath), 'utf8');
  return { mdPath, jsonPath };
}
