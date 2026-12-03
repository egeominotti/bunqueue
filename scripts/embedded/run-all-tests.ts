#!/usr/bin/env bun
/**
 * Run All Functional Tests (embedded mode)
 */

import type { Subprocess } from 'bun';
import { readdir } from 'fs/promises';
import {
  createSignalShutdown,
  parseConcurrency,
  parsePositiveInt,
  runTimedProcess,
  runWorkerPool,
  safeEmbeddedEnv,
  stopProcess,
} from '../shared/runner-utils';
import { parseTestSummary } from '../shared/test-summary';

const SCRIPTS_DIR = import.meta.dir;
const FILE_TIMEOUT_MS = parsePositiveInt(Bun.env.BUNQUEUE_TEST_FILE_TIMEOUT_MS, 180_000);

interface EmbeddedTestResult {
  file: string;
  name: string;
  success: boolean;
  output: string;
  passed: number;
  failed: number;
  timedOut: boolean;
  durationMs: number;
}

const activeTests = new Set<Subprocess>();
const shutdown = createSignalShutdown(async () => {
  await Promise.all([...activeTests].map((proc) => stopProcess(proc)));
  activeTests.clear();
});

export { parseConcurrency, safeEmbeddedEnv };

async function runTest(scriptPath: string): Promise<EmbeddedTestResult> {
  const name = scriptPath.replace('.ts', '').replace('test-', '');
  const startedAt = performance.now();

  try {
    const { stdout, stderr, exitCode, timedOut } = await runTimedProcess(
      [process.execPath, 'run', scriptPath],
      { cwd: SCRIPTS_DIR, env: safeEmbeddedEnv(), timeoutMs: FILE_TIMEOUT_MS, active: activeTests }
    );
    const output = stdout + (stderr ? `\nSTDERR: ${stderr}` : '');
    const success = exitCode === 0 && !timedOut;
    const summary = parseTestSummary(output, success ? 0 : 1);
    return {
      file: scriptPath,
      name,
      success,
      output,
      passed: summary.passed,
      failed: success ? summary.failed : Math.max(1, summary.failed),
      timedOut,
      durationMs: performance.now() - startedAt,
    };
  } catch (e) {
    return {
      file: scriptPath,
      name,
      success: false,
      output: `Error running test: ${e}`,
      passed: 0,
      failed: 1,
      timedOut: false,
      durationMs: performance.now() - startedAt,
    };
  }
}

function printResult(result: EmbeddedTestResult): void {
  const block: string[] = [];
  const lines = result.output.split('\n');
  const summaryStart = lines.findIndex((l) => l.includes('=== Summary ==='));
  if (result.success && summaryStart >= 0) {
    block.push(lines.slice(summaryStart).join('\n'));
  }
  if (!result.success) {
    block.push(result.output.trim() || '(no test output)');
    if (result.timedOut) block.push(`Timed out after ${FILE_TIMEOUT_MS}ms`);
  }
  const status = result.success ? '✅ PASSED' : '❌ FAILED';
  block.push(
    `TEST_FILE_RESULT ${JSON.stringify({ file: result.file, passed: result.passed, failed: result.failed, durationMs: Math.round(result.durationMs) })}`
  );
  block.push(`\n${status}: ${result.file}`);
  block.push('─'.repeat(60));
  console.log(block.join('\n'));
}

async function main() {
  const concurrency = parseConcurrency(Bun.env.BUNQUEUE_EMBEDDED_CONCURRENCY);
  console.log('╔════════════════════════════════════════════════════════════╗');
  console.log('║           bunqueue Functional Test Suite                   ║');
  console.log('╚════════════════════════════════════════════════════════════╝\n');

  const files = await readdir(SCRIPTS_DIR);
  const testFiles = files.filter((f) => f.startsWith('test-') && f.endsWith('.ts')).sort();

  console.log(`Found ${testFiles.length} test files (concurrency=${concurrency}):\n`);
  for (const file of testFiles) console.log(`  • ${file}`);
  console.log('\n' + '─'.repeat(60) + '\n');

  const completed = await runWorkerPool(
    testFiles,
    concurrency,
    () => shutdown.isStopping(),
    async (file) => {
      const result = await runTest(file);
      printResult(result);
      return result;
    }
  );
  if (shutdown.signalExitCode() !== null) return;

  console.log('\n' + '═'.repeat(60));
  console.log('\n📊 FINAL SUMMARY\n');

  const totalPassed = completed.reduce((sum, r) => sum + r.passed, 0);
  const totalFailed = completed.reduce((sum, r) => sum + r.failed, 0);
  const totalTests = completed.length;
  const passedTests = completed.filter((r) => r.success).length;
  const failedTests = completed.filter((r) => !r.success).length;

  console.log('┌─────────────────────────────────────┬────────┬────────┐');
  console.log('│ Test Suite                          │ Passed │ Failed │');
  console.log('├─────────────────────────────────────┼────────┼────────┤');

  for (const r of completed) {
    const name = r.name.padEnd(35);
    const passed = String(r.passed).padStart(6);
    const failed = String(r.failed).padStart(6);
    const status = r.success ? '✓' : '✗';
    console.log(`│ ${status} ${name} │ ${passed} │ ${failed} │`);
  }

  console.log('├─────────────────────────────────────┼────────┼────────┤');
  console.log(
    `│ ${'TOTAL'.padEnd(35)} │ ${String(totalPassed).padStart(6)} │ ${String(totalFailed).padStart(6)} │`
  );
  console.log('└─────────────────────────────────────┴────────┴────────┘');

  console.log(`\n📁 Test Suites: ${passedTests}/${totalTests} passed`);
  console.log(`📋 Individual Tests: ${totalPassed}/${totalPassed + totalFailed} passed`);

  if (failedTests > 0) {
    console.log('\n❌ Some tests failed!\n');
    console.log('Failed suites:');
    completed
      .filter((r) => !r.success)
      .forEach((r) => {
        console.log(`  • ${r.name}`);
      });
    await shutdown.finish(1);
  } else {
    console.log('\n✅ All tests passed!\n');
    await shutdown.finish(0);
  }
}

if (import.meta.main) {
  Bun.env.BUNQUEUE_EMBEDDED = '1';
  shutdown.install();
  main().catch((error) => {
    console.error(error);
    void shutdown.finish(1);
  });
}
