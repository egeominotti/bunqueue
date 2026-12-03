#!/usr/bin/env bun
import { runCommand } from './skill-eval-process';

// One shared epoch-millisecond deadline survives helper process restarts. Bun's
// hrtime/performance counters are process-relative and cannot carry this budget.
const now = (): number => Date.now();
const [mode, budget, ...command] = Bun.argv.slice(2);
if (mode === '--now') {
  // Write a plain string so FORCE_COLOR=1 (e.g. bun test --parallel on a PTY) never
  // wraps the numeric timestamp in ANSI color escapes.
  process.stdout.write(`${now()}\n`);
  process.exit(0);
}
const hasBudget = typeof budget === 'string' && budget.trim().length > 0;
const numericBudget = hasBudget ? Number(budget) : Number.NaN;
let timeoutMs: number;
if (mode === '--until' && Number.isSafeInteger(numericBudget) && command.length) {
  timeoutMs = numericBudget - now();
} else if (
  mode === '--timeout' &&
  Number.isFinite(numericBudget) &&
  numericBudget > 0 &&
  command.length
) {
  timeoutMs = Math.max(1, Math.ceil(numericBudget * 1000));
} else {
  process.exit(125);
}
if (timeoutMs <= 0) process.exit(124);
try {
  const result = await runCommand(command, { cwd: process.cwd(), timeoutMs, env: process.env });
  process.stdout.write(result.out);
  process.stderr.write(result.err);
  process.exit(result.timedOut ? 124 : result.code);
} catch (error) {
  console.error(String(error));
  process.exit(125);
}
