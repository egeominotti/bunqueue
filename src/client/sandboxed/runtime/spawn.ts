import type { SandboxedIsolationMode, SandboxThread } from '../types';
import { SandboxProcess } from './processAdapter';
import { sanitizeExecArgv } from './processUtils';

const FORBIDDEN_THREAD_KEYS = new Set([
  '__proto__',
  'constructor',
  'prototype',
  'smol',
  'maxMemory',
]);

function sanitizeThreadOptions(opts: Record<string, unknown> | undefined): Record<string, unknown> {
  if (!opts) return {};
  const out: Record<string, unknown> = {};
  for (const [key, value] of Object.entries(opts)) {
    if (FORBIDDEN_THREAD_KEYS.has(key) || value === undefined) continue;
    if (key === 'execArgv') {
      if (Array.isArray(value)) out.execArgv = sanitizeExecArgv(value);
      continue;
    }
    out[key] = value;
  }
  return out;
}

/**
 * Isolated thread spawn boundary rewritten by `scripts/client-portable/transform.ts`
 * so both `SandboxedWorker` and `Worker(name, string | URL)` stay portable across
 * Bun, Node, Deno, and Cloudflare Workers.
 */
export function spawnSandboxThread(
  wrapperPath: string,
  opts: { smol: boolean; maxMemory: number; workerThreadsOptions?: Record<string, unknown> }
): Worker {
  const merged = {
    ...sanitizeThreadOptions(opts.workerThreadsOptions),
    smol: opts.smol,
    maxMemory: opts.maxMemory,
  };
  return new Worker(wrapperPath, merged as WorkerOptions);
}

/** Spawn either a worker thread or an isolated OS child process based on `isolation`. */
export function spawnSandboxWorker(
  wrapperPath: string,
  opts: {
    isolation: SandboxedIsolationMode;
    smol: boolean;
    maxMemory: number;
    memoryCheckInterval: number;
    killGraceMs: number;
    workerForkOptions?: Record<string, unknown>;
    workerThreadsOptions?: Record<string, unknown>;
  }
): SandboxThread {
  if (opts.isolation === 'process') {
    return new SandboxProcess(wrapperPath, {
      smol: opts.smol,
      maxMemory: opts.maxMemory,
      memoryCheckInterval: opts.memoryCheckInterval,
      killGraceMs: opts.killGraceMs,
      workerForkOptions: opts.workerForkOptions,
    });
  }
  return spawnSandboxThread(wrapperPath, {
    smol: opts.smol,
    maxMemory: opts.maxMemory,
    workerThreadsOptions: opts.workerThreadsOptions,
  });
}
