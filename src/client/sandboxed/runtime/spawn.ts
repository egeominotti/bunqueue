import type { SandboxedIsolationMode, SandboxThread } from '../types';
import { SandboxProcess } from './processAdapter';

/**
 * Isolated thread spawn boundary rewritten by `scripts/client-portable/transform.ts`
 * so both `SandboxedWorker` and `Worker(name, string | URL)` stay portable across
 * Bun, Node, Deno, and Cloudflare Workers.
 */
export function spawnSandboxThread(
  wrapperPath: string,
  opts: { smol: boolean; maxMemory: number }
): Worker {
  return new Worker(wrapperPath, opts as WorkerOptions);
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
  }
): SandboxThread {
  if (opts.isolation === 'process') {
    return new SandboxProcess(wrapperPath, {
      smol: opts.smol,
      maxMemory: opts.maxMemory,
      memoryCheckInterval: opts.memoryCheckInterval,
      killGraceMs: opts.killGraceMs,
    });
  }
  return spawnSandboxThread(wrapperPath, { smol: opts.smol, maxMemory: opts.maxMemory });
}
