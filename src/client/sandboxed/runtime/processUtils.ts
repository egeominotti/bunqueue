import type { ChildProcess, ForkOptions } from 'node:child_process';
import { readFileSync } from 'node:fs';
import { createRequire } from 'node:module';
import { join } from 'node:path';
import { pathToFileURL } from 'node:url';

const CHILD_PROCESS_MODULE = 'node:child_process';

export interface ChildProcessModule {
  fork: (modulePath: string, args?: readonly string[], options?: ForkOptions) => ChildProcess;
  execFile: (
    file: string,
    args: readonly string[],
    options: { encoding: 'utf8'; timeout?: number },
    callback: (error: Error | null, stdout: string) => void
  ) => unknown;
}

export function loadChildProcess(): ChildProcessModule {
  const builtin = (globalThis.process as { getBuiltinModule?: (id: string) => unknown } | undefined)
    ?.getBuiltinModule;
  const baseUrl =
    typeof import.meta.url === 'string' && import.meta.url
      ? import.meta.url
      : pathToFileURL(join(process.cwd(), 'package.json')).href;
  const mod = (
    typeof builtin === 'function'
      ? builtin(CHILD_PROCESS_MODULE)
      : createRequire(baseUrl)(CHILD_PROCESS_MODULE)
  ) as Partial<ChildProcessModule> | undefined;
  if (typeof mod?.fork !== 'function') {
    throw new Error(
      'SandboxedWorker isolation="process" requires node:child_process in this runtime.'
    );
  }
  return mod as ChildProcessModule;
}

/**
 * Read child process RSS in bytes without hardcoding page size:
 * - Linux: parses `VmRSS:` (always in KiB) from `/proc/<pid>/status` (page-size agnostic on ARM64/x86).
 * - macOS: runs async `execFile('ps', ...)` so parent event loop is never blocked.
 */
export function readOsRssBytesAsync(pid: number, cp: ChildProcessModule): Promise<number | null> {
  if (process.platform === 'linux') {
    try {
      const status = readFileSync(`/proc/${pid}/status`, 'utf8');
      const match = /^VmRSS:\s+(\d+)\s+kB$/m.exec(status);
      const kb = match ? Number(match[1]) : NaN;
      return Promise.resolve(Number.isFinite(kb) && kb > 0 ? kb * 1024 : null);
    } catch {
      return Promise.resolve(null);
    }
  }
  if (process.platform === 'darwin' && typeof cp.execFile === 'function') {
    return new Promise((resolve) => {
      try {
        cp.execFile(
          'ps',
          ['-o', 'rss=', '-p', String(pid)],
          { encoding: 'utf8', timeout: 500 },
          (err, stdout) => {
            if (err) {
              resolve(null);
              return;
            }
            const kb = Number(stdout.trim());
            resolve(Number.isFinite(kb) && kb > 0 ? kb * 1024 : null);
          }
        );
      } catch {
        resolve(null);
      }
    });
  }
  return Promise.resolve(null);
}

const STRIP_NEXT_ARG_FLAGS = new Set([
  '--input-type',
  '--inspect-port',
  '--debug-port',
  '--inspect-brk-port',
]);

function isStrippedExecArg(arg: string): boolean {
  return (
    STRIP_NEXT_ARG_FLAGS.has(arg) ||
    arg.startsWith('--input-type=') ||
    arg === '--inspect' ||
    arg.startsWith('--inspect=') ||
    arg.startsWith('--inspect-') ||
    arg === '--debug' ||
    arg.startsWith('--debug=') ||
    arg.startsWith('--debug-')
  );
}

export function sanitizeExecArgv(source: readonly unknown[]): string[] {
  const filtered: string[] = [];
  for (let i = 0; i < source.length; i++) {
    const arg = source[i];
    if (typeof arg !== 'string') continue;
    if (isStrippedExecArg(arg)) {
      if (STRIP_NEXT_ARG_FLAGS.has(arg)) i++;
      continue;
    }
    filtered.push(arg);
  }
  return filtered;
}

export function buildExecArgv(
  smol: boolean,
  maxMemory: number,
  customExecArgv?: readonly unknown[]
): string[] {
  const filtered = sanitizeExecArgv(customExecArgv ?? process.execArgv);
  const isBun = Boolean((process.versions as Record<string, string | undefined>).bun);
  if (isBun) {
    if (smol && !filtered.includes('--smol')) filtered.push('--smol');
  } else if (
    Number.isFinite(maxMemory) &&
    maxMemory > 0 &&
    !filtered.some((a) => a.startsWith('--max-old-space-size'))
  ) {
    filtered.push(`--max-old-space-size=${Math.max(16, Math.ceil(maxMemory))}`);
  }
  return filtered;
}

const FORBIDDEN_OPTION_KEYS = new Set(['__proto__', 'constructor', 'prototype']);

export function buildForkOptions(opts: {
  readonly smol: boolean;
  readonly maxMemory: number;
  readonly workerForkOptions?: Record<string, unknown>;
}): ForkOptions {
  const user: Record<string, unknown> = {};
  if (opts.workerForkOptions) {
    for (const [key, value] of Object.entries(opts.workerForkOptions)) {
      if (FORBIDDEN_OPTION_KEYS.has(key) || value === undefined) continue;
      user[key] = value;
    }
  }
  const customExecArgv = Array.isArray(user.execArgv) ? user.execArgv : undefined;
  delete user.execArgv;
  delete user.serialization;
  let stdio: ForkOptions['stdio'] = ['ignore', 'inherit', 'inherit', 'ipc'];
  if (user.stdio !== undefined) {
    const rawStdio = user.stdio;
    if (Array.isArray(rawStdio)) {
      const copy = [...rawStdio];
      if (!copy.includes('ipc')) copy.push('ipc');
      stdio = copy as ForkOptions['stdio'];
    }
    delete user.stdio;
  } else if (user.silent === true) {
    stdio = undefined;
  }
  return {
    ...(user as ForkOptions),
    ...(stdio !== undefined ? { stdio } : {}),
    serialization: 'advanced',
    execArgv: buildExecArgv(opts.smol, opts.maxMemory, customExecArgv),
  };
}
