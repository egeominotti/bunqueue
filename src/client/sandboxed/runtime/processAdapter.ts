/**
 * True OS child-process isolation adapter for SandboxedWorker (`isolation: 'process'`).
 *
 * Uses `node:child_process` `fork()` with `serialization: 'advanced'` (structured clone
 * across Bun, Node 20/22/24, and Deno) and lazy module resolution so Cloudflare Workers
 * never load `node:child_process` eagerly. Enforces hard OS RSS limits (`maxMemory` MB)
 * via `/proc/<pid>/status` (`VmRSS:`) on Linux and async IPC + `ps` fallback on macOS, escalates
 * `SIGTERM` -> `SIGKILL` on termination, and guarantees zero orphan child processes.
 */

import type { ChildProcess } from 'node:child_process';
import { safeInterval, safeTimeout, type SafeTimer } from '../../../shared/timers';
import type { IPCResponse, SandboxThread } from '../types';
import {
  buildForkOptions,
  loadChildProcess,
  readOsRssBytesAsync,
  type ChildProcessModule,
} from './processUtils';

const LIVE_CHILDREN = new Set<ChildProcess>();
let exitHookRegistered = false;

function ensureExitCleanup(): void {
  if (exitHookRegistered) return;
  exitHookRegistered = true;
  process.once('exit', () => {
    for (const child of LIVE_CHILDREN) {
      try {
        child.kill('SIGKILL');
      } catch {
        // Child may already be dead.
      }
    }
    LIVE_CHILDREN.clear();
  });
}

export interface SandboxProcessOptions {
  readonly smol: boolean;
  readonly maxMemory: number;
  readonly memoryCheckInterval: number;
  readonly killGraceMs: number;
  readonly workerForkOptions?: Record<string, unknown>;
}

export class SandboxProcess implements SandboxThread {
  onmessage: ((event: { data: IPCResponse }) => void) | null = null;
  onerror: ((event: { message: string }) => void) | null = null;

  private readonly child: ChildProcess;
  private readonly cp: ChildProcessModule;
  private readonly maxMemoryBytes: number;
  private readonly maxMemoryMb: number;
  private readonly killGraceMs: number;
  private memTimer: SafeTimer | null = null;
  private lastIpcRssAt = Date.now();
  private lastOsRssAt = 0;
  private osRssInFlight = false;
  private killedByWatchdog = false;
  private intentionalExit = false;
  private exited = false;
  private reportedDeath = false;
  private terminationPromise: Promise<void> | null = null;
  private readonly exitResolvers: Array<() => void> = [];

  constructor(wrapperPath: string, opts: SandboxProcessOptions) {
    this.cp = loadChildProcess();
    ensureExitCleanup();
    this.maxMemoryMb = opts.maxMemory;
    this.maxMemoryBytes = opts.maxMemory * 1024 * 1024;
    this.killGraceMs = opts.killGraceMs;

    this.child = this.cp.fork(wrapperPath, [], buildForkOptions(opts));
    LIVE_CHILDREN.add(this.child);

    this.child.on('message', (data: unknown) => {
      if (this.intentionalExit) return;
      if (data && typeof data === 'object') {
        const type = (data as { type?: unknown }).type;
        if (type === '__mem_report__') {
          const rss = Number((data as { rss?: unknown }).rss);
          if (Number.isFinite(rss) && rss > 0) {
            this.lastIpcRssAt = Date.now();
            this.enforceRssLimit(rss);
          }
          return;
        }
        if (type === '__fatal_error__') {
          const msg = (data as { message?: unknown }).message;
          this.reportDeath(typeof msg === 'string' && msg ? msg : 'Child process fatal error');
          return;
        }
      }
      this.onmessage?.({ data: data as IPCResponse });
    });

    this.child.on('error', (error: Error) => {
      if (typeof this.child.pid !== 'number') {
        this.markExited();
      }
      this.reportDeath(error.message || 'Child process error');
    });

    this.child.on('exit', (code, signal) => {
      this.markExited();
      if (!this.intentionalExit) {
        const detail = signal ? `signal ${signal}` : `code ${code ?? 'unknown'}`;
        this.reportDeath(`child process exited with ${detail}`);
      }
    });

    if (
      opts.memoryCheckInterval > 0 &&
      Number.isFinite(this.maxMemoryBytes) &&
      this.maxMemoryBytes > 0
    ) {
      this.startWatchdog(opts.memoryCheckInterval);
    }
  }

  postMessage(message: unknown): void {
    if (this.intentionalExit || this.exited) {
      throw new Error('Sandbox process already terminated');
    }
    if (!this.child.connected) {
      throw new Error('Sandbox process IPC channel is disconnected');
    }
    this.child.send(message as Parameters<ChildProcess['send']>[0]);
  }

  terminate(force = false): Promise<void> {
    this.intentionalExit = true;
    this.stopWatchdog();
    if (this.exited) return Promise.resolve();
    const shouldForce = force || this.killedByWatchdog;
    if (this.terminationPromise) {
      if (shouldForce) this.forceKill();
      return this.terminationPromise;
    }

    this.terminationPromise = new Promise<void>((resolve) => {
      if (this.exited) {
        resolve();
        return;
      }
      let escalateTimer: SafeTimer | null = null;
      const done = (): void => {
        if (escalateTimer) {
          escalateTimer.clear();
          escalateTimer = null;
        }
        resolve();
      };
      this.exitResolvers.push(done);
      if (shouldForce || this.killGraceMs <= 0) {
        if (!this.forceKill()) done();
        return;
      }
      this.safeDisconnect();
      let signaled = false;
      try {
        signaled = this.child.kill('SIGTERM');
      } catch {
        signaled = false;
      }
      if (!signaled) {
        done();
        return;
      }
      escalateTimer = safeTimeout(() => {
        escalateTimer = null;
        if (!this.exited && !this.forceKill()) done();
      }, this.killGraceMs);
    });
    return this.terminationPromise;
  }

  private markExited(): void {
    this.exited = true;
    LIVE_CHILDREN.delete(this.child);
    this.stopWatchdog();
    for (const resolve of this.exitResolvers.splice(0)) resolve();
  }

  private startWatchdog(intervalMs: number): void {
    this.memTimer = safeInterval(() => {
      if (this.intentionalExit || this.exited) {
        this.stopWatchdog();
        return;
      }
      const pid = this.child.pid;
      if (typeof pid !== 'number') return;
      if (process.platform === 'linux') {
        this.pollOsRss(pid);
        return;
      }
      if (this.child.connected) {
        try {
          this.child.send({ type: '__mem_check__' }, undefined, undefined, () => undefined);
        } catch {}
      }
      const now = Date.now();
      if (now - this.lastIpcRssAt >= intervalMs * 2 || now - this.lastOsRssAt >= intervalMs * 2) {
        this.lastOsRssAt = now;
        this.pollOsRss(pid);
      }
    }, intervalMs);
  }

  private pollOsRss(pid: number): void {
    if (this.osRssInFlight) return;
    this.osRssInFlight = true;
    void readOsRssBytesAsync(pid, this.cp)
      .then((rss) => {
        if (rss !== null) this.enforceRssLimit(rss);
      })
      .finally(() => {
        this.osRssInFlight = false;
      });
  }

  private enforceRssLimit(rssBytes: number): void {
    if (rssBytes <= this.maxMemoryBytes || this.intentionalExit || this.exited) return;
    const rssMb = Math.round(rssBytes / (1024 * 1024));
    this.killedByWatchdog = true;
    this.stopWatchdog();
    this.forceKill();
    this.reportDeath(`Child process exceeded maxMemory (${this.maxMemoryMb}MB; RSS ${rssMb}MB)`);
  }

  private safeDisconnect(): void {
    try {
      if (this.child.connected) this.child.disconnect();
    } catch {}
  }

  private forceKill(): boolean {
    this.safeDisconnect();
    try {
      return this.child.kill('SIGKILL');
    } catch {
      return false;
    }
  }

  private stopWatchdog(): void {
    if (!this.memTimer) return;
    this.memTimer.clear();
    this.memTimer = null;
  }

  private reportDeath(reason: string): void {
    if (this.intentionalExit || this.reportedDeath) return;
    this.reportedDeath = true;
    this.onerror?.({ message: reason });
  }
}
