/** Worker-thread boundary for the canonical sandbox pool and generated wrapper. */
import { mkdtempSync, readFileSync, rmSync, writeFileSync } from 'node:fs';
import { createRequire } from 'node:module';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { pathToFileURL } from 'node:url';
import type { Worker as NodeWorker } from 'node:worker_threads';

const WORKER_THREADS_MODULE = 'node:worker_threads';

const BRIDGE = `
import { parentPort as __bunqueueParentPort } from 'node:worker_threads';
globalThis.self = globalThis;
globalThis.postMessage = (message) => __bunqueueParentPort.postMessage(message);
__bunqueueParentPort.on('message', (data) => {
  Promise.resolve().then(() => globalThis.onmessage?.({ data })).catch((error) => {
    queueMicrotask(() => { throw error; });
  });
});
`;

export interface ThreadError {
  message: string;
  error: Error;
}

export interface ThreadWorkerOptions {
  smol?: boolean;
  maxMemory?: number;
}

/** Lazy-load node:worker_threads so edge/Workers consumers never import it eagerly. */
function loadWorkerCtor(): typeof NodeWorker {
  const builtin = (globalThis.process as { getBuiltinModule?: (id: string) => unknown } | undefined)
    ?.getBuiltinModule;
  const baseUrl =
    typeof import.meta.url === 'string' && import.meta.url
      ? import.meta.url
      : pathToFileURL(join(process.cwd(), 'package.json')).href;
  const mod = (
    typeof builtin === 'function'
      ? builtin(WORKER_THREADS_MODULE)
      : createRequire(baseUrl)(WORKER_THREADS_MODULE)
  ) as { Worker?: typeof NodeWorker } | undefined;
  if (!mod?.Worker) {
    throw new Error('SandboxedWorker requires node:worker_threads in this runtime.');
  }
  return mod.Worker;
}

export class ThreadWorker {
  onmessage: ((event: { data: unknown }) => void) | null = null;
  onerror: ((event: ThreadError) => void) | null = null;
  private readonly worker: NodeWorker;
  private readonly directory: string;
  private intentionalExit = false;
  private reportedError = false;
  private termination: Promise<number> | undefined;

  constructor(wrapperPath: string, options: ThreadWorkerOptions = {}) {
    const WorkerCtor = loadWorkerCtor();
    // The canonical wrapper contains JavaScript but uses a .ts filename.
    // A private .mjs copy works on Node 20 without a TypeScript loader and
    // retains file-based resolution for the absolute processor import.
    const source = readFileSync(wrapperPath, 'utf8');
    this.directory = mkdtempSync(join(tmpdir(), 'bunqueue-thread-'));
    const entry = join(this.directory, 'wrapper.mjs');
    const maxMemory = options.maxMemory;
    const resourceLimits =
      typeof maxMemory === 'number' && Number.isFinite(maxMemory) && maxMemory > 0
        ? { maxOldGenerationSizeMb: maxMemory }
        : undefined;
    try {
      writeFileSync(entry, BRIDGE + source, { mode: 0o600 });
      this.worker = new WorkerCtor(entry, {
        ...(resourceLimits !== undefined && { resourceLimits }),
        // Parent stdin/eval module selection does not apply to a worker file.
        execArgv: process.execArgv.filter(
          (argument, index, arguments_) =>
            argument !== '--input-type' &&
            !argument.startsWith('--input-type=') &&
            arguments_[index - 1] !== '--input-type'
        ),
      });
    } catch (error) {
      this.cleanup();
      throw error;
    }
    this.worker.on('message', (data: unknown) => {
      if (!this.intentionalExit) this.onmessage?.({ data });
    });
    this.worker.on('error', (error: Error) => this.reportError(error));
    this.worker.on('exit', (code) => {
      this.cleanup();
      this.reportError(new Error(`Sandboxed worker exited unexpectedly with code ${code}`));
    });
  }

  postMessage(message: unknown): void {
    if (!this.intentionalExit) this.worker.postMessage(message);
  }

  terminate(): Promise<number> {
    this.intentionalExit = true;
    this.termination ??= this.worker.terminate().finally(() => this.cleanup());
    return this.termination;
  }

  private reportError(error: Error): void {
    if (this.intentionalExit || this.reportedError) return;
    this.reportedError = true;
    this.onerror?.({ message: error.message, error });
  }

  private cleanup(): void {
    try {
      rmSync(this.directory, { recursive: true, force: true });
    } catch {
      // Best-effort cleanup; directory may already be removed or locked on Windows.
    }
  }
}
