import type { WorkerProcess } from '../sandboxed/types';
import { buildFailureError } from '../sandboxed/runtime/sandboxError';
import { spawnSandboxWorker } from '../sandboxed/runtime/spawn';
import { cleanupWrapperScript, createWrapperScript } from '../sandboxed/wrapper';
import type { FlowJobData, Job, Processor, ProcessorContext } from '../types';
import {
  executeWorkerSandboxRpc,
  resolveProcessorPath,
  serializeWorkerSandboxJob,
  waitSandboxSlotReady,
  type PooledSlot,
} from './sandboxProcessorRpc';

const ORDERED_WORKER_RPC = new Set(['stream', 'updateProgress', 'checkpointResult']);

export interface WorkerSandboxOptions {
  readonly useWorkerThreads?: boolean;
  readonly workerForkOptions?: Record<string, unknown>;
  readonly workerThreadsOptions?: Record<string, unknown>;
}

export interface ResolvedWorkerProcessor<T, R, N extends string> {
  processor: Processor<T, R, N> | null;
  cleanup?: () => Promise<void>;
}

class SandboxProcessorPool {
  private readonly queueKey: string;
  private readonly processorPath: string;
  private readonly isolation: 'thread' | 'process';
  private readonly workerForkOptions?: Record<string, unknown>;
  private readonly workerThreadsOptions?: Record<string, unknown>;
  private wrapperPromise: Promise<string> | null = null;
  private wrapperPath: string | null = null;
  private readonly idle: PooledSlot[] = [];
  private readonly all = new Set<PooledSlot>();
  private closed = false;

  constructor(queueKey: string, processorPath: string, sandboxOpts?: WorkerSandboxOptions) {
    this.queueKey = queueKey;
    this.processorPath = processorPath;
    this.isolation = sandboxOpts?.useWorkerThreads === false ? 'process' : 'thread';
    this.workerForkOptions = sandboxOpts?.workerForkOptions;
    this.workerThreadsOptions = sandboxOpts?.workerThreadsOptions;
  }

  private ensureWrapper(): Promise<string> {
    if (this.wrapperPromise) return this.wrapperPromise;
    this.wrapperPromise = createWrapperScript(
      this.queueKey,
      this.processorPath,
      this.isolation
    ).then(
      (path) => {
        if (this.closed) {
          void cleanupWrapperScript(path);
          return path;
        }
        this.wrapperPath = path;
        return path;
      },
      (err) => {
        this.wrapperPromise = null;
        throw err;
      }
    );
    return this.wrapperPromise;
  }

  private waitThreadReady(slot: PooledSlot): Promise<void> {
    return waitSandboxSlotReady(slot, (dead) => {
      this.all.delete(dead);
      const idx = this.idle.indexOf(dead);
      if (idx >= 0) this.idle.splice(idx, 1);
    });
  }

  private async acquireSlot(): Promise<PooledSlot> {
    while (this.idle.length > 0) {
      const slot = this.idle.pop()!;
      if (!slot.process.terminated && slot.process.loading !== true) return slot;
    }
    if (this.closed) throw new Error('Worker closed');
    const wrapperPath = await this.ensureWrapper();
    if (this.closed) throw new Error('Worker closed');

    const thread = spawnSandboxWorker(wrapperPath, {
      isolation: this.isolation,
      smol: false,
      maxMemory: 256,
      memoryCheckInterval: 250,
      killGraceMs: 250,
      workerForkOptions: this.workerForkOptions,
      workerThreadsOptions: this.workerThreadsOptions,
    });
    const workerProcess: WorkerProcess = {
      worker: thread,
      busy: false,
      currentJob: null,
      currentToken: null,
      restarts: 0,
      timeoutId: null,
      lastIdleAt: Date.now(),
      terminated: false,
      crashed: false,
      retired: false,
      loading: true,
    };
    const slot: PooledSlot = { process: workerProcess, onMessage: null, onDeath: null };
    this.all.add(slot);
    try {
      await this.waitThreadReady(slot);
    } catch (err) {
      this.destroySlot(slot);
      throw err;
    }
    if (this.closed || workerProcess.loading) {
      this.destroySlot(slot);
      throw new Error(this.closed ? 'Worker closed' : 'Sandboxed processor not ready');
    }
    return slot;
  }
  private destroySlot(slot: PooledSlot): void {
    const cancel = slot.cancelReady;
    const onDeath = slot.onDeath;
    slot.cancelReady = undefined;
    slot.onMessage = null;
    slot.onDeath = null;
    this.all.delete(slot);
    const idx = this.idle.indexOf(slot);
    if (idx >= 0) this.idle.splice(idx, 1);
    if (!slot.process.terminated) {
      slot.process.terminated = true;
      try {
        slot.process.worker.terminate();
      } catch {}
    }
    cancel?.(new Error('Worker closed'));
    onDeath?.('Worker closed');
  }

  async run<T extends FlowJobData, R, N extends string>(
    job: Job<T, unknown, N>,
    context?: ProcessorContext
  ): Promise<R> {
    if (context?.signal.aborted) {
      throw context.signal.reason instanceof Error
        ? context.signal.reason
        : new Error('Job aborted');
    }
    const slot = await this.acquireSlot();
    slot.process.busy = true;
    // Sequential O(1)-memory side-effect chain: preserves order and never triggers unhandledRejection.
    let sideEffectTail: Promise<void> = Promise.resolve();
    const enqueueSideEffect = (run: () => Promise<unknown>): void => {
      sideEffectTail = sideEffectTail
        .then(() => run())
        .then(
          () => undefined,
          () => undefined
        );
    };

    return await new Promise<R>((resolve, reject) => {
      let settled = false;
      const signal = context?.signal;
      const finish = (ok: boolean, value: unknown, keepAlive: boolean): void => {
        if (settled) return;
        settled = true;
        signal?.removeEventListener('abort', onAbort);
        slot.onMessage = null;
        slot.onDeath = null;
        slot.process.busy = false;
        slot.process.lastIdleAt = Date.now();
        if (keepAlive && !this.closed && !slot.process.terminated) this.idle.push(slot);
        else this.destroySlot(slot);
        void sideEffectTail.finally(() => {
          if (ok) resolve(value as R);
          else reject(value);
        });
      };
      const onAbort = (): void => {
        finish(
          false,
          signal?.reason instanceof Error ? signal.reason : new Error('Job aborted'),
          false
        );
      };
      if (signal?.aborted) {
        onAbort();
        return;
      }
      signal?.addEventListener('abort', onAbort, { once: true });
      slot.onDeath = (reason) => finish(false, new Error(reason), false);
      slot.onMessage = (msg) => {
        if (msg.jobId !== job.id) return;
        if (msg.type === 'progress' && msg.progress !== undefined && msg.progress !== null) {
          const val = msg.progress;
          enqueueSideEffect(() => job.updateProgress(val));
        } else if (msg.type === 'log' && msg.message !== undefined) {
          const message = msg.message;
          enqueueSideEffect(() => job.log(message));
        } else if (msg.type === 'stream') {
          const opts = msg.event !== undefined ? { event: msg.event } : undefined;
          enqueueSideEffect(() => job.stream(msg.data, opts));
        } else if (msg.type === 'rpc') {
          const runRpc = () =>
            executeWorkerSandboxRpc({
              thread: slot.process.worker,
              isTerminated: () => slot.process.terminated,
              job,
              message: msg,
            });
          if (msg.method && ORDERED_WORKER_RPC.has(msg.method)) enqueueSideEffect(runRpc);
          else void runRpc();
        } else if (msg.type === 'result') {
          finish(true, msg.result, true);
        } else if (msg.type === 'error' || msg.type === 'fail') {
          const err = buildFailureError(msg.error ?? 'Sandboxed processor failed', {
            errorName: msg.errorName,
            stack: msg.stack,
            unrecoverable: msg.unrecoverable,
            controlFlow: msg.controlFlow,
          });
          // Processor async body may still be executing after explicit job.fail(); retire thread.
          finish(false, err, msg.type === 'error');
        }
      };

      try {
        slot.process.worker.postMessage({
          type: 'job',
          job: serializeWorkerSandboxJob(job),
        });
      } catch (postErr) {
        finish(false, postErr, false);
      }
    });
  }

  async cleanup(): Promise<void> {
    this.closed = true;
    for (const slot of [...this.all]) this.destroySlot(slot);
    this.idle.length = 0;
    const pendingPath = this.wrapperPromise ? await this.wrapperPromise.catch(() => null) : null;
    const path = this.wrapperPath ?? pendingPath;
    this.wrapperPath = null;
    this.wrapperPromise = null;
    if (path) await cleanupWrapperScript(path);
  }
}

export function resolveWorkerProcessor<T, R, N extends string>(
  queueKey: string,
  processor: string | URL | null | undefined | Processor<T, R, N>,
  sandboxOpts?: WorkerSandboxOptions
): ResolvedWorkerProcessor<T, R, N> {
  if (processor === null || processor === undefined) return { processor: null };
  if (typeof processor === 'function') return { processor };
  if (typeof processor === 'string' || processor instanceof URL) {
    const resolvedPath = resolveProcessorPath(processor);
    const pool = new SandboxProcessorPool(queueKey, resolvedPath, sandboxOpts);
    return {
      processor: (job, context) => pool.run(job, context),
      cleanup: () => pool.cleanup(),
    };
  }
  throw new TypeError(
    `Worker processor must be a function, file path string, file URL, or null (got ${typeof processor})`
  );
}
