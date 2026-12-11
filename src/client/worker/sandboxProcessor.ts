import { fileURLToPath } from 'node:url';
import type { IPCResponse, WorkerProcess } from '../sandboxed/types';
import { spawnSandboxThread } from '../sandboxed/runtime/spawn';
import { READY_TIMEOUT_MS, type ThreadEvents } from '../sandboxed/runtime/thread';
import { cleanupWrapperScript, createWrapperScript } from '../sandboxed/wrapper';
import type { FlowJobData, Job, Processor, ProcessorContext } from '../types';
import { executeWorkerSandboxRpc } from './sandboxProcessorRpc';

export interface ResolvedWorkerProcessor<T, R, N extends string> {
  processor: Processor<T, R, N> | null;
  cleanup?: () => Promise<void>;
}

interface PooledSlot {
  process: WorkerProcess;
  onMessage: ((msg: IPCResponse) => void) | null;
  onDeath: ((reason: string) => void) | null;
  cancelReady?: (reason: Error) => void;
}

function resolveProcessorPath(processor: string | URL): string {
  if (processor instanceof URL) {
    if (processor.protocol !== 'file:') {
      throw new TypeError(
        `Worker processor URL must use file: protocol (got ${processor.protocol})`
      );
    }
    return fileURLToPath(processor);
  }
  if (processor.trim().length === 0) {
    throw new TypeError('Worker processor path must be a non-empty string');
  }
  return processor.startsWith('file://') ? fileURLToPath(processor) : processor;
}

class SandboxProcessorPool {
  private readonly queueKey: string;
  private readonly processorPath: string;
  private wrapperPromise: Promise<string> | null = null;
  private wrapperPath: string | null = null;
  private readonly idle: PooledSlot[] = [];
  private readonly all = new Set<PooledSlot>();
  private closed = false;

  constructor(queueKey: string, processorPath: string) {
    this.queueKey = queueKey;
    this.processorPath = processorPath;
  }

  private ensureWrapper(): Promise<string> {
    if (this.wrapperPromise) return this.wrapperPromise;
    this.wrapperPromise = createWrapperScript(this.queueKey, this.processorPath).then(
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
    const thread = slot.process.worker as unknown as ThreadEvents;
    return new Promise((resolve, reject) => {
      let settled = false;
      const timer = setTimeout(() => {
        settle(new Error('Sandboxed processor did not become ready in time'));
      }, READY_TIMEOUT_MS);
      const settle = (err?: Error): void => {
        if (settled) return;
        settled = true;
        clearTimeout(timer);
        slot.cancelReady = undefined;
        if (err) reject(err);
        else resolve();
      };
      slot.cancelReady = (err) => settle(err);
      const handleDeath = (reason: string): void => {
        settle(new Error(reason));
        if (!slot.process.terminated) {
          slot.process.terminated = true;
          this.all.delete(slot);
          const idx = this.idle.indexOf(slot);
          if (idx >= 0) this.idle.splice(idx, 1);
          slot.onDeath?.(reason);
        }
      };
      thread.onmessage = (event) => {
        if (event.data.type === 'ready') {
          slot.process.loading = false;
          settle();
          return;
        }
        slot.onMessage?.(event.data);
      };
      thread.onerror = (error) => handleDeath(error.message || 'uncaught error in the processor');
      thread.addEventListener?.('close', (event) => {
        handleDeath(`thread exited with code ${event.code ?? 'unknown'}`);
      });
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

    const thread = spawnSandboxThread(wrapperPath, { smol: false, maxMemory: 256 });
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
          if (msg.method === 'stream' || msg.method === 'updateProgress') enqueueSideEffect(runRpc);
          else void runRpc();
        } else if (msg.type === 'result') {
          finish(true, msg.result, true);
        } else if (msg.type === 'error') {
          finish(false, new Error(msg.error ?? 'Sandboxed processor failed'), true);
        } else if (msg.type === 'fail') {
          // Processor async body may still be executing after explicit job.fail(); retire thread.
          finish(false, new Error(msg.error ?? 'Sandboxed processor failed'), false);
        }
      };

      try {
        slot.process.worker.postMessage({
          type: 'job',
          job: {
            id: job.id,
            name: job.name,
            data: job.data,
            queue: job.queueName,
            attempts: job.attemptsMade,
            parentId: job.parent?.id ?? null,
            processedBy: job.processedBy,
          },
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
  processor: string | URL | null | undefined | Processor<T, R, N>
): ResolvedWorkerProcessor<T, R, N> {
  if (processor === null || processor === undefined) return { processor: null };
  if (typeof processor === 'function') return { processor };
  if (typeof processor === 'string' || processor instanceof URL) {
    const resolvedPath = resolveProcessorPath(processor);
    const pool = new SandboxProcessorPool(queueKey, resolvedPath);
    return {
      processor: (job, context) => pool.run(job, context),
      cleanup: () => pool.cleanup(),
    };
  }
  throw new TypeError(
    `Worker processor must be a function, file path string, file URL, or null (got ${typeof processor})`
  );
}
