import { fileURLToPath } from 'node:url';
import { buildFailureError } from '../sandboxed/runtime/sandboxError';
import { READY_TIMEOUT_MS, type ThreadEvents } from '../sandboxed/runtime/thread';
import type {
  IPCResponse,
  SandboxControlFlowKind,
  SandboxThread,
  WorkerProcess,
} from '../sandboxed/types';
import type { FlowJobData, Job } from '../types';
import { persistJobCheckpoint } from './checkpointHook';

export interface PooledSlot {
  process: WorkerProcess;
  onMessage: ((msg: IPCResponse) => void) | null;
  onDeath: ((reason: string) => void) | null;
  cancelReady?: (reason: Error) => void;
}

export function waitSandboxSlotReady(
  slot: PooledSlot,
  onSlotDead: (slot: PooledSlot) => void
): Promise<void> {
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
        onSlotDead(slot);
        slot.onDeath?.(reason);
      }
    };
    thread.onmessage = (event) => {
      if (!event?.data || typeof event.data !== 'object') return;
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

export function serializeWorkerSandboxJob<T extends FlowJobData, N extends string>(
  job: Job<T, unknown, N>
): Record<string, unknown> {
  return {
    id: job.id,
    name: job.name,
    data: job.data,
    queue: job.queueName,
    queueName: job.queueName,
    prefix: job.prefix,
    queueQualifiedName: job.queueQualifiedName,
    attempts: job.attemptsMade,
    attemptsMade: job.attemptsMade,
    attemptsStarted: job.attemptsStarted,
    opts: job.opts,
    timestamp: job.timestamp,
    progress: job.progress,
    delay: job.delay,
    priority: job.priority,
    stalledCounter: job.stalledCounter,
    ...(job.processedOn !== undefined ? { processedOn: job.processedOn } : {}),
    ...(job.finishedOn !== undefined ? { finishedOn: job.finishedOn } : {}),
    ...(job.deduplicationId !== undefined ? { deduplicationId: job.deduplicationId } : {}),
    ...(job.opts?.debounce?.id !== undefined ? { debounceId: job.opts.debounce.id } : {}),
    ...(job.repeatJobKey !== undefined ? { repeatJobKey: job.repeatJobKey } : {}),
    stacktrace: job.stacktrace,
    parentId: job.parent?.id ?? null,
    processedBy: job.processedBy,
    returnvalue: job.returnvalue,
    returnValue: job.returnvalue,
    ...(job.token !== undefined ? { token: job.token } : {}),
    ...(job.gid !== undefined ? { gid: job.gid } : {}),
    ...(job.deferredFailure !== undefined ? { deferredFailure: job.deferredFailure } : {}),
  };
}

export function resolveProcessorPath(processor: string | URL): string {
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

function buildRpcFailureError(meta: Record<string, unknown> | undefined): Error {
  const message = typeof meta?.error === 'string' ? meta.error : 'Job failed';
  return buildFailureError(message, {
    errorName: typeof meta?.errorName === 'string' ? meta.errorName : undefined,
    stack: typeof meta?.stack === 'string' ? meta.stack : undefined,
    unrecoverable: meta?.unrecoverable === true,
    controlFlow:
      typeof meta?.controlFlow === 'string'
        ? (meta.controlFlow as SandboxControlFlowKind)
        : undefined,
  });
}

async function invokeWorkerSandboxRpc<T extends FlowJobData, N extends string>(
  job: Job<T, unknown, N>,
  method: string,
  args: unknown[]
): Promise<unknown> {
  switch (method) {
    case 'updateProgress':
      await job.updateProgress(args[0] as number);
      return undefined;
    case 'checkpointResult':
      (job as { returnvalue?: unknown }).returnvalue = args[0];
      await persistJobCheckpoint(job, args[0]);
      return true;
    case 'stream':
      return await job.stream(args[0], args[1] as { event?: string } | undefined);
    case 'updateData':
      await job.updateData(args[0] as T);
      return undefined;
    case 'extendLock': {
      const token = typeof args[0] === 'string' ? args[0] : (job.token ?? '');
      const duration = (typeof args[0] === 'number' ? args[0] : args[1]) as number;
      return await job.extendLock(token, duration);
    }
    case 'getState':
    case 'isWaiting':
    case 'isActive':
    case 'isDelayed':
    case 'isCompleted':
    case 'isFailed':
    case 'isWaitingChildren':
    case 'getChildrenValues':
    case 'getFailedChildrenValues':
    case 'getIgnoredChildrenFailures':
      return await job[method]();
    case 'getDependencies':
      return await job.getDependencies(args[0] as Parameters<Job['getDependencies']>[0]);
    case 'getDependenciesCount':
      return await job.getDependenciesCount(args[0] as Parameters<Job['getDependenciesCount']>[0]);
    case 'moveToDelayed':
      await job.moveToDelayed(
        args[0] as number,
        (args[1] as string | undefined) ?? job.token,
        args[2] as Parameters<Job['moveToDelayed']>[2]
      );
      return undefined;
    case 'moveToWait':
      return await job.moveToWait((args[0] as string | undefined) ?? job.token);
    case 'moveToWaitingChildren':
      return await job.moveToWaitingChildren(
        (args[0] as string | undefined) ?? job.token,
        args[1] as Parameters<Job['moveToWaitingChildren']>[1]
      );
    case 'moveToCompleted':
      return await job.moveToCompleted(args[0], (args[1] as string | undefined) ?? job.token);
    case 'moveToFailed':
      await job.moveToFailed(
        buildRpcFailureError(args[0] as Record<string, unknown> | undefined),
        (args[1] as string | undefined) ?? job.token
      );
      return undefined;
    case 'discard':
      job.discard();
      return undefined;
    case 'changeDelay':
      await job.changeDelay(args[0] as number);
      return undefined;
    case 'changePriority':
      await job.changePriority(args[0] as Parameters<Job['changePriority']>[0]);
      return undefined;
    case 'promote':
      await job.promote();
      return undefined;
    case 'remove':
      await job.remove(args[0] as Parameters<Job['remove']>[0]);
      return undefined;
    case 'retry':
      await job.retry(
        args[0] as Parameters<Job['retry']>[0],
        args[1] as Parameters<Job['retry']>[1]
      );
      return undefined;
    case 'clearLogs':
      await job.clearLogs(args[0] as number | undefined);
      return undefined;
    case 'removeChildDependency':
      return await job.removeChildDependency();
    case 'removeDeduplicationKey':
      return await job.removeDeduplicationKey();
    case 'removeUnprocessedChildren':
      await job.removeUnprocessedChildren();
      return undefined;
    case 'toJSON':
      return job.toJSON();
    case 'asJSON':
      return job.asJSON();
    case 'asJSONSandbox':
      return job.asJSONSandbox();
    default:
      throw new Error(`Unsupported sandbox RPC method: ${method}`);
  }
}

/** Execute one IPC RPC request from `Worker(name, string | URL)` and post `rpc-result`. */
export async function executeWorkerSandboxRpc<T extends FlowJobData, N extends string>(params: {
  thread: SandboxThread;
  isTerminated: () => boolean;
  job: Job<T, unknown, N>;
  message: IPCResponse;
}): Promise<void> {
  const { thread, isTerminated, job, message } = params;
  const callId = message.callId;
  if (typeof callId !== 'number' || typeof message.method !== 'string') return;
  const reply = (payload: Record<string, unknown>): void => {
    if (isTerminated()) return;
    try {
      thread.postMessage(payload);
    } catch (cloneErr) {
      if (payload.ok !== true || isTerminated()) return;
      const errMsg = cloneErr instanceof Error ? cloneErr.message : String(cloneErr);
      try {
        thread.postMessage({
          type: 'rpc-result',
          callId,
          ok: false,
          error: `RPC result is not cloneable: ${errMsg}`,
          errorName: cloneErr instanceof Error ? cloneErr.name : 'DataCloneError',
        });
      } catch {
        // Thread exited before fallback reply could be delivered.
      }
    }
  };
  try {
    const value = await invokeWorkerSandboxRpc(job, message.method, message.args ?? []);
    reply({ type: 'rpc-result', callId, ok: true, value });
  } catch (cause) {
    const err = cause instanceof Error ? cause : new Error(String(cause));
    reply({ type: 'rpc-result', callId, ok: false, error: err.message, errorName: err.name });
  }
}
