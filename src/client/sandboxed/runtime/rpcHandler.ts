import type { Job as DomainJob } from '../../../domain/types/job';
import type { Job, KeepJobs } from '../../types';
import { UnrecoverableError } from '../../errors';
import type { QueueOps } from '../queueOps';
import type { IPCRequest, IPCResponse, SandboxManualOutcome, WorkerProcess } from '../types';

export { settleSandboxControlFlow } from './controlFlow';

export interface SandboxRpcContext {
  readonly worker: WorkerProcess;
  readonly domainJob: DomainJob;
  readonly ops: QueueOps;
  readonly outcomeController: AbortController | null;
  readonly removeOnComplete?: boolean | number | KeepJobs;
  readonly removeOnFail?: boolean | number | KeepJobs;
  readonly createEventJob: (job: DomainJob, token?: string) => Job;
  readonly emitProgress: (job: DomainJob, progress: unknown) => void;
}

async function withManualTransition<R>(
  worker: WorkerProcess,
  domainJob: DomainJob,
  fn: () => Promise<R>,
  resolveOutcome?: (result: R) => SandboxManualOutcome | undefined
): Promise<R> {
  const tracked = worker.currentJob === domainJob;
  if (tracked) worker.manualTransitionInFlight = (worker.manualTransitionInFlight ?? 0) + 1;
  try {
    const result = await fn();
    if (resolveOutcome && worker.currentJob === domainJob) {
      const outcome = resolveOutcome(result);
      if (outcome) worker.manualOutcome = outcome;
    }
    return result;
  } finally {
    if (tracked && worker.currentJob === domainJob) {
      worker.manualTransitionInFlight = Math.max(0, (worker.manualTransitionInFlight ?? 1) - 1);
    }
  }
}

function buildRpcError(meta: Record<string, unknown> | undefined): Error {
  const message = typeof meta?.error === 'string' ? meta.error : 'Job failed';
  const err = meta?.unrecoverable === true ? new UnrecoverableError(message) : new Error(message);
  if (typeof meta?.errorName === 'string' && !(err instanceof UnrecoverableError)) {
    err.name = meta.errorName;
  }
  if (typeof meta?.stack === 'string') err.stack = meta.stack;
  return err;
}

async function invokeRpcMethod(
  ctx: SandboxRpcContext,
  method: string,
  args: unknown[]
): Promise<unknown> {
  const { worker, domainJob, ops } = ctx;
  const activeToken = worker.currentToken ?? undefined;
  const eventJob = ctx.createEventJob(domainJob, activeToken);
  const isSameDelivery = () => worker.currentJob === domainJob;
  const outcomeSignal = ctx.outcomeController?.signal;
  const shouldAbandon = () => worker.lockLost || Boolean(outcomeSignal?.aborted);
  const asTransitioned = (ok = true): SandboxManualOutcome | undefined =>
    ok ? { kind: 'transitioned' } : undefined;

  switch (method) {
    case 'updateProgress': {
      await ops.updateProgress(domainJob.id, args[0]);
      if (isSameDelivery()) ctx.emitProgress(domainJob, args[0]);
      return undefined;
    }
    case 'checkpointResult': {
      if (shouldAbandon() || !isSameDelivery()) return false;
      const applied = await ops.checkpointResult(domainJob.id, args[0], activeToken);
      if (applied && isSameDelivery()) {
        if (args[0] === undefined) delete domainJob.checkpointResult;
        else domainJob.checkpointResult = args[0];
      }
      return applied;
    }
    case 'stream': {
      const opts = args[1] as { event?: string } | undefined;
      return await ops.streamChunk(domainJob.id, args[0], opts?.event, activeToken);
    }
    case 'updateData':
      await eventJob.updateData(args[0]);
      if (isSameDelivery()) (domainJob as { data: unknown }).data = args[0];
      return undefined;
    case 'extendLock': {
      const token = typeof args[0] === 'string' ? args[0] : (activeToken ?? '');
      const duration = (typeof args[0] === 'number' ? args[0] : args[1]) as number;
      return await eventJob.extendLock(token, duration);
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
      return await eventJob[method]();
    case 'getDependencies':
      return await eventJob.getDependencies(args[0] as Parameters<Job['getDependencies']>[0]);
    case 'getDependenciesCount':
      return await eventJob.getDependenciesCount(
        args[0] as Parameters<Job['getDependenciesCount']>[0]
      );
    case 'moveToDelayed': {
      const timestamp = args[0] as number;
      const token = (args[1] as string | undefined) ?? activeToken;
      const opts = args[2] as Parameters<Job['moveToDelayed']>[2];
      await withManualTransition(
        worker,
        domainJob,
        () => eventJob.moveToDelayed(timestamp, token, opts),
        () => asTransitioned()
      );
      return undefined;
    }
    case 'moveToWait': {
      const token = (args[0] as string | undefined) ?? activeToken;
      return await withManualTransition(
        worker,
        domainJob,
        () => eventJob.moveToWait(token),
        asTransitioned
      );
    }
    case 'moveToWaitingChildren': {
      const token = (args[0] as string | undefined) ?? activeToken;
      return await withManualTransition(
        worker,
        domainJob,
        () =>
          eventJob.moveToWaitingChildren(
            token,
            args[1] as Parameters<Job['moveToWaitingChildren']>[1]
          ),
        asTransitioned
      );
    }
    case 'moveToCompleted': {
      const token = (args[1] as string | undefined) ?? activeToken;
      await withManualTransition(
        worker,
        domainJob,
        () =>
          ops.ack(domainJob.id, args[0], token, {
            removeOnComplete: ctx.removeOnComplete,
            shouldAbandon,
            abortController: ctx.outcomeController ?? undefined,
          }),
        (applied) => (applied ? { kind: 'completed', value: args[0] } : undefined)
      );
      return null;
    }
    case 'moveToFailed': {
      const err = buildRpcError(args[0] as Record<string, unknown> | undefined);
      const token = (args[1] as string | undefined) ?? activeToken;
      await withManualTransition(
        worker,
        domainJob,
        () =>
          ops.fail(domainJob.id, err.message, token, {
            removeOnFail: ctx.removeOnFail,
            unrecoverable: err instanceof UnrecoverableError,
            stack: err.stack,
            shouldAbandon,
            abortController: ctx.outcomeController ?? undefined,
          }),
        (applied) => (applied ? { kind: 'failed', error: err } : undefined)
      );
      return undefined;
    }
    case 'discard':
      await withManualTransition(
        worker,
        domainJob,
        () => ops.discard(domainJob.id, activeToken),
        asTransitioned
      );
      return undefined;
    case 'changeDelay':
      await eventJob.changeDelay(args[0] as number);
      return undefined;
    case 'changePriority':
      await eventJob.changePriority(args[0] as Parameters<Job['changePriority']>[0]);
      return undefined;
    case 'promote':
      await eventJob.promote();
      return undefined;
    case 'remove':
      await eventJob.remove(args[0] as Parameters<Job['remove']>[0]);
      return undefined;
    case 'retry':
      await withManualTransition(
        worker,
        domainJob,
        () =>
          eventJob.retry(
            args[0] as Parameters<Job['retry']>[0],
            args[1] as Parameters<Job['retry']>[1]
          ),
        () => asTransitioned()
      );
      return undefined;
    case 'clearLogs':
      await eventJob.clearLogs(args[0] as number | undefined);
      return undefined;
    case 'removeChildDependency':
      return await eventJob.removeChildDependency();
    case 'removeDeduplicationKey':
      return await eventJob.removeDeduplicationKey();
    case 'removeUnprocessedChildren':
      await eventJob.removeUnprocessedChildren();
      return undefined;
    case 'toJSON':
      return eventJob.toJSON();
    case 'asJSON':
      return eventJob.asJSON();
    case 'asJSONSandbox':
      return eventJob.asJSONSandbox();
    default:
      throw new Error(`Unsupported sandbox RPC method: ${method}`);
  }
}

/** Settle a skipped ordered RPC so the sandbox thread never deadlocks awaiting `rpc-result`. */
export function replySkippedSandboxRpc(worker: WorkerProcess, message: IPCResponse): void {
  const callId = message.callId;
  if (typeof callId !== 'number' || worker.terminated) return;
  const payload: Extract<IPCRequest, { type: 'rpc-result' }> =
    message.method === 'checkpointResult'
      ? { type: 'rpc-result', callId, ok: true, value: false }
      : { type: 'rpc-result', callId, ok: false, error: 'Job delivery aborted or lock lost' };
  try {
    worker.worker.postMessage(payload);
  } catch {
    // Thread exited before skipped-RPC reply could be delivered.
  }
}

/** Execute one sandbox IPC RPC request and post the structured result back to the thread. */
export async function executeSandboxRpc(
  ctx: SandboxRpcContext,
  message: IPCResponse
): Promise<void> {
  const callId = message.callId;
  if (typeof callId !== 'number' || typeof message.method !== 'string') return;
  const reply = (payload: Extract<IPCRequest, { type: 'rpc-result' }>): void => {
    if (ctx.worker.terminated) return;
    try {
      ctx.worker.worker.postMessage(payload);
    } catch (cloneErr) {
      if (!payload.ok || ctx.worker.terminated) return;
      const errMsg = cloneErr instanceof Error ? cloneErr.message : String(cloneErr);
      try {
        ctx.worker.worker.postMessage({
          type: 'rpc-result',
          callId,
          ok: false,
          error: `RPC result is not cloneable: ${errMsg}`,
          errorName: cloneErr instanceof Error ? cloneErr.name : 'DataCloneError',
        });
      } catch {
        // Thread exited before error fallback could be delivered.
      }
    }
  };
  try {
    const value = await invokeRpcMethod(ctx, message.method, message.args ?? []);
    reply({ type: 'rpc-result', callId, ok: true, value });
  } catch (cause) {
    const err = cause instanceof Error ? cause : new Error(String(cause));
    reply({ type: 'rpc-result', callId, ok: false, error: err.message, errorName: err.name });
  }
}
