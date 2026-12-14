/** Route BullMQ control-flow errors thrown from a sandbox processor without calling FAIL. */

import { calculateDelayedErrorDelay } from '../../../domain/job/state';
import type { Job as DomainJob } from '../../../domain/types/job';
import type { KeepJobs } from '../../types';
import type { QueueOps } from '../queueOps';
import type { IPCResponse, SandboxControlFlowKind, WorkerProcess } from '../types';
import type { FailDetails } from './dispatchHelpers';
import { executeSandboxRpc, replySkippedSandboxRpc, type SandboxRpcContext } from './rpcHandler';

export interface SettlementContext {
  readonly job: DomainJob;
  readonly token: string | undefined;
  readonly outcomeController: AbortController | null;
  readonly outcomeSignal: AbortSignal | undefined;
  readonly shouldAbandon: () => boolean;
}

export function createSettlementContext(
  worker: WorkerProcess,
  job: DomainJob,
  outcomeController: AbortController | null
): SettlementContext {
  const outcomeSignal = outcomeController?.signal;
  return {
    job,
    token: worker.currentToken ?? undefined,
    outcomeController,
    outcomeSignal,
    shouldAbandon: () => worker.lockLost || Boolean(outcomeSignal?.aborted),
  };
}

export async function applySandboxFailOutcome(
  ops: QueueOps,
  ctx: SettlementContext,
  error: string,
  removeOnFail: boolean | number | KeepJobs | undefined,
  details?: FailDetails
): Promise<boolean> {
  const applied = await ops.fail(ctx.job.id, error, ctx.token, {
    shouldAbandon: ctx.shouldAbandon,
    abortController: ctx.outcomeController ?? undefined,
    removeOnFail,
    unrecoverable: details?.unrecoverable,
    stack: details?.stack,
  });
  return applied && !ctx.outcomeSignal?.aborted;
}

const ORDERED_RPC_METHODS = new Set(['stream', 'updateProgress', 'checkpointResult']);

/** Route a sandbox thread RPC either onto the ordered IPC chain or concurrent RPC set. */
export function dispatchSandboxRpc(params: {
  rpcCtx: SandboxRpcContext;
  message: IPCResponse;
  enqueueIpc: (
    worker: WorkerProcess,
    job: DomainJob,
    task: () => Promise<void>,
    onSkipped?: () => void
  ) => void;
  trackOutcome: (promise: Promise<void>) => Promise<void>;
}): void {
  const { rpcCtx, message, enqueueIpc, trackOutcome } = params;
  const { worker, domainJob } = rpcCtx;
  if (message.method && ORDERED_RPC_METHODS.has(message.method)) {
    enqueueIpc(
      worker,
      domainJob,
      () => executeSandboxRpc(rpcCtx, message),
      () => replySkippedSandboxRpc(worker, message)
    );
    return;
  }
  const pending = (worker.pendingRpc ??= new Set());
  const rpcPromise = executeSandboxRpc(rpcCtx, message).finally(() => {
    pending.delete(rpcPromise);
  });
  pending.add(rpcPromise);
  void trackOutcome(rpcPromise);
}

export async function settleSandboxControlFlow(
  ops: QueueOps,
  worker: WorkerProcess,
  job: DomainJob,
  token: string | undefined,
  kind: SandboxControlFlowKind,
  abortController: AbortController | null
): Promise<void> {
  const signal = abortController?.signal;
  const shouldAbandon = () => worker.lockLost || Boolean(signal?.aborted);
  if (shouldAbandon() || worker.manualOutcome) return;
  if (kind === 'delayed') {
    const delay = calculateDelayedErrorDelay(job);
    await ops.moveToDelayed(job.id, delay, token, {
      shouldAbandon,
      abortController: abortController ?? undefined,
    });
    return;
  }
  if (kind === 'rateLimit' || kind === 'waiting') {
    await ops.moveToWait(job.id, token, {
      shouldAbandon,
      abortController: abortController ?? undefined,
    });
    return;
  }
  if (kind === 'waitingChildren') {
    await ops.moveToWaitingChildren(job.id, token, {
      shouldAbandon,
      abortController: abortController ?? undefined,
    });
  }
}
