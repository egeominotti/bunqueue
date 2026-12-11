import type { Job as DomainJob } from '../../../domain/types/job';
import { safeTimeout } from '../../../shared/timers';
import type { Job } from '../../types';
import { safeEmitWorkerEvent } from '../../worker/safeEmit';
import type { IPCResponse, SandboxControlFlowKind, WorkerProcess } from '../types';
import {
  buildFailureError,
  buildIpcJobRequest,
  clearWorkerTimer,
  drainWorkerIpc,
  enqueueWorkerIpc,
  handleLegacyIpcFrame,
  initWorkerJobFields,
  resolveEffectiveTimeout,
  type FailDetails,
} from './dispatchHelpers';
import { log } from './log';
import { SandboxedPool } from './pool';
import { executeSandboxRpc, settleSandboxControlFlow } from './rpcHandler';

export type { FailDetails };

interface SettlementContext {
  readonly job: DomainJob;
  readonly token: string | undefined;
  readonly outcomeController: AbortController | null;
  readonly outcomeSignal: AbortSignal | undefined;
  readonly shouldAbandon: () => boolean;
}

export abstract class SandboxedDispatch<T = unknown> extends SandboxedPool<T> {
  protected dispatch(worker: WorkerProcess, job: DomainJob, token: string | null): void {
    this.lastActivityTime = Date.now();
    this.hasProcessedSinceDrain = true;
    const deliveryId = ++this.nextDeliveryId;
    initWorkerJobFields(worker, job, token, deliveryId);

    const effectiveTimeout = resolveEffectiveTimeout(this.options.timeout, job);
    if (effectiveTimeout !== null) {
      worker.timeoutId = safeTimeout(() => {
        void this.trackOutcome(this.handleTimeout(worker, job, effectiveTimeout));
      }, effectiveTimeout);
    }

    const jobIdStr = String(job.id);
    this.emitSafe(
      'active',
      'active-listener',
      jobIdStr,
      this.createEventJob(job, token ?? undefined)
    );
    if (this.isForceStopping() || worker.terminated || worker.currentJob !== job) {
      if (this.isForceStopping() && worker.currentJob === job) this.resetWorkerState(worker);
      return;
    }

    try {
      const abortedReason = this.cancelledJobs.has(jobIdStr)
        ? (this.cancelReasons.get(jobIdStr) ?? 'Job cancelled by worker')
        : undefined;
      worker.worker.postMessage(buildIpcJobRequest(job, token, deliveryId, abortedReason));
      worker.dispatched = true;
    } catch (error) {
      const reason = `Dispatch failed: ${error instanceof Error ? error.message : String(error)}`;
      this.reportOpError('Failed to dispatch job', 'dispatch', jobIdStr, new Error(reason));
      void this.trackOutcome(this.fail(worker, reason));
    }
  }

  protected handleMessage(worker: WorkerProcess, message: IPCResponse): void {
    if (message.type === 'ready') return;
    if (!worker.currentJob || worker.settling || message.jobId !== String(worker.currentJob.id)) {
      return;
    }
    const currentJob = worker.currentJob;
    switch (message.type) {
      case 'result':
        void this.trackOutcome(this.complete(worker, message.result));
        break;
      case 'error':
      case 'fail':
        this.handleErrorOrFail(worker, message);
        break;
      case 'rpc':
        this.handleRpcMessage(worker, currentJob, message);
        break;
      case 'progress':
      case 'log':
      case 'stream':
        handleLegacyIpcFrame({
          worker,
          job: currentJob,
          message,
          ops: this.ops,
          enqueueIpc: (w, j, t) => this.enqueueIpc(w, j, t),
          emitSafe: (e, c, id, ...a) => this.emitSafe(e, c, id, ...a),
          createEventJob: (j) => this.createEventJob(j),
          reportOpError: (m, c, id, err) => this.reportOpError(m, c, id, err),
        });
        break;
    }
  }

  private handleErrorOrFail(worker: WorkerProcess, message: IPCResponse): void {
    if (message.controlFlow) {
      void this.trackOutcome(this.handleControlFlow(worker, message.controlFlow));
      return;
    }
    const fallback = message.type === 'fail' ? 'Job explicitly failed' : 'Unknown error';
    void this.trackOutcome(
      this.fail(worker, message.error ?? fallback, {
        errorName: message.errorName,
        stack: message.stack,
        unrecoverable: message.unrecoverable,
      })
    );
  }

  private handleRpcMessage(worker: WorkerProcess, job: DomainJob, message: IPCResponse): void {
    const rpcCtx = {
      worker,
      domainJob: job,
      ops: this.ops,
      outcomeController: this.outcomeAbort,
      removeOnComplete: this.options.removeOnComplete,
      removeOnFail: this.options.removeOnFail,
      createEventJob: (j: DomainJob, t?: string) => this.createEventJob(j, t),
      emitProgress: (j: DomainJob, p: unknown) =>
        this.emitSafe('progress', 'progress-listener', String(j.id), this.createEventJob(j), p),
    };
    if (message.method === 'stream' || message.method === 'updateProgress') {
      this.enqueueIpc(worker, job, () => executeSandboxRpc(rpcCtx, message));
    } else {
      const pending = (worker.pendingRpc ??= new Set());
      const rpcPromise = executeSandboxRpc(rpcCtx, message).finally(() => {
        pending.delete(rpcPromise);
      });
      pending.add(rpcPromise);
      void this.trackOutcome(rpcPromise);
    }
  }

  protected complete(worker: WorkerProcess, result: unknown): Promise<void> {
    this.lastActivityTime = Date.now();
    return this.runSettlement(worker, true, 'Failed to ack job', 'ack', async (ctx) => {
      if (this.applyManualOutcome(worker, ctx) || ctx.shouldAbandon()) return;
      const applied = await this.ops.ack(ctx.job.id, result, ctx.token, {
        shouldAbandon: ctx.shouldAbandon,
        abortController: ctx.outcomeController ?? undefined,
        removeOnComplete: this.options.removeOnComplete,
      });
      if (applied && !ctx.outcomeSignal?.aborted) this.emitJobCompleted(worker, ctx.job, result);
    });
  }

  protected handleControlFlow(worker: WorkerProcess, kind: SandboxControlFlowKind): Promise<void> {
    this.lastActivityTime = Date.now();
    return this.runSettlement(
      worker,
      true,
      'Failed to apply control-flow outcome',
      'control-flow',
      async (ctx) => {
        if (this.applyManualOutcome(worker, ctx)) return;
        await settleSandboxControlFlow(
          this.ops,
          worker,
          ctx.job,
          ctx.token,
          kind,
          ctx.outcomeController
        );
      }
    );
  }

  protected fail(worker: WorkerProcess, error: string, details?: FailDetails): Promise<void> {
    return this.runSettlement(worker, true, 'Failed to mark job as failed', 'fail', async (ctx) => {
      if (this.applyManualOutcome(worker, ctx) || ctx.shouldAbandon()) return;
      const applied = await this.ops.fail(ctx.job.id, error, ctx.token, {
        shouldAbandon: ctx.shouldAbandon,
        abortController: ctx.outcomeController ?? undefined,
        removeOnFail: this.options.removeOnFail,
        unrecoverable: details?.unrecoverable,
        stack: details?.stack,
      });
      if (applied && !ctx.outcomeSignal?.aborted) this.emitJobFailed(ctx.job, error, details);
    });
  }

  protected async handleTimeout(
    worker: WorkerProcess,
    job: DomainJob,
    timeoutMs: number
  ): Promise<void> {
    if (worker.currentJob !== job || worker.settling) return;
    worker.ipcCancelled = true;
    worker.terminated = true;
    worker.worker.terminate(true);
    const errorMessage = `Job timed out after ${timeoutMs}ms`;
    try {
      await this.runSettlement(
        worker,
        false,
        'Failed to mark timed-out job as failed',
        'timeout-fail',
        async (ctx) => {
          if (ctx.shouldAbandon()) return;
          const applied = await this.ops.fail(ctx.job.id, errorMessage, ctx.token, {
            shouldAbandon: ctx.shouldAbandon,
            abortController: ctx.outcomeController ?? undefined,
            removeOnFail: this.options.removeOnFail,
          });
          if (applied && !ctx.outcomeSignal?.aborted) this.emitJobFailed(ctx.job, errorMessage);
        }
      );
    } finally {
      this.handleTimeoutRespawn(worker, timeoutMs);
    }
  }

  private async runSettlement(
    worker: WorkerProcess,
    drainIpc: boolean,
    errorMsg: string,
    context: string,
    fn: (ctx: SettlementContext) => Promise<void>
  ): Promise<void> {
    const job = worker.currentJob;
    if (!job || worker.settling) return;
    worker.settling = true;
    this.settlingWorkers.add(worker);
    const outcomeController = this.outcomeAbort;
    const outcomeSignal = outcomeController?.signal;
    const ctx: SettlementContext = {
      job,
      token: worker.currentToken ?? undefined,
      outcomeController,
      outcomeSignal,
      shouldAbandon: () => worker.lockLost || Boolean(outcomeSignal?.aborted),
    };
    clearWorkerTimer(worker);
    try {
      const drain = drainWorkerIpc(worker, drainIpc);
      if (drain) await drain;
      worker.outcomeInFlight = true;
      await fn(ctx);
    } catch (error) {
      if (!outcomeSignal?.aborted) this.reportOpError(errorMsg, context, String(job.id), error);
    } finally {
      this.settlingWorkers.delete(worker);
      this.resetWorkerState(worker);
    }
  }

  private applyManualOutcome(worker: WorkerProcess, ctx: SettlementContext): boolean {
    const manual = worker.manualOutcome;
    if (!manual) return false;
    if (ctx.outcomeSignal?.aborted) return true;
    if (manual.kind === 'completed') this.emitJobCompleted(worker, ctx.job, manual.value);
    else if (manual.kind === 'failed') this.emitJobFailed(ctx.job, manual.error);
    return true;
  }

  private emitJobCompleted(worker: WorkerProcess, job: DomainJob, result: unknown): void {
    this.processedCount++;
    if (!worker.crashed && !worker.terminated) worker.consecutiveCrashes = 0;
    const eventJob = this.createEventJob(job);
    (eventJob as { returnvalue?: unknown }).returnvalue = result;
    this.emitSafe('completed', 'completed-listener', String(job.id), eventJob, result);
  }

  protected emitJobFailed(job: DomainJob, error: string | Error, details?: FailDetails): void {
    this.failedCount++;
    const err = error instanceof Error ? error : buildFailureError(error, details);
    const eventJob = this.createEventJob(job);
    (eventJob as { failedReason?: string }).failedReason = err.message;
    this.emitSafe('failed', 'failed-listener', String(job.id), eventJob, err);
  }

  private emitSafe(event: string, context: string, jobId: string, ...args: unknown[]): void {
    safeEmitWorkerEvent(this, event, context, jobId, ...args);
  }

  private reportOpError(msg: string, context: string, jobId: string, cause: unknown): void {
    const error = cause instanceof Error ? cause : new Error(String(cause));
    log('error', msg, { jobId, error: error.message });
    this.safeEmitError(Object.assign(error, { context, jobId }));
  }

  private enqueueIpc(worker: WorkerProcess, job: DomainJob, task: () => Promise<void>): void {
    enqueueWorkerIpc(worker, job, this.outcomeAbort?.signal, task);
  }

  protected abstract handleTimeoutRespawn(worker: WorkerProcess, timeoutMs: number): void;
  protected abstract createEventJob(domainJob: DomainJob, token?: string): Job;
}
