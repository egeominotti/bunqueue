import type { Job as DomainJob } from '../../../domain/types/job';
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
  type FailDetails,
} from './dispatchHelpers';
import { log } from './log';
import { SandboxedPool } from './pool';
import {
  applySandboxFailOutcome,
  createSettlementContext,
  dispatchSandboxRpc,
  settleSandboxControlFlow,
  type SettlementContext,
} from './controlFlow';
import { armSandboxJobTimers } from './ttl';
import { startSandboxedSpan } from '../../telemetryHelpers';

export type { FailDetails };

export abstract class SandboxedDispatch<T = unknown> extends SandboxedPool<T> {
  protected dispatch(worker: WorkerProcess, job: DomainJob, token: string | null): void {
    this.lastActivityTime = Date.now();
    this.hasProcessedSinceDrain = true;
    const deliveryId = ++this.nextDeliveryId;
    initWorkerJobFields(worker, job, token, deliveryId);
    worker.telemetrySpan = startSandboxedSpan(this.telemetry, this.queueKey, job);
    armSandboxJobTimers(worker, job, deliveryId, this.options, (w, j, ms, customError) => {
      void this.trackOutcome(this.handleTimeout(w, j, ms, customError));
    });
    const jobIdStr = String(job.id);
    this.emitSafe(
      'active',
      'active-listener',
      jobIdStr,
      this.createEventJob(job, token ?? undefined)
    );
    if (this.isForceStopping() || worker.terminated || worker.currentJob !== job) {
      if (this.isForceStopping() && worker.currentJob === job) this.resetWorkerState(worker);
      else if (worker.currentJob === job && !worker.settling)
        worker.telemetrySpan?.finish('aborted');
      return;
    }

    try {
      const abortedReason = this.cancelledJobs.has(jobIdStr)
        ? (this.cancelReasons.get(jobIdStr) ?? 'Job cancelled by worker')
        : undefined;
      worker.worker.postMessage(
        buildIpcJobRequest(job, token, deliveryId, abortedReason, this.rawPrefixKey)
      );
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
        void this.trackOutcome(
          worker.ttlError
            ? this.fail(worker, worker.ttlError)
            : this.complete(worker, message.result)
        );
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
    dispatchSandboxRpc({
      rpcCtx: {
        worker,
        domainJob: job,
        ops: this.ops,
        outcomeController: this.outcomeAbort,
        removeOnComplete: this.options.removeOnComplete,
        removeOnFail: this.options.removeOnFail,
        createEventJob: (j: DomainJob, t?: string) => this.createEventJob(j, t),
        emitProgress: (j: DomainJob, p: unknown) =>
          this.emitSafe('progress', 'progress-listener', String(j.id), this.createEventJob(j), p),
      },
      message,
      enqueueIpc: (w, j, t, s) => this.enqueueIpc(w, j, t, s),
      trackOutcome: (p) => this.trackOutcome(p),
    });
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
      if (await applySandboxFailOutcome(this.ops, ctx, error, this.options.removeOnFail, details)) {
        this.emitJobFailed(ctx.job, error, details, worker);
      }
    });
  }

  protected async handleTimeout(
    worker: WorkerProcess,
    job: DomainJob,
    timeoutMs: number,
    customErrorMessage?: string
  ): Promise<void> {
    if (worker.currentJob !== job || worker.settling) return;
    worker.ipcCancelled = true;
    worker.terminated = true;
    worker.worker.terminate(true);
    const errorMessage = customErrorMessage ?? `Job timed out after ${timeoutMs}ms`;
    try {
      await this.runSettlement(
        worker,
        false,
        'Failed to mark timed-out job as failed',
        'timeout-fail',
        async (ctx) => {
          if (ctx.shouldAbandon()) return;
          if (
            await applySandboxFailOutcome(this.ops, ctx, errorMessage, this.options.removeOnFail)
          ) {
            this.emitJobFailed(ctx.job, errorMessage, undefined, worker);
          }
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
    const ctx = createSettlementContext(worker, job, this.outcomeAbort);
    clearWorkerTimer(worker);
    try {
      const drain = drainWorkerIpc(worker, drainIpc);
      if (drain) await drain;
      worker.outcomeInFlight = true;
      await fn(ctx);
    } catch (error) {
      if (!ctx.outcomeSignal?.aborted) this.reportOpError(errorMsg, context, String(job.id), error);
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
    else if (manual.kind === 'failed') this.emitJobFailed(ctx.job, manual.error, undefined, worker);
    return true;
  }

  private emitJobCompleted(worker: WorkerProcess, job: DomainJob, result: unknown): void {
    worker.telemetrySpan?.finish('completed');
    this.processedCount++;
    if (!worker.crashed && !worker.terminated) worker.consecutiveCrashes = 0;
    const eventJob = this.createEventJob(job);
    (eventJob as { returnvalue?: unknown }).returnvalue = result;
    this.emitSafe('completed', 'completed-listener', String(job.id), eventJob, result);
  }

  protected emitJobFailed(
    job: DomainJob,
    error: string | Error,
    details?: FailDetails,
    worker?: WorkerProcess
  ): void {
    this.failedCount++;
    const err = error instanceof Error ? error : buildFailureError(error, details);
    worker?.telemetrySpan?.finish('failed', err);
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

  private enqueueIpc(
    worker: WorkerProcess,
    job: DomainJob,
    task: () => Promise<void>,
    onSkipped?: () => void
  ): void {
    enqueueWorkerIpc(worker, job, this.outcomeAbort?.signal, task, onSkipped);
  }

  protected abstract handleTimeoutRespawn(worker: WorkerProcess, timeoutMs: number): void;
  protected abstract createEventJob(domainJob: DomainJob, token?: string): Job;
}
