import type { Job as DomainJob } from '../../../domain/types/job';
import { safeTimeout } from '../../../shared/timers';
import type { Job } from '../../types';
import { safeEmitWorkerEvent } from '../../worker/safeEmit';
import type { IPCResponse, WorkerProcess } from '../types';
import {
  buildFailureError,
  buildIpcJobRequest,
  clearWorkerTimer,
  resolveEffectiveTimeout,
  type FailDetails,
} from './dispatchHelpers';
import { log } from './log';
import { SandboxedPool } from './pool';

export type { FailDetails };

export abstract class SandboxedDispatch<T = unknown> extends SandboxedPool<T> {
  protected dispatch(worker: WorkerProcess, job: DomainJob, token: string | null): void {
    this.lastActivityTime = Date.now();
    worker.busy = true;
    worker.settling = false;
    worker.ipcCancelled = false;
    worker.currentJob = job;
    worker.currentToken = token;
    worker.lockLost = false;
    worker.pendingIpc = undefined;

    const effectiveTimeout = resolveEffectiveTimeout(this.options.timeout, job);
    if (effectiveTimeout !== null) {
      worker.timeoutId = safeTimeout(() => {
        void this.trackOutcome(this.handleTimeout(worker, job, effectiveTimeout));
      }, effectiveTimeout);
    }

    safeEmitWorkerEvent(
      this,
      'active',
      'active-listener',
      String(job.id),
      this.createEventJob(job)
    );
    if (this.isForceStopping() || worker.terminated || worker.currentJob !== job) {
      if (this.isForceStopping() && worker.currentJob === job) {
        this.resetWorkerState(worker);
      }
      return;
    }

    try {
      worker.worker.postMessage(buildIpcJobRequest(job));
    } catch (error) {
      const errorMessage = error instanceof Error ? error.message : String(error);
      const reason = `Dispatch failed: ${errorMessage}`;
      this.reportOpError('Failed to dispatch job', 'dispatch', String(job.id), new Error(reason));
      void this.trackOutcome(this.fail(worker, reason));
    }
  }

  protected handleMessage(worker: WorkerProcess, message: IPCResponse): void {
    if (message.type === 'ready') return;
    if (!worker.currentJob || worker.settling || message.jobId !== String(worker.currentJob.id)) {
      return;
    }
    const currentJob = worker.currentJob;
    const id = String(currentJob.id);

    switch (message.type) {
      case 'result':
        void this.trackOutcome(this.complete(worker, message.result));
        break;
      case 'error':
      case 'fail': {
        const fallback = message.type === 'fail' ? 'Job explicitly failed' : 'Unknown error';
        void this.trackOutcome(
          this.fail(worker, message.error ?? fallback, {
            errorName: message.errorName,
            stack: message.stack,
            unrecoverable: message.unrecoverable,
          })
        );
        break;
      }
      case 'progress':
        if (message.progress !== undefined) {
          const progress = message.progress;
          this.enqueueIpc(worker, currentJob, () =>
            this.ops
              .updateProgress(currentJob.id, progress)
              .catch((c) => this.reportOpError('Failed to update job progress', 'progress', id, c))
          );
          safeEmitWorkerEvent(
            this,
            'progress',
            'progress-listener',
            id,
            this.createEventJob(currentJob),
            progress
          );
        }
        break;
      case 'log':
        if (typeof message.message === 'string') {
          const logMessage = message.message;
          this.enqueueIpc(worker, currentJob, () =>
            this.ops.addLog(currentJob.id, logMessage).catch(() => undefined)
          );
          safeEmitWorkerEvent(
            this,
            'log',
            'log-listener',
            id,
            this.createEventJob(currentJob),
            logMessage
          );
        }
        break;
      case 'stream': {
        const token = worker.currentToken ?? undefined;
        this.enqueueIpc(worker, currentJob, () =>
          this.ops
            .streamChunk(currentJob.id, message.data, message.event, token)
            .catch((c) => this.reportOpError('Failed to stream job chunk', 'stream', id, c))
        );
        break;
      }
    }
  }

  protected async complete(worker: WorkerProcess, result: unknown): Promise<void> {
    this.lastActivityTime = Date.now();
    const job = worker.currentJob;
    if (!job || worker.settling) return;
    worker.settling = true;
    this.settlingWorkers.add(worker);
    const token = worker.currentToken ?? undefined;
    const outcomeController = this.outcomeAbort;
    const outcomeSignal = outcomeController?.signal;
    clearWorkerTimer(worker);
    const pendingIpc = worker.pendingIpc;
    worker.pendingIpc = undefined;
    try {
      if (pendingIpc) await pendingIpc;
      if (worker.lockLost || outcomeSignal?.aborted) return;
      const applied = await this.ops.ack(job.id, result, token, {
        shouldAbandon: () => worker.lockLost || Boolean(outcomeSignal?.aborted),
        abortController: outcomeController ?? undefined,
        removeOnComplete: this.options.removeOnComplete,
      });
      if (applied && !outcomeSignal?.aborted) {
        if (!worker.crashed && !worker.terminated) worker.consecutiveCrashes = 0;
        const eventJob = this.createEventJob(job);
        (eventJob as { returnvalue?: unknown }).returnvalue = result;
        safeEmitWorkerEvent(
          this,
          'completed',
          'completed-listener',
          String(job.id),
          eventJob,
          result
        );
      }
    } catch (error) {
      if (!outcomeSignal?.aborted) {
        this.reportOpError('Failed to ack job', 'ack', String(job.id), error);
      }
    } finally {
      this.settlingWorkers.delete(worker);
      this.resetWorkerState(worker);
    }
  }

  protected async fail(worker: WorkerProcess, error: string, details?: FailDetails): Promise<void> {
    const job = worker.currentJob;
    if (!job || worker.settling) return;
    worker.settling = true;
    this.settlingWorkers.add(worker);
    const token = worker.currentToken ?? undefined;
    const outcomeController = this.outcomeAbort;
    const outcomeSignal = outcomeController?.signal;
    clearWorkerTimer(worker);
    const pendingIpc = worker.pendingIpc;
    worker.pendingIpc = undefined;
    try {
      if (pendingIpc) await pendingIpc;
      if (worker.lockLost || outcomeSignal?.aborted) return;
      const applied = await this.ops.fail(job.id, error, token, {
        shouldAbandon: () => worker.lockLost || Boolean(outcomeSignal?.aborted),
        abortController: outcomeController ?? undefined,
        removeOnFail: this.options.removeOnFail,
        unrecoverable: details?.unrecoverable,
        stack: details?.stack,
      });
      if (applied && !outcomeSignal?.aborted) this.emitJobFailed(job, error, details);
    } catch (failure) {
      if (!outcomeSignal?.aborted) {
        this.reportOpError('Failed to mark job as failed', 'fail', String(job.id), failure);
      }
    } finally {
      this.settlingWorkers.delete(worker);
      this.resetWorkerState(worker);
    }
  }

  protected async handleTimeout(
    worker: WorkerProcess,
    job: DomainJob,
    timeoutMs: number
  ): Promise<void> {
    if (worker.currentJob !== job || worker.settling) return;
    worker.settling = true;
    worker.ipcCancelled = true;
    this.settlingWorkers.add(worker);
    const token = worker.currentToken ?? undefined;
    const outcomeController = this.outcomeAbort;
    const outcomeSignal = outcomeController?.signal;
    worker.pendingIpc = undefined;
    clearWorkerTimer(worker);
    worker.terminated = true;
    worker.worker.terminate();
    const errorMessage = `Job timed out after ${timeoutMs}ms`;
    try {
      if (worker.lockLost || outcomeSignal?.aborted) return;
      const applied = await this.ops.fail(job.id, errorMessage, token, {
        shouldAbandon: () => worker.lockLost || Boolean(outcomeSignal?.aborted),
        abortController: outcomeController ?? undefined,
        removeOnFail: this.options.removeOnFail,
      });
      if (applied && !outcomeSignal?.aborted) this.emitJobFailed(job, errorMessage);
    } catch (error) {
      if (!outcomeSignal?.aborted) {
        this.reportOpError(
          'Failed to mark timed-out job as failed',
          'timeout-fail',
          String(job.id),
          error
        );
      }
    } finally {
      this.settlingWorkers.delete(worker);
      this.resetWorkerState(worker);
      this.handleTimeoutRespawn(worker, timeoutMs);
    }
  }

  protected emitJobFailed(job: DomainJob, error: string, details?: FailDetails): void {
    const eventJob = this.createEventJob(job);
    (eventJob as { failedReason?: string }).failedReason = error;
    safeEmitWorkerEvent(
      this,
      'failed',
      'failed-listener',
      String(job.id),
      eventJob,
      buildFailureError(error, details)
    );
  }

  private reportOpError(msg: string, context: string, jobId: string, cause: unknown): void {
    const error = cause instanceof Error ? cause : new Error(String(cause));
    log('error', msg, { jobId, error: error.message });
    this.safeEmitError(Object.assign(error, { context, jobId }));
  }

  private enqueueIpc(worker: WorkerProcess, job: DomainJob, task: () => Promise<void>): void {
    const outcomeSignal = this.outcomeAbort?.signal;
    const prev = worker.pendingIpc ?? Promise.resolve();
    worker.pendingIpc = prev.then(() => {
      if (
        worker.currentJob !== job ||
        worker.ipcCancelled ||
        worker.lockLost ||
        outcomeSignal?.aborted ||
        (!worker.settling && worker.terminated)
      ) {
        return;
      }
      return task();
    });
  }

  protected abstract handleTimeoutRespawn(worker: WorkerProcess, timeoutMs: number): void;
  protected abstract safeEmitError(error: Error): void;
  protected abstract createEventJob(domainJob: DomainJob): Job;
}
