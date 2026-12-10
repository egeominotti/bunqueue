import type { CronJob, CronJobInput } from '../../domain/types/cron';
import { assertValidCronInput } from '../../infrastructure/scheduler/cron/validation';
import type { JobId } from '../../domain/types/job';
import type { JobEvent } from '../../domain/types/queue';
import type { CreateWorkerOptions } from '../../domain/types/worker';
import { shardIndex } from '../../shared/hash';
import { QueueManagerObservability } from './observability';

/** How `waitForJobResult` ended: completed in time (with its result) or not. */
export interface JobWaitResult {
  completed: boolean;
  result: unknown;
}

export class QueueManagerServices extends QueueManagerObservability {
  addCron(input: CronJobInput): CronJob {
    assertValidCronInput(input);
    if (input.preventOverlap) {
      this.removeOrphanedCronJob(input.queue, input.uniqueKey ?? `cron:${input.name}`, input.name);
    }
    const cron = this.cronScheduler.add(input);
    this.storage?.saveCron(cron);
    return cron;
  }

  private removeOrphanedCronJob(queue: string, uniqueKey: string, cronName: string): void {
    const index = shardIndex(queue);
    const shard = this.shards[index];
    const entry = shard.getUniqueKeyEntry(queue, uniqueKey);
    if (!entry) return;
    const targetId = entry.jobId;
    if (this.jobIndex.get(targetId)?.type !== 'queue') return;
    const queued = shard.getQueue(queue);
    if (queued.find(targetId)?.cronName !== cronName) return;
    queued.remove(targetId);
    shard.decrementQueued(targetId);
    shard.removeFromTemporalIndex(targetId);
    shard.releaseUniqueKey(queue, uniqueKey);
    this.jobIndex.delete(targetId);
    this.storage?.deleteJob(targetId);
    this.dependencyResults.releaseConsumer(targetId);
    this.clearFlowFailures(targetId);
  }

  removeCron(name: string): boolean {
    const removed = this.cronScheduler.remove(name);
    if (removed) this.storage?.deleteCron(name);
    return removed;
  }

  getCron(name: string): CronJob | undefined {
    return this.cronScheduler.get(name);
  }

  listCrons(): CronJob[] {
    return this.cronScheduler.list();
  }

  setDashboardEmit(fn: (event: string, data: Record<string, unknown>) => void): void {
    this.dashboardEmit = fn;
    this.cronScheduler.setDashboardEmit(fn);
    this.webhookManager.setDashboardEmit(fn);
    this.workerManager.setDashboardEmit(fn);
    if (this.recoveryStats) {
      fn('server:recovered', this.recoveryStats);
      this.recoveryStats = null;
    }
  }

  emitDashboardEvent(event: string, data: Record<string, unknown>): void {
    this.dashboardEmit?.(event, data);
  }

  /** `batchCallback`, when given, receives each batch of events in one call instead of
   *  `callback` once per event (see EventsManager.subscribe). */
  subscribe(
    callback: (event: JobEvent) => void,
    batchCallback?: (events: readonly JobEvent[]) => void
  ): () => void {
    return this.eventsManager.subscribe(callback, batchCallback);
  }

  waitForJobCompletion(jobId: JobId, timeoutMs: number, signal?: AbortSignal): Promise<boolean> {
    return this.eventsManager.waitForJobCompletion(jobId, timeoutMs, signal);
  }

  /**
   * `waitForJobCompletion` that also returns the job's result. A wait woken by the
   * job's `completed` event answers with the event's data, the worker's return value,
   * so a job removed on completion (which keeps no result) still returns it to a
   * waiter registered when it completed. A wait released without an event reads the
   * store only while its completion is cached; shutdown clears that cache before the
   * callback runs. `result` is undefined on a timeout or abort. An invalid `timeoutMs`
   * throws synchronously, as `waitForJobCompletion` does.
   */
  waitForJobResult(jobId: JobId, timeoutMs: number, signal?: AbortSignal): Promise<JobWaitResult> {
    return this.eventsManager
      .waitForJobOutcome(jobId, timeoutMs, signal)
      .then(async (outcome): Promise<JobWaitResult> => {
        if (!outcome.completed) return { completed: false, result: undefined };
        if (outcome.fromEvent) return { completed: true, result: outcome.result };
        if (!this.completedJobs.has(jobId)) return { completed: true, result: undefined };
        return { completed: true, result: await this.getResultAsync(jobId) };
      });
  }

  /**
   * The result WaitJob answers for the job's `completed` event it captured while it
   * read the job, before its hold: the event's data, the worker's return value, which a
   * job removed on completion keeps nowhere else. Memory and SQLite broadcast the event
   * in the step that completes the job, so a captured event is never older than the
   * WaitJob that captured it. PostgreSQL overrides it (issue #162).
   */
  async capturedCompletionResult(_jobId: JobId, eventResult: unknown): Promise<unknown> {
    return eventResult;
  }

  registerWorker(
    name: string,
    queues: string[],
    concurrency?: number,
    options?: CreateWorkerOptions
  ) {
    const worker = this.workerManager.register(name, queues, concurrency, options);
    this.dashboardEmit?.('worker:connected', {
      workerId: worker.id,
      name: worker.name,
      queues: worker.queues,
      hostname: worker.hostname,
      pid: worker.pid,
    });
    return worker;
  }

  unregisterWorker(workerId: string): boolean {
    const removed = this.workerManager.unregister(workerId);
    if (removed) this.dashboardEmit?.('worker:disconnected', { workerId });
    return removed;
  }

  unregisterWorkersByClientId(clientId: string): number {
    return this.workerManager.unregisterByClientId(clientId);
  }
}
