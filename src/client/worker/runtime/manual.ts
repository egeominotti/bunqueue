import { processingTimeoutDelay } from '../../../domain/job/timeoutRule';
import { materializeJob, type Job as InternalJob } from '../../../domain/types/job';
import { assertDuration } from '../../../shared/durations';
import { resolvePublicJobPayload } from '../../jobHelpers';
import { isClientClosedError } from '../../tcp/errors';
import { coerceNumericString } from '../../tcp/numeric';
import { assertTcpOk } from '../../flowJobTypes';
import { getSharedManager } from '../../manager';
import { parseJobFromResponse } from '../jobParser';
import { PullFailureLog } from '../pullFailureLog';
import { PullRefusedError } from '../workerPull';
import { processJob } from '../processor';
import { armDeliveryTimers } from '../workerTtl';
import type { ManualJob } from '../types';
import { WorkerControl } from './control';
import type { WorkerDelivery } from './state';

const DEFAULT_MANUAL_BLOCK_TIMEOUT = 5_000;

export abstract class WorkerManual<
  T = unknown,
  R = unknown,
  N extends string = string,
> extends WorkerControl<T, R, N> {
  /** Rate limit of the console line for pull failures nobody listens to. */
  private readonly pullFailureLog = new PullFailureLog();
  private manualPullAbort: AbortController | null = null;

  protected abortManualPulls(): void {
    this.manualPullAbort?.abort('Worker closed');
    this.manualPullAbort = null;
  }

  protected isOwnCloseRejection(error: unknown): boolean {
    return (this._closing || this.closed) && isClientClosedError(error);
  }

  /**
   * Report a failed pull, decorated with `queue` and `context: 'pull'` (`PullFailureLog`):
   * a transient refusal is not reported (2.9.10 read it as an empty queue); anything
   * else is emitted as `error` while the Worker has a listener (a listener that throws
   * is logged, never rethrown), otherwise a permanent failure is logged at most once a
   * minute. An unheard `error` is never emitted, since EventEmitter would throw it and
   * end the process. Never throws.
   */
  protected reportPullFailure(error: Error): void {
    this.pullFailureLog.report(`Worker "${this.name}"`, this, error);
  }

  protected abstract releaseUnstartedJobs(deliveries: WorkerDelivery[]): Promise<void>;

  private async registerManualJob(
    job: InternalJob,
    token: string | null
  ): Promise<ManualJob<T, N> | undefined> {
    const payload = resolvePublicJobPayload(job);
    const manualJob: ManualJob<T, N> = {
      ...materializeJob(job),
      name: payload.name as N,
      data: payload.data as T,
      ...(job.processedBy !== undefined ? { processedBy: job.processedBy } : {}),
      ...(token ? { token } : {}),
    };
    const delivery = this.trackDelivery({ job: manualJob, token });
    if (this._closing || this.closed) {
      await this.releaseUnstartedJobs([delivery]);
      return undefined;
    }
    return manualJob;
  }

  async getNextJob(
    token?: string,
    opts?: { block?: boolean }
  ): Promise<ManualJob<T, N> | undefined> {
    if (this._closing || this.closed) return undefined;
    this.pendingPull++;
    try {
      return await this.pullManualJob(token, opts?.block === true);
    } finally {
      this.pendingPull--;
    }
  }

  private async pullManualJob(token?: string, block = false): Promise<ManualJob<T, N> | undefined> {
    const pullTimeout = block
      ? this.opts.pollTimeout > 0
        ? this.opts.pollTimeout
        : DEFAULT_MANUAL_BLOCK_TIMEOUT
      : 0;
    if (this.embedded) {
      if (this._closing || this.closed) return undefined;
      const manager = getSharedManager();
      const signal =
        pullTimeout > 0 ? (this.manualPullAbort ??= new AbortController()).signal : undefined;
      if (this.opts.useLocks) {
        const { job, token: lockToken } = await manager.pullWithLock(
          this.queueKey,
          this.workerId,
          pullTimeout,
          this.opts.lockDuration,
          signal,
          this.opts.group,
          this.opts.pullFilter,
          this.workerName
        );
        return job ? this.registerManualJob(job, lockToken) : undefined;
      }
      const job = await manager.pull(
        this.queueKey,
        pullTimeout,
        signal,
        this.opts.group,
        this.opts.pullFilter,
        this.workerName
      );
      return job ? this.registerManualJob(job, null) : undefined;
    }

    if (!this.tcp) return undefined;
    const command: Record<string, unknown> = {
      cmd: 'PULL',
      queue: this.queueKey,
      timeout: pullTimeout,
    };
    if (this.workerName) command.workerName = this.workerName;
    if (this.opts.group) command.group = this.opts.group;
    if (this.opts.pullFilter?.minWaitMs) command.minWaitMs = this.opts.pullFilter.minWaitMs;
    if (this.opts.pullFilter?.minWaiting) command.minWaiting = this.opts.pullFilter.minWaiting;
    if (this.opts.pullFilter?.tags?.length) command.tags = this.opts.pullFilter.tags;
    if (this.opts.useLocks) {
      command.owner = this.workerId;
      if (this.opts.lockDuration !== undefined) command.lockTtl = this.opts.lockDuration;
      if (token) command.token = token;
    }

    const sendOpts = pullTimeout > 0 ? { minTimeout: pullTimeout + 10_000 } : undefined;
    let response: Record<string, unknown>;
    try {
      response = await this.tcp.send(command, sendOpts);
    } catch (error) {
      if (this.isOwnCloseRejection(error)) return undefined;
      throw error;
    }
    if (response.ok !== true) {
      // A refusal is "no job" to the caller, as on 2.9.10, so a loop written for it never
      // breaks. A permanent one (a validation or auth error) is reported: to an `error`
      // listener (context 'pull'), else logged at most once a minute. A transient one
      // (`isTransientRefusal`: the rate limit, a shard lock timeout, a storage failure
      // redacted to `Internal server error`) is "no job right now" and not reported. A
      // timed-out command or a lost connection rejects from send().
      const refusal = new PullRefusedError('PULL', response);
      this.reportPullFailure(Object.assign(refusal, { queue: this.name, context: 'pull' }));
      return undefined;
    }
    if (!response.job) return undefined;
    const job = parseJobFromResponse(response.job as Record<string, unknown>, this.queueKey);
    const lockToken = this.opts.useLocks ? ((response.token as string | undefined) ?? null) : null;
    return this.registerManualJob(job, lockToken);
  }

  async processJobManually(
    job: ManualJob<T, N>,
    token?: string,
    fetchNextCallback?: () => Promise<ManualJob<T, N> | undefined>
  ): Promise<ManualJob<T, N> | undefined> {
    if (!this.processor) throw new Error('No process function is defined.');
    if (this._closing || this.closed) return undefined;

    const jobIdStr = String(job.id);
    let delivery = this.currentDelivery(jobIdStr);
    const expectedToken = this.opts.useLocks ? (token ?? job.token ?? null) : null;
    if (delivery) {
      if (token !== undefined && token !== delivery.token) {
        throw new Error(`Invalid or expired lock token for job ${jobIdStr}`);
      }
      if (delivery.job !== job && expectedToken !== delivery.token) return undefined;
    } else {
      if (this.opts.useLocks && expectedToken === null) {
        throw new Error(`Lock token required for manually processed job ${jobIdStr}`);
      }
      delivery = this.trackDelivery({ job, token: expectedToken });
    }
    const processingJob = delivery.job;
    while (!this.closed && !this._closing) {
      if (!this.isCurrentDelivery(delivery)) return undefined;
      if (this.isActiveDelivery(delivery)) return undefined;
      const concurrencyBlocked = this.activeJobs >= this.opts.concurrency;
      const groupBlocked =
        this.groupLimiter !== null && !this.groupLimiter.canProcess(processingJob);
      if (!concurrencyBlocked && !groupBlocked && this.rateLimiter.tryAcquire()) break;
      const waitTime =
        concurrencyBlocked || groupBlocked ? 10 : this.rateLimiter.getTimeUntilNextSlot();
      await Bun.sleep(Math.min(Math.max(waitTime, 10), 100));
    }
    if (this.closed || this._closing || !this.isCurrentDelivery(delivery)) return undefined;

    this.activeJobs++;
    this.beginDelivery(delivery);
    this.startJobHeartbeat();
    const jobId = String(processingJob.id);
    const abortController = this.createAbortController(jobId);
    const timers = armDeliveryTimers({
      job: processingJob,
      timeoutMs: processingTimeoutDelay(processingJob),
      workerTtl: this.opts.ttl,
      controller: abortController,
    });

    try {
      try {
        await processJob(processingJob, {
          name: this.queueKey,
          prefix: this.opts.prefix,
          maxStartedAttempts: this.opts.maxStartedAttempts,
          processor: this.processor,
          embedded: this.embedded,
          tcp: this.tcp,
          ackBatcher: this.ackBatcher,
          emitter: this,
          token: this.opts.useLocks ? delivery.token : undefined,
          backoffStrategy: this.opts.settings?.backoffStrategy,
          onAckQueued: () => this.queueAckCandidate(delivery),
          onAckUnavailable: () => this.retireAckCandidate(delivery),
          shouldAbandonOutcome: () =>
            timers.isTimedOut() || this._forceClose || !this.isCurrentDelivery(delivery),
          getTtlError: timers.getTtlError,
          onProcessorSettled: timers.clearTtl,
          abortController,
          telemetry: this.opts.telemetry,
        });
      } finally {
        timers.clear();
      }
      if (fetchNextCallback) return await fetchNextCallback();
    } finally {
      this.retireAckCandidate(delivery);
      this.releaseAbortController(jobId, abortController);
      this.activeJobs--;
      this.finishDelivery(delivery);
      if (this.activeJobs === 0 && !this.running && !this.paused && !this._closing) {
        this.stopJobHeartbeat();
      }
    }
  }

  /**
   * Renew the leases of `jobIds` for `duration` ms from now. Like `lockDuration`, the
   * duration must be finite and >= 1: the broker sets the expiry to `now + duration`, so
   * 0 or less expires the lease and NaN or Infinity would make it never expire. As on
   * 2.9.10, an omitted or `null` duration renews each lease with its own TTL, a numeric
   * string is that number, and a closed Worker or an empty `jobIds` returns 0 before
   * any check.
   */
  async extendJobLocks(jobIds: string[], tokens: string[], duration: number): Promise<number> {
    if (this.closed || jobIds.length === 0) return 0;
    const requested = coerceNumericString(duration);
    const ttl =
      requested === undefined || requested === null
        ? undefined
        : assertDuration(requested, 'Worker.extendJobLocks: duration', { min: 1 });
    if (jobIds.length !== tokens.length) {
      throw new Error('jobIds and tokens arrays must have the same length');
    }

    if (this.embedded) {
      const manager = getSharedManager();
      let extended = 0;
      for (let index = 0; index < jobIds.length; index++) {
        // `undefined` keeps the lease's own TTL (renewLock: `newTtl ?? lock.ttl`).
        const success = await manager.extendLock(jobIds[index], tokens[index], ttl as number);
        if (success) extended++;
      }
      return extended;
    }

    if (!this.tcp) return 0;
    const response = await this.tcp.send({
      cmd: 'ExtendLocks',
      ids: jobIds,
      tokens,
      durations: jobIds.map(() => ttl ?? null),
    });
    assertTcpOk(response, 'ExtendLocks');
    const extended = response.count as number | undefined;
    return extended ?? 0;
  }
}
