import type { AtomicFlowBatchInput, AtomicFlowBatchResult } from '../../domain/types/flow';
import { assertGroupPullOptions, type GroupPullOptions } from '../../domain/types/group';
import {
  assertPullFilterOptions,
  normalizePullFilter,
  type PullFilterOptions,
} from '../../domain/types/pullFilter';
import { normalizeWorkerName } from '../../domain/types/worker';
import {
  createJob,
  DEFAULT_LOCK_TTL,
  generateJobId,
  jobId,
  type Job,
  type JobId,
  type JobInput,
} from '../../domain/types/job';
import {
  assertLockDuration,
  normalizeJobInput,
  pullTimeoutArgument,
} from '../../domain/job/options';
import { assertPostgresOperationNotAborted } from '../../infrastructure/persistence/postgres/transactionRetry';
import {
  refreshInsertedFlowJobs,
  resolvePostgresPushClock,
  runDirectPush,
  runDirectPushBatch,
  type DirectAdmissionContext,
} from './directAdmissions';
import { computePostgresPullWaitMs, validatePostgresPushInput } from './limitViews';
import { PostgresQueueManagerTerminalDelivery } from './terminalDelivery';

export class PostgresQueueManagerDelivery extends PostgresQueueManagerTerminalDelivery {
  private directAdmissionContext(): DirectAdmissionContext {
    return {
      projectionRefreshes: this.projectionRefreshes,
      directEvents: this.directEvents,
      snapshot: this.postgresSnapshot,
      invalidateQueueRefreshes: (queue, id) => this.invalidateQueueRefreshes(queue, id),
      refreshJob: (id, queue) => this.refreshJob(id, queue),
      refreshJobs: (ids, queue) => this.refreshJobs(ids, queue),
    };
  }

  override async push(queue: string, rawInput: JobInput, signal?: AbortSignal): Promise<Job> {
    // The base engine's stored option form (normalizeJobInput), before the group checks.
    const input = normalizeJobInput(rawInput);
    return await this.runPostgresOperation(
      async () => {
        await this.postgresReady;
        assertPostgresOperationNotAborted(signal);
        validatePostgresPushInput(input);
        const id = input.customId ? jobId(input.customId) : generateJobId();
        const { now, rebaseTimestamps } = await resolvePostgresPushClock(
          this.postgresStore,
          [input],
          signal
        );
        return await runDirectPush(this.directAdmissionContext(), id, queue, () =>
          this.postgresStore.insert(createJob(id, queue, input, now), input.groupMaxSize, signal, {
            rebaseTimestamps,
          })
        );
      },
      undefined,
      signal
    );
  }

  override async pushBatch(
    queue: string,
    rawInputs: JobInput[],
    signal?: AbortSignal
  ): Promise<JobId[]> {
    const inputs = rawInputs.map(normalizeJobInput);
    return await this.runPostgresOperation(
      async () => {
        await this.postgresReady;
        assertPostgresOperationNotAborted(signal);
        for (const input of inputs) validatePostgresPushInput(input);
        const { now, rebaseTimestamps } = await resolvePostgresPushClock(
          this.postgresStore,
          inputs,
          signal
        );
        const jobs = inputs.map((input) =>
          createJob(input.customId ? jobId(input.customId) : generateJobId(), queue, input, now)
        );
        return await runDirectPushBatch(this.directAdmissionContext(), jobs, queue, () =>
          this.postgresStore.insertManyWithAdmissions(
            jobs,
            false,
            inputs.map((input) => input.groupMaxSize),
            signal,
            { rebaseTimestamps }
          )
        );
      },
      undefined,
      signal
    );
  }

  override async pushFlow(
    batch: AtomicFlowBatchInput,
    signal?: AbortSignal
  ): Promise<AtomicFlowBatchResult> {
    return await this.runPostgresOperation(
      async () => {
        await this.postgresReady;
        assertPostgresOperationNotAborted(signal);
        const jobs = await this.postgresStore.insertFlow(batch, signal);
        await refreshInsertedFlowJobs(jobs, (ids, queue) => this.refreshJobs(ids, queue));
        return { jobs };
      },
      undefined,
      signal
    );
  }

  override async pull(
    queue: string,
    timeoutMs = 0,
    signal?: AbortSignal,
    groupOptions?: GroupPullOptions,
    pullFilter?: PullFilterOptions,
    workerName?: string
  ): Promise<Job | null> {
    // The base engine's argument rules (a clamped wait): this override does not call super.
    const claims = await this.claimUntil(
      queue,
      1,
      this.postgresStore.config.brokerId,
      pullTimeoutArgument(timeoutMs),
      undefined,
      signal,
      groupOptions,
      pullFilter,
      normalizeWorkerName(workerName)
    );
    const claim = claims[0];
    if (claim) this.locklessClaims.add(claim.job.id);
    return claim?.job ?? null;
  }

  override async pullWithLock(
    queue: string,
    owner: string,
    timeoutMs = 0,
    lockTtl = DEFAULT_LOCK_TTL,
    signal?: AbortSignal,
    groupOptions?: GroupPullOptions,
    pullFilter?: PullFilterOptions,
    workerName?: string
  ): Promise<{ job: Job | null; token: string | null }> {
    assertLockDuration(lockTtl, 'lockTtl');
    const wait = pullTimeoutArgument(timeoutMs);
    const claims = await this.claimUntil(
      queue,
      1,
      owner,
      wait,
      lockTtl,
      signal,
      groupOptions,
      pullFilter,
      this.resolveProcessedBy(owner, workerName)
    );
    const claim = claims[0];
    if (claim) this.locklessClaims.delete(claim.job.id);
    return claim ? { job: claim.job, token: claim.token } : { job: null, token: null };
  }

  override async pullBatch(
    queue: string,
    count: number,
    timeoutMs = 0,
    signal?: AbortSignal,
    groupOptions?: GroupPullOptions,
    pullFilter?: PullFilterOptions,
    workerName?: string
  ): Promise<Job[]> {
    const claims = await this.claimUntil(
      queue,
      count,
      this.postgresStore.config.brokerId,
      pullTimeoutArgument(timeoutMs),
      undefined,
      signal,
      groupOptions,
      pullFilter,
      normalizeWorkerName(workerName)
    );
    for (const claim of claims) this.locklessClaims.add(claim.job.id);
    return claims.map((claim) => claim.job);
  }

  override async pullBatchWithLock(
    queue: string,
    count: number,
    owner: string,
    timeoutMs = 0,
    lockTtl = DEFAULT_LOCK_TTL,
    signal?: AbortSignal,
    groupOptions?: GroupPullOptions,
    pullFilter?: PullFilterOptions,
    workerName?: string
  ): Promise<{ jobs: Job[]; tokens: string[] }> {
    assertLockDuration(lockTtl, 'lockTtl');
    const claims = await this.claimUntil(
      queue,
      count,
      owner,
      pullTimeoutArgument(timeoutMs),
      lockTtl,
      signal,
      groupOptions,
      pullFilter,
      this.resolveProcessedBy(owner, workerName)
    );
    for (const claim of claims) this.locklessClaims.delete(claim.job.id);
    return {
      jobs: claims.map((claim) => claim.job),
      tokens: claims.map((claim) => claim.token),
    };
  }

  private async claimUntil(
    queue: string,
    count: number,
    owner: string,
    timeoutMs: number,
    leaseDurationMs?: number,
    signal?: AbortSignal,
    groupOptions?: GroupPullOptions,
    pullFilter?: PullFilterOptions,
    processedBy?: string
  ) {
    assertGroupPullOptions(groupOptions);
    assertPullFilterOptions(pullFilter);
    const normalizedFilter = normalizePullFilter(pullFilter);
    // A cancelled pull (client gone, server draining) claims nothing; the server pull
    // handler holds a drained empty pull until its timeout so workers do not spin.
    if (signal?.aborted) return [];
    await this.postgresReady;
    await this.flushPostgresWrites();
    // As in the core engine, a NaN or non-positive timeout is a single attempt.
    const waitMs = timeoutMs > 0 ? timeoutMs : 0;
    const deadline = Date.now() + waitMs;
    do {
      let wakeDelayMs: number | null = null;
      const claims = await this.runPostgresOperation(async () => {
        // Re-checked where the claim starts: a drain or disconnect that began during an
        // await above (readiness, write flush, operation admission) claims nothing.
        if (signal?.aborted) return [];
        const directEvents = this.directEvents;
        const startEpoch = directEvents?.epoch(queue);
        const claimOp = directEvents?.beginClaimOp();
        try {
          const admitted = await this.postgresStore.claim(
            queue,
            count,
            owner,
            leaseDurationMs,
            groupOptions,
            normalizedFilter,
            processedBy,
            waitMs > 0
              ? (delayMs) => {
                  wakeDelayMs = delayMs;
                }
              : undefined
          );
          const deliveredByJob = claimOp ? directEvents.endClaimOp(claimOp) : undefined;
          for (const claim of admitted) {
            this.applyPostgresClaim(claim, startEpoch, deliveredByJob?.get(claim.job.id) ?? []);
          }
          return admitted;
        } catch (error) {
          if (claimOp) directEvents.endClaimOp(claimOp);
          throw error;
        }
      });
      if (claims.length > 0 || waitMs === 0 || signal?.aborted) return claims;
      const now = Date.now();
      const remaining = deadline - now;
      if (remaining <= 0) return [];
      const waitBudget = computePostgresPullWaitMs(
        remaining,
        this.postgresStore.config.pollIntervalMs,
        this.postgresSnapshot.queueState(queue),
        now,
        wakeDelayMs
      );
      await this.postgresStore.waitForWork(queue, waitBudget, signal);
    } while (!signal?.aborted);
    return [];
  }
}
