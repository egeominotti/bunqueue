import type { AtomicFlowBatchInput, AtomicFlowBatchResult } from '../../domain/types/flow';
import {
  assertGroupPriority,
  assertGroupPullOptions,
  assertOptionalGroupId,
  assertPositiveSafeInteger,
  type GroupPullOptions,
} from '../../domain/types/group';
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
import { validateRepeatJobInput } from '../repeatJobs';
import { PostgresQueueManagerTerminalDelivery } from './terminalDelivery';

export class PostgresQueueManagerDelivery extends PostgresQueueManagerTerminalDelivery {
  override async push(queue: string, rawInput: JobInput, signal?: AbortSignal): Promise<Job> {
    // The base engine's stored option form (normalizeJobInput), before the group checks.
    const input = normalizeJobInput(rawInput);
    return await this.runPostgresOperation(
      async () => {
        await this.postgresReady;
        assertPostgresOperationNotAborted(signal);
        assertOptionalGroupId(input.groupId);
        if (input.groupId !== undefined) assertGroupPriority(input.priority);
        if (input.groupMaxSize !== undefined) {
          assertPositiveSafeInteger(input.groupMaxSize, 'group.maxSize');
        }
        validateRepeatJobInput(input);
        const id = input.customId ? jobId(input.customId) : generateJobId();
        const now = await this.postgresStore.now();
        assertPostgresOperationNotAborted(signal);
        const admitted = await this.postgresStore.insert(
          createJob(id, queue, input, now),
          input.groupMaxSize,
          signal
        );
        await this.refreshJob(admitted.job.id, queue);
        return admitted.job;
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
        for (const input of inputs) {
          assertOptionalGroupId(input.groupId);
          if (input.groupId !== undefined) assertGroupPriority(input.priority);
          if (input.groupMaxSize !== undefined) {
            assertPositiveSafeInteger(input.groupMaxSize, 'group.maxSize');
          }
          validateRepeatJobInput(input);
        }
        const now = await this.postgresStore.now();
        assertPostgresOperationNotAborted(signal);
        const jobs = inputs.map((input) =>
          createJob(input.customId ? jobId(input.customId) : generateJobId(), queue, input, now)
        );
        const stored = await this.postgresStore.insertMany(
          jobs,
          false,
          inputs.map((input) => input.groupMaxSize),
          signal
        );
        await this.refreshJobs(
          stored.map((job) => job.id),
          queue
        );
        return stored.map((job) => job.id);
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
        const idsByQueue = new Map<string, JobId[]>();
        const externalParentIds: JobId[] = [];
        const insertedIds = new Set(jobs.map((job) => job.id));
        for (const job of jobs) {
          const list = idsByQueue.get(job.queue);
          if (list) list.push(job.id);
          else idsByQueue.set(job.queue, [job.id]);
          if (job.parentId && !insertedIds.has(job.parentId)) {
            externalParentIds.push(job.parentId);
          }
        }
        await Promise.all([
          ...[...idsByQueue].map(([queue, ids]) => this.refreshJobs(ids, queue)),
          ...(externalParentIds.length > 0 ? [this.refreshJobs(externalParentIds)] : []),
        ]);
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
    return claims[0]?.job ?? null;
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
    // As in the core engine, a cancelled pull (client gone, server draining) claims
    // nothing. The server's pull handler, not this loop, holds a drained empty pull
    // until its timeout, so a long-polling worker does not re-poll in a tight loop.
    if (signal?.aborted) return [];
    await this.postgresReady;
    await this.flushPostgresWrites();
    // As in the core engine, a NaN or non-positive timeout is a single attempt.
    const waitMs = timeoutMs > 0 ? timeoutMs : 0;
    const deadline = Date.now() + waitMs;
    do {
      const claims = await this.runPostgresOperation(async () => {
        // Re-checked where the claim starts: a drain or disconnect that began during an
        // await above (readiness, write flush, operation admission) claims nothing.
        if (signal?.aborted) return [];
        const admitted = await this.postgresStore.claim(
          queue,
          count,
          owner,
          leaseDurationMs,
          groupOptions,
          normalizedFilter,
          processedBy
        );
        for (const claim of admitted) {
          this.applyPostgresClaim(claim);
        }
        return admitted;
      });
      if (claims.length > 0 || waitMs === 0 || signal?.aborted) return claims;
      const remaining = deadline - Date.now();
      if (remaining <= 0) return [];
      await this.postgresStore.waitForWork(
        queue,
        Math.min(remaining, this.postgresStore.config.pollIntervalMs),
        signal
      );
    } while (!signal?.aborted);
    return [];
  }
}
