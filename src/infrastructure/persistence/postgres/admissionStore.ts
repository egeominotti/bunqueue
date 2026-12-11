import { validateAtomicFlowBatch } from '../../../application/operations/flowValidation';
import type { AtomicFlowBatchInput } from '../../../domain/types/flow';
import { cloneJob, createJob, type Job, type JobId } from '../../../domain/types/job';
import { admitPostgresJob } from './admission';
import type { PostgresAdmissionResult } from './admissionResult';
import { recordPostgresJobEvents } from './batchEvents';
import {
  admitPostgresJobsBatchWithAdmissions,
  canBatchAdmitPostgresJobs,
  lockPostgresAdmissionKeys,
  PostgresBatchAdmissionConflict,
} from './batchAdmission';
import { retirePostgresCompletionGenerations } from './completionLifecycle';
import { databaseNow } from './context';
import { filterPostgresFlowRootDedup } from './deduplication';
import {
  assertPostgresDependenciesExist,
  lockPostgresDependencyCompletions,
} from './dependencyPromotion';
import { lockPostgresFlowParents } from './flowFailures';
import { PostgresQueueStoreRuntime } from './runtime';
import { reconcilePostgresSerialAdmissions } from './serialAdmission';
import { lockPostgresAdmissionQueues, registerPostgresAdmissionQueues } from './queueLifecycle';
import {
  assertPostgresOperationNotAborted,
  runPostgresTransactionWithRetry,
} from './transactionRetry';
import { lockPostgresGroupCapacity } from './groups';

function admissionDependencyIds(jobs: readonly Job[]): JobId[] {
  return jobs.flatMap((job) => [job.id, ...job.dependsOn]);
}

function admissionParentIds(jobs: readonly Job[]): JobId[] {
  return jobs.flatMap((job) => (job.parentId ? [job.parentId] : []));
}

function replaySafeAdmissionJob(job: Job): Job {
  return cloneJob(job, { timeline: [...job.timeline] });
}

/** Atomic single, batch, and flow admission strategy shared by the store facade. */
export class PostgresAdmissionStore extends PostgresQueueStoreRuntime {
  async insert(
    job: Job,
    groupMaxSize?: number,
    signal?: AbortSignal,
    options?: { readonly rebaseTimestamps?: boolean }
  ): Promise<PostgresAdmissionResult> {
    assertPostgresOperationNotAborted(signal);
    await this.initialize();
    assertPostgresOperationNotAborted(signal);
    if (groupMaxSize === undefined && canBatchAdmitPostgresJobs([job])) {
      try {
        const [admitted] = await runPostgresTransactionWithRetry(
          this.context,
          (tx) => admitPostgresJobsBatchWithAdmissions(tx, this.context, [job], signal, options),
          { signal }
        );
        return admitted;
      } catch (error) {
        if (!(error instanceof PostgresBatchAdmissionConflict)) throw error;
      }
    }
    return await runPostgresTransactionWithRetry(
      this.context,
      (tx) =>
        admitPostgresJob(tx, this.context, replaySafeAdmissionJob(job), {
          groupMaxSize,
          rebaseTimestamps: options?.rebaseTimestamps,
          signal,
        }),
      { signal }
    );
  }

  async insertMany(
    jobs: readonly Job[],
    rejectExisting = false,
    groupMaxSizes: ReadonlyArray<number | undefined> = [],
    signal?: AbortSignal,
    options?: { readonly rebaseTimestamps?: boolean }
  ): Promise<Job[]> {
    return (
      await this.insertManyWithAdmissions(jobs, rejectExisting, groupMaxSizes, signal, options)
    ).jobs;
  }

  async insertManyWithAdmissions(
    jobs: readonly Job[],
    rejectExisting = false,
    groupMaxSizes: ReadonlyArray<number | undefined> = [],
    signal?: AbortSignal,
    options?: { readonly rebaseTimestamps?: boolean }
  ): Promise<{ jobs: Job[]; directAdmissions?: PostgresAdmissionResult[] }> {
    assertPostgresOperationNotAborted(signal);
    await this.initialize();
    assertPostgresOperationNotAborted(signal);
    const insertSerially = async () => ({
      jobs: await runPostgresTransactionWithRetry(
        this.context,
        async (tx) => {
          await lockPostgresAdmissionQueues(
            tx,
            this.context,
            jobs.map((job) => job.queue)
          );
          await lockPostgresGroupCapacity(
            tx,
            this.context,
            jobs.flatMap((job, index) =>
              job.groupId && groupMaxSizes[index] !== undefined
                ? [{ queue: job.queue, groupId: job.groupId }]
                : []
            )
          );
          await lockPostgresDependencyCompletions(tx, this.context, admissionDependencyIds(jobs));
          await lockPostgresFlowParents(tx, this.context, admissionParentIds(jobs));
          await lockPostgresAdmissionKeys(tx, this.context, jobs);
          assertPostgresOperationNotAborted(signal);
          const admissions: PostgresAdmissionResult[] = [];
          const insertedJobIds: JobId[] = [];
          const insertedDependencies: JobId[] = [];
          for (let index = 0; index < jobs.length; index++) {
            const source = jobs[index];
            const job = replaySafeAdmissionJob(source);
            const admitted = await admitPostgresJob(tx, this.context, job, {
              rejectExisting,
              dependencyLocksHeld: true,
              queueLifecycleLocksHeld: true,
              dependencyExistenceCheckDeferred: true,
              completionConsumerExemptions: insertedJobIds,
              groupMaxSize: groupMaxSizes[index],
              groupCapacityLocksHeld: true,
              rebaseTimestamps: options?.rebaseTimestamps,
              signal,
            });
            admissions.push(admitted);
            if (admitted.inserted) {
              insertedJobIds.push(job.id);
              insertedDependencies.push(...job.dependsOn);
            }
          }
          await assertPostgresDependenciesExist(tx, this.context, insertedDependencies);
          return await reconcilePostgresSerialAdmissions(tx, this.context, admissions);
        },
        { signal }
      ),
    });
    if (!canBatchAdmitPostgresJobs(jobs) || groupMaxSizes.some((size) => size !== undefined)) {
      return await insertSerially();
    }
    try {
      const directAdmissions = await runPostgresTransactionWithRetry(
        this.context,
        (tx) => admitPostgresJobsBatchWithAdmissions(tx, this.context, jobs, signal, options),
        { signal }
      );
      return { jobs: directAdmissions.map(({ job }) => job), directAdmissions };
    } catch (error) {
      if (!(error instanceof PostgresBatchAdmissionConflict)) throw error;
      return await insertSerially();
    }
  }

  async insertFlow(batch: AtomicFlowBatchInput, signal?: AbortSignal): Promise<Job[]> {
    assertPostgresOperationNotAborted(signal);
    validateAtomicFlowBatch(batch);
    await this.initialize();
    assertPostgresOperationNotAborted(signal);
    return await runPostgresTransactionWithRetry(
      this.context,
      async (tx) => {
        const now = await databaseNow(tx);
        assertPostgresOperationNotAborted(signal);
        const created = batch.jobs.map((planned) =>
          createJob(planned.id, planned.queue, planned.input, now)
        );
        await lockPostgresAdmissionQueues(
          tx,
          this.context,
          created.map((job) => job.queue)
        );
        await lockPostgresGroupCapacity(
          tx,
          this.context,
          created.flatMap((job, index) =>
            job.groupId && batch.jobs[index].input.groupMaxSize !== undefined
              ? [{ queue: job.queue, groupId: job.groupId }]
              : []
          )
        );
        await lockPostgresDependencyCompletions(tx, this.context, admissionDependencyIds(created));
        assertPostgresOperationNotAborted(signal);
        await retirePostgresCompletionGenerations(
          tx,
          this.context,
          created.map((job) => job.id)
        );
        await lockPostgresFlowParents(tx, this.context, admissionParentIds(created));
        await lockPostgresAdmissionKeys(tx, this.context, created);
        const admissionNow = await databaseNow(tx);
        assertPostgresOperationNotAborted(signal);
        const { admittedIndices, deduplicated } = await filterPostgresFlowRootDedup(
          tx,
          this.context,
          created,
          admissionNow
        );
        const jobs: Job[] = [];
        const admissions: PostgresAdmissionResult[] = [];
        const admittedJobs = admittedIndices.map((index) => created[index]);
        for (const index of admittedIndices) {
          const job = created[index];
          const admitted = await admitPostgresJob(tx, this.context, job, {
            rejectExisting: true,
            linkParent: false,
            dependencyLocksHeld: true,
            queueLifecycleLocksHeld: true,
            dependencyExistenceCheckDeferred: true,
            preparedFlow: { now: admissionNow },
            groupMaxSize: batch.jobs[index].input.groupMaxSize,
            groupCapacityLocksHeld: true,
            signal,
          });
          admissions.push(admitted);
          jobs.push(admitted.job);
        }
        await assertPostgresDependenciesExist(
          tx,
          this.context,
          admittedJobs.flatMap((job) => job.dependsOn)
        );
        const inserted = admissions.filter((admission) => admission.inserted);
        if (inserted.length > 0) {
          await registerPostgresAdmissionQueues(
            tx,
            this.context,
            inserted.map(({ job }) => job.queue)
          );
          await recordPostgresJobEvents(
            tx,
            this.context,
            inserted.map(({ job, state }) => ({ job, state, type: 'pushed' })),
            admissionNow
          );
        }
        return [...jobs, ...deduplicated];
      },
      { signal }
    );
  }
}
