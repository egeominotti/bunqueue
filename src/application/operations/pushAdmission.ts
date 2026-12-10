import { createCompactJob } from '../../domain/job/create';
import { generateJobId, type Job, type JobInput } from '../../domain/types/job';
import type { Shard } from '../../domain/queue/shard';
import type { DurableAdmissionMetadata } from '../../infrastructure/persistence/sqlite';
import { commitCustomIdAdmission, type CustomIdResult } from './customId';
import { isParentLinkInput } from './parentLinkInput';
import type { PushContext } from './pushContext';
import {
  insertPreparedJobToShard,
  prepareJobInsertion,
  type PreparedJobInsertion,
} from './pushInsert';

export type AcceptedCustomId = Exclude<CustomIdResult, { skip: true }>;

export interface PushTarget {
  queue: string;
  shard: Shard;
  shardIdx: number;
}

export interface CapturedPushError {
  readonly value: unknown;
}

export function capturePushError(value: unknown): CapturedPushError {
  return { value };
}

interface PublishPreparedJobOptions {
  job: Job;
  input: JobInput;
  target: PushTarget;
  customId: AcceptedCustomId;
  prepared: PreparedJobInsertion;
  ctx: PushContext;
  registerDedupKey?: boolean;
}

export function admissionMetadata(
  customId: AcceptedCustomId,
  prepared: PreparedJobInsertion
): DurableAdmissionMetadata | undefined {
  const retireGenerationId = customId.retirement ? customId.id : undefined;
  if (!retireGenerationId && prepared.completionPins.length === 0) return undefined;
  return {
    retireGenerationId,
    completionPins: prepared.completionPins.length > 0 ? prepared.completionPins : undefined,
  };
}

/** Publish only non-throwing RAM ownership after the storage admission commits. */
export function publishPreparedJob(options: PublishPreparedJobOptions): void {
  const { job, input, target, customId, prepared, ctx, registerDedupKey = true } = options;
  commitCustomIdAdmission(input, customId, ctx);
  if (registerDedupKey && job.uniqueKey) {
    target.shard.registerUniqueKeyWithTtl(
      target.queue,
      job.uniqueKey,
      job.id,
      job.deduplicationTtl ?? undefined
    );
  }
  insertPreparedJobToShard(job, target, ctx, prepared);
}

/** Persist or buffer every storage-backed admission before exposing it in RAM. */
export function acceptStandardJob(
  job: Job,
  input: JobInput,
  target: PushTarget,
  customId: AcceptedCustomId,
  ctx: PushContext
): { storageHandled: boolean } {
  const prepared = prepareJobInsertion(job, ctx);
  const admission = admissionMetadata(customId, prepared);
  const mustPersistBeforePublish = ctx.storage !== null;
  if (mustPersistBeforePublish) {
    ctx.storage?.insertJob(job, input.durable, admission);
  }
  publishPreparedJob({ job, input, target, customId, prepared, ctx });
  return { storageHandled: mustPersistBeforePublish };
}

/** Admit a homogeneous durable standard batch in one atomic storage transaction. */
export function tryAdmitStandardDurableBatch(
  queue: string,
  inputs: readonly JobInput[],
  target: PushTarget,
  now: number,
  ctx: PushContext
): Job[] | null {
  if (
    ctx.storage === null ||
    inputs.length < 2 ||
    !inputs.every(
      (input) =>
        input.durable === true &&
        !isParentLinkInput(input) &&
        !input.customId &&
        !input.uniqueKey &&
        !input.dedup &&
        (!input.dependsOn || input.dependsOn.length === 0)
    )
  ) {
    return null;
  }
  const preparedBatch = inputs.map((input) => {
    const job = createCompactJob(generateJobId(), queue, input, now);
    target.shard.assignGroupFifoOrder(job);
    return { input, job, prepared: prepareJobInsertion(job, ctx) };
  });
  ctx.storage.insertJobsBatch(
    preparedBatch.map(({ job }) => job),
    true
  );
  const admitted: Job[] = [];
  for (const { input, job, prepared } of preparedBatch) {
    publishPreparedJob({
      job,
      input,
      target,
      customId: { skip: false, id: job.id },
      prepared,
      ctx,
      registerDedupKey: false,
    });
    admitted.push(job);
  }
  return admitted;
}

export function throwPushErrors(
  errors: Array<CapturedPushError | undefined>,
  message: string
): void {
  const present = errors.filter((error): error is CapturedPushError => error !== undefined);
  if (present.length === 1) throw present[0].value;
  if (present.length > 1)
    throw new AggregateError(
      present.map(({ value }) => value),
      message
    );
}
