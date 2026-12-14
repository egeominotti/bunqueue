/**
 * Module-internal WeakMap binding active public `Job` instances to their
 * delivery's lease-fenced broker checkpoint writer without polluting public types.
 */

export type CheckpointPersistFn = (value: unknown) => Promise<void> | void;

const jobCheckpoints = new WeakMap<object, CheckpointPersistFn>();

/** Associate a delivery's broker checkpoint callback with its public Job object. */
export function registerJobCheckpoint(job: object, persist: CheckpointPersistFn): void {
  jobCheckpoints.set(job, persist);
}

/** Forward a checkpoint value to the delivery's broker writer without mutating `job.returnvalue`. */
export function persistJobCheckpoint(job: object, value: unknown): Promise<void> | void {
  return jobCheckpoints.get(job)?.(value);
}
