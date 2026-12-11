import type { Job as InternalJob } from '../../../domain/types/job';

/** Job returned by Worker.getNextJob() for explicit manual processing. */
export type ManualJob<T = unknown, N extends string = string> = Omit<
  InternalJob,
  'data' | 'name'
> & {
  readonly name: N;
  readonly data: T;
  /** Broker lease token when WorkerOptions.useLocks is enabled. */
  readonly token?: string;
};
