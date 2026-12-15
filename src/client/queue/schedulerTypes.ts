/**
 * Job Scheduler Types (BullMQ v5/v6 repeatable jobs)
 */

import type { TcpConnectionPool } from '../tcpPool';
import type { JobOptions } from '../types/options';

export interface RepeatOpts {
  pattern?: string;
  every?: number;
  limit?: number;
  immediately?: boolean;
  count?: number;
  prevMillis?: number;
  offset?: number;
  jobId?: string;
  /** IANA timezone (bunqueue native name; alias for BullMQ `tz`). */
  timezone?: string;
  /** IANA timezone (BullMQ v6 `RepeatOptions.tz`, alias for `timezone`). */
  tz?: string;
  /** Earliest timestamp (`Date`, ISO string, or epoch ms) before which jobs will not fire. */
  startDate?: Date | string | number;
  /** Latest timestamp (`Date`, ISO string, or epoch ms) after which the scheduler stops. */
  endDate?: Date | string | number;
  /** Custom repeatable/scheduler metadata key (BullMQ v6 `RepeatOptions.key`). */
  key?: string;
  /** Skip missed runs on restart instead of executing them (default: true) */
  skipMissedOnRestart?: boolean;
  /** Skip job push if no worker is registered for the queue (default: false) */
  skipIfNoWorker?: boolean;
  /** Prevent overlapping cron jobs via automatic dedup (default: true) */
  preventOverlap?: boolean;
}

/** Custom strategy used to compute the next execution timestamp of a job scheduler. */
export type RepeatStrategy = (
  millis: number,
  opts: RepeatOpts,
  jobName?: string
) => number | undefined | Promise<number | undefined>;

export interface JobSchedulerTemplateJson<D = unknown> {
  data?: D;
  opts?: JobOptions;
}

export interface SchedulerInfo<D = unknown> {
  id: string;
  key: string;
  name: string;
  next: number;
  pattern?: string;
  every?: number;
  /** Max number of times the scheduler will fire (RepeatOpts.limit). #111 */
  limit?: number;
  /** Number of iterations executed so far (BullMQ v6 `JobSchedulerJson.iterationCount`). */
  iterationCount?: number;
  /** IANA timezone when configured. */
  tz?: string;
  /** Earliest start timestamp in epoch ms when configured. */
  startDate?: number;
  /** Latest end timestamp in epoch ms when configured. */
  endDate?: number;
  /** Stored job template payload and options when available. */
  template?: JobSchedulerTemplateJson<D>;
}

/** BullMQ v6 alias for serialized job scheduler metadata. */
export type JobSchedulerJson<D = unknown> = SchedulerInfo<D>;

export interface SchedulerContext {
  /** Server-side queue key (already prefixed with `prefixKey` if set). */
  name: string;
  embedded: boolean;
  tcp: TcpConnectionPool | null;
  /** Embedded SQLite path; forwarded to `getSharedManager(ctx.dataPath)`. */
  dataPath?: string;
  /**
   * Namespace prefix from QueueOptions. When set, scheduler IDs are stored
   * under `${prefixKey}${schedulerId}` so two queues with different prefixes
   * cannot collide on the global cron-name PRIMARY KEY.
   */
  prefixKey?: string;
  /** Queue-level default job options, merged under the scheduler template opts. */
  defaultJobOptions?: JobOptions;
  /** Optional BullMQ v6 custom repeat strategy from `QueueOptions.settings.repeatStrategy`. */
  repeatStrategy?: RepeatStrategy;
}
