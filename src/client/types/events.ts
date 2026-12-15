import type { ConnectionOptions } from './connection';
import type { Telemetry } from '../telemetry';

/** Lifecycle event type names accepted by server-side `SubscribeEvents` filtering. */
export type QueueEventType =
  | 'waiting'
  | 'added'
  | 'active'
  | 'completed'
  | 'failed'
  | 'progress'
  | 'stalled'
  | 'removed'
  | 'delayed'
  | 'duplicated'
  | 'deduplicated'
  | 'debounced'
  | 'retried'
  | 'retries-exhausted'
  | 'waiting-children'
  | 'drained'
  | 'cleaned'
  | 'paused'
  | 'resumed'
  | 'groups:paused'
  | 'groups:resumed'
  | 'custom';

export interface QueueEventsOptions {
  /** Select the embedded manager instead of the TCP broker. */
  embedded?: boolean;
  /** TCP connection used when embedded is false. */
  connection?: ConnectionOptions;
  /** Embedded SQLite path; must match an already-active shared manager. */
  dataPath?: string;
  /** BullMQ-compatible queue prefix (alias of `prefixKey`). */
  prefix?: string;
  /** Namespace prefix applied to the queue name. */
  prefixKey?: string;
  /** Whether to start listening immediately on construction (default: true). */
  autorun?: boolean;
  /** Optional server-side event filter (protocol v3 `SubscribeEvents.eventTypes`). */
  eventTypes?: readonly QueueEventType[];
  /** Optional stream cursor (`'0-0'`, `<ts>-<seq>`, or `'$'`) to replay buffered events from. */
  lastEventId?: string;
  /** Optional pluggable OpenTelemetry-compatible telemetry adapter. */
  telemetry?: Telemetry;
}

export interface AddedEvent {
  jobId: string;
  name: string;
}

export interface CleanedEvent {
  count: string;
}

export interface DeduplicatedEvent {
  jobId: string;
  deduplicationId: string;
  deduplicatedJobId: string;
}

export interface RetriesExhaustedEvent {
  jobId: string;
  attemptsMade: string;
}

export interface WaitingEvent {
  jobId: string;
}

export interface ActiveEvent {
  jobId: string;
}

export interface CompletedEvent<R = unknown> {
  jobId: string;
  returnvalue: R;
}

export interface FailedEvent {
  jobId: string;
  failedReason: string;
  data?: unknown;
  /** False for a failed attempt that will be retried; true once the job failed for good. */
  terminal?: boolean;
}

export interface ProgressEvent<P = unknown> {
  jobId: string;
  data: P;
}

export interface StalledEvent {
  jobId: string;
}

export interface RemovedEvent {
  jobId: string;
  prev: string;
}

export interface DelayedEvent {
  jobId: string;
  delay: number;
}

export interface DuplicatedEvent {
  jobId: string;
}

export interface RetriedEvent {
  jobId: string;
  prev: string;
}

export interface WaitingChildrenEvent {
  jobId: string;
}

export interface DrainedEvent {
  id: string;
}

export interface GroupsPausedEvent {
  groupId: string;
}

export interface GroupsResumedEvent {
  groupId: string;
}
