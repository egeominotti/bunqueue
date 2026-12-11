import type { JobStreamStore } from '../../domain/queue/jobStreamStore';
import type { Shard } from '../../domain/queue/shard';
import type { ClientJobOwner } from '../clientOwnership';
import type { FailureReason } from '../../domain/types/dlq';
import type { Job, JobId, JobInput, JobLock } from '../../domain/types/job';
import type { JobLocation } from '../../domain/types/queue';
import type { JobLogEntry } from '../../domain/types/worker';
import type { SqliteStorage } from '../../infrastructure/persistence/sqlite';
import type { RWLock } from '../../shared/lock';
import type { BoundedMap, BoundedSet, LRUMap, MapLike, SetLike } from '../../shared/lru';
import type { DependencyCompletionTracker } from '../dependencyCompletions';
import type { DependencyResultTracker } from '../dependencyResultTracker';
import type { FlowChildFailureCallbacks } from '../flowChildFailure';
import type { RemovedResults } from '../removedResults';
import type { EventsManager } from '../eventsManager';
import type { MonitoringState } from '../monitoringChecks';
import type { WebhookManager } from '../webhookManager';
import type { WorkerManager } from '../workerManager';
import type { DEFAULT_CONFIG } from './config';
import type { JobTimeoutScheduler } from '../background/timeouts';
import type { RetiredTimeoutGeneration } from './background';

export interface QueueManagerState {
  readonly config: typeof DEFAULT_CONFIG & { dataPath?: string };
  readonly storage: SqliteStorage | null;
  readonly shards: Shard[];
  readonly shardLocks: RWLock[];
  readonly processingShards: Map<JobId, Job>[];
  readonly processingLocks: RWLock[];
  readonly jobIndex: Map<JobId, JobLocation>;
  readonly completedJobs: BoundedSet<JobId>;
  readonly jobResults: LRUMap<JobId, unknown>;
  readonly jobResultQueues: Map<JobId, string>;
  readonly dependencyResults: DependencyResultTracker;
  readonly customIdMap: LRUMap<string, JobId>;
  readonly jobLogs: LRUMap<JobId, JobLogEntry[]>;
  readonly jobLogQueues: Map<JobId, string>;
  readonly jobLocks: Map<JobId, JobLock>;
  readonly timedOutJobs: MapLike<JobId, RetiredTimeoutGeneration>;
  readonly retiredTimeoutLeaseTokens: MapLike<string, RetiredTimeoutGeneration>;
  readonly retiredCronLeaseTokens: MapLike<JobId, string>;
  readonly timeoutScheduler: JobTimeoutScheduler;
  readonly clientJobs: Map<string, Set<JobId>>;
  readonly clientJobOwners: Map<JobId, ClientJobOwner>;
  readonly stalledCandidates: Set<JobId>;
  readonly pendingDepChecks: Set<JobId>;
  readonly pendingQueueAdmissions: Map<string, number>;
  readonly queueNamesCache: Set<string>;
  readonly eventsManager: EventsManager;
  readonly webhookManager: WebhookManager;
  readonly metrics: QueueManagerMetrics;
  readonly startTime: number;
  readonly perQueueMetrics: MapLike<string, { totalCompleted: bigint; totalFailed: bigint }>;
}

export interface QueueManagerMetrics {
  totalPushed: { value: bigint };
  totalPulled: { value: bigint };
  totalCompleted: { value: bigint };
  totalFailed: { value: bigint };
}

/** Lock expiry applies a flow child's failure policy through the callbacks. */
export interface LockContext extends FlowChildFailureCallbacks {
  jobIndex: Map<JobId, JobLocation>;
  jobLocks: Map<JobId, JobLock>;
  retiredCronLeaseTokens: MapLike<JobId, string>;
  clientJobs: Map<string, Set<JobId>>;
  clientJobOwners: Map<JobId, ClientJobOwner>;
  processingShards: Map<JobId, Job>[];
  processingLocks: RWLock[];
  shards: Shard[];
  shardLocks: RWLock[];
  eventsManager: EventsManager;
  dashboardEmit?: (event: string, data: Record<string, unknown>) => void;
  storage: SqliteStorage | null;
  timeoutScheduler: JobTimeoutScheduler;
  dependencyResults?: DependencyResultTracker;
  clearFlowFailures?: (jobId: JobId) => void;
  onDedupNextJob?: (queue: string, nextInput: JobInput) => void | Promise<void>;
}

/** Stall detection applies a flow child's failure policy through the callbacks. */
export interface BackgroundContext extends QueueManagerState, FlowChildFailureCallbacks {
  fail: (jobId: JobId, error?: string, failureReason?: FailureReason) => Promise<void>;
  registerQueueName: (queue: string) => void;
  unregisterQueueName: (queue: string) => void;
  dashboardEmit?: (event: string, data: Record<string, unknown>) => void;
  clearFlowFailures?: (jobId: JobId) => void;
  onDedupNextJob?: (queue: string, nextInput: JobInput) => void | Promise<void>;
  workerManager: WorkerManager;
  monitoringState: MonitoringState;
  completedJobsData: BoundedMap<JobId, Job>;
  depCompletions?: DependencyCompletionTracker;
  maxDependencyCompletions: number;
  timedOutJobs: BoundedMap<JobId, RetiredTimeoutGeneration>;
  retiredTimeoutLeaseTokens: BoundedMap<string, RetiredTimeoutGeneration>;
  /** Memory-only results of jobs removed on completion; cleanup purges expired ones. */
  removedResults?: RemovedResults;
  jobStreamStore?: JobStreamStore;
}

export interface StatsContext {
  storage?: SqliteStorage | null;
  shards: Shard[];
  processingShards: Map<JobId, Job>[];
  completedJobs: SetLike<JobId> & Iterable<JobId>;
  jobIndex: Map<JobId, JobLocation>;
  jobResults: LRUMap<JobId, unknown>;
  removedResults?: RemovedResults;
  jobLogs: LRUMap<JobId, JobLogEntry[]>;
  customIdMap: LRUMap<string, JobId>;
  jobLocks: Map<JobId, JobLock>;
  clientJobs: Map<string, Set<JobId>>;
  pendingDepChecks: Set<JobId>;
  stalledCandidates: Set<JobId>;
  metrics: QueueManagerMetrics;
  startTime: number;
  perQueueMetrics?: MapLike<string, { totalCompleted: bigint; totalFailed: bigint }>;
}
