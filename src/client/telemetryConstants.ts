/**
 * Canonical OpenTelemetry metric names and span attribute keys for bunqueue.
 */

export const MetricNames = {
  QueueJobsCount: 'bunqueue.queue.jobs',
  JobsCompleted: 'bunqueue.jobs.completed',
  JobsFailed: 'bunqueue.jobs.failed',
  JobsDelayed: 'bunqueue.jobs.delayed',
  JobsRetried: 'bunqueue.jobs.retried',
  JobsWaiting: 'bunqueue.jobs.waiting',
  JobsWaitingChildren: 'bunqueue.jobs.waiting_children',
  JobDuration: 'bunqueue.job.duration',
} as const;

export type MetricNames = (typeof MetricNames)[keyof typeof MetricNames];

export const TelemetryAttributes = {
  QueueName: 'bunqueue.queue.name',
  QueueOperation: 'bunqueue.queue.operation',
  BulkCount: 'bunqueue.job.bulk.count',
  BulkNames: 'bunqueue.job.bulk.names',
  JobName: 'bunqueue.job.name',
  JobId: 'bunqueue.job.id',
  JobKey: 'bunqueue.job.key',
  JobIds: 'bunqueue.job.ids',
  JobAttemptsMade: 'bunqueue.job.attempts.made',
  DeduplicationKey: 'bunqueue.job.deduplication.key',
  JobOptions: 'bunqueue.job.options',
  JobProgress: 'bunqueue.job.progress',
  QueueDrainDelay: 'bunqueue.queue.drain.delay',
  QueueGrace: 'bunqueue.queue.grace',
  QueueCleanLimit: 'bunqueue.queue.clean.limit',
  QueueCleanCount: 'bunqueue.queue.clean.count',
  QueueRateLimit: 'bunqueue.queue.rate.limit',
  JobType: 'bunqueue.job.type',
  QueueOptions: 'bunqueue.queue.options',
  QueueEventMaxLength: 'bunqueue.queue.event.max.length',
  QueueJobsState: 'bunqueue.queue.jobs.state',
  WorkerOptions: 'bunqueue.worker.options',
  WorkerName: 'bunqueue.worker.name',
  WorkerId: 'bunqueue.worker.id',
  WorkerRateLimit: 'bunqueue.worker.rate.limit',
  WorkerDoNotWaitActive: 'bunqueue.worker.do.not.wait.active',
  WorkerForceClose: 'bunqueue.worker.force.close',
  WorkerStalledJobs: 'bunqueue.worker.stalled.jobs',
  WorkerFailedJobs: 'bunqueue.worker.failed.jobs',
  WorkerJobsToExtendLocks: 'bunqueue.worker.jobs.to.extend.locks',
  JobAttemptFinishedTimestamp: 'bunqueue.job.attempt_finished_timestamp',
  JobProcessedTimestamp: 'bunqueue.job.processed.timestamp',
  JobResult: 'bunqueue.job.result',
  JobFailedReason: 'bunqueue.job.failed.reason',
  FlowName: 'bunqueue.flow.name',
  JobSchedulerId: 'bunqueue.job.scheduler.id',
  JobState: 'bunqueue.job.state',
} as const;

export type TelemetryAttributes = (typeof TelemetryAttributes)[keyof typeof TelemetryAttributes];
