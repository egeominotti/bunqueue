/** Secondary context builders extracted from ContextFactory to keep each module focused. */

import type { JobManagementContext } from './operations/jobManagement';
import type { QueryContext } from './operations/queryOperations';
import type { QueueControlContext } from './operations/queueControl';
import type { DlqContext, RetryCompletedContext } from './dlqManager';
import type { ContextCallbacks, ContextDependencies } from './types/contextFactory';

export function buildJobMgmtContext(
  deps: ContextDependencies,
  callbacks: ContextCallbacks
): JobManagementContext {
  return {
    storage: deps.storage,
    shards: deps.shards,
    shardLocks: deps.shardLocks,
    processingShards: deps.processingShards,
    processingLocks: deps.processingLocks,
    jobIndex: deps.jobIndex,
    jobLocks: deps.jobLocks,
    clientJobs: deps.clientJobs,
    clientJobOwners: deps.clientJobOwners,
    completedJobs: deps.completedJobs,
    completedJobsData: deps.completedJobsData,
    jobResults: deps.jobResults,
    jobResultQueues: deps.jobResultQueues,
    jobLogs: deps.jobLogs,
    jobLogQueues: deps.jobLogQueues,
    dependencyResults: deps.dependencyResults,
    customIdMap: deps.customIdMap,
    depCompletions: deps.depCompletions,
    maxDependencyCompletions: deps.config.maxCompletedJobs,
    webhookManager: deps.webhookManager,
    eventsManager: deps.eventsManager,
    repeatChain: deps.repeatChain,
    clearFlowFailures: callbacks.clearFlowFailures,
    onDedupNextJob: callbacks.onDedupNextJob,
  };
}

export function buildQueryContext(deps: ContextDependencies): QueryContext {
  return {
    storage: deps.storage,
    shards: deps.shards,
    shardLocks: deps.shardLocks,
    processingShards: deps.processingShards,
    processingLocks: deps.processingLocks,
    jobIndex: deps.jobIndex,
    completedJobs: deps.completedJobs,
    completedJobsData: deps.completedJobsData,
    jobResults: deps.jobResults,
    dependencyResults: deps.dependencyResults,
    customIdMap: deps.customIdMap,
  };
}

export function buildDlqContext(
  deps: ContextDependencies,
  callbacks: ContextCallbacks
): DlqContext {
  return {
    shards: deps.shards,
    jobIndex: deps.jobIndex,
    jobResults: deps.jobResults,
    jobResultQueues: deps.jobResultQueues,
    dependencyResults: deps.dependencyResults,
    customIdMap: deps.customIdMap,
    jobLogs: deps.jobLogs,
    jobLogQueues: deps.jobLogQueues,
    storage: deps.storage,
    ...(callbacks.clearFlowFailures && { clearFlowFailures: callbacks.clearFlowFailures }),
  };
}

export function buildRetryCompletedContext(
  deps: ContextDependencies,
  callbacks: ContextCallbacks
): RetryCompletedContext {
  return {
    shards: deps.shards,
    jobIndex: deps.jobIndex,
    jobLogs: deps.jobLogs,
    jobLogQueues: deps.jobLogQueues,
    storage: deps.storage,
    completedJobs: deps.completedJobs,
    completedJobsData: deps.completedJobsData,
    jobResults: deps.jobResults,
    jobResultQueues: deps.jobResultQueues,
    dependencyResults: deps.dependencyResults,
    customIdMap: deps.customIdMap,
    ...(callbacks.clearFlowFailures && { clearFlowFailures: callbacks.clearFlowFailures }),
  };
}

export function buildLogsContext(deps: ContextDependencies) {
  return {
    jobIndex: deps.jobIndex,
    jobLogs: deps.jobLogs,
    jobLogQueues: deps.jobLogQueues,
    maxLogsPerJob: deps.maxLogsPerJob,
  };
}

export function buildQueueControlContext(
  deps: ContextDependencies,
  callbacks: ContextCallbacks
): QueueControlContext {
  return {
    shards: deps.shards,
    jobIndex: deps.jobIndex,
    processingShards: deps.processingShards,
    completedJobs: deps.completedJobs,
    completedJobsData: deps.completedJobsData,
    jobResults: deps.jobResults,
    jobResultQueues: deps.jobResultQueues,
    dependencyResults: deps.dependencyResults,
    jobLogs: deps.jobLogs,
    jobLogQueues: deps.jobLogQueues,
    jobStreamStore: deps.jobStreamStore,
    customIdMap: deps.customIdMap,
    storage: deps.storage,
    clearFlowFailures: callbacks.clearFlowFailures,
  };
}
