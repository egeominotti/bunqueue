/**
 * Queue Helpers
 * Utility functions for queue operations
 */

import type { getSharedManager } from '../manager';
import { shardIndex } from '../../shared/hash';
import type { Shard } from '../../domain/queue/shard';
import type { JobId } from '../../domain/types/job';
import type { DlqFilter, DlqConfig as DomainDlqConfig } from '../../domain/types/dlq';
import type { SqliteStorage } from '../../infrastructure/persistence';
import type { DlqFilter as ClientDlqFilter } from '../types';
import type * as dlqOps from '../../application/dlqManager';
import type { LRUMap } from '../../shared/lru';
import { getPoolEndpointKey } from '../tcp/poolKey';
import type { TcpConnectionPool } from '../tcpPool';

/** Check if embedded mode should be forced (for tests) */
export const FORCE_EMBEDDED = Bun.env.BUNQUEUE_EMBEDDED === '1';

/** Internal type for accessing manager internals (shards/storage are private) */
interface ManagerInternals {
  shards: Shard[];
  storage: SqliteStorage | null;
  jobResults: { delete(id: string): boolean };
  jobResultQueues: Map<JobId, string>;
  dependencyResults: { releaseConsumer(id: string): void };
  customIdMap: {
    get(id: string): JobId | undefined;
    set(id: string, jobId: JobId): void;
    delete(id: string): boolean;
  };
  jobLogs: { delete(id: string): boolean };
  jobLogQueues: Map<JobId, string>;
}

/** Extract shards from manager (embedded mode only, accesses private property) */
function getShards(manager: ReturnType<typeof getSharedManager>): Shard[] {
  return (manager as unknown as ManagerInternals).shards;
}

/** Get shard from manager (embedded mode only) */
export function getShard(manager: ReturnType<typeof getSharedManager>, queue: string): Shard {
  const idx = shardIndex(queue);
  return getShards(manager)[idx];
}

/** Create DLQ context (embedded mode only) */
export function getDlqContext(manager: ReturnType<typeof getSharedManager>): dlqOps.DlqContext {
  return {
    shards: getShards(manager),
    jobIndex: manager.getJobIndex(),
    jobResults: (manager as unknown as ManagerInternals).jobResults,
    jobResultQueues: (manager as unknown as ManagerInternals).jobResultQueues,
    dependencyResults: (manager as unknown as ManagerInternals).dependencyResults,
    customIdMap: (manager as unknown as ManagerInternals).customIdMap,
    jobLogs: (manager as unknown as ManagerInternals).jobLogs,
    jobLogQueues: (manager as unknown as ManagerInternals).jobLogQueues,
    // #110-class: without storage, retryDlqByFilter's deleteDlqEntry/insertJob
    // silently no-op — filtered retries were never persisted in embedded mode
    // (dlq rows resurrected the jobs into the DLQ on restart).
    storage: (manager as unknown as ManagerInternals).storage,
  };
}

/** Convert client filter to domain filter */
export function toDomainFilter(filter: ClientDlqFilter | undefined): DlqFilter | undefined {
  if (!filter) return undefined;
  return filter as unknown as DlqFilter;
}

/** Convert client DLQ config to domain config */
export function toDomainDlqConfig(config: Record<string, unknown>): Partial<DomainDlqConfig> {
  return config;
}

const mockTcpScopeIds = new WeakMap<object, number>();
let nextMockTcpScopeId = 1;

/** Scope a client-side TCP queue cache key by broker endpoint (or mock instance). */
export function tcpQueueCacheKey(tcp: TcpConnectionPool | null, queue: string): string {
  if (!tcp) return `none\0${queue}`;
  const endpoint = getPoolEndpointKey(tcp);
  if (endpoint !== null) return `${endpoint}\0${queue}`;
  let id = mockTcpScopeIds.get(tcp);
  if (id === undefined) {
    id = nextMockTcpScopeId++;
    mockTcpScopeIds.set(tcp, id);
  }
  return `mock:${id}\0${queue}`;
}

/** Delete cached entries for a queue on one broker (or across all scopes when `tcp` is omitted). */
export function clearTcpQueueCache(
  cache: LRUMap<string, unknown>,
  queue: string,
  tcp?: TcpConnectionPool | null
): void {
  if (tcp !== undefined) {
    cache.delete(tcpQueueCacheKey(tcp, queue));
    return;
  }
  const suffix = `\0${queue}`;
  for (const key of [...cache.keys()]) {
    if (key === queue || key.endsWith(suffix)) cache.delete(key);
  }
}
