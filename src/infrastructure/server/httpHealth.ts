/** Bounded, single-flight HTTP /health endpoint for durable and in-memory stores. */

import type { QueueManager } from '../../application/queueManager';
import { clientStorageStatus, isStorageDegraded } from '../../shared/storageHealth';
import { safeTimeout } from '../../shared/timers';
import { VERSION } from '../../shared/version';
import { jsonResponse } from './httpResponse';

/** Default latency budget for durable database count reads on HTTP GET /health. */
export const DEFAULT_HEALTH_DURABLE_STATS_TIMEOUT_MS = 500;

type QueueStats = ReturnType<QueueManager['getStats']>;
type DurableStatsFn = (signal?: AbortSignal) => Promise<QueueStats>;
type DurableStatsManager = QueueManager & { getStatsDurable?: DurableStatsFn };

interface HealthStatsFlight {
  readonly promise: Promise<QueueStats | undefined>;
  timedOut: boolean;
}

const inFlightHealthStats = new WeakMap<QueueManager, HealthStatsFlight>();

const toMb = (bytes: number): number => Math.round(bytes / 1024 / 1024);

/** Health check endpoint */
export function healthEndpoint(
  queueManager: QueueManager,
  wsCount: number,
  sseCount: number,
  tcpCount = 0,
  statsOverride?: QueueStats
): Response {
  const { waiting, active, delayed, completed, dlq } = statsOverride ?? queueManager.getStats();
  const mem = process.memoryUsage();
  const storage = queueManager.getStorageStatus();
  const isHealthy = !isStorageDegraded(storage);

  return jsonResponse(
    {
      ok: isHealthy,
      status: isHealthy ? 'healthy' : 'degraded',
      uptime: Math.floor(process.uptime()),
      version: VERSION,
      queues: { waiting, active, delayed, completed, dlq },
      connections: { tcp: tcpCount, ws: wsCount, sse: sseCount },
      memory: { heapUsed: toMb(mem.heapUsed), heapTotal: toMb(mem.heapTotal), rss: toMb(mem.rss) },
      ...(!isHealthy && { storage: clientStorageStatus(storage) }),
    },
    isHealthy ? 200 : 503
  );
}

function startHealthStatsFlight(
  queueManager: QueueManager,
  getStatsDurable: DurableStatsFn,
  timeoutMs: number
): HealthStatsFlight {
  const budgetMs = Number.isFinite(timeoutMs)
    ? Math.max(0, timeoutMs)
    : DEFAULT_HEALTH_DURABLE_STATS_TIMEOUT_MS;
  const controller = new AbortController();
  const { promise, resolve } = Promise.withResolvers<QueueStats | undefined>();
  const flight: HealthStatsFlight = { promise, timedOut: false };
  inFlightHealthStats.set(queueManager, flight);

  let rawPromise: Promise<QueueStats>;
  try {
    rawPromise = Promise.resolve(getStatsDurable.call(queueManager, controller.signal));
  } catch {
    if (inFlightHealthStats.get(queueManager) === flight) inFlightHealthStats.delete(queueManager);
    resolve(undefined);
    return flight;
  }

  const timer = safeTimeout(() => {
    flight.timedOut = true;
    try {
      controller.abort();
    } finally {
      resolve(undefined);
    }
  }, budgetMs).unref();

  const finish = (stats: QueueStats | undefined): void => {
    timer.clear();
    if (inFlightHealthStats.get(queueManager) === flight) inFlightHealthStats.delete(queueManager);
    resolve(stats);
  };
  rawPromise.then(finish, () => finish(undefined));
  return flight;
}

/** Health check with bounded, single-flight authoritative counts on durable stores. */
export function healthEndpointDurable(
  queueManager: QueueManager,
  wsCount: number,
  sseCount: number,
  tcpCount = 0,
  durableStatsTimeoutMs = DEFAULT_HEALTH_DURABLE_STATS_TIMEOUT_MS
): Response | Promise<Response> {
  const getStatsDurable = (queueManager as DurableStatsManager).getStatsDurable;
  if (typeof getStatsDurable !== 'function' || isStorageDegraded(queueManager.getStorageStatus())) {
    return healthEndpoint(queueManager, wsCount, sseCount, tcpCount);
  }
  const existing = inFlightHealthStats.get(queueManager);
  if (existing?.timedOut) {
    return healthEndpoint(queueManager, wsCount, sseCount, tcpCount);
  }
  const flight =
    existing ?? startHealthStatsFlight(queueManager, getStatsDurable, durableStatsTimeoutMs);
  return flight.promise.then((stats) =>
    healthEndpoint(queueManager, wsCount, sseCount, tcpCount, stats)
  );
}
