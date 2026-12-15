import { EventType } from '../../domain/types/queue';
import type { PostgresStoreEvent } from '../../infrastructure/persistence/postgres';
import type { PostgresLifetimeMetricsSnapshot } from '../../infrastructure/persistence/postgres/lifetimeMetrics';

export interface PostgresMetricCounters {
  readonly totalPushed: { value: bigint };
  readonly totalPulled: { value: bigint };
  readonly totalCompleted: { value: bigint };
  readonly totalFailed: { value: bigint };
}

export interface PostgresPerQueueMetrics {
  clear(): void;
  get(queue: string): { totalCompleted: bigint; totalFailed: bigint } | undefined;
  set(queue: string, totals: { totalCompleted: bigint; totalFailed: bigint }): unknown;
}

export function postgresEventType(value: string): EventType | null {
  switch (value) {
    case EventType.Pushed:
    case EventType.Pulled:
    case EventType.Completed:
    case EventType.Failed:
    case EventType.Progress:
    case EventType.Stalled:
    case EventType.Removed:
    case EventType.Delayed:
    case EventType.Duplicated:
    case EventType.Retried:
    case EventType.WaitingChildren:
    case EventType.Drained:
    case EventType.Paused:
    case EventType.Resumed:
    case EventType.GroupsPaused:
    case EventType.GroupsResumed:
    case EventType.Cleaned:
    case EventType.Custom:
      return value;
    default:
      return null;
  }
}

export function hydratePostgresLifetimeMetrics(
  metrics: PostgresMetricCounters,
  perQueue: PostgresPerQueueMetrics,
  snapshot: PostgresLifetimeMetricsSnapshot
): void {
  metrics.totalCompleted.value = snapshot.totalCompleted;
  metrics.totalFailed.value = snapshot.totalFailed;
  perQueue.clear();
  for (const totals of snapshot.queues) {
    perQueue.set(totals.queue, {
      totalCompleted: totals.totalCompleted,
      totalFailed: totals.totalFailed,
    });
  }
}

export function applyPostgresEventMetrics(
  metrics: PostgresMetricCounters,
  perQueue: PostgresPerQueueMetrics,
  event: PostgresStoreEvent,
  includeTerminal: boolean
): void {
  const type = postgresEventType(event.type);
  if (type === EventType.Pushed) metrics.totalPushed.value++;
  if (type === EventType.Pulled) metrics.totalPulled.value++;
  const completed = includeTerminal && type === EventType.Completed;
  const failed = includeTerminal && type === EventType.Failed && event.state === 'failed';
  if (!completed && !failed) return;
  const totals = perQueue.get(event.queue) ?? { totalCompleted: 0n, totalFailed: 0n };
  if (completed) {
    metrics.totalCompleted.value++;
    totals.totalCompleted++;
  }
  if (failed) {
    metrics.totalFailed.value++;
    totals.totalFailed++;
  }
  perQueue.set(event.queue, totals);
}

export function buildPostgresBroadcastEvent(event: PostgresStoreEvent, mapped: EventType) {
  const resultObj =
    event.result && typeof event.result === 'object' && !Array.isArray(event.result)
      ? (event.result as Record<string, unknown>)
      : null;
  const dedupId =
    mapped === EventType.Duplicated
      ? (event.job?.uniqueKey ?? event.job?.debounceId ?? undefined)
      : undefined;
  const groupId =
    mapped === EventType.GroupsPaused || mapped === EventType.GroupsResumed
      ? (event.groupId ?? (typeof resultObj?.groupId === 'string' ? resultObj.groupId : undefined))
      : undefined;
  return {
    eventType: mapped,
    queue: event.queue,
    jobId: event.jobId,
    timestamp: event.occurredAt,
    ...(event.eventId !== undefined && { eventId: event.eventId }),
    ...(groupId !== undefined && { groupId }),
    ...(event.job?.name !== undefined && { name: event.job.name }),
    ...(Object.hasOwn(event, 'result') && { data: event.result }),
    ...(event.error !== undefined && { error: event.error }),
    ...(mapped === EventType.Failed && {
      terminal: event.state === 'failed',
      ...(event.job && { attemptsMade: event.job.attempts }),
    }),
    ...(dedupId !== undefined && { deduplicationId: dedupId }),
    ...(mapped === EventType.Cleaned &&
      typeof resultObj?.count === 'number' && { count: resultObj.count }),
    ...(mapped === EventType.Custom &&
      typeof resultObj?.eventName === 'string' && { customEventName: resultObj.eventName }),
  };
}

export function tryBroadcastPostgresGroupEvent(
  broadcast: (event: ReturnType<typeof buildPostgresBroadcastEvent>) => void,
  event: PostgresStoreEvent
): boolean {
  if (event.type !== EventType.GroupsPaused && event.type !== EventType.GroupsResumed) {
    return false;
  }
  broadcast(buildPostgresBroadcastEvent(event, event.type));
  return true;
}
