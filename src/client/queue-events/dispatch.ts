import type { EventEmitter } from 'node:events';
import { EventType, type JobEvent } from '../../domain/types/queue';
import type {
  ActiveEvent,
  AddedEvent,
  CleanedEvent,
  CompletedEvent,
  DeduplicatedEvent,
  DelayedEvent,
  DrainedEvent,
  DuplicatedEvent,
  FailedEvent,
  GroupsPausedEvent,
  GroupsResumedEvent,
  ProgressEvent,
  QueueEventType,
  RemovedEvent,
  RetriedEvent,
  RetriesExhaustedEvent,
  StalledEvent,
  WaitingChildrenEvent,
  WaitingEvent,
} from '../types/events';

export interface QueueEventsListenerMap<R, P> {
  waiting: (data: WaitingEvent, id?: string) => void;
  added: (data: AddedEvent, id?: string) => void;
  active: (data: ActiveEvent, id?: string) => void;
  completed: (data: CompletedEvent<R>, id?: string) => void;
  failed: (data: FailedEvent, id?: string) => void;
  progress: (data: ProgressEvent<P>, id?: string) => void;
  stalled: (data: StalledEvent, id?: string) => void;
  removed: (data: RemovedEvent, id?: string) => void;
  delayed: (data: DelayedEvent, id?: string) => void;
  duplicated: (data: DuplicatedEvent, id?: string) => void;
  deduplicated: (data: DeduplicatedEvent, id?: string) => void;
  retried: (data: RetriedEvent, id?: string) => void;
  'retries-exhausted': (data: RetriesExhaustedEvent, id?: string) => void;
  'waiting-children': (data: WaitingChildrenEvent, id?: string) => void;
  drained: (data: DrainedEvent, id?: string) => void;
  cleaned: (data: CleanedEvent, id?: string) => void;
  paused: (data: Record<string, never>, id?: string) => void;
  resumed: (data: Record<string, never>, id?: string) => void;
  'groups:paused': (data: GroupsPausedEvent, id?: string) => void;
  'groups:resumed': (data: GroupsResumedEvent, id?: string) => void;
  error: (error: Error, event?: JobEvent) => void;
}

export function mapClientEventTypesToBroker(types: readonly QueueEventType[]): EventType[] {
  const mapped = new Set<EventType>();
  for (const type of types) {
    switch (type) {
      case 'waiting':
      case 'added':
        mapped.add(EventType.Pushed);
        break;
      case 'active':
        mapped.add(EventType.Pulled);
        break;
      case 'deduplicated':
      case 'debounced':
      case 'duplicated':
        mapped.add(EventType.Duplicated);
        break;
      case 'retries-exhausted':
      case 'failed':
        mapped.add(EventType.Failed);
        break;
      default:
        mapped.add(type as EventType);
    }
  }
  return [...mapped];
}

function emitWithJobScope(
  emitter: EventEmitter,
  eventName: string,
  payload: Record<string, unknown>,
  eventId: string
): void {
  emitter.emit(eventName, payload, eventId);
  const jid = payload.jobId;
  if (typeof jid === 'string' && jid.length > 0) {
    emitter.emit(`${eventName}:${jid}`, payload, eventId);
  }
}

/** Dispatch one broker JobEvent to QueueEvents listeners (including job-scoped `${event}:${jobId}`). */
export function dispatchQueueEvent(emitter: EventEmitter, event: JobEvent): void {
  const eventId = event.eventId ?? `${event.timestamp}-0`;
  switch (event.eventType) {
    case EventType.Pushed:
      emitWithJobScope(emitter, 'waiting', { jobId: event.jobId }, eventId);
      emitWithJobScope(
        emitter,
        'added',
        { jobId: event.jobId, name: event.name ?? 'default' },
        eventId
      );
      break;
    case EventType.Pulled:
      emitWithJobScope(emitter, 'active', { jobId: event.jobId }, eventId);
      break;
    case EventType.Completed:
      emitWithJobScope(
        emitter,
        'completed',
        { jobId: event.jobId, returnvalue: event.data },
        eventId
      );
      break;
    case EventType.Failed:
      emitWithJobScope(
        emitter,
        'failed',
        {
          jobId: event.jobId,
          failedReason: event.error ?? 'Job failed',
          data: event.data,
          // Brokers before 2.8.56 send no flag; their failed events count as terminal.
          terminal: event.terminal !== false,
        },
        eventId
      );
      if (event.terminal !== false && event.attemptsMade !== undefined) {
        emitWithJobScope(
          emitter,
          'retries-exhausted',
          { jobId: event.jobId, attemptsMade: String(event.attemptsMade) },
          eventId
        );
      }
      if (event.error && emitter.listenerCount('error') > 0) {
        emitter.emit('error', new Error(event.error), event);
      }
      break;
    case EventType.Progress:
      emitWithJobScope(
        emitter,
        'progress',
        { jobId: event.jobId, data: event.progress ?? event.data },
        eventId
      );
      break;
    case EventType.Stalled:
      emitWithJobScope(emitter, 'stalled', { jobId: event.jobId }, eventId);
      break;
    case EventType.Removed:
      emitWithJobScope(
        emitter,
        'removed',
        { jobId: event.jobId, prev: event.prev ?? 'unknown' },
        eventId
      );
      break;
    case EventType.Delayed:
      emitWithJobScope(
        emitter,
        'delayed',
        { jobId: event.jobId, delay: event.delay ?? 0 },
        eventId
      );
      break;
    case EventType.Duplicated:
      emitWithJobScope(emitter, 'duplicated', { jobId: event.jobId }, eventId);
      emitWithJobScope(
        emitter,
        'deduplicated',
        {
          jobId: event.jobId,
          deduplicationId: event.deduplicationId ?? '',
          deduplicatedJobId: event.deduplicatedJobId ?? event.jobId,
        },
        eventId
      );
      break;
    case EventType.Retried:
      emitWithJobScope(
        emitter,
        'retried',
        { jobId: event.jobId, prev: event.prev ?? 'failed' },
        eventId
      );
      break;
    case EventType.WaitingChildren:
      emitWithJobScope(emitter, 'waiting-children', { jobId: event.jobId }, eventId);
      break;
    case EventType.Drained:
      emitter.emit('drained', { id: event.jobId }, eventId);
      break;
    case EventType.Cleaned:
      emitter.emit('cleaned', { count: String(event.count ?? 0) }, eventId);
      break;
    case EventType.Paused:
      emitter.emit('paused', {}, eventId);
      break;
    case EventType.Resumed:
      emitter.emit('resumed', {}, eventId);
      break;
    case EventType.GroupsPaused:
      emitter.emit('groups:paused', { groupId: event.groupId ?? '' }, eventId);
      break;
    case EventType.GroupsResumed:
      emitter.emit('groups:resumed', { groupId: event.groupId ?? '' }, eventId);
      break;
    case EventType.Custom:
      if (event.customEventName) {
        const payload =
          event.data && typeof event.data === 'object' && !Array.isArray(event.data)
            ? (event.data as Record<string, unknown>)
            : { eventName: event.customEventName };
        emitWithJobScope(emitter, event.customEventName, payload, eventId);
      }
      break;
  }
}
