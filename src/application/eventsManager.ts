/** Events manager: job event subscription, broadcasting, and bounded lastEventId replay. */
import type { JobId } from '../domain/types/job';
import { EventType, type JobEvent } from '../domain/types/queue';
import type { WebhookManager } from './webhookManager';
import type { WebhookEvent } from '../domain/types/webhook';
import { webhookLog } from '../shared/logger';
import {
  awaitCompletion,
  completionOutcome,
  type CompletionWaiterRegistry,
  type CompletionWaitOutcome,
} from './completionWaiters';
import { type BufferedJobEvent, parseEventId, QueueEventRing } from './eventHistoryRing';

export type { CompletionWaitOutcome } from './completionWaiters';
export type { BufferedJobEvent } from './eventHistoryRing';
export type EventSubscriber = (event: JobEvent) => void;
export type EventBatchSubscriber = (events: readonly JobEvent[]) => void;

const DEFAULT_MAX_HISTORY_PER_QUEUE = 1_000;
const WEBHOOK_EVENT_MAP: Partial<Record<EventType, WebhookEvent>> = {
  [EventType.Pushed]: 'job.pushed',
  [EventType.Pulled]: 'job.started',
  [EventType.Completed]: 'job.completed',
  [EventType.Failed]: 'job.failed',
};

/** Events manager class */
export class EventsManager {
  private readonly subscribers = new Set<EventSubscriber>();
  private readonly batchSubscribers = new Map<EventSubscriber, EventBatchSubscriber>();
  private readonly completionWaiters: CompletionWaiterRegistry = new Map();
  private readonly queueHistory = new Map<string, QueueEventRing>();
  private maxHistoryPerQueue = DEFAULT_MAX_HISTORY_PER_QUEUE;
  private lastTimestamp = 0;
  private seq = 0;

  constructor(private readonly webhookManager: WebhookManager) {}

  get subscriberCount(): number {
    return this.subscribers.size;
  }

  get completionWaiterCount(): number {
    return this.completionWaiters.size;
  }

  setMaxHistoryPerQueue(max: number): void {
    const normalized = Number.isFinite(max) ? Math.max(0, Math.floor(max)) : 0;
    this.maxHistoryPerQueue = normalized;
    if (normalized === 0) {
      this.queueHistory.clear();
      return;
    }
    for (const ring of this.queueHistory.values()) ring.resize(normalized);
  }

  clearQueueHistory(queue: string): void {
    this.queueHistory.delete(queue);
  }

  getEventsSince(queue: string, lastEventId: string): BufferedJobEvent[] {
    if (lastEventId === '$') return [];
    const ring = this.queueHistory.get(queue);
    if (!ring) return [];
    const entries = ring.snapshot();
    if (lastEventId === '' || lastEventId === '0' || lastEventId === '0-0') {
      return entries.map(({ id, event }) => ({ id, event }));
    }
    const parsed = parseEventId(lastEventId);
    if (!parsed) return [];
    const out: BufferedJobEvent[] = [];
    for (const entry of entries) {
      const after =
        parsed.ts !== null
          ? entry.ts > parsed.ts || (entry.ts === parsed.ts && entry.seq > parsed.seq)
          : entry.seq > parsed.seq;
      if (after) out.push({ id: entry.id, event: entry.event });
    }
    return out;
  }

  /** Subscribe to job events - O(1) add and remove */
  subscribe(callback: EventSubscriber, batchCallback?: EventBatchSubscriber): () => void {
    this.subscribers.add(callback);
    if (batchCallback) this.batchSubscribers.set(callback, batchCallback);
    return () => {
      this.subscribers.delete(callback);
      this.batchSubscribers.delete(callback);
    };
  }

  /** Clear all subscribers, waiters, and buffered queue history (for shutdown) */
  clear(): void {
    this.subscribers.clear();
    this.batchSubscribers.clear();
    this.queueHistory.clear();
    for (const waiters of this.completionWaiters.values()) {
      for (const waiter of waiters) {
        if (!waiter.cancelled) waiter.resolve();
      }
    }
    this.completionWaiters.clear();
  }

  /** Wait for a specific job to complete - event-driven, no polling. */
  waitForJobCompletion(jobId: JobId, timeoutMs: number, signal?: AbortSignal): Promise<boolean> {
    return awaitCompletion(
      this.completionWaiters,
      { jobId, timeoutMs, signal, caller: 'QueueManager.waitForJobCompletion' },
      (completed) => completed
    );
  }

  /** Wait for job completion and resolve with outcome metadata and completion return value. */
  waitForJobOutcome(
    jobId: JobId,
    timeoutMs: number,
    signal?: AbortSignal
  ): Promise<CompletionWaitOutcome> {
    return awaitCompletion(
      this.completionWaiters,
      { jobId, timeoutMs, signal, caller: 'QueueManager.waitForJobResult' },
      completionOutcome
    );
  }

  /** Check if broadcast has any listeners - for batch optimizations */
  needsBroadcast(): boolean {
    return (
      this.subscribers.size > 0 ||
      this.webhookManager.hasEnabledWebhooks() ||
      this.completionWaiters.size > 0
    );
  }

  private recordEvent(event: JobEvent): JobEvent & { readonly eventId: string } {
    const rawTs = Number.isFinite(event.timestamp) ? Math.trunc(event.timestamp) : Date.now();
    let id: string;
    let ts: number;
    let seq: number;
    if (typeof event.eventId === 'string' && event.eventId.length > 0) {
      id = event.eventId;
      const parsed = parseEventId(id);
      ts = parsed?.ts ?? rawTs;
      seq = parsed?.seq ?? 0;
    } else {
      ts = rawTs >= this.lastTimestamp ? rawTs : this.lastTimestamp;
      this.lastTimestamp = ts;
      seq = ++this.seq;
      id = `${ts}-${seq}`;
    }
    const stamped =
      event.eventId === id
        ? (event as JobEvent & { readonly eventId: string })
        : { ...event, eventId: id };
    if (this.maxHistoryPerQueue > 0 && event.queue) {
      let ring = this.queueHistory.get(event.queue);
      if (!ring)
        this.queueHistory.set(event.queue, (ring = new QueueEventRing(this.maxHistoryPerQueue)));
      ring.push({ id, ts, seq, event: stamped });
    }
    return stamped;
  }

  /** Broadcast event to all subscribers - records history even when no listeners exist. */
  broadcast(
    event: Partial<JobEvent> & {
      eventType: EventType;
      queue: string;
      jobId: JobId;
      timestamp: number;
      error?: string;
    }
  ): void {
    const stamped = this.recordEvent(event);
    const hasSubscribers = this.subscribers.size > 0;
    const hasWebhooks = this.webhookManager.hasEnabledWebhooks();
    const hasWaiters = stamped.eventType === EventType.Completed && this.completionWaiters.size > 0;
    if (!hasSubscribers && !hasWebhooks && !hasWaiters) return;
    if (hasSubscribers) {
      for (const sub of this.subscribers) {
        try {
          sub(stamped);
        } catch {}
      }
    }
    if (hasWaiters) this.notifyCompletionWaiters(stamped);
    if (hasWebhooks) this.triggerWebhook(stamped);
  }

  /** Broadcast an ordered batch while allowing internal subscribers to persist once. */
  broadcastBatch(events: readonly JobEvent[]): void {
    if (events.length === 0) return;
    const stampedEvents = events.map((event) => this.recordEvent(event));
    const hasSubscribers = this.subscribers.size > 0;
    const hasWebhooks = this.webhookManager.hasEnabledWebhooks();
    const hasWaiters = this.completionWaiters.size > 0;
    if (!hasSubscribers && !hasWebhooks && !hasWaiters) return;
    if (hasSubscribers) {
      for (const [subscriber, batchSubscriber] of this.batchSubscribers) {
        if (!this.subscribers.has(subscriber)) continue;
        try {
          batchSubscriber(stampedEvents);
        } catch {}
      }
    }
    for (const event of stampedEvents) {
      if (hasSubscribers) {
        for (const subscriber of this.subscribers) {
          if (this.batchSubscribers.has(subscriber)) continue;
          try {
            subscriber(event);
          } catch {}
        }
      }
      if (hasWaiters && event.eventType === EventType.Completed)
        this.notifyCompletionWaiters(event);
      if (hasWebhooks) this.triggerWebhook(event);
    }
  }

  private notifyCompletionWaiters(event: JobEvent): void {
    const jobKey = String(event.jobId);
    const waiters = this.completionWaiters.get(jobKey);
    if (!waiters) return;
    this.completionWaiters.delete(jobKey);
    for (const waiter of waiters) {
      if (!waiter.cancelled) waiter.resolve(event);
    }
  }

  private triggerWebhook(event: JobEvent): void {
    const webhookEvent = WEBHOOK_EVENT_MAP[event.eventType];
    if (!webhookEvent) return;
    this.webhookManager
      .trigger(webhookEvent, String(event.jobId), event.queue, {
        data: event.data,
        error: event.error,
      })
      .catch((err: unknown) => {
        webhookLog.error('Webhook trigger failed', {
          event: webhookEvent,
          jobId: String(event.jobId),
          queue: event.queue,
          error: String(err),
        });
      });
  }
}
